//! End-to-end multi-database runtime integration coverage.
//!
//! This harness is opt-in because it requires two PostgreSQL databases,
//! RabbitMQ, and a built evaluator WASM artifact. It drives the public `vigilo`
//! binary through recoverable creation, dispatch, worker processing,
//! finalization, results/export, cancellation, and validation failure paths.
//! Public-library acceptance also exercises restricted roles, injected resources,
//! shared runtime services, controls and dropped-worker recovery.

#[path = "support/evaluator_package.rs"]
#[allow(dead_code)]
mod evaluator_package;
#[path = "support/postgres_probe.rs"]
mod postgres_probe;
#[path = "support/publisher.rs"]
mod publisher_fixture;
mod support;

#[path = "multi_database_e2e/bundled.rs"]
mod bundled;
#[path = "multi_database_e2e/deferred.rs"]
mod deferred;
#[path = "multi_database_e2e/http_example.rs"]
mod http_example;
#[path = "multi_database_e2e/image_edit.rs"]
mod image_edit;
#[path = "multi_database_e2e/media.rs"]
mod media;
#[path = "multi_database_e2e/mixed_assets.rs"]
mod mixed_assets;

#[path = "multi_database_e2e/hosted.rs"]
mod hosted;

#[path = "multi_database_e2e/recovery.rs"]
mod recovery;

#[path = "multi_database_e2e/response_queries.rs"]
mod response_queries;

#[path = "multi_database_e2e/runtime_attribution.rs"]
mod runtime_attribution;

#[path = "multi_database_e2e/selectors.rs"]
mod selectors;

#[path = "multi_database_e2e/transfer.rs"]
mod transfer;

#[path = "multi_database_e2e/worker_storage.rs"]
mod worker_storage;

use std::{
    fs,
    io::{
        Read,
        Write,
    },
    net::TcpListener,
    path::{
        Path,
        PathBuf,
    },
    process::{
        Command,
        Output,
    },
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            Ordering,
        },
    },
    thread,
    time::Duration,
};

use serde_json::{
    Value,
    json,
};
use sqlx::{
    PgPool,
    postgres::PgPoolOptions,
};
use uuid::Uuid;

const PRIMARY_DATABASE_URL_ENV: &str = "DATABASE_URL";
const SHARD_DATABASE_URL_ENV: &str = "VIGILO_TEST_SHARD_001_DATABASE_URL";
const E2E_ENABLED_ENV: &str = "VIGILO_E2E_MULTI_DATABASE";
const PRIMARY_ALIAS: &str = "primary";
const SHARD_ALIAS: &str = "shard_001";
const SHARD_DATABASE_URL_ENV_VALUE: &str = "VIGILO_TEST_SHARD_001_DATABASE_URL";
const SENTIMENT_EVALUATOR_REF: &str = "vigilo/sentiment-basic-en:0.2.0";
const SENTIMENT_WASM_PATH_ENV: &str = "VIGILO_E2E_SENTIMENT_WASM_PATH";
const SENTIMENT_WASM_TARGET_PATH: &str = "wasm32-wasip2/release/sentiment_basic_en.wasm";
const E2E_MAX_RUNTIME_CYCLES: usize = 8;
const E2E_WORKER_PASSES_PER_CYCLE: usize = 4;

#[tokio::test]
async fn run_creation_recovers_after_submitter_dies_before_admission_checkpoint()
-> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };

    sqlx::raw_sql(
        "CREATE FUNCTION hold_admission_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.admission_cursor > OLD.admission_cursor THEN
                 PERFORM pg_advisory_xact_lock(42187);
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER hold_admission_checkpoint BEFORE UPDATE ON run_plans
         FOR EACH ROW EXECUTE FUNCTION hold_admission_checkpoint();",
    )
    .execute(&fixture.primary)
    .await?;
    let mut barrier = fixture.primary.begin().await?;
    let barrier_pid: i32 =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM pg_advisory_xact_lock(42187)")
            .fetch_one(&mut *barrier)
            .await?;

    let profile_id = "e2e_creation_recovery";
    let inputs = write_run_inputs(
        profile_id,
        &fixture.agent.url,
        SENTIMENT_EVALUATOR_REF,
        1,
        CaseMode::Passing,
    )?;
    let mut create = tokio::process::Command::from(vigilo_command(
        &fixture.config,
        SHARD_ALIAS,
        "single-default",
    ));
    let system_config = tempfile::NamedTempFile::new()?;
    let mut services = toml::Table::new();
    let mut storage = toml::Table::new();
    for (role, variable) in [
        ("runs", "VIGILO_STORAGE_CONFIG"),
        ("registry", "VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG"),
    ] {
        let binding = toml::Table::from_iter([(
            "binding_file".into(),
            toml::Value::String(std::env::var(variable)?),
        )]);
        storage.insert(role.into(), toml::Value::Table(binding));
    }
    services.insert("storage".into(), toml::Value::Table(storage));
    fs::write(
        system_config.path(),
        toml::to_string(&json!({"stack":{"tls_minimum":"classical12"},"services":services}))?,
    )?;
    let mut child = create
        .kill_on_drop(true)
        .env_remove("VIGILO_STORAGE_CONFIG")
        .env_remove("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG")
        .args([
            "--config",
            path_arg(system_config.path())?,
            "run",
            "create",
            "--profile-file",
            path_arg(&inputs.profile)?,
            "--dataset-file",
            path_arg(&inputs.dataset)?,
        ])
        .spawn()?;

    let checkpoint_pid = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let waiting = sqlx::query_scalar::<_, i32>(
                "SELECT pid FROM pg_stat_activity
                 WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid))",
            )
            .bind(barrier_pid)
            .fetch_optional(&fixture.primary)
            .await?;
            if let Some(pid) = waiting {
                return Ok::<_, anyhow::Error>(pid);
            }
            anyhow::ensure!(
                child.try_wait()?.is_none(),
                "submission exited before checkpoint"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    let (run, owner, generation): (Uuid, Uuid, i64) = sqlx::query_as(
        "SELECT r.id, r.coordinator_id, p.generation FROM runs r JOIN run_plans p ON p.run_id=r.id
         WHERE r.evaluation_profile_id=$1 AND r.status='creating'",
    )
    .bind(profile_id)
    .fetch_one(&fixture.primary)
    .await?;
    let checkpoint = || {
        sqlx::query_as::<_, (i32, i32, Value)>(
            "SELECT admission_cursor, chunk_cursor, admission_state FROM run_plans WHERE run_id=$1",
        )
        .bind(run)
        .fetch_one(&fixture.primary)
    };
    let local_seed = || {
        sqlx::query_as::<_, (Uuid, i16, i32, i32, Value, Value)>(
            "SELECT c.id,c.run_shard,c.ordinal_start,c.ordinal_end,to_jsonb(s)-'updated_at',to_jsonb(a)
             FROM run_chunks c JOIN run_snapshots s USING(run_id,run_shard)
             JOIN local_shard_admissions a USING(run_id,run_shard)
             WHERE c.run_id=$1 ORDER BY c.run_shard,c.ordinal_start",
        )
        .bind(run)
        .fetch_all(&fixture.shard)
    };
    let routes = || {
        sqlx::query_as::<_, (i16, String, String)>(
            "SELECT run_shard,database_alias,status FROM shard_placements WHERE run_id=$1 ORDER BY run_shard",
        )
        .bind(run)
        .fetch_all(&fixture.primary)
    };
    let committed = local_seed().await?;
    assert_eq!(committed.len(), 1);
    assert_eq!((committed[0].1, committed[0].2, committed[0].3), (0, 0, 1));
    assert_eq!(checkpoint().await?, (0, 1, json!({})));
    assert_eq!(dispatch_cursor_count(&fixture.primary, run).await?, 0);
    assert!(routes().await?.is_empty());
    assert_eq!(
        outbox_event_count(&fixture.shard, run, "run.chunk.ready").await?,
        0
    );

    child.kill().await?;
    // PostgreSQL can keep running a blocked statement after its client exits.
    // Terminate the observed backend before opening the barrier so the
    // unacknowledged checkpoint is guaranteed to roll back.
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1, 5000)")
        .bind(checkpoint_pid)
        .fetch_one(&fixture.primary)
        .await?;
    if !terminated {
        let running: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=$1)")
                .bind(checkpoint_pid)
                .fetch_one(&fixture.primary)
                .await?;
        assert!(
            !running,
            "checkpoint backend must exit before releasing the barrier"
        );
    }
    barrier.rollback().await?;
    sqlx::raw_sql(
        "DROP TRIGGER hold_admission_checkpoint ON run_plans;
         DROP FUNCTION hold_admission_checkpoint();",
    )
    .execute(&fixture.primary)
    .await?;
    let creating_status = run_vigilo_json(
        &fixture.config,
        SHARD_ALIAS,
        "single-default",
        ["run", &run.to_string(), "status"],
    )?;
    assert_eq!(creating_status["data"]["status"], "creating");
    assert_eq!(
        creating_status["data"]["creation_progress"]["pending_placement_count"],
        1
    );

    let once = || {
        run_vigilo_ok(
            &fixture.config,
            SHARD_ALIAS,
            "single-default",
            ["coordinator", "once"],
        )
    };
    once()?;
    let retained: (Uuid, bool) = sqlx::query_as(
        "SELECT coordinator_id, coordinator_leased_until > now() FROM runs WHERE id=$1",
    )
    .bind(run)
    .fetch_one(&fixture.primary)
    .await?;
    assert_eq!(retained, (owner, true));
    assert_eq!(checkpoint().await?, (0, 1, json!({})));
    assert_eq!(dispatch_cursor_count(&fixture.primary, run).await?, 0);
    assert!(routes().await?.is_empty());
    assert_eq!(local_seed().await?, committed);

    expire_run_creation_lease(&fixture.primary, run).await?;
    once()?;
    once()?;
    let (cursor, total, state) = checkpoint().await?;
    assert_eq!((cursor, total), (1, 1));
    assert_eq!(state["0"]["chunk_count"], 1);
    assert_eq!(local_seed().await?, committed);
    assert_eq!(run_chunk_count(&fixture.shard, run).await?, 1);
    assert_eq!(dispatch_cursor_count(&fixture.primary, run).await?, 1);
    assert_eq!(
        routes().await?,
        vec![(0, SHARD_ALIAS.into(), "active".into())]
    );
    assert_eq!(
        run_creation_placement_state(&fixture.primary, run, SHARD_ALIAS).await?,
        ("seeded".to_string(), generation + 1)
    );
    assert_eq!(
        outbox_event_count(&fixture.shard, run, "run.chunk.ready").await?,
        1
    );
    assert_eq!(
        outbox_event_count(&fixture.primary, run, "run.started").await?,
        1
    );
    let terminal = drive_run_to_status(
        &fixture,
        "replay interrupted admission",
        SHARD_ALIAS,
        "single-default",
        run,
        "completed",
    )
    .await?;
    assert_eq!(terminal["data"]["gate_status"], "pass");
    assert_eq!(execution_count(&fixture.shard, run).await?, 1);
    assert_eq!(
        outbox_event_count(&fixture.primary, run, "run.completed").await?,
        1
    );

    Ok(())
}

#[tokio::test]
async fn cross_shard_run_completes_and_exports_results() -> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup_runtime(true).await? else {
        return Ok(());
    };

    let completed_run_id = create_run(
        &fixture.config,
        RunCreateInput {
            default_execution_alias: PRIMARY_ALIAS,
            shard_assignment_policy: "spread-active",
            agent_url: &fixture.agent.url,
            profile_id: "e2e_completed",
            case_count: 101,
            case_mode: CaseMode::Passing,
            evaluator_ref: SENTIMENT_EVALUATOR_REF,
        },
    )?;

    assert_eq!(
        shard_placement_alias(&fixture.primary, completed_run_id, 0).await?,
        PRIMARY_ALIAS
    );
    assert_eq!(
        shard_placement_alias(&fixture.primary, completed_run_id, 1).await?,
        SHARD_ALIAS
    );

    sqlx::query(
        "ALTER TABLE evaluator_package_releases RENAME TO unavailable_evaluator_package_releases",
    )
    .execute(&fixture.primary)
    .await?;
    let status = drive_run_to_status(
        &fixture,
        "cross-shard completion",
        PRIMARY_ALIAS,
        "spread-active",
        completed_run_id,
        "completed",
    )
    .await;
    sqlx::query(
        "ALTER TABLE unavailable_evaluator_package_releases RENAME TO evaluator_package_releases",
    )
    .execute(&fixture.primary)
    .await?;
    let status = status?;
    assert_eq!(status["data"]["status"].as_str(), Some("completed"));
    assert_eq!(status["data"]["gate_status"].as_str(), Some("pass"));
    assert_eq!(status["data"]["expected_execution_count"], 101);
    assert_eq!(status["data"]["terminal_execution_count"], 101);
    for (database, count) in [(&fixture.primary, 100_i64), (&fixture.shard, 1)] {
        let retained: i64 = sqlx::query_scalar("SELECT count(*) FROM execution_attempts WHERE run_id=$1 AND response_evidence IS NOT NULL AND (response_evidence #>> '{location,length}')::bigint>0 AND response_evidence->'items' IS NOT NULL")
            .bind(completed_run_id).fetch_one(database).await?;
        assert_eq!(retained, count);
    }

    let id = completed_run_id.to_string();
    let watched = run_vigilo_json(
        &fixture.config,
        PRIMARY_ALIAS,
        "spread-active",
        ["run", &id, "watch", "--timeout-seconds", "10"],
    )?;
    assert_eq!(watched["meta"]["terminal"], true);
    assert_eq!(watched["meta"]["gate_passed"], true);
    let compact = run_vigilo_ok(
        &fixture.config,
        PRIMARY_ALIAS,
        "spread-active",
        ["-f", "toon", "run", &id, "status"],
    )?;
    assert!(compact.stderr.is_empty());
    let text = std::str::from_utf8(&compact.stdout)?;
    for field in [
        "status: completed",
        "gate_status: pass",
        "terminal_execution_count: 101",
    ] {
        assert!(text.lines().any(|line| line.trim() == field), "{text}");
    }

    let results = run_vigilo_json(
        &fixture.config,
        PRIMARY_ALIAS,
        "spread-active",
        ["run", &completed_run_id.to_string(), "results"],
    )?;
    assert_eq!(results["data"]["results"]["execution_count"], 101);
    assert_eq!(
        results["data"]["results"]["status_counts"]["passed"],
        json!(101)
    );

    let export = run_vigilo_ok(
        &fixture.config,
        PRIMARY_ALIAS,
        "spread-active",
        [
            "run",
            &completed_run_id.to_string(),
            "export",
            "--format",
            "jsonl",
            "--batch-size",
            "25",
        ],
    )?;
    let export_lines = parse_jsonl(&export.stdout)?;
    assert_eq!(
        export_lines
            .iter()
            .filter(|line| line["type"] == "execution")
            .count(),
        101
    );
    assert!(export_lines.iter().any(|line| {
        line["type"] == "execution_route" && line["database_alias"] == PRIMARY_ALIAS
    }));
    assert!(export_lines.iter().any(|line| {
        line["type"] == "execution_route" && line["database_alias"] == SHARD_ALIAS
    }));

    assert_eq!(
        execution_count(&fixture.primary, completed_run_id).await?,
        100
    );
    assert_eq!(execution_count(&fixture.shard, completed_run_id).await?, 1);
    assert_eq!(
        outbox_event_count(&fixture.primary, completed_run_id, "run.completed").await?,
        1
    );
    assert_eq!(
        outbox_event_count(&fixture.shard, completed_run_id, "run.completed").await?,
        0
    );
    assert_eq!(
        outbox_event_count(&fixture.shard, completed_run_id, "run.chunk.ready").await?,
        1
    );
    assert_eq!(
        dispatch_cursor_status_count(&fixture.primary, completed_run_id, "drained").await?,
        2
    );

    Ok(())
}

fn placement_failure_count(log: &str, alias: &str) -> usize {
    let field = format!("database_alias={alias}");
    let log = anstream::adapter::strip_str(log).to_string();
    log.lines()
        .filter(|line| {
            line.contains("placement-scoped coordinator operation failed")
                && line.split_ascii_whitespace().any(|word| word == field)
        })
        .count()
}

#[test]
fn warning_count_is_independent_of_terminal_color() {
    let plain = "WARN placement-scoped coordinator operation failed; containing failure database_alias=shard_001 operation=\"chunk_lease_recovery\"";
    let colored = "WARN placement-scoped coordinator operation failed; containing failure \x1b[3mdatabase_alias\x1b[0m\x1b[2m=\x1b[0mshard_001 operation=\"chunk_lease_recovery\"";
    assert_eq!(placement_failure_count(plain, SHARD_ALIAS), 1);
    assert_eq!(placement_failure_count(colored, SHARD_ALIAS), 1);
    assert_eq!(placement_failure_count("", SHARD_ALIAS), 0);
    assert_eq!(
        placement_failure_count(&plain.replace("shard_001", "shard_0010"), SHARD_ALIAS),
        0
    );
    assert_eq!(
        placement_failure_count("database_alias=shard_001", SHARD_ALIAS),
        0
    );
    assert_eq!(
        placement_failure_count(&format!("{plain}\n{colored}"), SHARD_ALIAS),
        2
    );
}

#[tokio::test]
async fn unavailable_shard_does_not_block_healthy_placement_work() -> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };

    let isolation_config = IntegrationConfig {
        mq_namespace: format!("{}-placement-isolation", fixture.config.mq_namespace),
        ..fixture.config.clone()
    };
    let unavailable_run_id = create_run(
        &isolation_config,
        RunCreateInput {
            default_execution_alias: SHARD_ALIAS,
            shard_assignment_policy: "single-default",
            agent_url: &fixture.agent.url,
            profile_id: "e2e_unavailable_shard",
            case_count: 1,
            case_mode: CaseMode::Passing,
            evaluator_ref: SENTIMENT_EVALUATOR_REF,
        },
    )?;
    let healthy_run_id = create_run(
        &isolation_config,
        RunCreateInput {
            default_execution_alias: PRIMARY_ALIAS,
            shard_assignment_policy: "single-default",
            agent_url: &fixture.agent.url,
            profile_id: "e2e_healthy_placement",
            case_count: 1,
            case_mode: CaseMode::Passing,
            evaluator_ref: SENTIMENT_EVALUATOR_REF,
        },
    )?;
    age_dispatch_cursor(&fixture.primary, unavailable_run_id).await?;
    let unavailable_config = IntegrationConfig {
        shard_url: unavailable_postgres_url()?,
        ..isolation_config.clone()
    };

    let run_isolated_cycle = || -> anyhow::Result<()> {
        let output = vigilo_command(&unavailable_config, PRIMARY_ALIAS, "single-default")
            .env("RUST_LOG", "vigilo=warn")
            .args(["coordinator", "--max-dispatch-per-cycle", "1", "once"])
            .output()?;
        let log = String::from_utf8_lossy(&output.stderr);
        anyhow::ensure!(output.status.success(), "coordinator cycle failed: {log}");
        let failed_operations = placement_failure_count(&log, SHARD_ALIAS);
        assert_eq!(
            failed_operations, 1,
            "a connection failure must defer the placement for the rest of the cycle: {log}"
        );
        Ok(())
    };
    run_isolated_cycle()?;
    assert_eq!(
        dispatch_cursor_status_count(&fixture.primary, unavailable_run_id, "open").await?,
        1,
        "a failed execution write must leave its control cursor retryable"
    );
    assert_eq!(
        dispatch_cursor_status_count(&fixture.primary, healthy_run_id, "drained").await?,
        1,
        "dispatch must continue on healthy placements after excluding the failed alias"
    );
    assert_eq!(
        published_outbox_event_count(&fixture.primary, healthy_run_id, "run.chunk.ready").await?,
        1,
        "the healthy placement outbox must still publish"
    );

    expire_chunk_lease(&fixture.primary, healthy_run_id).await?;
    run_isolated_cycle()?;
    assert_eq!(
        run_chunk_recovery_state(&fixture.primary, healthy_run_id).await?,
        ("pending".to_string(), 1),
        "lease recovery must continue on the healthy placement"
    );
    assert_eq!(
        published_outbox_event_count(&fixture.primary, healthy_run_id, "run.chunk.ready").await?,
        2,
        "the recovery event must publish despite the unavailable shard"
    );

    Ok(())
}

#[tokio::test]
async fn older_nonterminal_run_does_not_block_newer_terminal_run() -> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };

    let blocked_config = IntegrationConfig {
        mq_namespace: format!("{}-blocked-run", fixture.config.mq_namespace),
        ..fixture.config.clone()
    };
    let blocked_run_id = create_run(
        &blocked_config,
        RunCreateInput {
            default_execution_alias: PRIMARY_ALIAS,
            shard_assignment_policy: "single-default",
            agent_url: &fixture.agent.url,
            profile_id: "e2e_nonterminal_blocker",
            case_count: 1,
            case_mode: CaseMode::Passing,
            evaluator_ref: SENTIMENT_EVALUATOR_REF,
        },
    )?;
    run_vigilo_ok(
        &blocked_config,
        PRIMARY_ALIAS,
        "single-default",
        ["coordinator", "once"],
    )?;
    assert_eq!(
        dispatch_cursor_status_count(&fixture.primary, blocked_run_id, "drained").await?,
        1
    );

    let terminal_run_id = create_run(
        &fixture.config,
        RunCreateInput {
            default_execution_alias: PRIMARY_ALIAS,
            shard_assignment_policy: "single-default",
            agent_url: &fixture.agent.url,
            profile_id: "e2e_newer_terminal",
            case_count: 1,
            case_mode: CaseMode::Passing,
            evaluator_ref: SENTIMENT_EVALUATOR_REF,
        },
    )?;
    let terminal_status = drive_run_to_status(
        &fixture,
        "finalization fairness",
        PRIMARY_ALIAS,
        "single-default",
        terminal_run_id,
        "completed",
    )
    .await?;
    assert_eq!(terminal_status["data"]["gate_status"], "pass");

    let blocked_status = run_vigilo_json(
        &fixture.config,
        PRIMARY_ALIAS,
        "single-default",
        ["run", &blocked_run_id.to_string(), "status"],
    )?;
    assert_eq!(blocked_status["data"]["status"], "running");

    Ok(())
}

#[tokio::test]
async fn mapping_failure_retains_original_and_fails_required_gate_without_retry()
-> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let files = write_run_inputs(
        "mapping_failure",
        &fixture.agent.url,
        SENTIMENT_EVALUATOR_REF,
        1,
        CaseMode::MappingFailure,
    )?;
    let profile = fs::read_to_string(&files.profile)?.replace("max_attempts: 1", "max_attempts: 3");
    fs::write(&files.profile, profile)?;
    let created = run_vigilo_json(
        &fixture.config,
        PRIMARY_ALIAS,
        "single-default",
        [
            "run",
            "create",
            "--profile-file",
            path_arg(&files.profile)?,
            "--dataset-file",
            path_arg(&files.dataset)?,
        ],
    )?;
    let run = Uuid::parse_str(created["data"]["run_id"].as_str().unwrap())?;
    let status = drive_run_to_status(
        &fixture,
        "mapping failure",
        PRIMARY_ALIAS,
        "single-default",
        run,
        "completed",
    )
    .await?;
    assert_eq!(status["data"]["gate_status"], "fail");
    let attempts: Vec<(i32, Value)> = sqlx::query_as(
        "SELECT attempt_no, response_evidence FROM execution_attempts WHERE run_id=$1",
    )
    .bind(run)
    .fetch_all(&fixture.primary)
    .await?;
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].0, 1);
    assert_eq!(retained_bytes(&attempts[0].1).await?, b"{malformed");
    assert!(attempts[0].1["items"].is_null());
    assert!(attempts[0].1["mapping_error"].is_string());
    let errors: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluator_results WHERE run_id=$1 AND error_code='response_mapping_error'")
        .bind(run).fetch_one(&fixture.primary).await?;
    assert_eq!(errors, 1);
    Ok(())
}

#[tokio::test]
async fn inline_harnesses_score_only_evidence_from_the_requested_target() -> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };
    for (kind, name, valid) in [
        ("direct_probe", "mock-agent", true),
        ("delegated_trial", "mock-agent", true),
        ("delegated_trial", "different-target", false),
    ] {
        let dir = tempfile::tempdir()?;
        let profile_path = dir.path().join("profile.json");
        let dataset_path = dir.path().join("dataset.yaml");
        let mut profile: Value = serde_yaml::from_str(&profile_yaml(
            "inline_harness",
            &fixture.agent.url,
            SENTIMENT_EVALUATOR_REF,
        ))?;
        profile["agent"]["name"] = json!(name);
        profile["harness"]["kind"] = json!(kind);
        if kind == "direct_probe" {
            profile["harness"]["request"]["adapter"] = json!("native");
        }
        fs::write(&profile_path, serde_json::to_vec(&profile)?)?;
        fs::write(&dataset_path, dataset_yaml(1, CaseMode::Passing))?;
        let created = run_vigilo_json(
            &fixture.config,
            SHARD_ALIAS,
            "single-default",
            [
                "run",
                "create",
                "--profile-file",
                path_arg(&profile_path)?,
                "--dataset-file",
                path_arg(&dataset_path)?,
            ],
        )?;
        let run: Uuid = created["data"]["run_id"].as_str().unwrap().parse()?;
        let status = drive_run_to_status(
            &fixture,
            kind,
            SHARD_ALIAS,
            "single-default",
            run,
            "completed",
        )
        .await?;
        assert_eq!(
            status["data"]["gate_status"],
            if valid { "pass" } else { "fail" }
        );
        let attempt: (String, Value) = sqlx::query_as(
            "SELECT status::text, response_evidence FROM execution_attempts WHERE run_id=$1",
        )
        .bind(run)
        .fetch_one(&fixture.shard)
        .await?;
        let scores: Vec<Option<f64>> = sqlx::query_scalar(
            "SELECT aggregate_score::double precision FROM execution_aggregates WHERE run_id=$1",
        )
        .bind(run)
        .fetch_all(&fixture.shard)
        .await?;
        let count: i64 =
            sqlx::query_scalar("SELECT count(*) FROM evaluator_results WHERE run_id=$1")
                .bind(run)
                .fetch_one(&fixture.shard)
                .await?;
        if valid {
            assert_eq!(attempt.0, "completed");
            assert_eq!(
                retained_bytes(&attempt.1).await?,
                br#"{"text":"good reliable response"}good reliable response"#
            );
            assert_eq!(scores, [Some(1.0)]);
            assert_eq!(count, 1);
        } else {
            assert_eq!(attempt.0, "failed_agent_call");
            assert!(attempt.1.get("location").is_none());
            assert!(scores.iter().all(Option::is_none));
            assert_eq!(count, 0);
        }
    }
    Ok(())
}

#[tokio::test]
async fn agent_failure_completes_run_with_failed_gate() -> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };

    let failing_run_id = create_run(
        &fixture.config,
        RunCreateInput {
            default_execution_alias: PRIMARY_ALIAS,
            shard_assignment_policy: "single-default",
            agent_url: &fixture.agent.url,
            profile_id: "e2e_agent_failure",
            case_count: 1,
            case_mode: CaseMode::AgentFailure,
            evaluator_ref: SENTIMENT_EVALUATOR_REF,
        },
    )?;
    let failed_status = drive_run_to_status(
        &fixture,
        "agent failure finalization",
        PRIMARY_ALIAS,
        "single-default",
        failing_run_id,
        "completed",
    )
    .await?;
    assert_eq!(failed_status["data"]["status"].as_str(), Some("completed"));
    assert_eq!(failed_status["data"]["gate_status"].as_str(), Some("fail"));
    assert_eq!(failed_status["data"]["errored_execution_count"], 1);
    let id = failing_run_id.to_string();
    let watch = ["run", &id, "watch", "--timeout-seconds", "10"];
    let failed = run_vigilo_output(&fixture.config, PRIMARY_ALIAS, "single-default", watch)?;
    assert_eq!(failed.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&failed.stderr).contains("gate_status=fail"));
    let snapshot: Value = serde_json::from_slice(&failed.stdout)?;
    assert_eq!(snapshot["meta"]["terminal"], true);
    assert_eq!(snapshot["data"]["gate_status"], "fail");
    let observed = run_vigilo_json(
        &fixture.config,
        PRIMARY_ALIAS,
        "single-default",
        watch.into_iter().chain(["--no-fail-on-gate"]),
    )?;
    assert_eq!(observed["meta"]["gate_passed"], false);
    assert_eq!(observed["data"]["gate_status"], "fail");
    assert_eq!(
        execution_status_count(&fixture.primary, failing_run_id, "failed").await?,
        1
    );

    Ok(())
}

#[tokio::test]
async fn durable_control_survives_submission_disconnect_and_resumes_routed_work()
-> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let run = create_run(
        &fixture.config,
        RunCreateInput {
            default_execution_alias: SHARD_ALIAS,
            shard_assignment_policy: "single-default",
            agent_url: &fixture.agent.url,
            profile_id: "controlled",
            case_count: 1,
            case_mode: CaseMode::Passing,
            evaluator_ref: SENTIMENT_EVALUATOR_REF,
        },
    )?;
    let client = vigilo::operations::Client::new(vigilo::operations::Config::new(
        fixture.config.primary_url.clone(),
    ))?;
    let paused = client
        .control_run(run, vigilo::operations::ExecutionControl::Paused)
        .await?;
    assert_eq!(paused.revision, 1);
    assert_eq!(paused.applied_placement_count, 0);
    drop(client);
    run_vigilo_ok(
        &fixture.config,
        SHARD_ALIAS,
        "single-default",
        ["coordinator", "once"],
    )?;
    let paused:bool=sqlx::query_scalar("SELECT bool_and(execution_control='paused' AND control_revision=1 AND status='pending') FROM run_chunks WHERE run_id=$1").bind(run).fetch_one(&fixture.shard).await?;
    assert!(paused);
    assert_eq!(
        outbox_event_count(&fixture.shard, run, "run.chunk.ready").await?,
        0
    );
    let client = vigilo::operations::Client::new(vigilo::operations::Config::new(
        fixture.config.primary_url.clone(),
    ))?;
    assert_eq!(
        client
            .control_run(run, vigilo::operations::ExecutionControl::Enabled)
            .await?
            .revision,
        2
    );
    let result = drive_run_to_status(
        &fixture,
        "control resume",
        SHARD_ALIAS,
        "single-default",
        run,
        "completed",
    )
    .await?;
    assert_eq!(result["data"]["gate_status"], "pass");
    Ok(())
}

#[tokio::test]
async fn cancellation_delivery_failure_remains_pending_and_coordinator_retries()
-> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let run = create_run(
        &fixture.config,
        RunCreateInput {
            default_execution_alias: SHARD_ALIAS,
            shard_assignment_policy: "single-default",
            agent_url: &fixture.agent.url,
            profile_id: "control_retry",
            case_count: 1,
            case_mode: CaseMode::Passing,
            evaluator_ref: SENTIMENT_EVALUATOR_REF,
        },
    )?;
    sqlx::raw_sql("CREATE FUNCTION reject_control_delivery() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.control_revision>OLD.control_revision THEN RAISE EXCEPTION 'control delivery unavailable'; END IF; RETURN NEW; END $$; CREATE TRIGGER reject_control_delivery BEFORE UPDATE ON runs FOR EACH ROW EXECUTE FUNCTION reject_control_delivery();").execute(&fixture.shard).await?;
    let result = run_vigilo_json(
        &fixture.config,
        SHARD_ALIAS,
        "single-default",
        ["run", &run.to_string(), "cancel"],
    )?;
    assert_eq!(result["meta"]["terminal"], false);
    assert_eq!(
        run_chunk_status_count(&fixture.shard, run, "cancelled").await?,
        0
    );
    let outstanding: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM run_control_deliveries WHERE run_id=$1 AND applied_at IS NULL",
    )
    .bind(run)
    .fetch_one(&fixture.primary)
    .await?;
    assert_eq!(outstanding, 1);
    sqlx::raw_sql(
        "DROP TRIGGER reject_control_delivery ON runs; DROP FUNCTION reject_control_delivery();",
    )
    .execute(&fixture.shard)
    .await?;
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    run_vigilo_ok(
        &fixture.config,
        SHARD_ALIAS,
        "single-default",
        ["coordinator", "once"],
    )?;
    assert_eq!(
        run_chunk_status_count(&fixture.shard, run, "cancelled").await?,
        1
    );
    assert_eq!(
        outbox_event_count(&fixture.primary, run, "run.cancelled").await?,
        1
    );
    Ok(())
}

#[tokio::test]
async fn run_cancellation_updates_routed_storage() -> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };

    let cancel_run_id = create_run(
        &fixture.config,
        RunCreateInput {
            default_execution_alias: SHARD_ALIAS,
            shard_assignment_policy: "single-default",
            agent_url: &fixture.agent.url,
            profile_id: "e2e_cancelled",
            case_count: 1,
            case_mode: CaseMode::Passing,
            evaluator_ref: SENTIMENT_EVALUATOR_REF,
        },
    )?;
    // No worker or coordinator is running for this fixture, so the run cannot finish.
    let id = cancel_run_id.to_string();
    let watch = [
        "run",
        &id,
        "watch",
        "--interval-seconds",
        "5",
        "--timeout-seconds",
        "1",
        "--no-fail-on-gate",
    ];
    let waiting = run_vigilo_output(&fixture.config, SHARD_ALIAS, "single-default", watch)?;
    assert_eq!(waiting.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&waiting.stderr).contains("timed out watching run"));
    let snapshot: Value = serde_json::from_slice(&waiting.stdout)?;
    assert_eq!(snapshot["meta"]["terminal"], false);
    let cancel_payload = run_vigilo_json(
        &fixture.config,
        SHARD_ALIAS,
        "single-default",
        ["run", &cancel_run_id.to_string(), "cancel"],
    )?;
    let cancelled = run_vigilo_output(&fixture.config, SHARD_ALIAS, "single-default", watch)?;
    assert_eq!(cancelled.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&cancelled.stderr).contains("was cancelled"));
    let snapshot: Value = serde_json::from_slice(&cancelled.stdout)?;
    assert_eq!(snapshot["meta"]["terminal"], true);
    assert_eq!(snapshot["data"]["status"], "cancelled");
    assert_eq!(cancel_payload["meta"]["cancelled"], true);
    assert_eq!(
        run_chunk_status_count(&fixture.shard, cancel_run_id, "cancelled").await?,
        1
    );
    assert_eq!(
        outbox_event_count(&fixture.primary, cancel_run_id, "run.cancelled").await?,
        1
    );
    assert_eq!(
        outbox_event_count(&fixture.shard, cancel_run_id, "run.cancelled").await?,
        0
    );

    let state = || {
        sqlx::query_as::<_, (Value, Value)>(
            "SELECT r.summary,e.payload FROM runs r JOIN outbox_events e ON e.aggregate_id=r.id
             WHERE r.id=$1 AND e.event_type='run.cancelled'",
        )
        .bind(cancel_run_id)
        .fetch_one(&fixture.primary)
    };
    let committed = state().await?;
    assert_eq!(committed.0["chunks_cancelled_by_request"], 1);
    assert_eq!(committed.1["chunks_cancelled"], 1);
    // Retry through a fresh process as if the first reply had been lost.
    run_vigilo_ok(
        &fixture.config,
        SHARD_ALIAS,
        "single-default",
        ["run", &cancel_run_id.to_string(), "cancel"],
    )?;
    assert_eq!(state().await?, committed);
    assert_eq!(
        outbox_event_count(&fixture.primary, cancel_run_id, "run.cancelled").await?,
        1
    );

    Ok(())
}

#[tokio::test]
async fn exhausted_shard_preserves_healthy_results_and_finalizes_partial_report()
-> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let run = create_run(
        &fixture.config,
        RunCreateInput {
            default_execution_alias: PRIMARY_ALIAS,
            shard_assignment_policy: "spread-active",
            agent_url: &fixture.agent.url,
            profile_id: "e2e_partial_settlement",
            case_count: 101,
            case_mode: CaseMode::Passing,
            evaluator_ref: SENTIMENT_EVALUATOR_REF,
        },
    )?;
    run_vigilo_ok(
        &fixture.config,
        PRIMARY_ALIAS,
        "spread-active",
        ["coordinator", "once"],
    )?;
    // Exhaust the remote one-case chunk before it creates an execution. The
    // primary chunk still runs through the real broker, agent, Wasm, and worker.
    sqlx::query("UPDATE run_chunks SET status='leased',lease_token=gen_random_uuid(),leased_until=now()-interval '1 second',recovery_count=3 WHERE run_id=$1")
        .bind(run).execute(&fixture.shard).await?;
    let status = drive_run_to_status(
        &fixture,
        "settled partial report",
        PRIMARY_ALIAS,
        "spread-active",
        run,
        "completed",
    )
    .await?;
    assert_eq!(status["data"]["gate_status"], "fail");
    assert_eq!(
        status["data"]["live_progress"]["missing_execution_count"],
        1
    );
    assert_eq!(status["data"]["live_progress"]["sealed_shard_count"], 2);
    assert_eq!(execution_count(&fixture.primary, run).await?, 100);
    assert_eq!(execution_count(&fixture.shard, run).await?, 0);
    assert_eq!(
        outbox_event_count(&fixture.primary, run, "run.completed").await?,
        1
    );
    let results = run_vigilo_json(
        &fixture.config,
        PRIMARY_ALIAS,
        "spread-active",
        ["run", &run.to_string(), "results"],
    )?;
    assert_eq!(results["data"]["results"]["aggregate_count"], 100);
    assert_eq!(results["data"]["results"]["missing_execution_count"], 1);
    assert_eq!(results["data"]["results"]["score"]["average"], 1.0);
    let scorecard: Value =
        sqlx::query_scalar("SELECT scorecard FROM run_scorecards WHERE run_id=$1")
            .bind(run)
            .fetch_one(&fixture.primary)
            .await?;
    assert_eq!(scorecard["gates"][0]["expected_count"], 101);
    assert_eq!(scorecard["gates"][0]["scored_count"], 100);
    let export = run_vigilo_ok(
        &fixture.config,
        PRIMARY_ALIAS,
        "spread-active",
        [
            "run",
            &run.to_string(),
            "export",
            "--format",
            "jsonl",
            "--batch-size",
            "17",
        ],
    )?;
    let lines = String::from_utf8(export.stdout)?;
    let records = lines
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    let aggregates = records
        .iter()
        .filter(|r| r["type"] == "execution_aggregate")
        .collect::<Vec<_>>();
    assert_eq!(aggregates.len(), 100);
    assert!(aggregates.iter().all(|r| r["authoritative"] == true));
    assert!(
        records
            .iter()
            .filter(|r| r["type"] == "execution_attempt")
            .all(|r| r["evidence_state"] == "authoritative")
    );
    let source_receipt: Value = sqlx::query_scalar(
        "SELECT to_jsonb(s) FROM run_chunk_settlements s WHERE run_id=$1 AND run_shard=1",
    )
    .bind(run)
    .fetch_one(&fixture.shard)
    .await?;
    run_vigilo_ok(
        &fixture.config,
        PRIMARY_ALIAS,
        "spread-active",
        [
            "run",
            &run.to_string(),
            "shard",
            "1",
            "move",
            "--to",
            PRIMARY_ALIAS,
        ],
    )?;
    let target_receipt: Value = sqlx::query_scalar(
        "SELECT to_jsonb(s) FROM run_chunk_settlements s WHERE run_id=$1 AND run_shard=1",
    )
    .bind(run)
    .fetch_one(&fixture.primary)
    .await?;
    assert_eq!(target_receipt, source_receipt);
    let (consumed,sealed):(bool,bool)=sqlx::query_as("SELECT c.consumed,s.sealed FROM run_chunk_settlement_consumptions c JOIN run_shard_summaries s USING (run_id,run_shard) WHERE c.run_id=$1 AND c.run_shard=1")
        .bind(run).fetch_one(&fixture.primary).await?;
    assert!(consumed && sealed);
    run_vigilo_ok(
        &fixture.config,
        PRIMARY_ALIAS,
        "spread-active",
        ["coordinator", "once"],
    )?;
    assert_eq!(
        outbox_event_count(&fixture.primary, run, "run.completed").await?,
        1
    );
    Ok(())
}

/// Check both public authoring paths against the same published evaluator.
/// Validation and evidence replay never contact the example model endpoint.
fn check_example_mappings(config: &IntegrationConfig) -> anyhow::Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let validated = run_vigilo_json(
        config,
        PRIMARY_ALIAS,
        "single-default",
        [
            "run",
            "validate",
            "--profile-file",
            path_arg(&root.join("example/profile.yaml"))?,
            "--dataset-file",
            path_arg(&root.join("example/dataset.yaml"))?,
        ],
    )?;
    assert_eq!(validated["data"]["valid"], true);
    let scored = run_vigilo_json(
        config,
        PRIMARY_ALIAS,
        "single-default",
        [
            "evaluator",
            SENTIMENT_EVALUATOR_REF,
            "test",
            "--input-file",
            path_arg(&root.join("evaluators/sentiment-basic-en/example-input.json"))?,
        ],
    )?;
    assert_eq!(
        scored["data"]["output"]["outcome"],
        json!({"kind":"completed","value":{"kind":"ordinal","value":"positive"}})
    );
    Ok(())
}

/// The document cap must stop parsing before schema checks. A larger
/// versioned JSONL source should still yield a compact, content-free result.
fn check_validation_files(config: &IntegrationConfig, profile: &str) -> anyhow::Result<()> {
    use std::io::Write as _;
    let dir = tempfile::tempdir()?;
    let validate = |file: &Path| {
        run_vigilo_output(
            config,
            PRIMARY_ALIAS,
            "single-default",
            [
                "run",
                "validate",
                "--profile",
                profile,
                "--dataset-file",
                file.to_str().unwrap(),
            ],
        )
    };
    let document = dir.path().join("oversized.yaml");
    let mut file = fs::File::create(&document)?;
    file.write_all(b"cases: []")?;
    file.set_len(8 * 1024 * 1024 + 1)?;
    drop(file);
    let failure = validate(&document)?;
    assert!(!failure.status.success());
    assert!(String::from_utf8_lossy(&failure.stderr).contains("exceeds 8 MiB"));

    let path = dir.path().join("cases.jsonl");
    let mut file = std::io::BufWriter::new(fs::File::create(&path)?);
    let id = Uuid::now_v7();
    writeln!(
        file,
        "{}",
        serde_json::json!({"schema":"vigilo/dataset-upload/v1","fields":{"dataset_id":id}})
    )?;
    let input = "PRIVATE_CANARY".repeat(600);
    for index in 1..=1024 {
        writeln!(
            file,
            "{}",
            serde_json::json!({"id":Uuid::from_u128(index),"task_type":"classification","input":{"user_message":input}})
        )?;
    }
    file.flush()?;
    drop(file);
    assert!(fs::metadata(&path)?.len() > 8 * 1024 * 1024);
    let output = validate(&path)?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.len() < 1024);
    assert!(!String::from_utf8_lossy(&output.stdout).contains("PRIVATE_CANARY"));
    let summary: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(summary["data"]["dataset_id"], id.to_string());
    assert_eq!(summary["meta"]["dataset_cases"], 1024);
    assert_eq!(
        summary["meta"]["executability"]["expected_evaluator_execution_count"],
        1024
    );
    assert_eq!(
        summary["meta"]["executability"]["unique_evaluator_ref_count"],
        1
    );
    Ok(())
}

#[tokio::test]
async fn unpublished_evaluator_is_rejected() -> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };

    let dataset = dataset_yaml(1, CaseMode::Passing);
    let valid_profile = profile_yaml("e2e_validate", &fixture.agent.url, SENTIMENT_EVALUATOR_REF);
    let validated = run_vigilo_json(
        &fixture.config,
        PRIMARY_ALIAS,
        "single-default",
        [
            "run",
            "validate",
            "--profile",
            &valid_profile,
            "--dataset",
            &dataset,
        ],
    )?;
    assert_eq!(validated["data"]["valid"], true);
    assert!(validated["data"].get("profile").is_none());
    assert!(validated["data"].get("dataset").is_none());
    assert_eq!(validated["meta"]["sources"]["profile"], "inline");
    assert_eq!(
        validated["meta"]["executability"]["runnable_evaluator_ref_count"],
        1
    );
    check_validation_files(&fixture.config, &valid_profile)?;
    check_example_mappings(&fixture.config)?;
    assert_eq!(validated["meta"]["dataset_cases"], 1);
    assert_eq!(
        validated["meta"]["executability"]["expected_evaluator_execution_count"],
        1
    );

    let mut invalid: Value = serde_yaml::from_str(&valid_profile)?;
    invalid["harness"]["request"] = json!({"source":"expected.private_answer"});
    for command in ["validate", "create"] {
        let result = run_vigilo_output(
            &fixture.config,
            PRIMARY_ALIAS,
            "single-default",
            [
                "run",
                command,
                "--profile",
                &invalid.to_string(),
                "--dataset",
                &dataset,
            ],
        )?;
        assert!(!result.status.success());
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains("harness.request"), "{error}");
        assert!(!error.contains("private_answer"));
    }

    let missing_profile = profile_yaml("e2e_validate", &fixture.agent.url, "vigilo/missing:0.0.0");
    let validation_failure = run_vigilo_output(
        &fixture.config,
        PRIMARY_ALIAS,
        "single-default",
        [
            "run",
            "validate",
            "--profile",
            &missing_profile,
            "--dataset",
            &dataset,
        ],
    )?;
    assert!(!validation_failure.status.success());
    let diagnostic = String::from_utf8_lossy(&validation_failure.stderr);
    assert!(diagnostic.contains("unpublished evaluator"), "{diagnostic}");
    assert!(diagnostic.contains("vigilo/missing:0.0.0"), "{diagnostic}");
    for database in [&fixture.primary, &fixture.shard] {
        let writes: (i64,i64,i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM runs), (SELECT count(*) FROM dataset_uploads), (SELECT count(*) FROM dataset_catalog)"
        ).fetch_one(database).await?;
        assert_eq!(
            writes,
            (0, 0, 0),
            "validation must not persist runs or datasets"
        );
    }

    let invalid = create_run_output(
        &fixture.config,
        RunCreateInput {
            default_execution_alias: PRIMARY_ALIAS,
            shard_assignment_policy: "single-default",
            agent_url: &fixture.agent.url,
            profile_id: "e2e_invalid_evaluator",
            case_count: 1,
            case_mode: CaseMode::Passing,
            evaluator_ref: "vigilo/missing:0.0.0",
        },
    )?;
    assert!(
        !invalid.status.success(),
        "run create with an unpublished evaluator should fail"
    );
    assert!(
        String::from_utf8_lossy(&invalid.stderr).contains("unpublished evaluator"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&invalid.stderr)
    );

    Ok(())
}

/// A storage outage must release the chunk without fabricating execution evidence;
/// restoring the read route lets the same queued assignment finish exactly once.
#[tokio::test]
async fn worker_storage_outage_retries_without_execution_and_recovers() -> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let run = create_run(
        &fixture.config,
        RunCreateInput {
            default_execution_alias: SHARD_ALIAS,
            shard_assignment_policy: "single-default",
            agent_url: &fixture.agent.url,
            profile_id: "e2e_storage_recovery",
            case_count: 1,
            case_mode: CaseMode::Passing,
            evaluator_ref: SENTIMENT_EVALUATOR_REF,
        },
    )?;
    run_vigilo_ok(
        &fixture.config,
        SHARD_ALIAS,
        "single-default",
        ["coordinator", "once"],
    )?;

    // Only this child receives the fault. The canonical binding and real stored
    // objects stay intact; no process-wide environment or shared service is changed.
    let owner_path = std::env::var("VIGILO_STORAGE_CONFIG")?;
    let mut owner: toml::Value = toml::from_str(&std::fs::read_to_string(owner_path)?)?;
    owner
        .as_table_mut()
        .ok_or_else(|| anyhow::anyhow!("storage owner is not a table"))?
        .insert(
            "read_endpoint_variable".into(),
            toml::Value::String("VIGILO_E2E_FAULT_ENDPOINT".into()),
        );
    let directory = tempfile::tempdir()?;
    let owner_path = directory.path().join("storage.toml");
    std::fs::write(&owner_path, toml::to_string(&owner)?)?;
    let unavailable = {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        format!("http://{}", listener.local_addr()?)
    };
    let output = Command::new(env!("CARGO_BIN_EXE_vigilo"))
        .env(PRIMARY_DATABASE_URL_ENV, &fixture.config.primary_url)
        .env(SHARD_DATABASE_URL_ENV, &fixture.config.shard_url)
        .env("MESSAGING_URL", &fixture.config.messaging_url)
        .env("VIGILO_MQ_NAMESPACE", &fixture.config.mq_namespace)
        .env("VIGILO_DEFAULT_SHARD_DATABASE_ALIAS", SHARD_ALIAS)
        .env("VIGILO_SHARD_ASSIGNMENT_POLICY", "single-default")
        .env("VIGILO_STORAGE_CONFIG", &owner_path)
        .env("VIGILO_E2E_FAULT_ENDPOINT", unavailable)
        .args(["-q", "worker", "once"])
        .output()?;
    anyhow::ensure!(
        output.status.success(),
        "worker failed instead of scheduling storage retry: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(execution_count(&fixture.primary, run).await?, 0);
    assert_eq!(execution_count(&fixture.shard, run).await?, 0);
    assert_eq!(
        run_chunk_status_count(&fixture.shard, run, "pending").await?,
        1
    );
    let attempts: i64 =
        sqlx::query_scalar("SELECT count(*) FROM execution_attempts WHERE run_id=$1")
            .bind(run)
            .fetch_one(&fixture.shard)
            .await?;
    assert_eq!(attempts, 0);

    let status = drive_run_to_status(
        &fixture,
        "storage read recovery",
        SHARD_ALIAS,
        "single-default",
        run,
        "completed",
    )
    .await?;
    assert_eq!(status["data"]["gate_status"], "pass");
    assert_eq!(status["data"]["expected_execution_count"], 1);
    assert_eq!(status["data"]["terminal_execution_count"], 1);
    assert_eq!(execution_count(&fixture.shard, run).await?, 1);
    assert_eq!(
        outbox_event_count(&fixture.primary, run, "run.completed").await?,
        1
    );
    Ok(())
}

struct E2eFixture {
    config: IntegrationConfig,
    agent: MockAgent,
    primary: PgPool,
    shard: PgPool,
}

impl E2eFixture {
    async fn setup() -> anyhow::Result<Option<Self>> {
        Self::setup_runtime(false).await
    }

    // Give the regular CLI a fresh schema and the same deployment settings
    // for setup and runtime. Keep the other scenarios' existing fault injection.
    async fn setup_runtime(with_system_file: bool) -> anyhow::Result<Option<Self>> {
        let Some(fixture) = Self::unseeded(with_system_file).await? else {
            return Ok(None);
        };
        seed_sentiment_evaluator(&fixture.config.primary_url).await?;
        Ok(Some(fixture))
    }

    async fn unseeded(with_system_file: bool) -> anyhow::Result<Option<Self>> {
        let Some(config) = IntegrationConfig::from_env()? else {
            return Ok(None);
        };
        let mut config = config.isolated().await?;
        let broker_ca = with_system_file
            .then(|| std::env::var_os("VIGILO_E2E_TLS_BROKER_CA_FILE").map(PathBuf::from))
            .flatten();
        if with_system_file {
            config.system_file = Some(Arc::new(config.write_runtime_config(broker_ca.as_deref())?));
            for url in [&config.primary_url, &config.shard_url] {
                let setup = IntegrationConfig {
                    primary_url: url.clone(),
                    ..config.clone()
                };
                run_vigilo_ok(
                    &setup,
                    PRIMARY_ALIAS,
                    "single-default",
                    ["setup", "--skip-evaluators"],
                )?;
            }
        }
        let agent = MockAgent::start(broker_ca.as_deref())?;
        let primary = connect(&config.primary_url).await?;
        let shard = connect(&config.shard_url).await?;
        if !with_system_file && !uses_migrated_template() {
            migrate(&primary).await?;
            migrate(&shard).await?;
        }
        configure_shard_placement(&primary).await?;

        Ok(Some(Self {
            config,
            agent,
            primary,
            shard,
        }))
    }
}

#[derive(Clone)]
struct IntegrationConfig {
    primary_url: String,
    shard_url: String,
    messaging_url: String,
    mq_namespace: String,
    system_file: Option<Arc<tempfile::NamedTempFile>>,
}

const SYSTEM_DATABASE_URL_ENV: &str = "VIGILO_E2E_SYSTEM_DATABASE_URL";
const SYSTEM_MESSAGING_URL_ENV: &str = "VIGILO_E2E_SYSTEM_MESSAGING_URL";

impl IntegrationConfig {
    fn from_env() -> anyhow::Result<Option<Self>> {
        if std::env::var(E2E_ENABLED_ENV).ok().as_deref() != Some("1") {
            return Ok(None);
        }

        Ok(Some(Self {
            primary_url: std::env::var(PRIMARY_DATABASE_URL_ENV)?,
            shard_url: std::env::var(SHARD_DATABASE_URL_ENV)?,
            messaging_url: std::env::var("MESSAGING_URL")?,
            mq_namespace: format!("e2e-{}", Uuid::now_v7()),
            system_file: None,
        }))
    }

    fn write_runtime_config(
        &self,
        broker_ca: Option<&Path>,
    ) -> anyhow::Result<tempfile::NamedTempFile> {
        let file = tempfile::NamedTempFile::new()?;
        let binding =
            fs::canonicalize(std::env::var_os("VIGILO_STORAGE_CONFIG").ok_or_else(|| {
                anyhow::anyhow!("VIGILO_STORAGE_CONFIG is required by the test harness")
            })?)?;
        // Standalone workers use run storage. Registry access stays with submission.
        let mut settings = json!({
            "stack": {"tls_minimum": "classical12"},
            "services": {
                "database": {"url_env": SYSTEM_DATABASE_URL_ENV},
                "messaging": {"url_env": SYSTEM_MESSAGING_URL_ENV, "namespace": self.mq_namespace},
                "storage": {"runs": {"binding_file": binding}},
            },
        });
        if let Some(broker_ca) = broker_ca {
            settings["stack"]["tls_minimum"] = json!("post-quantum");
            settings["services"]["messaging"]["tls"]["ca_file"] = json!(broker_ca);
            settings["services"]["messaging"]["tls"]["minimum"] = json!("cnsa2");
            settings["services"]["messaging"]["tls"]["server_certificate"] = json!("ml-dsa-87");
            settings["runtime"]["agent"]["http"]["ca_file"] = json!(broker_ca);
            settings["runtime"]["agent"]["http"]["server_certificate"] = json!("ml-dsa-87");
        }
        fs::write(file.path(), toml::to_string(&settings)?)?;
        Ok(file)
    }

    async fn isolated(mut self) -> anyhow::Result<Self> {
        if uses_migrated_template() {
            for address in [&mut self.primary_url, &mut self.shard_url] {
                let mut url = url::Url::parse(address)?;
                let database = format!("vigilo_test_{}", Uuid::now_v7().simple());
                let base = connect(address).await?;
                create_fixture_database(&base, &database).await?;
                base.close().await;
                url.set_path(&database);
                *address = url.into();
            }
        } else {
            (self.primary_url, self.shard_url) =
                support::isolated_postgres_urls(&self.primary_url, &self.shard_url).await?;
        }
        Ok(self)
    }
}

struct MockAgent {
    url: String,
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl MockAgent {
    fn start(native_ca: Option<&Path>) -> anyhow::Result<Self> {
        Self::with_http_handler(native_ca, handle_agent_request)
    }

    fn with_http_handler(
        native_ca: Option<&Path>,
        http: impl Fn(&mut std::net::TcpStream) -> anyhow::Result<()> + Send + 'static,
    ) -> anyhow::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        listener.set_nonblocking(true)?;
        let tls = native_ca
            .map(|root| {
                let fixture = root
                    .parent()
                    .ok_or_else(|| anyhow::anyhow!("missing TLS fixture directory"))?;
                deferred::tls_server_with_identity(
                    &fixture.join("server.pem"),
                    &fixture.join("server.key"),
                    rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768,
                    &rustls::version::TLS13,
                )
            })
            .transpose()?;
        let url = if tls.is_some() {
            format!("https://localhost:{}/v1/agent/invoke", addr.port())
        } else {
            format!("http://{addr}/v1/agent/invoke")
        };
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let thread = thread::spawn(move || {
            let mut tls_observed = false;
            while !stopped.load(Ordering::Acquire) {
                let mut stream = match listener.accept() {
                    Ok((stream, _)) => stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                        continue;
                    }
                    Err(_) => break,
                };
                let result = (|| -> anyhow::Result<()> {
                    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
                    if let Some(config) = &tls {
                        let mut connection = rustls::StreamOwned::new(
                            rustls::ServerConnection::new(config.clone())?,
                            stream,
                        );
                        handle_agent_request(&mut connection)?;
                        if !tls_observed {
                            let session = &connection.conn;
                            let version = session.protocol_version();
                            let group = session
                                .negotiated_key_exchange_group()
                                .map(|group| group.name());
                            let cipher = session
                                .negotiated_cipher_suite()
                                .map(|cipher| cipher.suite());
                            println!(
                                "native deployment agent TLS: {version:?} {group:?} {cipher:?}"
                            );
                            tls_observed = true;
                        }
                        Ok(())
                    } else {
                        http(&mut stream)
                    }
                })();
                if let Err(error) = result {
                    eprintln!("mock agent request failed: {error}");
                }
            }
        });
        Ok(Self {
            url,
            stop,
            thread: Some(thread),
        })
    }
}

impl Drop for MockAgent {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn unavailable_postgres_url() -> anyhow::Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?;
    drop(listener);
    Ok(format!("postgres://vigilo@{address}/vigilo"))
}

fn read_agent_bytes(stream: &mut impl Read) -> anyhow::Result<(String, Vec<u8>)> {
    let mut buffer = [0u8; 16 * 1024];
    let mut read = 0;
    loop {
        let count = stream.read(&mut buffer[read..])?;
        anyhow::ensure!(count > 0, "incomplete mock HTTP request");
        read += count;
        if let Some(end) = buffer[..read].windows(4).position(|w| w == b"\r\n\r\n") {
            let head = std::str::from_utf8(&buffer[..end])?.to_owned();
            let length = head
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map(|(_, v)| v.trim().parse::<usize>())
                .transpose()?
                .unwrap_or_default();
            let start = &buffer[end + 4..read];
            anyhow::ensure!(start.len() <= length && length <= 5_242_880);
            let mut body = vec![0; length];
            body[..start.len()].copy_from_slice(start);
            stream.read_exact(&mut body[start.len()..])?;
            return Ok((head, body));
        }
    }
}
fn read_agent_request(stream: &mut impl Read) -> anyhow::Result<String> {
    let (head, body) = read_agent_bytes(stream)?;
    Ok(format!("{head}\r\n\r\n{}", String::from_utf8(body)?))
}

/// The fixture profiles never opt in to correlation headers. Native calls
/// carry protocol identity in the body, and polling sends no body at all.
fn check_agent_headers(head: &str, poll: bool) -> anyhow::Result<()> {
    let mut types = Vec::new();
    for (name, value) in head.lines().skip(1).filter_map(|line| line.split_once(':')) {
        let name = name.to_ascii_lowercase();
        anyhow::ensure!(
            !name.starts_with("x-vigilo-")
                && !matches!(name.as_str(), "traceparent" | "tracestate"),
            "unexpected agent tracing header"
        );
        if name == "content-type" {
            types.push(value.trim());
        }
    }
    if poll {
        anyhow::ensure!(
            head.starts_with("GET ") && types.is_empty(),
            "invalid status probe"
        );
    } else {
        anyhow::ensure!(
            head.starts_with("POST ") && types == ["application/json"],
            "invalid JSON submission"
        );
    }
    Ok(())
}

fn handle_agent_request(stream: &mut (impl Read + Write)) -> anyhow::Result<()> {
    let (head, body) = read_agent_bytes(stream)?;
    if media::echo(&head, &body, stream)? {
        return Ok(());
    }
    let request = format!("{head}\r\n\r\n{}", String::from_utf8(body)?);
    if let Some(ty) = ["application/octet-stream", "image/png", "video/mp4"]
        .into_iter()
        .find(|ty| request.contains(&format!("return {ty}")))
    {
        let data = media::fixture(ty)?;
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: {ty}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            data.len()
        )?;
        stream.write_all(&data)?;
        return Ok(());
    }

    let (status, body) = if request.contains("requested_agent") {
        use vigilo::invocation::wire::Submission;
        let (_, body) = request
            .split_once("\r\n\r\n")
            .ok_or_else(|| anyhow::anyhow!("missing request body"))?;
        let submission = Submission::decode(body.as_bytes(), 16 * 1024, false)?;
        anyhow::ensure!(submission.case.input["user_message"].is_string());
        (
            "HTTP/1.1 200 OK",
            json!({
                "schema_version":"1.0.0", "invocation_id":submission.invocation_id,
                "status":"completed", "executed_agent":{"provider":"integration","name":"mock-agent","version":"1.0.0"},
                "evidence":{"content_type":"application/json","encoding":"utf8","body":r#"{"text":"good reliable response"}"#}
            }).to_string(),
        )
    } else if request.contains("force-agent-error") {
        (
            "HTTP/1.1 500 Internal Server Error",
            json!({"error": "forced integration agent failure"}).to_string(),
        )
    } else if request.contains("force-resource-response") {
        (
            "HTTP/1.1 200 OK",
            json!({"text":"good reliable response","data":"AP8="}).to_string(),
        )
    } else if request.contains("force-blank-text") {
        ("HTTP/1.1 200 OK", json!({"text": " "}).to_string())
    } else if request.contains("force-mapping-error") {
        ("HTTP/1.1 200 OK", "{malformed".to_string())
    } else {
        (
            "HTTP/1.1 200 OK",
            json!({"text": "good reliable response"}).to_string(),
        )
    };

    let response = format!(
        "{status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes())?;
    Ok(())
}

async fn connect(url: &str) -> anyhow::Result<PgPool> {
    Ok(PgPoolOptions::new().max_connections(5).connect(url).await?)
}

/// The distributed runner configures this only after migrating both templates.
fn uses_migrated_template() -> bool {
    std::env::var("VIGILO_E2E_USE_MIGRATED_TEMPLATE").as_deref() == Ok("1")
}

/// Clone PostgreSQL's template1 into a generated fixture database.
async fn create_fixture_database(pool: &PgPool, database: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        database.len() <= 63
            && database.starts_with(|ch: char| ch.is_ascii_lowercase())
            && database
                .bytes()
                .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'_'),
        "invalid fixture database name"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE DATABASE {database}")))
        .execute(pool)
        .await?;
    Ok(())
}

async fn migrate(pool: &PgPool) -> anyhow::Result<()> {
    sqlx::migrate!("./migrations").run(pool).await?;
    Ok(())
}

async fn seed_sentiment_evaluator(database_url: &str) -> anyhow::Result<()> {
    seed_evaluator(
        database_url,
        "vigilo",
        "sentiment-basic-en",
        &sentiment_wasm_path()?,
    )
    .await
}

fn fixture_publisher(
    database_url: &str,
    namespace: &str,
) -> anyhow::Result<vigilo::operations::evaluators::EvaluatorClient> {
    use vigilo::operations::{
        Client,
        Config,
        evaluators::{
            Options,
            RegistryBinding,
        },
    };
    let owner = fs::read_to_string(std::env::var("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG")?)?;
    let client = Client::new(Config::new(database_url.to_owned()))?
        .with_evaluator_registry(RegistryBinding::new(&owner)?);
    Ok(client.evaluators(namespace, Options::default())?)
}

async fn seed_evaluator(
    database_url: &str,
    namespace: &str,
    name: &str,
    path: &Path,
) -> anyhow::Result<()> {
    let publisher = fixture_publisher(database_url, namespace)?;
    let bytes = evaluator_package::archive(name, path, &[])?;
    let prepared = publisher
        .prepare_package(
            bytes.as_slice(),
            &tokio_util::sync::CancellationToken::new(),
        )
        .await?;
    let signing_pool = connect(database_url).await?;
    let signer = publisher_fixture::Signer::register(&signing_pool, namespace).await?;
    publisher.publish(signer.attach(prepared)?).await?;
    signing_pool.close().await;
    Ok(())
}

fn sentiment_wasm_path() -> anyhow::Result<PathBuf> {
    let mut candidates = Vec::new();

    if let Ok(path) = std::env::var(SENTIMENT_WASM_PATH_ENV) {
        candidates.push(PathBuf::from(path));
    }

    if let Ok(target_dir) = std::env::var("CARGO_TARGET_DIR") {
        candidates.push(Path::new(&target_dir).join(SENTIMENT_WASM_TARGET_PATH));
    }

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    if let Some(workspace_root) = manifest_dir.parent() {
        candidates.push(
            workspace_root
                .join("target")
                .join(SENTIMENT_WASM_TARGET_PATH),
        );
    }

    candidates.push(manifest_dir.join("target").join(SENTIMENT_WASM_TARGET_PATH));
    candidates.push(Path::new("target").join(SENTIMENT_WASM_TARGET_PATH));

    let mut searched = Vec::new();
    for candidate in candidates {
        if searched.iter().any(|path: &PathBuf| path == &candidate) {
            continue;
        }
        if candidate.is_file() {
            return Ok(candidate);
        }
        searched.push(candidate);
    }

    anyhow::bail!(
        "failed to find sentiment evaluator WASM; build it first with `cargo build -p sentiment-basic-en --target wasm32-wasip2 --release --locked` or set {}. Searched: {}",
        SENTIMENT_WASM_PATH_ENV,
        searched
            .iter()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>()
            .join(", ")
    )
}

async fn configure_shard_placement(primary: &PgPool) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        INSERT INTO database_placements (alias, database_url_env, role, status)
        VALUES ($1, $2, 'shard', 'active')
        ON CONFLICT (alias) DO UPDATE
        SET database_url_env = EXCLUDED.database_url_env,
            role = EXCLUDED.role,
            status = EXCLUDED.status,
            updated_at = now()
        "#,
    )
    .bind(SHARD_ALIAS)
    .bind(SHARD_DATABASE_URL_ENV_VALUE)
    .execute(primary)
    .await?;

    Ok(())
}

async fn install_seed_status_failure(primary: &PgPool) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        CREATE OR REPLACE FUNCTION fail_run_creation_seed_status()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
            IF NEW.admission_cursor > OLD.admission_cursor
            THEN
                RAISE EXCEPTION 'injected failure after execution seed commit';
            END IF;
            RETURN NEW;
        END;
        $$
        "#,
    )
    .execute(primary)
    .await?;
    sqlx::query(
        r#"
        CREATE TRIGGER fail_run_creation_seed_status
        BEFORE UPDATE ON run_plans
        FOR EACH ROW
        EXECUTE FUNCTION fail_run_creation_seed_status()
        "#,
    )
    .execute(primary)
    .await?;
    Ok(())
}

async fn remove_seed_status_failure(primary: &PgPool) -> anyhow::Result<()> {
    sqlx::query("DROP TRIGGER IF EXISTS fail_run_creation_seed_status ON run_plans")
        .execute(primary)
        .await?;
    sqlx::query("DROP FUNCTION IF EXISTS fail_run_creation_seed_status()")
        .execute(primary)
        .await?;
    Ok(())
}

async fn expire_run_creation_lease(primary: &PgPool, run_id: Uuid) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        UPDATE runs
        SET coordinator_leased_until = now() - interval '1 second'
        WHERE id = $1::uuid
          AND status = 'creating'::run_status
        "#,
    )
    .bind(run_id)
    .execute(primary)
    .await?;
    Ok(())
}

async fn age_dispatch_cursor(primary: &PgPool, run_id: Uuid) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        UPDATE run_shard_dispatch_cursors
        SET updated_at = now() - interval '1 hour'
        WHERE run_id = $1::uuid
        "#,
    )
    .bind(run_id)
    .execute(primary)
    .await?;
    Ok(())
}

async fn expire_chunk_lease(primary: &PgPool, run_id: Uuid) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        UPDATE run_chunks
        SET status = 'leased',
            lease_token = gen_random_uuid(),
            leased_until = now() - interval '1 second',
            updated_at = now()
        WHERE run_id = $1::uuid
        "#,
    )
    .bind(run_id)
    .execute(primary)
    .await?;
    Ok(())
}

#[derive(Debug, Clone, Copy)]
enum CaseMode {
    MappingFailure,
    Passing,
    AgentFailure,
}

fn create_run(config: &IntegrationConfig, input: RunCreateInput<'_>) -> anyhow::Result<Uuid> {
    let output = create_run_output(config, input)?;
    if !output.status.success() {
        anyhow::bail!(
            "run create failed with status {}\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let payload: Value = serde_json::from_slice(&output.stdout)?;
    let run_id = payload["data"]["run_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("run create response did not include data.run_id"))?;

    Ok(Uuid::parse_str(run_id)?)
}

#[derive(Clone, Copy)]
struct RunCreateInput<'a> {
    default_execution_alias: &'a str,
    shard_assignment_policy: &'a str,
    agent_url: &'a str,
    profile_id: &'a str,
    case_count: usize,
    case_mode: CaseMode,
    evaluator_ref: &'a str,
}

fn create_run_output(
    config: &IntegrationConfig,
    input: RunCreateInput<'_>,
) -> anyhow::Result<Output> {
    let test_files = write_run_inputs(
        input.profile_id,
        input.agent_url,
        input.evaluator_ref,
        input.case_count,
        input.case_mode,
    )?;
    run_vigilo_output(
        config,
        input.default_execution_alias,
        input.shard_assignment_policy,
        [
            "run",
            "create",
            "--profile-file",
            path_arg(&test_files.profile)?,
            "--dataset-file",
            path_arg(&test_files.dataset)?,
        ],
    )
}

async fn drive_run_to_status(
    fixture: &E2eFixture,
    phase: &str,
    default_execution_alias: &str,
    shard_assignment_policy: &str,
    run_id: Uuid,
    expected_status: &str,
) -> anyhow::Result<Value> {
    let run_id_arg = run_id.to_string();
    let mut last_status = None;

    for cycle in 1..=E2E_MAX_RUNTIME_CYCLES {
        run_vigilo_ok(
            &fixture.config,
            default_execution_alias,
            shard_assignment_policy,
            [
                "coordinator",
                "--run-chunk-dispatch-window-size",
                "512",
                "once",
            ],
        )?;

        let status = run_vigilo_json(
            &fixture.config,
            default_execution_alias,
            shard_assignment_policy,
            ["run", run_id_arg.as_str(), "status"],
        )?;
        if status["data"]["status"].as_str() == Some(expected_status) {
            return Ok(status);
        }

        if !run_has_terminal_live_progress(&status) {
            for _ in 0..E2E_WORKER_PASSES_PER_CYCLE {
                run_vigilo_ok(
                    &fixture.config,
                    default_execution_alias,
                    shard_assignment_policy,
                    ["worker", "once"],
                )?;
            }
        }

        run_vigilo_ok(
            &fixture.config,
            default_execution_alias,
            shard_assignment_policy,
            ["coordinator", "once"],
        )?;

        let status = run_vigilo_json(
            &fixture.config,
            default_execution_alias,
            shard_assignment_policy,
            ["run", run_id_arg.as_str(), "status"],
        )?;
        if status["data"]["status"].as_str() == Some(expected_status) {
            return Ok(status);
        }

        last_status = Some(status);
        if cycle < E2E_MAX_RUNTIME_CYCLES {
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }

    let last_status = match last_status {
        Some(status) => serde_json::to_string_pretty(&status)?,
        None => "<none>".to_owned(),
    };
    let diagnostics = match collect_runtime_diagnostics(fixture, run_id).await {
        Ok(diagnostics) => serde_json::to_string_pretty(&diagnostics)?,
        Err(error) => format!("<failed to collect diagnostics: {error:#}>"),
    };
    anyhow::bail!(
        "phase {phase:?}: run {run_id} did not reach status {expected_status} after {E2E_MAX_RUNTIME_CYCLES} cycles; last status:\n{last_status}\nruntime diagnostics:\n{diagnostics}"
    );
}

fn run_has_terminal_live_progress(status: &Value) -> bool {
    let sealed = status["data"]["live_progress"]["sealed_shard_count"]
        .as_u64()
        .unwrap_or(0);
    let routes = status["meta"]["execution_route_count"]
        .as_u64()
        .unwrap_or(0);
    routes > 0 && sealed == routes
}

#[test]
fn terminal_live_progress_requires_every_shard_seal() {
    let mut status = json!({"data":{"live_progress":{"failed_chunk_count":1,
        "expected_execution_count":2,"terminal_execution_count":2,"sealed_shard_count":1}},
        "meta":{"execution_route_count":2}});
    assert!(!run_has_terminal_live_progress(&status));
    status["data"]["live_progress"]["sealed_shard_count"] = json!(2);
    assert!(run_has_terminal_live_progress(&status));
    status["meta"]["execution_route_count"] = json!(0);
    assert!(!run_has_terminal_live_progress(&status));
}

async fn collect_runtime_diagnostics(fixture: &E2eFixture, run_id: Uuid) -> anyhow::Result<Value> {
    let target_control = sqlx::query_scalar::<_, Value>(
        r#"
        SELECT COALESCE(
            (
                SELECT jsonb_build_object(
                    'run_id', r.id,
                    'run_key', r.run_key,
                    'status', r.status::text,
                    'gate_status', r.gate_status::text,
                    'expected_execution_count', r.expected_execution_count,
                    'terminal_execution_count', r.terminal_execution_count,
                    'passed_execution_count', r.passed_execution_count,
                    'failed_execution_count', r.failed_execution_count,
                    'errored_execution_count', r.errored_execution_count,
                    'coordinator_leased_until', r.coordinator_leased_until,
                    'coordinator_heartbeat_at', r.coordinator_heartbeat_at,
                    'updated_at', r.updated_at,
                    'dispatch_cursors', COALESCE(
                        (
                            SELECT jsonb_agg(
                                jsonb_build_object(
                                    'run_shard', c.run_shard,
                                    'status', c.status,
                                    'updated_at', c.updated_at
                                )
                                ORDER BY c.run_shard
                            )
                            FROM run_shard_dispatch_cursors c
                            WHERE c.run_id = r.id
                        ),
                        '[]'::jsonb
                    ),
                    'placements', COALESCE(
                        (
                            SELECT jsonb_agg(
                                jsonb_build_object(
                                    'run_shard', sp.run_shard,
                                    'database_alias', sp.database_alias,
                                    'status', sp.status,
                                    'route_version', sp.route_version
                                )
                                ORDER BY sp.run_shard
                            )
                            FROM shard_placements sp
                            WHERE sp.run_id = r.id
                        ),
                        '[]'::jsonb
                    )
                )
                FROM runs r
                WHERE r.id = $1::uuid
            ),
            'null'::jsonb
        )
        "#,
    )
    .bind(run_id)
    .fetch_one(&fixture.primary)
    .await?;

    let finalization_candidates = sqlx::query_scalar::<_, Value>(
        r#"
        SELECT COALESCE(
            jsonb_agg(
                jsonb_build_object(
                    'run_id', r.id,
                    'run_key', r.run_key,
                    'status', r.status::text,
                    'expected_execution_count', r.expected_execution_count,
                    'terminal_execution_count', r.terminal_execution_count,
                    'coordinator_heartbeat_at', r.coordinator_heartbeat_at,
                    'updated_at', r.updated_at,
                    'cursor_count', (
                        SELECT COUNT(*)
                        FROM run_shard_dispatch_cursors c
                        WHERE c.run_id = r.id
                    ),
                    'open_cursor_count', (
                        SELECT COUNT(*)
                        FROM run_shard_dispatch_cursors c
                        WHERE c.run_id = r.id
                          AND c.status = 'open'
                    )
                )
                ORDER BY COALESCE(r.coordinator_heartbeat_at, r.updated_at), r.id
            ),
            '[]'::jsonb
        )
        FROM runs r
        WHERE r.status IN ('running'::run_status, 'finalizing'::run_status)
          AND (
              r.status <> 'finalizing'::run_status
              OR r.coordinator_leased_until IS NULL
              OR r.coordinator_leased_until < now()
          )
          AND EXISTS (
              SELECT 1
              FROM run_shard_dispatch_cursors c
              WHERE c.run_id = r.id
          )
          AND NOT EXISTS (
              SELECT 1
              FROM run_shard_dispatch_cursors c
              WHERE c.run_id = r.id
                AND c.status = 'open'
          )
        "#,
    )
    .fetch_one(&fixture.primary)
    .await?;

    let mut execution_storage = serde_json::Map::new();
    execution_storage.insert(
        PRIMARY_ALIAS.to_owned(),
        execution_storage_diagnostics(&fixture.primary, run_id).await?,
    );
    execution_storage.insert(
        SHARD_ALIAS.to_owned(),
        execution_storage_diagnostics(&fixture.shard, run_id).await?,
    );

    Ok(json!({
        "target_control": target_control,
        "eligible_finalization_candidates": finalization_candidates,
        "execution_storage": execution_storage,
    }))
}

async fn execution_storage_diagnostics(db: &PgPool, run_id: Uuid) -> anyhow::Result<Value> {
    Ok(sqlx::query_scalar::<_, Value>(
        r#"
        SELECT jsonb_build_object(
            'chunks', COALESCE(
                (
                    SELECT jsonb_agg(
                        jsonb_build_object(
                            'chunk_id', rc.id,
                            'run_shard', rc.run_shard,
                            'status', rc.status,
                            'dispatched_at', rc.dispatched_at,
                            'leased_until', rc.leased_until,
                            'recovery_count', rc.recovery_count,
                            'updated_at', rc.updated_at
                        )
                        ORDER BY rc.run_shard, rc.ordinal_start
                    )
                    FROM run_chunks rc
                    WHERE rc.run_id = $1::uuid
                ),
                '[]'::jsonb
            ),
            'execution_status_counts', COALESCE(
                (
                    SELECT jsonb_object_agg(counts.status, counts.execution_count)
                    FROM (
                        SELECT e.status::text AS status, COUNT(*) AS execution_count
                        FROM executions e
                        WHERE e.run_id = $1::uuid
                        GROUP BY e.status
                    ) counts
                ),
                '{}'::jsonb
            ),
            'problem_executions', COALESCE(
                (
                    SELECT jsonb_agg(problem ORDER BY run_shard, execution_id)
                    FROM (
                        SELECT
                            jsonb_build_object(
                                'execution_id', e.id,
                                'run_shard', e.run_shard,
                                'status', e.status::text,
                                'current_attempt_no', e.current_attempt_no,
                                'current_attempt_id', e.current_attempt_id,
                                'last_error_message', e.last_error_message,
                                'retry_count', e.retry_count,
                                'retry_after', e.retry_after,
                                'updated_at', e.updated_at
                            ) AS problem,
                            e.run_shard,
                            e.id AS execution_id
                        FROM executions e
                        WHERE e.run_id = $1::uuid
                          AND (
                              e.status <> 'completed'::execution_status
                              OR e.last_error_message IS NOT NULL
                          )
                        ORDER BY e.run_shard, e.id
                        LIMIT 50
                    ) problems
                ),
                '[]'::jsonb
            ),
            'attempts', COALESCE(
                (
                    SELECT jsonb_agg(
                        jsonb_build_object(
                            'attempt_id', ea.id,
                            'execution_id', ea.execution_id,
                            'run_shard', ea.run_shard,
                            'attempt_no', ea.attempt_no,
                            'status', ea.status::text,
                            'error_message', ea.error_message,
                            'leased_until', ea.leased_until,
                            'updated_at', ea.updated_at
                        )
                        ORDER BY ea.run_shard, ea.execution_id, ea.attempt_no
                    )
                    FROM execution_attempts ea
                    WHERE ea.run_id = $1::uuid
                ),
                '[]'::jsonb
            ),
            'aggregates', COALESCE(
                (
                    SELECT jsonb_agg(
                        jsonb_build_object(
                            'execution_id', agg.execution_id,
                            'run_shard', agg.run_shard,
                            'attempt_id', agg.attempt_id,
                            'overall_status', agg.overall_status::text,
                            'aggregate_score', agg.aggregate_score,
                            'evaluator_result_count', agg.evaluator_result_count,
                            'blocking_failures', agg.blocking_failures,
                            'updated_at', agg.updated_at
                        )
                        ORDER BY agg.run_shard, agg.execution_id
                    )
                    FROM execution_aggregates agg
                    WHERE agg.run_id = $1::uuid
                ),
                '[]'::jsonb
            ),
            'shard_summaries', COALESCE(
                (
                    SELECT jsonb_agg(
                        jsonb_build_object(
                            'run_shard', summary.run_shard,
                            'status', summary.status,
                            'expected_execution_count', summary.expected_execution_count,
                            'execution_count', summary.execution_count,
                            'terminal_execution_count', summary.terminal_execution_count,
                            'aggregate_count', summary.aggregate_count,
                            'passed_execution_count', summary.passed_execution_count,
                            'failed_execution_count', summary.failed_execution_count,
                            'errored_execution_count', summary.errored_execution_count,
                            'missing_aggregate_count', summary.missing_aggregate_count,
                            'failed_chunk_count', summary.failed_chunk_count,
                            'cancelled_chunk_count', summary.cancelled_chunk_count,
                            'updated_at', summary.updated_at
                        )
                        ORDER BY summary.run_shard
                    )
                    FROM run_shard_summaries summary
                    WHERE summary.run_id = $1::uuid
                ),
                '[]'::jsonb
            )
        )
        "#,
    )
    .bind(run_id)
    .fetch_one(db)
    .await?)
}

fn run_vigilo_json<'a>(
    config: &IntegrationConfig,
    default_execution_alias: &str,
    shard_assignment_policy: &str,
    args: impl IntoIterator<Item = &'a str>,
) -> anyhow::Result<Value> {
    let output = run_vigilo_ok(
        config,
        default_execution_alias,
        shard_assignment_policy,
        args,
    )?;
    Ok(serde_json::from_slice(&output.stdout)?)
}

fn run_vigilo_ok<'a>(
    config: &IntegrationConfig,
    default_execution_alias: &str,
    shard_assignment_policy: &str,
    args: impl IntoIterator<Item = &'a str>,
) -> anyhow::Result<Output> {
    let args = args.into_iter().collect::<Vec<_>>();
    let command = format!("vigilo {}", args.join(" "));
    let output = run_vigilo_output(
        config,
        default_execution_alias,
        shard_assignment_policy,
        args,
    )?;
    if !output.status.success() {
        anyhow::bail!(
            "command {command:?} failed with status {}\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    Ok(output)
}

fn run_vigilo_output<'a>(
    config: &IntegrationConfig,
    default_execution_alias: &str,
    shard_assignment_policy: &str,
    args: impl IntoIterator<Item = &'a str>,
) -> anyhow::Result<Output> {
    let args: Vec<_> = args.into_iter().collect();
    Ok(runtime_command(
        config,
        default_execution_alias,
        shard_assignment_policy,
        &args,
    )
    .output()?)
}

fn runtime_command(
    config: &IntegrationConfig,
    default_execution_alias: &str,
    shard_assignment_policy: &str,
    args: &[&str],
) -> Command {
    let mut command = vigilo_command(config, default_execution_alias, shard_assignment_policy);
    if let (Some(file), Some("setup" | "worker" | "coordinator")) =
        (&config.system_file, args.first().copied())
    {
        command
            .env("VIGILO_SYSTEM_CONFIG", file.path())
            .env(SYSTEM_DATABASE_URL_ENV, &config.primary_url)
            .env(SYSTEM_MESSAGING_URL_ENV, &config.messaging_url)
            .env_remove(PRIMARY_DATABASE_URL_ENV)
            .env_remove("MESSAGING_URL")
            .env_remove("VIGILO_MQ_NAMESPACE")
            .env_remove("VIGILO_AGENT_TLS_MINIMUM")
            .env_remove("VIGILO_STORAGE_CONFIG");
    }
    if matches!(args.first().copied(), Some("worker" | "coordinator")) {
        command.env_remove("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG");
    }
    command.args(args);
    command
}

fn vigilo_command(
    config: &IntegrationConfig,
    default_execution_alias: &str,
    shard_assignment_policy: &str,
) -> Command {
    vigilo_command_with_binary(
        env!("CARGO_BIN_EXE_vigilo"),
        config,
        default_execution_alias,
        shard_assignment_policy,
    )
}

fn vigilo_command_with_binary(
    binary: &str,
    config: &IntegrationConfig,
    default_execution_alias: &str,
    shard_assignment_policy: &str,
) -> Command {
    let mut command = Command::new(binary);
    command
        .env_remove("VIGILO_SYSTEM_CONFIG")
        .env(PRIMARY_DATABASE_URL_ENV, &config.primary_url)
        .env(SHARD_DATABASE_URL_ENV, &config.shard_url)
        .env("MESSAGING_URL", &config.messaging_url)
        .env("VIGILO_AGENT_TLS_MINIMUM", "classical12")
        .env("VIGILO_MQ_NAMESPACE", &config.mq_namespace)
        .env(
            "VIGILO_DEFAULT_SHARD_DATABASE_ALIAS",
            default_execution_alias,
        )
        .env("VIGILO_SHARD_ASSIGNMENT_POLICY", shard_assignment_policy)
        .arg("-q");
    command
}

struct RunInputFiles {
    profile: PathBuf,
    dataset: PathBuf,
}

fn write_run_inputs(
    profile_id: &str,
    agent_url: &str,
    evaluator_ref: &str,
    case_count: usize,
    case_mode: CaseMode,
) -> anyhow::Result<RunInputFiles> {
    let dir = std::env::temp_dir()
        .join("vigilo-multi-database-e2e")
        .join(Uuid::now_v7().to_string());
    fs::create_dir_all(&dir)?;

    let profile = dir.join("profile.yaml");
    let dataset = dir.join("dataset.yaml");
    fs::write(&profile, profile_yaml(profile_id, agent_url, evaluator_ref))?;
    fs::write(&dataset, dataset_yaml(case_count, case_mode))?;

    Ok(RunInputFiles { profile, dataset })
}

fn path_arg(path: &Path) -> anyhow::Result<&str> {
    path.to_str()
        .ok_or_else(|| anyhow::anyhow!("test path is not valid UTF-8: {}", path.display()))
}

fn profile_yaml(profile_id: &str, agent_url: &str, evaluator_ref: &str) -> String {
    format!(
        r#"
profile_id: {profile_id}
profile_version: 1.0.0
description: End-to-end multi-database runtime profile.
defaults:
  max_attempts: 1
  request_timeout_secs: 10
  fail_on_any_blocking_failure: true
  min_execution_score: 0.5
scorecard:
  gates:
    - id: quality_release
      dimension: quality
      min_mean_score: 0.5
      min_coverage: 1.0
persistence:
  mode: full
  persist_raw_outputs: all
  persist_evaluator_evidence: true
agent:
  provider: integration
  name: mock-agent
  version: "1.0.0"
harness:
  kind: direct_probe
  response:
    items:
      - type: message
        content:
          - media_type: text/plain
            source:
              representation: inline_text
              selection:
                source: text
  completion:
    kind: inline
  http:
    url: {agent_url}
case_groups:
  - id: sentiment
    description: Integration sentiment cases.
    applies_to:
      task_type: classification
    evaluators:
      - id: sentiment
        ref: {evaluator_ref}
        required: true
        dimension: quality
        blocking: true
        weight: 1.0
        normalization:
          method: ordinal
          values:
            positive: 1.0
            neutral: 0.5
            negative: 0.0
        pass_threshold: 0.5
    aggregation:
      dimensions:
        quality:
          method: min_score
          blocking: true
          weight: 1.0
"#
    )
}

fn upload_dataset(f: &E2eFixture, path: &Path) -> anyhow::Result<String> {
    let id = Uuid::now_v7();
    upload_dataset_as(f, path, id)?;
    Ok(id.to_string())
}

fn upload_dataset_as(f: &E2eFixture, path: &Path, id: Uuid) -> anyhow::Result<()> {
    run_vigilo_ok(
        &f.config,
        PRIMARY_ALIAS,
        "single-default",
        [
            "dataset",
            "upload",
            "--upload-id",
            &id.to_string(),
            "--input-file",
            path_arg(path)?,
            "--input-format",
            "yaml",
            "--storage-config",
            &std::env::var("VIGILO_STORAGE_CONFIG")?,
        ],
    )?;
    Ok(())
}

fn dataset_yaml(case_count: usize, case_mode: CaseMode) -> String {
    let dataset_id = Uuid::now_v7();
    let mut raw = format!("dataset_id: {dataset_id}\ndataset_version: 1.0.0\ncases:\n");

    for ordinal in 0..case_count {
        let case_id = Uuid::now_v7();
        let prompt = match case_mode {
            CaseMode::Passing => format!("case {ordinal}: this is good and reliable"),
            CaseMode::AgentFailure => "force-agent-error".to_string(),
            CaseMode::MappingFailure => "force-mapping-error".to_string(),
        };
        raw.push_str(&format!(
            r#"  - id: {case_id}
    task_type: classification
    input:
      user_message: "{prompt}"
    expected:
      label: positive
    tags: [integration]
    metadata:
      ordinal: {ordinal}
"#
        ));
    }

    raw
}

fn parse_jsonl(bytes: &[u8]) -> anyhow::Result<Vec<Value>> {
    String::from_utf8_lossy(bytes)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).map_err(Into::into))
        .collect()
}

async fn shard_placement_alias(
    db: &PgPool,
    run_id: Uuid,
    run_shard: i16,
) -> anyhow::Result<String> {
    Ok(sqlx::query_scalar::<_, String>(
        r#"
        SELECT database_alias
        FROM shard_placements
        WHERE run_id = $1::uuid
          AND run_shard = $2
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .fetch_one(db)
    .await?)
}

async fn execution_count(db: &PgPool, run_id: Uuid) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        r#"
        SELECT COUNT(*)::bigint
        FROM executions
        WHERE run_id = $1::uuid
        "#,
    )
    .bind(run_id)
    .fetch_one(db)
    .await?)
}

async fn execution_status_count(db: &PgPool, run_id: Uuid, status: &str) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        r#"
        SELECT COUNT(*)::bigint
        FROM executions
        WHERE run_id = $1::uuid
          AND status = $2::execution_status
        "#,
    )
    .bind(run_id)
    .bind(status)
    .fetch_one(db)
    .await?)
}

async fn run_chunk_count(db: &PgPool, run_id: Uuid) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*)::bigint FROM run_chunks WHERE run_id = $1::uuid",
    )
    .bind(run_id)
    .fetch_one(db)
    .await?)
}

async fn dispatch_cursor_count(db: &PgPool, run_id: Uuid) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*)::bigint FROM run_shard_dispatch_cursors WHERE run_id = $1::uuid",
    )
    .bind(run_id)
    .fetch_one(db)
    .await?)
}

async fn run_creation_placement_state(
    db: &PgPool,
    run_id: Uuid,
    database_alias: &str,
) -> anyhow::Result<(String, i64)> {
    Ok(sqlx::query_as::<_, (String, i64)>(
        r#"
        SELECT CASE WHEN admission_cursor=chunk_cursor THEN 'seeded' ELSE 'pending' END, generation
        FROM run_plans
        WHERE run_id = $1::uuid
          AND EXISTS(SELECT 1 FROM run_plan_shards WHERE run_id=$1 AND database_alias=$2)
        "#,
    )
    .bind(run_id)
    .bind(database_alias)
    .fetch_one(db)
    .await?)
}

async fn run_chunk_status_count(db: &PgPool, run_id: Uuid, status: &str) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        r#"
        SELECT COUNT(*)::bigint
        FROM run_chunks
        WHERE run_id = $1::uuid
          AND status = $2
        "#,
    )
    .bind(run_id)
    .bind(status)
    .fetch_one(db)
    .await?)
}

async fn run_chunk_recovery_state(db: &PgPool, run_id: Uuid) -> anyhow::Result<(String, i32)> {
    Ok(sqlx::query_as::<_, (String, i32)>(
        r#"
        SELECT status, recovery_count
        FROM run_chunks
        WHERE run_id = $1::uuid
        "#,
    )
    .bind(run_id)
    .fetch_one(db)
    .await?)
}

async fn dispatch_cursor_status_count(
    db: &PgPool,
    run_id: Uuid,
    status: &str,
) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        r#"
        SELECT COUNT(*)::bigint
        FROM run_shard_dispatch_cursors
        WHERE run_id = $1::uuid
          AND status = $2
        "#,
    )
    .bind(run_id)
    .bind(status)
    .fetch_one(db)
    .await?)
}

async fn outbox_event_count(db: &PgPool, run_id: Uuid, event_type: &str) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        r#"
        SELECT COUNT(*)::bigint
        FROM outbox_events
        WHERE aggregate_id = $1::uuid
          AND event_type = $2
        "#,
    )
    .bind(run_id)
    .bind(event_type)
    .fetch_one(db)
    .await?)
}

async fn published_outbox_event_count(
    db: &PgPool,
    run_id: Uuid,
    event_type: &str,
) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        r#"
        SELECT COUNT(*)::bigint
        FROM outbox_events
        WHERE aggregate_id = $1::uuid
          AND event_type = $2
          AND status = 'published'::outbox_status
        "#,
    )
    .bind(run_id)
    .bind(event_type)
    .fetch_one(db)
    .await?)
}

/// Independently verify bytes on the signed storage path after worker settlement.
async fn retained_bytes(metadata: &Value) -> anyhow::Result<Vec<u8>> {
    let config: toml::Value = toml::from_str(&fs::read_to_string(std::env::var(
        "VIGILO_STORAGE_CONFIG",
    )?)?)?;
    let loc = &metadata["location"];
    let object = &loc["object"];
    let offset = loc["offset"].as_u64().unwrap();
    let length = loc["length"].as_u64().unwrap();
    assert!((1..=20 * 1024 * 1024).contains(&length));
    let result = hosted::storage_client()
        .await?
        .get_object()
        .bucket(config["bucket"].as_str().unwrap())
        .key(format!(
            "{}/{}",
            config["prefix"].as_str().unwrap(),
            object["key"].as_str().unwrap()
        ))
        .range(format!("bytes={offset}-{}", offset + length - 1))
        .send()
        .await?;
    assert_eq!(result.content_length(), Some(length as i64));
    let bytes = result.body.collect().await?.into_bytes();
    assert_eq!(bytes.len() as u64, length);
    assert_eq!(
        metadata["payload_hash"],
        blake3::hash(&bytes).to_hex().as_str()
    );
    Ok(bytes.to_vec())
}
