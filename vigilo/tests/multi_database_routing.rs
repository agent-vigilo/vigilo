//! Black-box multi-database routing integration coverage.
//!
//! This test is opt-in because it requires two independent PostgreSQL
//! databases. It drives the `vigilo` binary for public CLI behavior and uses
//! SQL only for schema setup, seed data, and persistence assertions.

#[path = "support/evaluator_package.rs"]
mod evaluator_package;
#[path = "support/publisher.rs"]
mod publisher_fixture;
mod support;

use std::{
    fs,
    path::{
        Path,
        PathBuf,
    },
    process::Command,
    time::Duration,
};

use serde_json::Value;
use sqlx::{
    PgPool,
    postgres::PgPoolOptions,
};
use uuid::Uuid;
use vigilo::operations::{
    Client,
    Config,
    Error,
    placement::{
        ApplyShardRebalanceRequest,
        MoveRunShardRequest,
        PlacementClient,
        PlanShardRebalanceRequest,
        RunShardMoveProgress,
        ShardRebalanceItemProgress,
        ShardRebalanceStatus,
    },
};

const PRIMARY_DATABASE_URL_ENV: &str = "DATABASE_URL";
const SHARD_DATABASE_URL_ENV: &str = "VIGILO_TEST_SHARD_001_DATABASE_URL";
const PRIMARY_ALIAS: &str = "primary";
const SHARD_ALIAS: &str = "shard_001";
const TEST_MESSAGING_URL: &str = "amqp://guest:guest@localhost:5672";

#[tokio::test]
async fn multi_database_routing_flow() -> anyhow::Result<()> {
    let Some(config) = IntegrationConfig::from_env() else {
        return Ok(());
    };
    let config = config.isolated().await?;

    let primary = connect(&config.primary_url).await?;
    let shard = connect(&config.shard_url).await?;
    migrate(&primary).await?;
    migrate(&shard).await?;
    seed_evaluator(&config.primary_url).await?;
    configure_shard_placement(&primary).await?;

    let default_run_id = create_run(&config, PRIMARY_ALIAS, 1).await?;
    assert_eq!(run_chunk_count(&primary, default_run_id).await?, 1);
    assert_eq!(run_chunk_count(&shard, default_run_id).await?, 0);
    assert_eq!(
        shard_placement_alias(&primary, default_run_id, 0).await?,
        PRIMARY_ALIAS
    );
    let stored = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        [
            "run",
            &default_run_id.to_string(),
            "shard",
            "0",
            "placement",
            "show",
        ],
    )?;
    let placement = &stored["data"]["shard_placement"];
    assert_eq!(placement["database_alias"], PRIMARY_ALIAS);
    assert_eq!(placement["run_id"], default_run_id.to_string());
    assert_eq!(placement["run_shard"], 0);
    let default_route = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        ["run", &default_run_id.to_string(), "shard", "0", "show"],
    )?;
    assert_eq!(
        default_route["data"]["database_alias"].as_str(),
        Some(PRIMARY_ALIAS)
    );
    assert_eq!(default_route["data"]["dispatchable"], true);
    assert_eq!(default_route["data"]["database_url_env_resolved"], true);
    assert_eq!(
        dispatch_cursor_count(&primary, default_run_id).await?,
        1,
        "dispatch cursors are control-plane state"
    );
    assert_eq!(dispatch_cursor_count(&shard, default_run_id).await?, 0);
    assert_eq!(snapshot_case_count(&shard, default_run_id).await?, 0);
    assert_eq!(plan_reference_count(&shard, default_run_id).await?, 0);
    assert_eq!(
        run_creation_placement_state(&primary, default_run_id, PRIMARY_ALIAS).await?,
        ("seeded".to_string(), 2)
    );

    let id = default_run_id.to_string();
    let move_args = ["run", &id, "shard", "0", "move", "--alias", SHARD_ALIAS];
    let before = shard_route_state(&primary, default_run_id, 0).await?;
    for (flag, field) in [("--dry-run", "dry_run"), ("--verify-only", "verify_only")] {
        let report = run_vigilo(&config, PRIMARY_ALIAS, move_args.into_iter().chain([flag]))?;
        assert_eq!(report["meta"][field], true);
        assert_eq!(report["meta"]["moved"], false);
        assert_eq!(
            shard_route_state(&primary, default_run_id, 0).await?,
            before
        );
        assert_eq!(snapshot_case_count(&shard, default_run_id).await?, 0);
        assert_eq!(plan_reference_count(&shard, default_run_id).await?, 0);
    }

    let moved_default_payload = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        [
            "run",
            &default_run_id.to_string(),
            "shard",
            "0",
            "move",
            "--to",
            SHARD_ALIAS,
        ],
    )?;
    assert_eq!(moved_default_payload["meta"]["moved"], true);
    let moved = shard_route_state(&primary, default_run_id, 0).await?;
    let replay = run_vigilo(&config, PRIMARY_ALIAS, move_args)?;
    assert_eq!(replay["meta"]["moved"], false);
    assert_eq!(shard_route_state(&primary, default_run_id, 0).await?, moved);
    assert_eq!(
        shard_placement_alias(&primary, default_run_id, 0).await?,
        SHARD_ALIAS
    );
    assert_eq!(
        snapshot_case_count(&shard, default_run_id).await?,
        1,
        "shard move preserves the planned case count"
    );
    assert_eq!(
        plan_reference_count(&shard, default_run_id).await?,
        1,
        "shard move copies the immutable plan reference"
    );
    let moved_default_route = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        ["run", &default_run_id.to_string(), "shard", "0", "show"],
    )?;
    assert_eq!(
        moved_default_route["data"]["database_alias"].as_str(),
        Some(SHARD_ALIAS)
    );
    assert!(
        moved_default_route["data"]["route_version"]
            .as_i64()
            .is_some_and(|version| version > 1)
    );
    set_run_shard_chunk_status(&shard, default_run_id, 0, "completed").await?;
    let moved_default_back_payload = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        [
            "run",
            &default_run_id.to_string(),
            "shard",
            "0",
            "move",
            "--to",
            PRIMARY_ALIAS,
        ],
    )?;
    assert_eq!(moved_default_back_payload["meta"]["moved"], true);
    assert_eq!(
        shard_placement_alias(&primary, default_run_id, 0).await?,
        PRIMARY_ALIAS
    );
    assert_eq!(
        run_shard_chunk_status(&primary, default_run_id, 0).await?,
        "completed",
        "moving back replaces the target's retained stale shard rows"
    );

    let routed_run_id = create_run(&config, SHARD_ALIAS, 101).await?;
    assert_eq!(run_chunk_count(&primary, routed_run_id).await?, 0);
    assert_eq!(run_chunk_count(&shard, routed_run_id).await?, 2);
    assert_eq!(
        shard_placement_alias(&primary, routed_run_id, 0).await?,
        SHARD_ALIAS
    );
    assert_eq!(
        shard_placement_alias(&primary, routed_run_id, 1).await?,
        SHARD_ALIAS
    );
    let routed_route = run_vigilo(
        &config,
        SHARD_ALIAS,
        ["run", &routed_run_id.to_string(), "shard", "1", "show"],
    )?;
    assert_eq!(
        routed_route["data"]["database_alias"].as_str(),
        Some(SHARD_ALIAS)
    );
    assert_eq!(
        routed_route["data"]["database_url_env"].as_str(),
        Some(SHARD_DATABASE_URL_ENV)
    );
    assert_eq!(routed_route["data"]["dispatchable"], true);
    assert_eq!(dispatch_cursor_count(&primary, routed_run_id).await?, 2);
    assert_eq!(dispatch_cursor_count(&shard, routed_run_id).await?, 0);
    assert_eq!(
        run_creation_placement_state(&primary, routed_run_id, SHARD_ALIAS).await?,
        ("seeded".to_string(), 2)
    );

    let cancelled_run_id = create_run(&config, SHARD_ALIAS, 101).await?;
    let cancel_payload = run_vigilo(
        &config,
        SHARD_ALIAS,
        ["run", &cancelled_run_id.to_string(), "cancel"],
    )?;
    assert_eq!(cancel_payload["data"]["status"].as_str(), Some("cancelled"));
    assert_eq!(cancel_payload["meta"]["cancelled"], true);
    assert_eq!(cancel_payload["meta"]["chunks_cancelled"], 2);
    assert_eq!(
        run_chunk_status_count(&shard, cancelled_run_id, "cancelled").await?,
        2,
        "routed cancellation closes execution-owned chunks in the shard database"
    );
    assert_eq!(
        dispatch_cursor_status_count(&primary, cancelled_run_id, "drained").await?,
        2,
        "routed cancellation drains control-owned dispatch cursors"
    );
    assert_eq!(
        outbox_event_count(&primary, cancelled_run_id, "run.cancelled").await?,
        1,
        "run.cancelled remains a control-plane event"
    );
    assert_eq!(
        outbox_event_count(&shard, cancelled_run_id, "run.cancelled").await?,
        0
    );

    let spread_run_id =
        create_run_with_policy(&config, PRIMARY_ALIAS, "spread-active", 201).await?;
    assert_eq!(
        shard_placement_alias(&primary, spread_run_id, 0).await?,
        PRIMARY_ALIAS
    );
    assert_eq!(
        shard_placement_alias(&primary, spread_run_id, 1).await?,
        SHARD_ALIAS
    );
    assert_eq!(
        shard_placement_alias(&primary, spread_run_id, 2).await?,
        PRIMARY_ALIAS
    );
    assert_eq!(run_chunk_count(&primary, spread_run_id).await?, 2);
    assert_eq!(run_chunk_count(&shard, spread_run_id).await?, 1);
    assert_eq!(snapshot_case_count(&primary, spread_run_id).await?, 101);
    assert_eq!(snapshot_case_count(&shard, spread_run_id).await?, 100);

    let rebalance_plan = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        [
            "rebalance",
            "plan",
            "--from",
            PRIMARY_ALIAS,
            "--to",
            SHARD_ALIAS,
            "--max-items",
            "2",
        ],
    )?;
    assert_eq!(rebalance_plan["meta"]["persisted"], true);
    assert_eq!(rebalance_plan["meta"]["planned_item_count"], 2);
    let rebalance_operation_id = rebalance_plan["data"]["operation"]["id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("rebalance plan did not return an operation id"))?;

    let rebalance_apply_once = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        [
            "rebalance",
            rebalance_operation_id,
            "apply",
            "--max-items",
            "1",
        ],
    )?;
    assert_eq!(rebalance_apply_once["meta"]["processed_item_count"], 1);
    assert_eq!(
        rebalance_apply_once["data"]["operation"]["status"].as_str(),
        Some("running")
    );

    let rebalance_apply_resume = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        [
            "rebalance",
            rebalance_operation_id,
            "apply",
            "--max-items",
            "5",
        ],
    )?;
    assert_eq!(
        rebalance_apply_resume["data"]["operation"]["status"].as_str(),
        Some("completed")
    );
    assert_eq!(
        rebalance_apply_resume["data"]["operation"]["completed_item_count"],
        2
    );

    let rebalance_verify = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        [
            "rebalance",
            rebalance_operation_id,
            "verify",
            "--max-items",
            "2",
        ],
    )?;
    assert_eq!(rebalance_verify["meta"]["verified"], true);
    assert_eq!(rebalance_verify["meta"]["verified_item_count"], 2);

    let move_payload = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        [
            "run",
            &routed_run_id.to_string(),
            "shard",
            "0",
            "move",
            "--to",
            PRIMARY_ALIAS,
        ],
    )?;
    assert_eq!(move_payload["meta"]["moved"], true);
    assert_eq!(
        move_payload["data"]["target_database_alias"].as_str(),
        Some(PRIMARY_ALIAS)
    );
    assert_eq!(
        shard_placement_alias(&primary, routed_run_id, 0).await?,
        PRIMARY_ALIAS
    );
    let moved_route = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        ["run", &routed_run_id.to_string(), "shard", "0", "show"],
    )?;
    assert_eq!(
        moved_route["data"]["database_alias"].as_str(),
        Some(PRIMARY_ALIAS)
    );
    assert_eq!(moved_route["data"]["routing_decision"], "dispatchable");
    assert_eq!(run_shard_chunk_count(&primary, routed_run_id, 0).await?, 1);
    assert_eq!(run_shard_chunk_count(&shard, routed_run_id, 0).await?, 1);

    Ok(())
}

#[tokio::test]
async fn shard_move_replays_cross_database_updates_and_deletes() -> anyhow::Result<()> {
    let Some(config) = IntegrationConfig::from_env() else {
        return Ok(());
    };
    let config = config.isolated().await?;
    let primary = connect(&config.primary_url).await?;
    let shard = connect(&config.shard_url).await?;
    migrate(&primary).await?;
    migrate(&shard).await?;
    seed_evaluator(&config.primary_url).await?;
    configure_shard_placement(&primary).await?;
    let run_id = create_run(&config, PRIMARY_ALIAS, 1).await?;
    insert_extra_run_chunk(&primary, run_id, 0).await?;
    lease_run_shard_chunk(&primary, run_id, 0).await?;

    let pending_move_error = run_vigilo_failure(
        &config,
        PRIMARY_ALIAS,
        [
            "run",
            &run_id.to_string(),
            "shard",
            "0",
            "move",
            "--to",
            SHARD_ALIAS,
        ],
    )?;
    assert!(pending_move_error.contains("route remains draining"));
    assert_eq!(
        shard_placement_status(&primary, run_id, 0).await?,
        "draining"
    );
    assert_eq!(
        shard_route_state(&primary, run_id, 0).await?,
        (PRIMARY_ALIAS.to_string(), "draining".to_string(), 1)
    );
    assert_eq!(
        local_admission_state(&primary, run_id, 0).await?,
        (
            PRIMARY_ALIAS.to_string(),
            1,
            "draining".to_string(),
            Some(SHARD_ALIAS.to_string())
        )
    );
    assert_eq!(
        local_admission_state(&shard, run_id, 0).await?,
        (SHARD_ALIAS.to_string(), 2, "prepared".to_string(), None)
    );

    let (_, _, token) = local_admission_move_fence(&shard, run_id, 0)
        .await?
        .unwrap();
    // Even a leaked token cannot authorize an ordinary writer on a prepared target.
    assert_chunk_retained(&shard, run_id, token, true).await?;
    assert_chunk_retained(&primary, run_id, token, false).await?;
    for source_state in ["open", "draining"] {
        simulate_before_control_draining(&primary, run_id, 0, source_state).await?;
        let retry_error = run_vigilo_failure(
            &config,
            PRIMARY_ALIAS,
            [
                "run",
                &run_id.to_string(),
                "shard",
                "0",
                "move",
                "--to",
                SHARD_ALIAS,
                "--force",
            ],
        )?;
        assert!(
            retry_error.contains("route remains draining"),
            "{retry_error}"
        );
        assert_eq!(
            shard_route_state(&primary, run_id, 0).await?,
            (PRIMARY_ALIAS.to_string(), "draining".to_string(), 1)
        );
        assert_eq!(
            local_admission_state(&primary, run_id, 0).await?.2,
            "draining"
        );
    }

    delete_extra_run_chunk(&primary, run_id, 0).await?;
    set_run_shard_chunk_status(&primary, run_id, 0, "completed").await?;
    simulate_source_closed_before_control_activation(&primary, run_id, 0).await?;
    let move_payload = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        [
            "run",
            &run_id.to_string(),
            "shard",
            "0",
            "move",
            "--to",
            SHARD_ALIAS,
        ],
    )?;

    assert_eq!(move_payload["meta"]["moved"], true);
    assert_eq!(
        run_shard_chunk_status(&shard, run_id, 0).await?,
        "completed"
    );
    assert_eq!(
        run_shard_chunk_count(&shard, run_id, 0).await?,
        1,
        "replay deletes target rows removed from the source after backfill"
    );
    assert_eq!(
        shard_route_state(&primary, run_id, 0).await?,
        (SHARD_ALIAS.to_string(), "active".to_string(), 2)
    );
    assert_eq!(
        local_admission_state(&primary, run_id, 0).await?,
        (
            PRIMARY_ALIAS.to_string(),
            2,
            "closed".to_string(),
            Some(SHARD_ALIAS.to_string())
        )
    );
    assert_eq!(
        local_admission_state(&shard, run_id, 0).await?,
        (SHARD_ALIAS.to_string(), 2, "open".to_string(), None)
    );

    assert_chunk_retained(&primary, run_id, token, false).await?;
    assert_chunk_retained(&shard, run_id, token, false).await?;
    let expected_move_fence =
        simulate_control_activated_before_target_open(&primary, &shard, run_id, 0).await?;
    assert_eq!(
        local_admission_move_fence(&shard, run_id, 0).await?,
        Some(expected_move_fence)
    );
    let retry_payload = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        [
            "run",
            &run_id.to_string(),
            "shard",
            "0",
            "move",
            "--to",
            SHARD_ALIAS,
        ],
    )?;
    assert_eq!(retry_payload["meta"]["moved"], false);
    assert_eq!(
        local_admission_state(&shard, run_id, 0).await?,
        (SHARD_ALIAS.to_string(), 2, "open".to_string(), None)
    );
    assert_eq!(active_move_operation_count(&primary, run_id, 0).await?, 0);
    Ok(())
}

#[tokio::test]
async fn library_shard_move_budgets_drain_replay_and_destination_repair() -> anyhow::Result<()> {
    let Some(config) = IntegrationConfig::from_env() else {
        return Ok(());
    };
    let config = config.isolated().await?;
    let primary = connect(&config.primary_url).await?;
    let shard = connect(&config.shard_url).await?;
    migrate(&primary).await?;
    migrate(&shard).await?;
    seed_evaluator(&config.primary_url).await?;
    configure_shard_placement(&primary).await?;
    let run = create_run(&config, PRIMARY_ALIAS, 1).await?;
    let original_chunk: Uuid = sqlx::query_scalar("SELECT id FROM run_chunks WHERE run_id=$1")
        .bind(run)
        .fetch_one(&primary)
        .await?;
    insert_extra_run_chunk(&primary, run, 0).await?;
    lease_run_shard_chunk(&primary, run, 0).await?;

    let mut control = Config::new(config.primary_url.clone());
    control.max_connections = 1;
    let control = Client::new(control)?;
    let operator = PlacementClient::new(
        control.clone(),
        [(SHARD_DATABASE_URL_ENV.into(), config.shard_url.clone())].into(),
    )?;
    let version = operator.list_run_shards(run).await?[0].route_version;
    let mut request = MoveRunShardRequest {
        operation_id: Uuid::now_v7(),
        run_id: run,
        run_shard: 0,
        expected_route_version: version + 1,
        target_database_alias: SHARD_ALIAS.into(),
        max_batches: 1,
    };
    assert!(matches!(
        operator.move_run_shard(&request).await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(active_move_operation_count(&primary, run, 0).await?, 0);
    request.expected_route_version = version;
    let first = operator.move_run_shard(&request).await?;
    assert_eq!(
        (first.operation_id, first.progress, first.batches_processed),
        (request.operation_id, RunShardMoveProgress::Copying, 1)
    );
    let competitor = MoveRunShardRequest {
        operation_id: Uuid::now_v7(),
        target_database_alias: SHARD_ALIAS.into(),
        ..request
    };
    assert!(matches!(
        operator.move_run_shard(&competitor).await,
        Err(Error::Conflict(_))
    ));
    let mut drained = false;
    for _ in 0..12 {
        let report = operator.move_run_shard(&request).await?;
        assert_eq!(report.operation_id, request.operation_id);
        assert!(report.batches_processed <= 1);
        if report.progress == RunShardMoveProgress::Draining {
            drained = true;
            break;
        }
        assert_eq!(report.progress, RunShardMoveProgress::Copying);
    }
    assert!(drained);
    assert_eq!(run_shard_chunk_count(&shard, run, 0).await?, 2);
    assert_eq!(local_admission_state(&shard, run, 0).await?.2, "prepared");
    assert_eq!(local_admission_state(&primary, run, 0).await?.2, "draining");

    delete_extra_run_chunk(&primary, run, 0).await?;
    set_run_shard_chunk_status(&primary, run, 0, "pending").await?;
    sqlx::query("UPDATE runs SET execution_control='paused',control_revision=1 WHERE id=$1")
        .bind(run)
        .execute(&primary)
        .await?;
    let stop = operator.move_run_shard(&request).await?;
    assert_eq!(
        (stop.progress, stop.batches_processed),
        (RunShardMoveProgress::CuttingOver, 1)
    );
    assert_eq!(local_admission_state(&shard, run, 0).await?.2, "prepared");
    let mut done = false;
    for _ in 0..8 {
        let report = operator.move_run_shard(&request).await?;
        assert!(report.batches_processed <= 1);
        if report.progress == RunShardMoveProgress::Completed {
            done = true;
            break;
        }
        assert_eq!(report.progress, RunShardMoveProgress::CuttingOver);
    }
    assert!(done);
    let accepted: (Uuid, String, i64) = sqlx::query_as(
        "SELECT id,execution_control::text,control_revision FROM run_chunks WHERE run_id=$1",
    )
    .bind(run)
    .fetch_one(&shard)
    .await?;
    assert_eq!(accepted, (original_chunk, "paused".into(), 1));
    assert_eq!(run_shard_chunk_count(&shard, run, 0).await?, 1);
    assert_eq!(local_admission_state(&primary, run, 0).await?.2, "closed");
    assert_eq!(local_admission_state(&shard, run, 0).await?.2, "open");
    assert_eq!(dispatch_cursor_count(&primary, run).await?, 1);

    let route = operator.list_run_shards(run).await?.remove(0);
    let back = MoveRunShardRequest {
        operation_id: Uuid::now_v7(),
        run_id: run,
        run_shard: 0,
        expected_route_version: route.route_version,
        target_database_alias: PRIMARY_ALIAS.into(),
        max_batches: 16,
    };
    assert_eq!(
        operator.move_run_shard(&back).await?.progress,
        RunShardMoveProgress::Completed
    );
    let from_control_only = PlacementClient::new(control, Default::default())?;
    let receipt = from_control_only.move_run_shard(&request).await?;
    assert_eq!(
        (receipt.progress, receipt.batches_processed),
        (RunShardMoveProgress::Completed, 0)
    );
    assert_eq!(
        shard_route_state(&primary, run, 0).await?,
        (PRIMARY_ALIAS.into(), "active".into(), 3)
    );
    assert_eq!(active_move_operation_count(&primary, run, 0).await?, 0);
    Ok(())
}

#[tokio::test]
async fn library_rebalance_shares_budget_and_resumes_exclusive_claims() -> anyhow::Result<()> {
    let Some(config) = IntegrationConfig::from_env() else {
        return Ok(());
    };
    let config = config.isolated().await?;
    let primary = connect(&config.primary_url).await?;
    let shard = connect(&config.shard_url).await?;
    migrate(&primary).await?;
    migrate(&shard).await?;
    seed_evaluator(&config.primary_url).await?;
    configure_shard_placement(&primary).await?;
    let mut runs = Vec::new();
    for _ in 0..3 {
        runs.push(create_run(&config, PRIMARY_ALIAS, 1).await?);
    }
    runs.sort_unstable();
    let operator = PlacementClient::new(
        Client::new(Config::new(config.primary_url.clone()))?,
        [(SHARD_DATABASE_URL_ENV.into(), config.shard_url.clone())].into(),
    )?;
    let id = Uuid::now_v7();
    let request = PlanShardRebalanceRequest {
        operation_id: id,
        source_database_alias: Some(PRIMARY_ALIAS.into()),
        target_database_alias: SHARD_ALIAS.into(),
        max_items: 3,
    };
    let plan = operator.plan_shard_rebalance(&request).await?;
    assert_eq!(plan.summary.status, ShardRebalanceStatus::Planned);
    assert_eq!(
        plan.items
            .iter()
            .map(|item| item.run_id)
            .collect::<Vec<_>>(),
        runs
    );
    assert_eq!(operator.plan_shard_rebalance(&request).await?, plan);
    sqlx::query("UPDATE shard_placements SET route_version=route_version+1 WHERE run_id=$1")
        .bind(runs[2])
        .execute(&primary)
        .await?;

    // Hold the first move inside preparation, after both of its durable claims.
    let mut fence = primary.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text,0))")
        .bind(runs[0])
        .execute(&mut *fence)
        .await?;
    let first = tokio::spawn({
        let operator = operator.clone();
        async move {
            operator
                .apply_shard_rebalance(&ApplyShardRebalanceRequest {
                    operation_id: id,
                    after_sequence: None,
                    max_items: 1,
                    max_batches: 1,
                })
                .await
        }
    });
    let (first_move, first_token, move_token) = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(claims) = sqlx::query_as::<_, (Uuid, Uuid, Uuid)>(
                "SELECT i.move_operation_id,i.claim_token,m.claim_token
                 FROM shard_rebalance_items i JOIN shard_move_operations m ON m.id=i.move_operation_id
                 WHERE i.operation_id=$1 AND i.sequence_no=0 AND i.status='running' AND m.claim_token IS NOT NULL",
            ).bind(id).fetch_optional(&primary).await? { break Ok::<_, sqlx::Error>(claims); }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }).await??;
    let mut apply = ApplyShardRebalanceRequest {
        operation_id: id,
        after_sequence: None,
        max_items: 3,
        max_batches: 1,
    };
    let second = operator.apply_shard_rebalance(&apply).await?;
    assert_eq!(second.batches_processed, 1);
    assert_eq!(second.items.len(), 1);
    assert_eq!(second.items[0].item.run_id, runs[1]);
    assert_ne!(second.items[0].move_operation_id, first_move);
    assert_eq!(second.next_after_sequence, Some(1));
    apply.after_sequence = second.next_after_sequence;
    let stale = operator.apply_shard_rebalance(&apply).await?;
    assert_eq!(stale.batches_processed, 0);
    assert_eq!(stale.items.len(), 1);
    assert_eq!(stale.items[0].item.run_id, runs[2]);
    assert_eq!(
        stale.items[0].progress,
        ShardRebalanceItemProgress::StaleRoute
    );
    assert!(stale.next_after_sequence.is_none());
    assert_eq!(stale.summary.failed_items, 1);

    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    fence.commit().await?;
    // Advance only this fixture's expired claims so the test need not sleep
    // through the production lease intervals.
    assert_eq!(sqlx::query("UPDATE shard_rebalance_items SET claimed_until=now()-interval '1 second' WHERE operation_id=$1 AND claim_token=$2")
        .bind(id).bind(first_token).execute(&primary).await?.rows_affected(), 1);
    assert_eq!(sqlx::query("UPDATE shard_move_operations SET claimed_until=now()-interval '1 second' WHERE id=$1 AND claim_token=$2")
        .bind(first_move).bind(move_token).execute(&primary).await?.rows_affected(), 1);
    apply.after_sequence = None;
    let reclaimed = operator.apply_shard_rebalance(&apply).await?;
    assert_eq!(reclaimed.batches_processed, 1);
    assert_eq!(reclaimed.items.len(), 1);
    assert_eq!(reclaimed.items[0].move_operation_id, first_move);
    let operation = id.to_string();
    let cli_resume = run_vigilo(
        &config,
        PRIMARY_ALIAS,
        ["rebalance", &operation, "apply", "--max-items", "1"],
    )?;
    assert_eq!(
        cli_resume["data"]["items"][0]["run_id"],
        runs[0].to_string()
    );
    assert_eq!(cli_resume["data"]["items"][0]["status"], "completed");
    let first_move_status: String =
        sqlx::query_scalar("SELECT status FROM shard_move_operations WHERE id=$1")
            .bind(first_move)
            .fetch_one(&primary)
            .await?;
    assert_eq!(first_move_status, "completed");
    let mut completed = None;
    for _ in 0..20 {
        let report = operator.apply_shard_rebalance(&apply).await?;
        assert!(report.batches_processed <= 1);
        for item in &report.items {
            let expected = if item.sequence == 0 {
                first_move
            } else {
                second.items[0].move_operation_id
            };
            assert_eq!(item.move_operation_id, expected);
        }
        if report.summary.status == ShardRebalanceStatus::Failed {
            completed = Some(report.summary);
            break;
        }
    }
    let completed = completed.expect("both moves complete while the stale item stays failed");
    assert_eq!((completed.completed_items, completed.failed_items), (2, 1));
    let retry = operator.apply_shard_rebalance(&apply).await?;
    assert_eq!(retry.summary, completed);
    assert!(retry.items.is_empty());

    let expected: Vec<(Uuid, Uuid)> =
        sqlx::query_as("SELECT run_id,id FROM run_chunks WHERE run_id=ANY($1) ORDER BY run_id,id")
            .bind(&runs[..2])
            .fetch_all(&primary)
            .await?;
    let actual: Vec<(Uuid, Uuid)> =
        sqlx::query_as("SELECT run_id,id FROM run_chunks ORDER BY run_id,id")
            .fetch_all(&shard)
            .await?;
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 2);
    for run in &runs[..2] {
        assert_eq!(local_admission_state(&shard, *run, 0).await?.2, "open");
        assert_eq!(dispatch_cursor_count(&primary, *run).await?, 1);
    }
    assert_eq!(
        shard_placement_alias(&primary, runs[2], 0).await?,
        PRIMARY_ALIAS
    );
    Ok(())
}

struct IntegrationConfig {
    primary_url: String,
    shard_url: String,
}

impl IntegrationConfig {
    fn from_env() -> Option<Self> {
        Some(Self {
            primary_url: std::env::var(PRIMARY_DATABASE_URL_ENV).ok()?,
            shard_url: std::env::var(SHARD_DATABASE_URL_ENV).ok()?,
        })
    }

    async fn isolated(mut self) -> anyhow::Result<Self> {
        (self.primary_url, self.shard_url) =
            support::isolated_postgres_urls(&self.primary_url, &self.shard_url).await?;
        Ok(self)
    }
}

async fn connect(url: &str) -> anyhow::Result<PgPool> {
    Ok(PgPoolOptions::new().max_connections(5).connect(url).await?)
}

async fn migrate(pool: &PgPool) -> anyhow::Result<()> {
    sqlx::migrate!("./migrations").run(pool).await?;
    Ok(())
}

async fn seed_evaluator(database_url: &str) -> anyhow::Result<()> {
    use vigilo::operations::evaluators::{
        Options,
        RegistryBinding,
    };
    let owner = fs::read_to_string(std::env::var("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG")?)?;
    let client = Client::new(Config::new(database_url.to_owned()))?
        .with_evaluator_registry(RegistryBinding::new(&owner)?);
    let publisher = client.evaluators("test", Options::default())?;
    let bytes = evaluator_package::fixture("sentiment-basic-en", "sentiment_basic_en.wasm")?;
    let prepared = publisher
        .prepare_package(
            bytes.as_slice(),
            &tokio_util::sync::CancellationToken::new(),
        )
        .await?;
    let signing_pool = connect(database_url).await?;
    let signer = publisher_fixture::Signer::register(&signing_pool, "test").await?;
    publisher.publish(signer.attach(prepared)?).await?;
    signing_pool.close().await;
    Ok(())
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
    .bind(SHARD_DATABASE_URL_ENV)
    .execute(primary)
    .await?;

    Ok(())
}

async fn create_run(
    config: &IntegrationConfig,
    default_execution_alias: &str,
    case_count: usize,
) -> anyhow::Result<Uuid> {
    create_run_with_policy(
        config,
        default_execution_alias,
        "single-default",
        case_count,
    )
    .await
}

async fn create_run_with_policy(
    config: &IntegrationConfig,
    default_execution_alias: &str,
    shard_assignment_policy: &str,
    case_count: usize,
) -> anyhow::Result<Uuid> {
    let test_files = write_run_inputs(case_count)?;
    let payload = run_vigilo_with_policy(
        config,
        default_execution_alias,
        shard_assignment_policy,
        [
            "run",
            "create",
            "--profile-file",
            path_arg(&test_files.profile)?,
            "--dataset-file",
            path_arg(&test_files.dataset)?,
        ],
    )?;
    let run_id = payload["data"]["run_id"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("run create response did not include data.run_id"))?;

    Ok(Uuid::parse_str(run_id)?)
}

fn run_vigilo<'a>(
    config: &IntegrationConfig,
    default_execution_alias: &str,
    args: impl IntoIterator<Item = &'a str>,
) -> anyhow::Result<Value> {
    run_vigilo_with_policy(config, default_execution_alias, "single-default", args)
}

fn run_vigilo_with_policy<'a>(
    config: &IntegrationConfig,
    default_execution_alias: &str,
    shard_assignment_policy: &str,
    args: impl IntoIterator<Item = &'a str>,
) -> anyhow::Result<Value> {
    let args = args.into_iter().collect::<Vec<_>>();
    let output = Command::new(env!("CARGO_BIN_EXE_vigilo"))
        .env(PRIMARY_DATABASE_URL_ENV, &config.primary_url)
        .env(SHARD_DATABASE_URL_ENV, &config.shard_url)
        .env("MESSAGING_URL", TEST_MESSAGING_URL)
        .env(
            "VIGILO_DEFAULT_SHARD_DATABASE_ALIAS",
            default_execution_alias,
        )
        .env("VIGILO_SHARD_ASSIGNMENT_POLICY", shard_assignment_policy)
        .args(["-q", "-f", "json"])
        .args(&args)
        .output()?;

    if !output.status.success() {
        anyhow::bail!(
            "vigilo command {:?} failed with status {}\nstdout:\n{}\nstderr:\n{}",
            args,
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    Ok(serde_json::from_slice(&output.stdout)?)
}

fn run_vigilo_failure<'a>(
    config: &IntegrationConfig,
    default_execution_alias: &str,
    args: impl IntoIterator<Item = &'a str>,
) -> anyhow::Result<String> {
    let args = args.into_iter().collect::<Vec<_>>();
    let output = Command::new(env!("CARGO_BIN_EXE_vigilo"))
        .env(PRIMARY_DATABASE_URL_ENV, &config.primary_url)
        .env(SHARD_DATABASE_URL_ENV, &config.shard_url)
        .env("MESSAGING_URL", TEST_MESSAGING_URL)
        .env(
            "VIGILO_DEFAULT_SHARD_DATABASE_ALIAS",
            default_execution_alias,
        )
        .env("VIGILO_SHARD_ASSIGNMENT_POLICY", "single-default")
        .args(["-q", "-f", "json"])
        .args(&args)
        .output()?;
    assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
    Ok(format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    ))
}

struct RunInputFiles {
    profile: PathBuf,
    dataset: PathBuf,
}

fn write_run_inputs(case_count: usize) -> anyhow::Result<RunInputFiles> {
    let dir = std::env::temp_dir()
        .join("vigilo-multi-database-routing")
        .join(Uuid::now_v7().to_string());
    fs::create_dir_all(&dir)?;

    let profile = dir.join("profile.yaml");
    let dataset = dir.join("dataset.yaml");
    fs::write(&profile, profile_yaml())?;
    fs::write(&dataset, dataset_yaml(case_count))?;

    Ok(RunInputFiles { profile, dataset })
}

fn path_arg(path: &Path) -> anyhow::Result<&str> {
    path.to_str()
        .ok_or_else(|| anyhow::anyhow!("test path is not valid UTF-8: {}", path.display()))
}

fn profile_yaml() -> &'static str {
    r#"
profile_id: multi_database_routing
profile_version: 1.0.0
description: Integration profile for multi-database routing.
defaults:
  max_attempts: 1
  request_timeout_secs: 30
  fail_on_any_blocking_failure: true
  min_execution_score: 0.5
persistence:
  mode: full
  persist_raw_outputs: all
  persist_evaluator_evidence: true
agent:
  provider: example
  name: integration-agent
  version: "1.0.0"
harness:
  kind: direct_probe
  completion:
    kind: inline
  http:
    url: http://127.0.0.1:8787/v1/agent/invoke
case_groups:
  - id: classification
    description: Integration classification cases.
    applies_to:
      task_type: classification
    evaluators:
      - id: response_schema
        ref: test/sentiment-basic-en:0.2.0
        required: true
        dimension: format
        blocking: true
        weight: 1.0
        normalization:
          method: binary
          false_score: 0.0
          true_score: 1.0
        pass_threshold: 1.0
    aggregation:
      dimensions:
        format:
          method: min_score
          blocking: true
          weight: 1.0
"#
}

fn dataset_yaml(case_count: usize) -> String {
    let dataset_id = Uuid::now_v7();
    let mut raw = format!("dataset_id: {dataset_id}\ndataset_version: 1.0.0\ncases:\n");

    for ordinal in 0..case_count {
        let case_id = Uuid::now_v7();
        raw.push_str(&format!(
            r#"  - id: {case_id}
    task_type: classification
    input:
      prompt: "case {ordinal}"
    expected:
      label: ok
    tags: [integration]
    metadata:
      ordinal: {ordinal}
"#
        ));
    }

    raw
}

async fn run_chunk_count(db: &PgPool, run_id: Uuid) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        r#"
        SELECT COUNT(*)::bigint
        FROM run_chunks
        WHERE run_id = $1::uuid
        "#,
    )
    .bind(run_id)
    .fetch_one(db)
    .await?)
}

async fn run_shard_chunk_count(db: &PgPool, run_id: Uuid, run_shard: i16) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        r#"
        SELECT COUNT(*)::bigint
        FROM run_chunks
        WHERE run_id = $1::uuid
          AND run_shard = $2
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .fetch_one(db)
    .await?)
}

async fn set_run_shard_chunk_status(
    db: &PgPool,
    run_id: Uuid,
    run_shard: i16,
    status: &str,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        UPDATE run_chunks
        SET status = $3,
            lease_token = NULL,
            leased_until = NULL,
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .bind(status)
    .execute(db)
    .await?;
    Ok(())
}

async fn lease_run_shard_chunk(db: &PgPool, run_id: Uuid, run_shard: i16) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        UPDATE run_chunks
        SET status = 'leased',
            lease_token = gen_random_uuid(),
            leased_until = now() + interval '5 minutes',
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .execute(db)
    .await?;
    Ok(())
}

async fn insert_extra_run_chunk(db: &PgPool, run_id: Uuid, run_shard: i16) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        INSERT INTO run_chunks (
            id, run_id, run_shard, dataset_version_id,
            profile_group_id, ordinal_start, ordinal_end
        )
        SELECT
            gen_random_uuid(), id, $2, dataset_version_id,
            'dirty-delete', 0, 1
        FROM runs
        WHERE id = $1::uuid
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .execute(db)
    .await?;
    Ok(())
}

async fn assert_chunk_retained(
    db: &PgPool,
    run: Uuid,
    token: Uuid,
    restricted: bool,
) -> anyhow::Result<()> {
    let before = run_shard_chunk_count(db, run, 0).await?;
    assert!(before > 0);
    let mut tx = db.begin().await?;
    if restricted {
        let role = format!("ordinary_{}", Uuid::now_v7().simple());
        let schema: String = sqlx::query_scalar("SELECT quote_ident(current_schema())")
            .fetch_one(&mut *tx)
            .await?;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE ROLE {role}; GRANT USAGE ON SCHEMA {schema} TO {role};
            GRANT SELECT,UPDATE,DELETE ON run_chunks,local_shard_admissions TO {role}; SET LOCAL ROLE {role}"
        ))).execute(&mut *tx).await?;
    }
    sqlx::query("SELECT set_config('vigilo.move_claim',$1,true)")
        .bind(token.to_string())
        .execute(&mut *tx)
        .await?;
    let err = sqlx::query("DELETE FROM run_chunks WHERE run_id=$1 AND run_shard=0")
        .bind(run)
        .execute(&mut *tx)
        .await
        .unwrap_err();
    assert_eq!(
        err.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("42501"),
        "{err}"
    );
    tx.rollback().await?;
    assert_eq!(run_shard_chunk_count(db, run, 0).await?, before);
    Ok(())
}

async fn delete_extra_run_chunk(db: &PgPool, run_id: Uuid, run_shard: i16) -> anyhow::Result<()> {
    // Simulate a vanished source row for dirty-key replay in the isolated
    // fixture. Leave change capture and all foreign keys enabled.
    let mut tx = db.begin().await?;
    sqlx::query("ALTER TABLE run_chunks DISABLE TRIGGER retain_record")
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "DELETE FROM run_chunks WHERE run_id = $1::uuid AND run_shard = $2 AND profile_group_id = 'dirty-delete'",
    )
    .bind(run_id)
    .bind(run_shard)
    .execute(&mut *tx)
    .await?;
    sqlx::query("ALTER TABLE run_chunks ENABLE TRIGGER retain_record")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn shard_placement_status(
    db: &PgPool,
    run_id: Uuid,
    run_shard: i16,
) -> anyhow::Result<String> {
    Ok(sqlx::query_scalar(
        "SELECT status FROM shard_placements WHERE run_id = $1::uuid AND run_shard = $2",
    )
    .bind(run_id)
    .bind(run_shard)
    .fetch_one(db)
    .await?)
}

async fn shard_route_state(
    db: &PgPool,
    run_id: Uuid,
    run_shard: i16,
) -> anyhow::Result<(String, String, i64)> {
    Ok(sqlx::query_as(
        r#"
        SELECT database_alias, status, write_epoch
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

async fn local_admission_state(
    db: &PgPool,
    run_id: Uuid,
    run_shard: i16,
) -> anyhow::Result<(String, i64, String, Option<String>)> {
    Ok(sqlx::query_as(
        r#"
        SELECT database_alias, write_epoch, state, redirect_database_alias
        FROM local_shard_admissions
        WHERE run_id = $1::uuid
          AND run_shard = $2
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .fetch_one(db)
    .await?)
}

async fn local_admission_move_fence(
    db: &PgPool,
    run_id: Uuid,
    run_shard: i16,
) -> anyhow::Result<Option<(Uuid, i64, Uuid)>> {
    Ok(sqlx::query_as(
        r#"
        SELECT move_id, move_claim_generation, move_claim_token
        FROM local_shard_admissions
        WHERE run_id = $1::uuid
          AND run_shard = $2
          AND state = 'prepared'
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .fetch_optional(db)
    .await?)
}

async fn simulate_source_closed_before_control_activation(
    primary: &PgPool,
    run_id: Uuid,
    run_shard: i16,
) -> anyhow::Result<()> {
    let mut tx = primary.begin().await?;
    sqlx::query(
        r#"
        UPDATE shard_placements
        SET status = 'moving',
            route_version = route_version + 1,
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
          AND status = 'draining'
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        r#"
        UPDATE local_shard_admissions
        SET write_epoch = write_epoch + 1,
            state = 'closed',
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
          AND state = 'draining'
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        r#"
        UPDATE shard_move_operations
        SET phase = 'cutover',
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
          AND status = 'active'
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn simulate_before_control_draining(
    primary: &PgPool,
    run_id: Uuid,
    run_shard: i16,
    source_state: &str,
) -> anyhow::Result<()> {
    let mut tx = primary.begin().await?;
    sqlx::query(
        r#"
        UPDATE shard_placements
        SET status = 'copying',
            route_version = route_version + 1,
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
          AND status = 'draining'
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        r#"
        UPDATE local_shard_admissions
        SET state = $3,
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .bind(source_state)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        r#"
        UPDATE shard_move_operations
        SET phase = 'catch_up',
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
          AND status = 'active'
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn simulate_control_activated_before_target_open(
    primary: &PgPool,
    target: &PgPool,
    run_id: Uuid,
    run_shard: i16,
) -> anyhow::Result<(Uuid, i64, Uuid)> {
    let claim_token = Uuid::now_v7();
    let (move_id, claim_generation) = sqlx::query_as::<_, (Uuid, i64)>(
        r#"
        UPDATE shard_move_operations
        SET status = 'active',
            phase = 'cutover',
            claim_generation = claim_generation + 1,
            claim_token = $3::uuid,
            claimed_until = now() + interval '5 minutes',
            completed_at = NULL,
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
          AND status = 'completed'
        RETURNING id, claim_generation
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .bind(claim_token)
    .fetch_one(primary)
    .await?;
    sqlx::query(
        r#"
        UPDATE local_shard_admissions
        SET state = 'prepared',
            move_id = $3::uuid,
            move_claim_generation = $4,
            move_claim_token = $5::uuid,
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .bind(move_id)
    .bind(claim_generation)
    .bind(claim_token)
    .execute(target)
    .await?;
    Ok((move_id, claim_generation, claim_token))
}

async fn active_move_operation_count(
    db: &PgPool,
    run_id: Uuid,
    run_shard: i16,
) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar(
        r#"
        SELECT COUNT(*)::bigint
        FROM shard_move_operations
        WHERE run_id = $1::uuid
          AND run_shard = $2
          AND status = 'active'
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .fetch_one(db)
    .await?)
}

async fn run_shard_chunk_status(
    db: &PgPool,
    run_id: Uuid,
    run_shard: i16,
) -> anyhow::Result<String> {
    Ok(sqlx::query_scalar(
        r#"
        SELECT status
        FROM run_chunks
        WHERE run_id = $1::uuid
          AND run_shard = $2
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .fetch_one(db)
    .await?)
}

async fn dispatch_cursor_count(db: &PgPool, run_id: Uuid) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar::<_, i64>(
        r#"
        SELECT COUNT(*)::bigint
        FROM run_shard_dispatch_cursors
        WHERE run_id = $1::uuid
        "#,
    )
    .bind(run_id)
    .fetch_one(db)
    .await?)
}

async fn run_creation_placement_state(
    db: &PgPool,
    run_id: Uuid,
    database_alias: &str,
) -> anyhow::Result<(String, i32)> {
    Ok(sqlx::query_as::<_, (String, i32)>(
        r#"
        SELECT CASE WHEN admission_cursor=chunk_cursor THEN 'seeded' ELSE 'pending' END, generation::int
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

async fn snapshot_case_count(db: &PgPool, run_id: Uuid) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar("SELECT COALESCE(sum(expected_execution_count),0)::bigint FROM run_snapshots WHERE run_id=$1").bind(run_id).fetch_one(db).await?)
}
async fn plan_reference_count(db: &PgPool, run_id: Uuid) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar("SELECT count(*)::bigint FROM run_snapshots WHERE run_id=$1 AND config_snapshot ? 'run_plan'").bind(run_id).fetch_one(db).await?)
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
