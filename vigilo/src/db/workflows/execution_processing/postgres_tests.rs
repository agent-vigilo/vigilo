// PostgreSQL-backed workflow scenarios and fixtures.

use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    AttemptLeaseContext,
    CompletedExecutionPersistence,
    ExecutionTerminalTransition,
    allocate_execution_attempts_for_cases,
    evaluation_plan_for_case,
    finalize_execution_terminal_transitions,
    persist_completed_execution_results_batch,
    tests::{
        case_group,
        run_profile,
        worker_case,
    },
};
use crate::{
    contracts::{
        aggregation::{
            AggregationBinding,
            AggregationResult,
            aggregate_results,
        },
        evaluator::EvaluationStatus,
        run::{
            AggregationMethod,
            AggregationSettings,
            DimensionAggregation,
            RunDefaults,
        },
    },
    db::{
        tables::evaluator_results,
        workflows::run_dispatch,
    },
};

fn fixture_catalog() -> [super::RunEvaluatorCatalogEntry; 1] {
    let mut entry = super::tests::evaluator_catalog_entry();
    entry.evaluator_ref = "test/evaluator:1.0.0".into();
    [entry]
}

struct SeededAttempt {
    storage: crate::response_storage::Storage,
    run_id: Uuid,
    run_shard: i16,
    chunk_id: Uuid,
    chunk: crate::models::run_chunk::RunChunk,
    case_id: Uuid,
    execution_id: Uuid,
    attempt_id: Uuid,
    worker_id: Uuid,
}

#[derive(Debug, PartialEq, sqlx::FromRow)]
struct PersistedRawMeasurement {
    binding_id: String,
    raw_boolean: Option<bool>,
    raw_numeric: Option<f64>,
    raw_ordinal: Option<String>,
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx migration tests"]
async fn evaluator_invocation_and_diagnostics_persist_as_separate_rows(pool: PgPool) {
    let seed = seed_running_attempt(&pool, 60, 120).await;
    let numeric_row = evaluator_results::EvaluatorResultInsertRow {
        run_id: seed.run_id,
        run_shard: seed.run_shard,
        execution_id: seed.execution_id,
        attempt_id: seed.attempt_id,
        binding_id: "quality_score".to_string(),
        evaluator_id: Uuid::now_v7(),
        evaluator_ref: "test/score:1.0.0".to_string(),
        publication_id: format!("v1:{}", "ab".repeat(32)).parse().unwrap(),
        evaluator_version: "1.0.0".to_string(),
        evaluator_profile_id: "profile".to_string(),
        evaluator_profile_version: "1.0.0".to_string(),
        evaluator_interface_version: Some("1.0.0".to_string()),
        evaluator_runtime_version: Some("test".to_string()),
        dimension: "quality".to_string(),
        outcome: "completed".to_string(),
        judgment: Some("failed".to_string()),
        blocking: true,
        measurement_kind: Some("numeric".to_string()),
        raw_boolean: None,
        raw_numeric: Some(0.2),
        raw_ordinal: None,
        raw_unit: Some("ratio".to_string()),
        normalized_score: Some(0.2),
        normalization_policy_hash: "policy-hash".to_string(),
        pass_threshold: 0.8,
        weight: 1.0,
        error_code: None,
        error_message: None,
        abstention_category: None,
        abstention_reason: None,
        raw_evaluator_output: json!({"outcome": "completed"}),
        diagnostics: vec![evaluator_results::EvaluatorDiagnosticInsertRow {
            diagnostic_index: 0,
            severity: "medium".to_string(),
            category: "style".to_string(),
            reason: Some("too terse".to_string()),
            evidence: json!({"span": "answer"}),
            tags: vec!["quality".to_string()],
        }],
    };
    let mut binary_row = numeric_row.clone();
    binary_row.binding_id = "schema_valid".to_string();
    binary_row.judgment = Some("passed".to_string());
    binary_row.measurement_kind = Some("binary".to_string());
    binary_row.raw_boolean = Some(true);
    binary_row.raw_numeric = None;
    binary_row.raw_unit = None;
    binary_row.normalized_score = Some(1.0);
    binary_row.normalization_policy_hash = "binary-policy-hash".to_string();
    binary_row.diagnostics.clear();
    let mut ordinal_row = numeric_row.clone();
    ordinal_row.binding_id = "preference".to_string();
    ordinal_row.measurement_kind = Some("ordinal".to_string());
    ordinal_row.raw_numeric = None;
    ordinal_row.raw_ordinal = Some("tie".to_string());
    ordinal_row.raw_unit = None;
    ordinal_row.normalized_score = Some(0.3);
    ordinal_row.normalization_policy_hash = "ordinal-policy-hash".to_string();
    ordinal_row.diagnostics.clear();
    let rows = [numeric_row, binary_row, ordinal_row];

    let mut tx = pool.begin().await.unwrap();
    assert_eq!(
        evaluator_results::insert_evaluator_results_batch(&mut tx, &rows)
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        evaluator_results::insert_evaluator_results_batch(&mut tx, &rows)
            .await
            .unwrap(),
        0
    );
    tx.commit().await.unwrap();
    assert_history_protected(
        &pool,
        &[
            "DELETE FROM evaluator_results",
            "DELETE FROM evaluator_diagnostics",
            "UPDATE evaluator_diagnostics SET category='tampered'",
            "UPDATE evaluator_results SET binding_id='tampered'",
            "UPDATE evaluator_results SET publication_id='v1:'||repeat('cd',32)",
        ],
    )
    .await;

    for invalid in [
        None,
        Some("v1:bad".into()),
        Some(format!("v2:{}", "ab".repeat(32))),
        Some(format!("v1:{}", "AB".repeat(32))),
    ] {
        let error=sqlx::query("INSERT INTO evaluator_results SELECT (jsonb_populate_record(NULL::evaluator_results,to_jsonb(r)||jsonb_build_object('id',gen_random_uuid(),'binding_id','invalid','publication_id',$1::text))).* FROM evaluator_results r WHERE run_id=$2 LIMIT 1")
            .bind(&invalid).bind(seed.run_id).execute(&pool).await.unwrap_err();
        let db_error = error.as_database_error().unwrap();
        assert_eq!(
            db_error.code().as_deref(),
            Some(if invalid.is_some() { "23514" } else { "23502" })
        );
    }
    let mut conflicting = rows[0].clone();
    conflicting.publication_id = format!("v1:{}", "cd".repeat(32)).parse().unwrap();
    conflicting.diagnostics[0].diagnostic_index = 99;
    let mut tx = pool.begin().await.unwrap();
    let replay = evaluator_results::insert_evaluator_results_batch(&mut tx, &[conflicting]).await;
    assert!(
        replay
            .unwrap_err()
            .to_string()
            .contains("disagrees with frozen release")
    );
    let stray: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM evaluator_diagnostics WHERE run_id=$1 AND diagnostic_index=99",
    )
    .bind(seed.run_id)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(stray, 0);
    tx.rollback().await.unwrap();

    let persisted: (
        String,
        Option<String>,
        Option<f64>,
        Option<f64>,
        Option<String>,
        i64,
    ) = sqlx::query_as(
        r#"
        SELECT er.outcome::text, er.judgment::text, er.raw_numeric, er.normalized_score,
               er.raw_unit,
               COUNT(ed.id)::bigint
        FROM evaluator_results er
        LEFT JOIN evaluator_diagnostics ed
          ON ed.run_id = er.run_id AND ed.run_shard = er.run_shard
         AND ed.evaluator_result_id = er.id
        WHERE er.run_id = $1::uuid AND er.run_shard = $2 AND er.binding_id = $3 AND er.evaluator_ref='test/score:1.0.0' AND er.publication_id='v1:'||repeat('ab',32)
        GROUP BY er.outcome, er.judgment, er.raw_numeric, er.normalized_score, er.raw_unit
        "#,
    )
    .bind(seed.run_id)
    .bind(seed.run_shard)
    .bind("quality_score")
    .fetch_one(&pool)
    .await
    .unwrap();

    assert_eq!(
        persisted,
        (
            "completed".to_string(),
            Some("failed".to_string()),
            Some(0.2),
            Some(0.2),
            Some("ratio".to_string()),
            1
        )
    );

    let typed_raw = sqlx::query_as::<_, PersistedRawMeasurement>(
        r#"
        SELECT binding_id, raw_boolean, raw_numeric, raw_ordinal
        FROM evaluator_results
        WHERE run_id = $1::uuid AND run_shard = $2
        ORDER BY binding_id
        "#,
    )
    .bind(seed.run_id)
    .bind(seed.run_shard)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        typed_raw,
        vec![
            PersistedRawMeasurement {
                binding_id: "preference".to_string(),
                raw_boolean: None,
                raw_numeric: None,
                raw_ordinal: Some("tie".to_string()),
            },
            PersistedRawMeasurement {
                binding_id: "quality_score".to_string(),
                raw_boolean: None,
                raw_numeric: Some(0.2),
                raw_ordinal: None,
            },
            PersistedRawMeasurement {
                binding_id: "schema_valid".to_string(),
                raw_boolean: Some(true),
                raw_numeric: None,
                raw_ordinal: None,
            },
        ]
    );
}

async fn seed_running_attempt(
    pool: &PgPool,
    attempt_lease_seconds: i32,
    chunk_lease_seconds: i32,
) -> SeededAttempt {
    let dataset_id = Uuid::now_v7();
    let dataset_version_id = Uuid::now_v7();
    let run_id = Uuid::now_v7();
    let chunk_id = Uuid::now_v7();
    let execution_id = Uuid::now_v7();
    let attempt_id = Uuid::now_v7();
    let case_id = Uuid::now_v7();
    let worker_id = Uuid::now_v7();
    let queue_message_id = Uuid::now_v7();
    let run_shard = 0i16;

    sqlx::query(
        r#"
            INSERT INTO dataset_versions (dataset_version_id, dataset_id, dataset_version)
            VALUES ($1::uuid, $2::uuid, 'test')
            "#,
    )
    .bind(dataset_version_id)
    .bind(dataset_id)
    .execute(pool)
    .await
    .unwrap();

    sqlx::query(
        r#"
            INSERT INTO runs (
                id,
                run_key,
                dataset_id,
                dataset_version_id,
                dataset_version,
                evaluation_profile_id,
                evaluation_profile_version,
                profile_version_id,
                profile_hash,
                aggregation_policy_id,
                aggregation_policy_version,
                aggregation_policy_hash,
                agent_provider,
                agent_name,
                prompt_config_id,
                prompt_config_version,
                status,
                expected_execution_count,
                started_at,
                dispatched_at
            )
            VALUES (
                $1::uuid,
                $2,
                $3::uuid,
                $4::uuid,
                'test',
                'profile',
                '1.0.0',
                'profile-version',
                'profile-hash',
                'aggregation',
                '1.0.0',
                'aggregation-hash',
                'example',
                'agent',
                'prompt',
                '1.0.0',
                'running'::run_status,
                1,
                now(),
                now()
            )
            "#,
    )
    .bind(run_id)
    .bind(format!("run-{run_id}"))
    .bind(dataset_id)
    .bind(dataset_version_id)
    .execute(pool)
    .await
    .unwrap();

    sqlx::query(
        r#"
            INSERT INTO run_snapshots (
                run_id,
                run_shard,
                run_key,
                dataset_id,
                dataset_version_id,
                dataset_version,
                evaluation_profile_id,
                evaluation_profile_version,
                profile_version_id,
                profile_hash,
                aggregation_policy_id,
                aggregation_policy_version,
                aggregation_policy_hash,
                agent_provider,
                agent_name,
                prompt_config_id,
                prompt_config_version,
                expected_execution_count
            )
            VALUES (
                $1::uuid,
                $2,
                $3,
                $4::uuid,
                $5::uuid,
                'test',
                'profile',
                '1.0.0',
                'profile-version',
                'profile-hash',
                'aggregation',
                '1.0.0',
                'aggregation-hash',
                'example',
                'agent',
                'prompt',
                '1.0.0',
                1
            )
            "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .bind(format!("run-{run_id}"))
    .bind(dataset_id)
    .bind(dataset_version_id)
    .execute(pool)
    .await
    .unwrap();

    sqlx::query(
        r#"
            INSERT INTO local_shard_admissions (
                run_id, run_shard, database_alias, write_epoch, state
            )
            VALUES ($1::uuid, $2, 'primary', 1, 'open')
            "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .execute(pool)
    .await
    .unwrap();

    sqlx::query(
        r#"
            INSERT INTO run_chunks (
                id,
                run_id,
                run_shard,
                dataset_version_id,
                profile_group_id,
                ordinal_start,
                ordinal_end,
                status,
                lease_token,
                leased_until,
                dispatched_at
            )
            VALUES (
                $1::uuid,
                $2::uuid,
                $3,
                $4::uuid,
                'default',
                0,
                1,
                'leased',
                gen_random_uuid(),
                now() + ($5::int * interval '1 second'),
                now()
            )
            "#,
    )
    .bind(chunk_id)
    .bind(run_id)
    .bind(run_shard)
    .bind(dataset_version_id)
    .bind(chunk_lease_seconds)
    .execute(pool)
    .await
    .unwrap();

    let chunk = sqlx::query_as::<_, crate::models::run_chunk::RunChunk>(
        r#"
            SELECT
                1::bigint AS write_epoch, tenant_id, execution_control,
                id, run_id, run_shard, dataset_version_id, profile_group_id,
                ordinal_start, ordinal_end, status, lease_token, leased_until,
                created_at, updated_at
            FROM run_chunks
            WHERE run_id = $1::uuid
              AND run_shard = $2
              AND id = $3::uuid
            "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .bind(chunk_id)
    .fetch_one(pool)
    .await
    .unwrap();

    sqlx::query(
        r#"
            INSERT INTO executions (
                id,
                run_id,
                run_shard,
                chunk_id,
                case_id,
                case_hash,
                profile_group_id,
                task_type,
                evaluation_profile_id,
                evaluation_profile_version,
                expected_evaluator_count,
                status,
                current_attempt_no,
                started_at
            )
            VALUES (
                $1::uuid,
                $2::uuid,
                $3,
                $4::uuid,
                $5::uuid,
                'case-hash',
                'default',
                'classification',
                'profile',
                '1.0.0',
                0,
                'running'::execution_status,
                1,
                now()
            )
            "#,
    )
    .bind(execution_id)
    .bind(run_id)
    .bind(run_shard)
    .bind(chunk_id)
    .bind(case_id)
    .execute(pool)
    .await
    .unwrap();

    sqlx::query(
        r#"
            INSERT INTO execution_attempts (
                id,
                execution_id,
                run_id,
                run_shard,
                attempt_no,
                status,
                worker_id,
                worker_host,
                queue_message_id,
                broker_message_id,
                leased_until,
                heartbeat_at,
                started_at
            )
            VALUES (
                $1::uuid,
                $2::uuid,
                $3::uuid,
                $4,
                1,
                'running'::attempt_status,
                $5::uuid,
                'worker-a',
                $6::uuid,
                'broker-message',
                now() + ($7::int * interval '1 second'),
                now(),
                now()
            )
            "#,
    )
    .bind(attempt_id)
    .bind(execution_id)
    .bind(run_id)
    .bind(run_shard)
    .bind(worker_id)
    .bind(queue_message_id)
    .bind(attempt_lease_seconds)
    .execute(pool)
    .await
    .unwrap();

    sqlx::query(
        r#"
            UPDATE executions
            SET current_attempt_id = $4::uuid
            WHERE run_id = $1::uuid
              AND run_shard = $2
              AND id = $3::uuid
            "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .bind(execution_id)
    .bind(attempt_id)
    .execute(pool)
    .await
    .unwrap();

    SeededAttempt {
        storage: crate::response_storage::Storage::new(
            crate::blob_storage::test_store().await,
            chunk.tenant_id,
            run_id,
            run_shard,
            "d".repeat(64),
            "tests".into(),
        )
        .unwrap(),
        run_id,
        run_shard,
        chunk_id,
        chunk,
        case_id,
        execution_id,
        attempt_id,
        worker_id,
    }
}

async fn insert_passing_aggregate(pool: &PgPool, seed: &SeededAttempt) {
    sqlx::query(
        r#"
            INSERT INTO execution_aggregates (
                execution_id,
                run_id,
                run_shard,
                attempt_id,
                overall_status,
                evaluator_result_count
            )
            VALUES (
                $1::uuid,
                $2::uuid,
                $3,
                $4::uuid,
                'passed'::evaluation_status,
                0
            )
            "#,
    )
    .bind(seed.execution_id)
    .bind(seed.run_id)
    .bind(seed.run_shard)
    .bind(seed.attempt_id)
    .execute(pool)
    .await
    .unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx migration tests"]
async fn terminal_transition_rejects_expired_attempt_lease(pool: PgPool) {
    let seed = seed_running_attempt(&pool, -5, 120).await;
    insert_passing_aggregate(&pool, &seed).await;

    let result = finalize_execution_terminal_transitions(
        &pool,
        uuid::Uuid::nil(),
        seed.run_id,
        seed.run_shard,
        seed.worker_id,
        1,
        &[ExecutionTerminalTransition {
            http_policy_revisions: Default::default(),
            execution_id: seed.execution_id,
            attempt_id: seed.attempt_id,
            attempt_no: 1,
            completed: true,
            error_message: None,
            requires_worker_lease: true,
            agent_invocation: None,
            agent_failure: None,
            response_evidence: None,
        }],
    )
    .await;

    assert!(result.is_err());
    let status = sqlx::query_scalar::<_, String>(
        r#"
            SELECT status::text
            FROM execution_attempts
            WHERE run_id = $1::uuid
              AND run_shard = $2
              AND id = $3::uuid
            "#,
    )
    .bind(seed.run_id)
    .bind(seed.run_shard)
    .bind(seed.attempt_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    assert_eq!(status, "stale");
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx migration tests"]
async fn expired_chunk_recovery_stales_attempt_and_requeues_chunk(pool: PgPool) {
    let seed = seed_running_attempt(&pool, -5, -5).await;

    let outcome = run_dispatch::recover_expired_chunk_leases(&pool, 3, 10)
        .await
        .unwrap();

    assert_eq!(outcome.recovered_chunks, 1);
    assert_eq!(outcome.failed_chunks, 0);

    let (chunk_status, recovery_count) = sqlx::query_as::<_, (String, i32)>(
        r#"
            SELECT status, recovery_count
            FROM run_chunks
            WHERE run_id = $1::uuid
              AND run_shard = $2
              AND id = $3::uuid
            "#,
    )
    .bind(seed.run_id)
    .bind(seed.run_shard)
    .bind(seed.chunk_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(chunk_status, "pending");
    assert_eq!(recovery_count, 1);

    let attempt_status = sqlx::query_scalar::<_, String>(
        r#"
            SELECT status::text
            FROM execution_attempts
            WHERE run_id = $1::uuid
              AND run_shard = $2
              AND id = $3::uuid
            "#,
    )
    .bind(seed.run_id)
    .bind(seed.run_shard)
    .bind(seed.attempt_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(attempt_status, "stale");

    let requeued = sqlx::query_scalar::<_, i64>(
        r#"
            SELECT COUNT(*)::bigint
            FROM outbox_events
            WHERE event_type = 'run.chunk.ready'
              AND aggregate_id = $1::uuid
              AND dedupe_key = format(
                    'run:%s:chunk:%s:ready:recovery:%s',
                    $1::uuid,
                    $2::uuid,
                    1
                  )
            "#,
    )
    .bind(seed.run_id)
    .bind(seed.chunk_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(requeued, 1);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx migration tests"]
async fn recovery_skips_blocked_work_and_fences_late_results(pool: PgPool) {
    let moving = seed_running_attempt(&pool, -300, -300).await;
    let locked = seed_running_attempt(&pool, -200, -200).await;
    let seed = seed_running_attempt(&pool, -5, -5).await;
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text,$2::bigint))")
        .bind(moving.run_id)
        .bind(i64::from(moving.run_shard))
        .execute(&mut *blocker)
        .await
        .unwrap();
    sqlx::query("SELECT id FROM run_chunks WHERE run_id=$1 AND run_shard=$2 AND id=$3 FOR UPDATE")
        .bind(locked.run_id)
        .bind(locked.run_shard)
        .bind(locked.chunk_id)
        .execute(&mut *blocker)
        .await
        .unwrap();

    let recover = || {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            run_dispatch::recover_expired_chunk_leases(&pool, 3, 1),
        )
    };
    let first = recover().await.unwrap().unwrap();
    assert_eq!(
        first.recovered_chunks, 1,
        "old blocked work must leave room for recovery"
    );
    assert_eq!(first.failed_chunks, 0);
    assert_eq!(recover().await.unwrap().unwrap().recovered_chunks, 0);
    let states: Vec<(i64, String, i32)> = sqlx::query_as(
        "SELECT candidates.ordinal, c.status, c.recovery_count
         FROM unnest($1::uuid[]) WITH ORDINALITY candidates(id,ordinal)
         JOIN run_chunks c ON c.id=candidates.id ORDER BY candidates.ordinal",
    )
    .bind(&[moving.chunk_id, locked.chunk_id, seed.chunk_id][..])
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        states,
        vec![
            (1, "leased".into(), 0),
            (2, "leased".into(), 0),
            (3, "pending".into(), 1)
        ]
    );
    let events: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='run.chunk.ready'",
    )
    .bind(seed.run_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(events, 1);
    blocker.rollback().await.unwrap();
    assert_eq!(recover().await.unwrap().unwrap().recovered_chunks, 1);
    assert_eq!(recover().await.unwrap().unwrap().recovered_chunks, 1);
    assert_eq!(recover().await.unwrap().unwrap().recovered_chunks, 0);
    let completed = CompletedExecutionPersistence {
        execution_id: seed.execution_id,
        attempt_id: seed.attempt_id,
        attempt_no: 1,
        result_rows: Vec::new(),
        overall_status: "passed".to_string(),
        aggregate_score: Some(1.0),
        evaluator_result_count: 0,
        dimension_scores: json!({}),
        blocking_failures: json!([]),
        summary: json!({}),
    };

    let result =
        persist_completed_execution_results_batch(&pool, &seed.chunk, seed.worker_id, &[completed])
            .await;

    assert!(result.is_err(), "a recovered attempt no longer owns writes");
    let aggregate_count = sqlx::query_scalar::<_, i64>(
        r#"
            SELECT COUNT(*)::bigint
            FROM execution_aggregates
            WHERE run_id = $1::uuid
              AND run_shard = $2
              AND execution_id = $3::uuid
            "#,
    )
    .bind(seed.run_id)
    .bind(seed.run_shard)
    .bind(seed.execution_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(aggregate_count, 0);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx migration tests"]
async fn incomplete_required_evaluator_persists_error_without_score(pool: PgPool) {
    let seed = seed_running_attempt(&pool, 60, 120).await;
    let scored_evaluator_id = Uuid::now_v7();
    let errored_evaluator_id = Uuid::now_v7();
    let bindings = [
        AggregationBinding {
            binding_id: "scored".to_string(),
            required: true,
        },
        AggregationBinding {
            binding_id: "errored".to_string(),
            required: true,
        },
    ];
    let results = [
        AggregationResult {
            binding_id: "scored".to_string(),
            evaluator_id: scored_evaluator_id,
            publication_id: format!("v1:{}", "ab".repeat(32)).parse().unwrap(),
            binding_dimension: "quality".to_string(),
            status: EvaluationStatus::Passed,
            normalized_score: Some(1.0),
            blocking: false,
            binding_weight: 1.0,
            failure_category: None,
            reason: None,
        },
        AggregationResult {
            binding_id: "errored".to_string(),
            evaluator_id: errored_evaluator_id,
            publication_id: format!("v1:{}", "ab".repeat(32)).parse().unwrap(),
            binding_dimension: "quality".to_string(),
            status: EvaluationStatus::Error,
            normalized_score: None,
            blocking: false,
            binding_weight: 1.0,
            failure_category: Some("evaluator_runtime_error".to_string()),
            reason: Some("test error".to_string()),
        },
    ];
    let outcome = aggregate_results(
        &RunDefaults {
            max_attempts: 1,
            request_timeout_secs: 30,
            fail_on_any_blocking_failure: true,
            min_execution_score: 0.8,
        },
        &AggregationSettings {
            dimensions: [(
                "quality".to_string(),
                DimensionAggregation {
                    method: AggregationMethod::WeightedMean,
                    blocking: false,
                    weight: 1.0,
                },
            )]
            .into_iter()
            .collect(),
        },
        seed.attempt_id,
        &bindings,
        &results,
    );
    let completed = CompletedExecutionPersistence {
        execution_id: seed.execution_id,
        attempt_id: seed.attempt_id,
        attempt_no: 1,
        result_rows: Vec::new(),
        overall_status: outcome.overall_status,
        aggregate_score: outcome.aggregate_score,
        evaluator_result_count: i32::try_from(results.len()).unwrap(),
        dimension_scores: outcome.dimension_scores,
        blocking_failures: outcome.blocking_failures,
        summary: outcome.summary,
    };

    persist_completed_execution_results_batch(&pool, &seed.chunk, seed.worker_id, &[completed])
        .await
        .unwrap();

    let (overall_status, aggregate_score, dimension_scores, summary) =
        sqlx::query_as::<_, (String, Option<f64>, serde_json::Value, serde_json::Value)>(
            r#"
            SELECT overall_status::text, aggregate_score, dimension_scores, summary
            FROM execution_aggregates
            WHERE run_id = $1::uuid
              AND run_shard = $2
              AND execution_id = $3::uuid
            "#,
        )
        .bind(seed.run_id)
        .bind(seed.run_shard)
        .bind(seed.execution_id)
        .fetch_one(&pool)
        .await
        .unwrap();

    assert_eq!(overall_status, "error");
    assert_eq!(aggregate_score, None);
    assert_eq!(dimension_scores, json!({}));
    assert_eq!(summary["evaluator_completeness"]["required_error_count"], 1);
    assert_eq!(summary["evaluator_completeness"]["complete"], false);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx migration tests"]
async fn recovered_chunk_token_cannot_allocate_a_new_attempt(pool: PgPool) {
    let seed = seed_running_attempt(&pool, -5, -5).await;
    run_dispatch::recover_expired_chunk_leases(&pool, 3, 10)
        .await
        .unwrap();
    let mut profile = run_profile(vec![case_group(
        "default",
        "classification",
        vec!["sentiment"],
        "test/evaluator:1.0.0",
        AggregationMethod::WeightedMean,
    )]);
    profile.defaults.max_attempts = 2;
    let mut case = worker_case(None);
    case.case_id = seed.case_id;
    let plan = evaluation_plan_for_case(&profile, &case).unwrap();
    let lease = AttemptLeaseContext {
        worker_id: Uuid::now_v7(),
        worker_host: Some("worker-b".to_string()),
        queue_message_id: Uuid::now_v7(),
        broker_message_id: None,
        lease_seconds: 60,
    };

    let result = allocate_execution_attempts_for_cases(
        &pool,
        &seed.chunk,
        &lease,
        &profile,
        &fixture_catalog(),
        &[case],
        &[plan],
    )
    .await;

    assert!(result.is_err(), "a recovered chunk token must be stale");
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("no longer owns a live lease")
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx migration tests"]
async fn chunk_heartbeat_preserves_claim_token(pool: PgPool) {
    let seed = seed_running_attempt(&pool, 60, 60).await;
    let renewed =
        crate::db::workflows::chunk_processing::extend_chunk_lease(&pool, &seed.chunk, 120)
            .await
            .unwrap()
            .unwrap();

    assert_eq!(renewed.lease_token, seed.chunk.lease_token);
    assert!(renewed.leased_until > seed.chunk.leased_until);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn authentication_failure_is_terminal_before_attempt_budget_exhaustion(pool: PgPool) {
    let seed = seed_running_attempt(&pool, 120, 120).await;
    finalize_execution_terminal_transitions(
        &pool,
        uuid::Uuid::nil(),
        seed.run_id,
        seed.run_shard,
        seed.worker_id,
        3,
        &[ExecutionTerminalTransition {
            http_policy_revisions: Default::default(),
            execution_id: seed.execution_id,
            attempt_id: seed.attempt_id,
            attempt_no: 1,
            completed: false,
            error_message: Some(
                "agent invocation failed: agent HTTP request failed with status 401".into(),
            ),
            requires_worker_lease: true,
            agent_invocation: None,
            response_evidence: None,
            agent_failure: Some(crate::agent_client::failure::Failure::http(
                401,
                None,
                chrono::Utc::now(),
                600,
            )),
        }],
    )
    .await
    .unwrap();
    let (status, retry_after, score): (String, Option<chrono::DateTime<chrono::Utc>>, Option<f64>) = sqlx::query_as(
        "SELECT e.status::text, e.retry_after, a.aggregate_score FROM executions e LEFT JOIN execution_aggregates a ON a.run_id=e.run_id AND a.run_shard=e.run_shard AND a.execution_id=e.id WHERE e.id=$1"
    ).bind(seed.execution_id).fetch_one(&pool).await.unwrap();
    assert_eq!(status, "failed");
    assert!(retry_after.is_none());
    assert!(score.is_none(), "invocation failures are not zero scores");
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn agent_retry_policy_persists_not_before_and_preserves_budget_and_legacy_failures(
    pool: PgPool,
) {
    use crate::agent_client::failure::{
        Failure,
        Kind,
    };
    for (failure, max_attempts, expected) in [
        (
            Some(Failure::credential_unavailable()),
            3,
            "retry_scheduled",
        ),
        (Some(Failure::credential_unavailable()), 1, "failed"),
        (
            Some(Failure::terminal(
                Kind::Configuration,
                "credential binding unavailable",
            )),
            3,
            "failed",
        ),
        (
            Some(Failure::http(429, Some("120"), chrono::Utc::now(), 600)),
            3,
            "retry_scheduled",
        ),
        (
            Some(Failure::http(503, None, chrono::Utc::now(), 600)),
            1,
            "failed",
        ),
        (
            Some(Failure::terminal(Kind::BodyLimit, "oversized")),
            3,
            "failed",
        ),
        (
            Some(Failure::http(503, Some("601"), chrono::Utc::now(), 600)),
            3,
            "failed",
        ),
        (None, 3, "retry_scheduled"),
    ] {
        let seed = seed_running_attempt(&pool, 120, 120).await;
        let floor = failure.as_ref().and_then(|f| f.retry_not_before);
        let transition = ExecutionTerminalTransition {
            http_policy_revisions: std::collections::BTreeMap::from([(
                Uuid::nil(),
                "frozen-policy-revision".to_owned(),
            )]),
            execution_id: seed.execution_id,
            attempt_id: seed.attempt_id,
            attempt_no: 1,
            completed: false,
            error_message: Some("opaque diagnostic; do not classify this text".into()),
            requires_worker_lease: true,
            agent_invocation: None,
            response_evidence: None,
            agent_failure: failure.clone(),
        };
        finalize_execution_terminal_transitions(
            &pool,
            uuid::Uuid::nil(),
            seed.run_id,
            seed.run_shard,
            seed.worker_id,
            max_attempts,
            &[transition],
        )
        .await
        .unwrap();
        // Read persisted scheduling and diagnostics through another connection: no
        // worker-local timer or error object is needed for subsequent processing.
        let mut connection = pool.acquire().await.unwrap();
        let (status, retry_after, summary, attempt_status): (String, Option<chrono::DateTime<chrono::Utc>>, serde_json::Value, String) = sqlx::query_as(
            "SELECT e.status::text, e.retry_after, a.outcome_summary, a.status::text FROM executions e JOIN execution_attempts a ON a.run_id=e.run_id AND a.run_shard=e.run_shard AND a.id=e.current_attempt_id WHERE e.id=$1"
        ).bind(seed.execution_id).fetch_one(&mut *connection).await.unwrap();
        assert_eq!(
            summary["evaluator_http_policy_revisions"][Uuid::nil().to_string()],
            "frozen-policy-revision"
        );
        assert_eq!(status, expected);
        if let Some(floor) = floor {
            assert!(retry_after.unwrap() >= floor);
        }
        if let Some(failure) = failure {
            assert_eq!(
                summary["agent_failure"]["kind"],
                serde_json::to_value(failure.kind).unwrap()
            );
            assert_eq!(attempt_status, "failed_agent_call");
        } else {
            assert_eq!(attempt_status, "failed_evaluation");
            assert!(retry_after.is_some());
        }
        if expected == "failed" {
            assert!(retry_after.is_none());
            let (outcome, score): (String,Option<f64>) = sqlx::query_as("SELECT overall_status::text,aggregate_score FROM execution_aggregates WHERE execution_id=$1").bind(seed.execution_id).fetch_one(&pool).await.unwrap();
            assert_eq!(outcome, "error");
            assert!(score.is_none());
        }
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn invocation_diagnostics_use_existing_terminal_summary_for_every_outcome(pool: PgPool) {
    use crate::agent_client::{
        diagnostics::Observation,
        failure::{
            Failure,
            Kind,
        },
    };
    for (completed, agent_failed) in [(true, false), (false, true), (false, false)] {
        let seed = seed_running_attempt(&pool, 120, 120).await;
        if completed {
            insert_passing_aggregate(&pool, &seed).await;
        }
        let mut observation = Observation::new(
            seed.run_id,
            seed.execution_id,
            seed.attempt_id,
            "https://example.com/?secret=canary",
        );
        observation.data.http_status = Some(if agent_failed { 503 } else { 200 });
        observation.data.latency_ms = Some(12);
        let diagnostics = observation.finish(agent_failed.then_some(Kind::HttpStatus));
        sqlx::query("UPDATE execution_attempts SET outcome_summary = '{\"existing\":true}'::jsonb WHERE id=$1").bind(seed.attempt_id).execute(&pool).await.unwrap();
        finalize_execution_terminal_transitions(
            &pool,
            uuid::Uuid::nil(),
            seed.run_id,
            seed.run_shard,
            seed.worker_id,
            2,
            &[ExecutionTerminalTransition {
                http_policy_revisions: Default::default(),
                execution_id: seed.execution_id,
                attempt_id: seed.attempt_id,
                attempt_no: 1,
                completed,
                error_message: (!completed).then(|| "safe error".into()),
                requires_worker_lease: true,
                agent_invocation: Some(diagnostics.clone()),
                response_evidence: None,
                agent_failure: agent_failed
                    .then(|| Failure::http(503, None, chrono::Utc::now(), 600)),
            }],
        )
        .await
        .unwrap();
        let summary: serde_json::Value =
            sqlx::query_scalar("SELECT outcome_summary FROM execution_attempts WHERE id=$1")
                .bind(seed.attempt_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(summary["existing"], true);
        assert_eq!(
            summary["agent_invocation"],
            serde_json::to_value(diagnostics).unwrap()
        );
        assert_eq!(summary.get("agent_failure").is_some(), agent_failed);
        assert!(!summary.to_string().contains("canary"));
    }
}

#[path = "postgres_tests/query_probe.rs"]
mod query_probe;

async fn statement_counts(pool: &PgPool) -> std::collections::BTreeMap<String, i64> {
    sqlx::query_as::<_, (String,i64)>(r#"/* evidence_measure */
        SELECT CASE
            WHEN upper(ltrim(query)) LIKE 'SELECT%' THEN 'read'
            WHEN upper(ltrim(query)) LIKE 'WITH%' THEN 'mixed'
            WHEN upper(ltrim(query)) LIKE 'BEGIN%' OR upper(ltrim(query)) LIKE 'COMMIT%' OR upper(ltrim(query)) LIKE 'ROLLBACK%' THEN 'transaction'
            WHEN upper(ltrim(query)) LIKE 'INSERT%' OR upper(ltrim(query)) LIKE 'UPDATE%' OR upper(ltrim(query)) LIKE 'DELETE%' THEN 'dml'
            ELSE 'other' END AS category, sum(calls)::bigint
        FROM pg_stat_statements
        WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
          AND query NOT LIKE '/* evidence_measure */%'
          -- Match client submissions even when the server also tracks trigger SQL.
          AND toplevel
        GROUP BY 1
    "#).fetch_all(pool).await.unwrap().into_iter().collect()
}

async fn evidence_for_seed(
    pool: &PgPool,
    seed: &SeededAttempt,
    mode: crate::contracts::run::PersistenceMode,
) -> crate::contracts::response_retention::RetainedResponse {
    let mut packet = crate::contracts::response_retention::tests::packet(
        seed.run_id,
        seed.execution_id,
        seed.attempt_id,
        mode,
    );
    if !packet.payload().is_empty() {
        seed.storage
            .publish(pool, &seed.chunk, &mut [&mut packet])
            .await
            .unwrap();
    }
    bind_evidence_snapshot(pool, seed, &packet).await;
    packet
}

async fn bind_evidence_snapshot(
    pool: &PgPool,
    seed: &SeededAttempt,
    packet: &crate::contracts::response_retention::RetainedResponse,
) {
    let metadata = packet.metadata_json().unwrap();
    sqlx::query("UPDATE executions SET case_hash=$4 WHERE run_id=$1 AND run_shard=$2 AND id=$3")
        .bind(seed.run_id)
        .bind(seed.run_shard)
        .bind(seed.execution_id)
        .bind(metadata["provenance"]["case_hash"].as_str().unwrap())
        .execute(pool)
        .await
        .unwrap();
    crate::db::test_support::rewrite_fixture(pool,"run_snapshots",sqlx::query("UPDATE run_snapshots SET profile_hash=$3, config_snapshot=$4 WHERE run_id=$1 AND run_shard=$2").bind(seed.run_id).bind(seed.run_shard).bind(metadata["provenance"]["profile_hash"].as_str().unwrap()).bind(json!({"storage_binding_hash":"d".repeat(64),"run_plan":{"storage_alias":"tests"},"execution_plan_hash":metadata["provenance"]["execution_plan_hash"],"response_policy":{"retention":metadata["retention"],"configuration_hash":metadata["configuration_hash"]}}))).await.unwrap();
}

fn terminal(seed: &SeededAttempt) -> ExecutionTerminalTransition {
    ExecutionTerminalTransition {
        http_policy_revisions: Default::default(),
        execution_id: seed.execution_id,
        attempt_id: seed.attempt_id,
        attempt_no: 1,
        completed: false,
        error_message: Some("controlled evaluator failure".into()),
        requires_worker_lease: true,
        agent_invocation: None,
        agent_failure: None,
        response_evidence: None,
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL; pg_stat_statements adds server observations"]
async fn attempt_transition_query_observations(pool: PgPool) {
    let preload: String = sqlx::query_scalar("SHOW shared_preload_libraries")
        .fetch_one(&pool)
        .await
        .unwrap();
    let server_counts = preload.contains("pg_stat_statements");
    if server_counts {
        sqlx::query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
            .execute(&pool)
            .await
            .unwrap();
    }
    for (completed, max_attempts) in [(true, 1), (false, 1), (false, 3)] {
        for retention in ["absent", "full", "summary"] {
            let seed = seed_running_attempt(&pool, 120, 120).await;
            let mut transition = terminal(&seed);
            transition.completed = completed;
            if completed {
                let result = CompletedExecutionPersistence {
                    execution_id: seed.execution_id,
                    attempt_id: seed.attempt_id,
                    attempt_no: 1,
                    result_rows: Vec::new(),
                    overall_status: "passed".into(),
                    aggregate_score: Some(1.0),
                    evaluator_result_count: 0,
                    dimension_scores: json!({}),
                    blocking_failures: json!([]),
                    summary: json!({}),
                };
                persist_completed_execution_results_batch(
                    &pool,
                    &seed.chunk,
                    seed.worker_id,
                    &[result],
                )
                .await
                .unwrap();
            }
            if retention != "absent" {
                transition.response_evidence = Some(
                    evidence_for_seed(
                        &pool,
                        &seed,
                        if retention == "full" {
                            crate::contracts::run::PersistenceMode::Full
                        } else {
                            crate::contracts::run::PersistenceMode::Summary
                        },
                    )
                    .await,
                );
            }
            let probe = query_probe::Probe::new(&pool).await;
            let before = if server_counts {
                statement_counts(&pool).await
            } else {
                Default::default()
            };
            let wal_before: String = sqlx::query_scalar(
                "/* evidence_measure */ SELECT pg_current_wal_insert_lsn()::text",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            let counter_epoch = if server_counts {
                Some(sqlx::query_as::<_, (i64, String)>("/* evidence_measure */ SELECT dealloc::bigint, stats_reset::text FROM pg_stat_statements_info").fetch_one(&pool).await.unwrap())
            } else {
                None
            };
            probe.start();
            finalize_execution_terminal_transitions(
                &probe.pool,
                uuid::Uuid::nil(),
                seed.run_id,
                seed.run_shard,
                seed.worker_id,
                max_attempts,
                &[transition],
            )
            .await
            .unwrap();
            let (round_trips, bytes) = probe.stop();
            let wal_bytes:i64=sqlx::query_scalar("/* evidence_measure */ SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint").bind(&wal_before).fetch_one(&pool).await.unwrap();
            if let Some(epoch) = counter_epoch {
                let observed = sqlx::query_as::<_, (i64, String)>("/* evidence_measure */ SELECT dealloc::bigint, stats_reset::text FROM pg_stat_statements_info").fetch_one(&pool).await.unwrap();
                assert_eq!(
                    observed, epoch,
                    "invalid statement measurement: statistics reset or entries evicted; rerun on an isolated server"
                );
            }
            let after = if server_counts {
                statement_counts(&pool).await
            } else {
                Default::default()
            };
            let delta = after
                .into_iter()
                .map(|(key, count)| {
                    let old = before.get(&key).copied().unwrap_or(0);
                    (key, count - old)
                })
                .filter(|(_, count)| *count != 0)
                .collect::<std::collections::BTreeMap<_, _>>();
            assert_eq!(
                round_trips, 7,
                "combined scope/fence submission preserves the measured cold exchange budget"
            );
            if server_counts {
                assert_eq!(
                    delta,
                    [
                        ("read".into(), 2),
                        ("mixed".into(), 1),
                        ("other".into(), 4),
                        ("transaction".into(), 2)
                    ]
                    .into()
                );
            }
            let status: String = sqlx::query_scalar(
                "SELECT status::text FROM executions WHERE run_id=$1 AND run_shard=$2 AND id=$3",
            )
            .bind(seed.run_id)
            .bind(seed.run_shard)
            .bind(seed.execution_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                status,
                if completed {
                    "completed"
                } else if max_attempts == 1 {
                    "failed"
                } else {
                    "retry_scheduled"
                }
            );
            let stored = crate::db::tables::execution_attempts::select_response_evidence(
                &pool,
                &seed.storage,
                seed.execution_id,
                seed.attempt_id,
            )
            .await
            .unwrap();
            assert_eq!(stored.is_some(), retention != "absent");
            let payload_bytes = stored
                .as_ref()
                .map(|packet| packet.payload().len())
                .unwrap_or(0);
            if let Some(packet) = stored {
                if retention == "full" {
                    assert_eq!(packet.reconstruct().unwrap().items.unwrap().len(), 1);
                } else {
                    assert!(packet.reconstruct().is_err());
                }
            }
            println!(
                "response-retention-query-observation {}",
                json!({"completed":completed,"retention":retention,"max_attempts":max_attempts,"execution_statements":delta,"server_counts_available":server_counts,"control_statements":0,"round_trips":round_trips,"client_protocol_bytes":bytes,"retained_payload_bytes":payload_bytes,"wal_bytes":wal_bytes})
            );
            probe.close().await;
        }
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL"]
async fn retained_response_rejects_stale_or_mismatched_evidence_and_survives_destructive_writes(
    pool: PgPool,
) {
    let seed = seed_running_attempt(&pool, 120, 120).await;
    let packet =
        evidence_for_seed(&pool, &seed, crate::contracts::run::PersistenceMode::Full).await;
    let mut transition = terminal(&seed);
    transition.response_evidence = Some(packet.clone());
    assert!(
        finalize_execution_terminal_transitions(
            &pool,
            uuid::Uuid::nil(),
            seed.run_id,
            seed.run_shard,
            Uuid::now_v7(),
            1,
            &[transition.clone()]
        )
        .await
        .is_err()
    );
    assert!(
        crate::db::tables::execution_attempts::select_response_evidence(
            &pool,
            &seed.storage,
            seed.execution_id,
            seed.attempt_id
        )
        .await
        .unwrap()
        .is_none()
    );
    let retired: String = sqlx::query_scalar(
        "SELECT status::text FROM execution_attempts WHERE run_id=$1 AND run_shard=$2 AND id=$3",
    )
    .bind(seed.run_id)
    .bind(seed.run_shard)
    .bind(seed.attempt_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        retired, "stale",
        "existing wrong-worker retirement is preserved"
    );
    let seed = seed_running_attempt(&pool, 120, 120).await;
    let packet =
        evidence_for_seed(&pool, &seed, crate::contracts::run::PersistenceMode::Full).await;
    let mut transition = terminal(&seed);
    transition.response_evidence = Some(packet.clone());
    sqlx::query("UPDATE executions SET case_hash='wrong' WHERE id=$1")
        .bind(seed.execution_id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        finalize_execution_terminal_transitions(
            &pool,
            uuid::Uuid::nil(),
            seed.run_id,
            seed.run_shard,
            seed.worker_id,
            1,
            &[transition.clone()]
        )
        .await
        .is_err()
    );
    evidence_for_seed(&pool, &seed, crate::contracts::run::PersistenceMode::Full).await;
    for field in [
        "{storage_binding_hash}",
        "{run_plan,storage_alias}",
        "{response_policy,retention}",
        "{response_policy,configuration_hash}",
    ] {
        crate::db::test_support::rewrite_fixture(&pool,"run_snapshots",sqlx::query("UPDATE run_snapshots SET config_snapshot=jsonb_set(config_snapshot, $3::text[], '\"wrong\"'::jsonb) WHERE run_id=$1 AND run_shard=$2")
            .bind(seed.run_id).bind(seed.run_shard).bind(field)).await.unwrap();
        assert!(
            finalize_execution_terminal_transitions(
                &pool,
                uuid::Uuid::nil(),
                seed.run_id,
                seed.run_shard,
                seed.worker_id,
                1,
                &[transition.clone()]
            )
            .await
            .is_err()
        );
        evidence_for_seed(&pool, &seed, crate::contracts::run::PersistenceMode::Full).await;
    }
    finalize_execution_terminal_transitions(
        &pool,
        uuid::Uuid::nil(),
        seed.run_id,
        seed.run_shard,
        seed.worker_id,
        1,
        &[transition.clone()],
    )
    .await
    .unwrap();
    assert!(
        finalize_execution_terminal_transitions(
            &pool,
            uuid::Uuid::nil(),
            seed.run_id,
            seed.run_shard,
            seed.worker_id,
            1,
            &[transition]
        )
        .await
        .is_err()
    );
    let restored = crate::db::tables::execution_attempts::select_response_evidence(
        &pool,
        &seed.storage,
        seed.execution_id,
        seed.attempt_id,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        restored.metadata_json().unwrap(),
        packet.metadata_json().unwrap()
    );
    assert!(!restored.payload().is_empty());
    assert!(
        crate::db::tables::execution_attempts::select_response_evidence(
            &pool,
            &seed.storage,
            Uuid::now_v7(),
            seed.attempt_id
        )
        .await
        .unwrap()
        .is_none()
    );
    sqlx::query(r#"INSERT INTO run_scorecards(run_id,schema_version,aggregation_policy_hash,shard_count,passed,scorecard) VALUES ($1,1,'hash',1,true,'{"gates":[]}')"#)
        .bind(seed.run_id).execute(&pool).await.unwrap();
    sqlx::query("UPDATE runs SET status='completed' WHERE id=$1")
        .bind(seed.run_id)
        .execute(&pool)
        .await
        .unwrap();
    assert_history_protected(
        &pool,
        &[
            "UPDATE runs SET status='pending' WHERE status='completed'",
            "UPDATE runs SET summary='{\"tampered\":true}' WHERE status='completed'",
            "DELETE FROM dataset_versions",
            "DELETE FROM run_snapshots",
            "UPDATE run_chunks SET profile_group_id='tampered'",
            "UPDATE execution_attempts SET attempt_no=attempt_no+100",
            "UPDATE execution_attempts SET status='running' WHERE status='failed_evaluation'",
            "TRUNCATE runs CASCADE",
            "ALTER TABLE runs DISABLE TRIGGER retain_record",
            "TRUNCATE evaluator_diagnostics_p000",
            "DELETE FROM runs",
            "DELETE FROM executions",
            "DELETE FROM execution_attempts",
            "UPDATE execution_attempts SET response_evidence=NULL",
            "UPDATE executions SET status='pending'",
            "UPDATE run_scorecards SET passed=false",
            "TRUNCATE run_scorecards",
        ],
    )
    .await;
    let retained = crate::db::tables::execution_attempts::select_response_evidence(
        &pool,
        &seed.storage,
        seed.execution_id,
        seed.attempt_id,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(retained.payload(), restored.payload());
}

#[cfg(feature = "evaluator-abi-fixtures")]
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL and built evaluator ABI fixtures"]
async fn persisted_response_replays_through_wasm_without_agent_io(pool: PgPool) {
    use crate::{
        context::wasm::{
            Config,
            Wasm,
        },
        contracts::evaluator::{
            EvaluatorInput,
            EvaluatorOutcome,
            Measurement,
        },
        evaluator_abi::{
            PreparedEvaluator,
            current_identity,
        },
    };
    let seed = seed_running_attempt(&pool, 120, 120).await;
    let packet =
        evidence_for_seed(&pool, &seed, crate::contracts::run::PersistenceMode::Full).await;
    let wasm = std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../target/wasm32-wasip2/release/sentiment_basic_en.wasm"),
    )
    .unwrap();
    let runtime = Wasm::new(Config {
        timeout_ms: 0,
        ..Default::default()
    })
    .unwrap();
    let evaluator = PreparedEvaluator::compile(&runtime, &wasm, &current_identity()).unwrap();
    let evaluate = |response: crate::contracts::response_retention::RetainedResponse| {
        let mapped = response.reconstruct().unwrap();
        let mut input:EvaluatorInput=serde_json::from_value(json!({"run_id":seed.run_id.to_string(),"execution_id":seed.execution_id.to_string(),"attempt_id":seed.attempt_id.to_string(),"case":{"id":"case","task_type":"classification","input":{"text":"excellent"}},"actual":{},"evaluator_config":{}})).unwrap();
        input.actual.captured_body = Some(mapped.original.clone());
        input.actual.mapping = Some(std::sync::Arc::new(Ok(mapped)));
        evaluator.execute(&runtime, input).unwrap()
    };
    let before = evaluate(seed.storage.read(packet.clone()).await.unwrap());
    assert!(
        matches!(&before.outcome,EvaluatorOutcome::Completed(Measurement::Ordinal {value}) if value == "neutral")
    );
    let mut transition = terminal(&seed);
    transition.response_evidence = Some(packet);
    finalize_execution_terminal_transitions(
        &pool,
        uuid::Uuid::nil(),
        seed.run_id,
        seed.run_shard,
        seed.worker_id,
        1,
        &[transition],
    )
    .await
    .unwrap();
    let restored = crate::db::tables::execution_attempts::select_response_evidence(
        &pool,
        &seed.storage,
        seed.execution_id,
        seed.attempt_id,
    )
    .await
    .unwrap()
    .unwrap();
    let replayed = evaluate(restored);
    assert_eq!(
        serde_json::to_value(before.outcome).unwrap(),
        serde_json::to_value(replayed.outcome).unwrap()
    );
}

#[path = "postgres_tests/chunk_cost.rs"]
mod chunk_cost;

#[path = "postgres_tests/worker_scope.rs"]
mod worker_scope;

#[path = "postgres_tests/deferred.rs"]
mod deferred;

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn response_upload_cleanup_is_exact_after_rollback_and_commit(
    pool: PgPool,
) -> anyhow::Result<()> {
    use crate::{
        contracts::run::PersistenceMode,
        response_storage::{
            Storage,
            sweep,
        },
    };
    let mut seed = seed_running_attempt(&pool, 120, 120).await;
    let store = crate::blob_storage::test_store().await;
    let tenant = seed.chunk.tenant_id;
    let binding = "d".repeat(64);
    seed.storage = Storage::new(
        store.clone(),
        tenant,
        seed.run_id,
        seed.run_shard,
        binding.clone(),
        "tests".into(),
    )?;
    let abandoned = evidence_for_seed(&pool, &seed, PersistenceMode::Full).await;
    let committed = evidence_for_seed(&pool, &seed, PersistenceMode::Full).await;
    assert_ne!(
        abandoned.location().unwrap().object.key,
        committed.location().unwrap().object.key
    );
    let mut transition = terminal(&seed);
    transition.response_evidence = Some(committed.clone());
    let settle = || {
        finalize_execution_terminal_transitions(
            &pool,
            tenant,
            seed.run_id,
            seed.run_shard,
            seed.worker_id,
            1,
            std::slice::from_ref(&transition),
        )
    };
    // A commit-time error must restore both the reservation and the attempt.
    sqlx::raw_sql("CREATE FUNCTION abort_upload() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'abort upload'; END $$;
        CREATE CONSTRAINT TRIGGER abort_upload AFTER DELETE ON response_uploads DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION abort_upload()").execute(&pool).await?;
    assert!(
        settle()
            .await
            .unwrap_err()
            .to_string()
            .contains("abort upload")
    );
    sqlx::raw_sql("DROP TRIGGER abort_upload ON response_uploads")
        .execute(&pool)
        .await?;
    let count =
        || sqlx::query_scalar::<_, i64>("SELECT count(*) FROM response_uploads").fetch_one(&pool);
    assert_eq!(count().await?, 2);
    let cancel = tokio_util::sync::CancellationToken::new();
    let cleanup = |owner| sweep(&pool, owner, &binding, "tests", store.as_ref(), 1, &cancel);
    let age = || {
        sqlx::query("UPDATE response_uploads SET eligible_at=now()-interval '1 minute'")
            .execute(&pool)
    };
    age().await?;
    assert_eq!(cleanup(tenant).await?, 0);
    settle().await?;
    // The worker can lose the acknowledgement. A known committed key
    // cannot be reintroduced through either insert or update.
    let id = committed.location().unwrap().upload_id;
    assert!(sqlx::query("INSERT INTO response_uploads SELECT $1,tenant_id,run_id,run_shard,chunk_id,lease_token,write_epoch,binding,digest,byte_count,eligible_at,NULL FROM response_uploads")
        .bind(id).execute(&pool).await.unwrap_err().to_string().contains("issued by the database"));
    assert!(
        sqlx::query("UPDATE response_uploads SET upload_id=$1")
            .bind(id)
            .execute(&pool)
            .await
            .is_err()
    );
    assert_eq!(count().await?, 1);
    sqlx::query("UPDATE run_chunks SET lease_token=gen_random_uuid() WHERE id=$1")
        .bind(seed.chunk.id)
        .execute(&pool)
        .await?;
    age().await?;
    assert_eq!(cleanup(Uuid::now_v7()).await?, 0);
    assert_eq!(
        sweep(
            &pool,
            tenant,
            &"b".repeat(64),
            "tests",
            store.as_ref(),
            1,
            &cancel
        )
        .await?,
        0
    );
    let stopped = tokio_util::sync::CancellationToken::new();
    stopped.cancel();
    assert!(
        sweep(
            &pool,
            tenant,
            &binding,
            "tests",
            store.as_ref(),
            1,
            &stopped
        )
        .await
        .is_err()
    );
    assert!(seed.storage.read(abandoned.clone()).await.is_ok());
    let (left, right) = tokio::join!(cleanup(tenant), cleanup(tenant));
    assert_eq!(left? + right?, 1);
    assert!(seed.storage.read(abandoned).await.is_err());
    assert!(seed.storage.read(committed).await.is_ok());
    assert_eq!(count().await?, 0);
    assert_eq!(cleanup(tenant).await?, 0);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn response_upload_cleanup_fences_late_settlement_and_resumes(
    pool: PgPool,
) -> anyhow::Result<()> {
    use crate::{
        contracts::run::PersistenceMode,
        response_storage::{
            Storage,
            sweep,
        },
    };
    let mut seed = seed_running_attempt(&pool, 120, 120).await;
    let tenant = seed.chunk.tenant_id;
    let binding = "d".repeat(64);
    let store = crate::blob_storage::test_store().await;
    seed.storage = Storage::new(
        store.clone(),
        tenant,
        seed.run_id,
        seed.run_shard,
        binding.clone(),
        "tests".into(),
    )?;
    let retained = evidence_for_seed(&pool, &seed, PersistenceMode::Full).await;
    let mut transition = terminal(&seed);
    transition.response_evidence = Some(retained.clone());
    // Model cancellation after claiming cleanup but before the delete.
    sqlx::query("UPDATE response_uploads SET cleanup_token=gen_random_uuid()")
        .execute(&pool)
        .await?;
    assert!(
        finalize_execution_terminal_transitions(
            &pool,
            tenant,
            seed.run_id,
            seed.run_shard,
            seed.worker_id,
            1,
            &[transition]
        )
        .await
        .is_err()
    );
    assert!(sqlx::query_scalar::<_,bool>("SELECT status='running' AND response_evidence IS NULL FROM execution_attempts WHERE id=$1")
        .bind(seed.attempt_id).fetch_one(&pool).await?);
    let cancel = tokio_util::sync::CancellationToken::new();
    let cleanup = || sweep(&pool, tenant, &binding, "tests", store.as_ref(), 1, &cancel);
    assert_eq!(cleanup().await?, 0);
    assert!(
        sqlx::query("UPDATE response_uploads SET cleanup_token=NULL")
            .execute(&pool)
            .await
            .is_err()
    );
    // Deletion succeeded, but acknowledgement was lost.
    store
        .remove_owned(
            &retained.location().unwrap().object,
            crate::blob_storage::Budget::standard(),
            &cancel,
        )
        .await?;
    sqlx::query("UPDATE response_uploads SET eligible_at=now()-interval '1 minute'")
        .execute(&pool)
        .await?;
    assert_eq!(cleanup().await?, 1);
    assert_eq!(cleanup().await?, 0);
    let mut pending = crate::contracts::response_retention::tests::packet(
        seed.run_id,
        seed.execution_id,
        seed.attempt_id,
        PersistenceMode::Full,
    );
    for field in ["write_epoch", "lease_token", "expiry"] {
        let mut chunk = seed.chunk.clone();
        match field {
            "write_epoch" => chunk.write_epoch += 1,
            "lease_token" => chunk.lease_token = Some(Uuid::now_v7()),
            _ => {
                sqlx::query("UPDATE run_chunks SET leased_until=now()-interval '1 minute'")
                    .execute(&pool)
                    .await?;
            }
        }
        assert!(
            seed.storage
                .publish(&pool, &chunk, &mut [&mut pending])
                .await
                .is_err()
        );
        assert!(pending.location().is_none());
    }
    Ok(())
}

async fn assert_history_protected(pool: &PgPool, statements: &[&'static str]) {
    let mut allowed = Vec::new();
    for &statement in statements {
        // A transactional role and rollback isolate each probe, even before protection.
        let mut tx = pool.begin().await.unwrap();
        let role = format!("record_{}", Uuid::now_v7().simple());
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE ROLE {role}; GRANT USAGE ON SCHEMA public TO {role};
             GRANT SELECT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public TO {role};
             SET LOCAL ROLE {role}; SET LOCAL vigilo.move_claim='forged'"
        )))
        .execute(&mut *tx)
        .await
        .unwrap();
        match sqlx::query(statement).execute(&mut *tx).await {
            Ok(_) => allowed.push(statement),
            Err(e) => assert!(
                matches!(
                    e.as_database_error().and_then(|e| e.code()).as_deref(),
                    Some("42501" | "23503")
                ),
                "{statement}: {e}"
            ),
        }
        tx.rollback().await.unwrap();
    }
    assert!(
        allowed.is_empty(),
        "destructive writes succeeded: {allowed:?}"
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn cleanup_refuses_pack_with_a_committed_member(pool: PgPool) -> anyhow::Result<()> {
    use crate::{
        contracts::run::PersistenceMode,
        response_storage::{
            Storage,
            sweep,
        },
    };
    let mut seed = seed_running_attempt(&pool, 120, 120).await;
    let tenant = seed.chunk.tenant_id;
    let binding = "d".repeat(64);
    let store = crate::blob_storage::test_store().await;
    seed.storage = Storage::new(
        store.clone(),
        tenant,
        seed.run_id,
        seed.run_shard,
        binding.clone(),
        "tests".into(),
    )?;
    let retained = evidence_for_seed(&pool, &seed, PersistenceMode::Full).await;
    // Model inconsistent ownership after recovery. Even one durable member
    // protects the entire object, regardless of the cleanup token.
    sqlx::query("UPDATE execution_attempts SET response_evidence=$2 WHERE id=$1")
        .bind(seed.attempt_id)
        .bind(retained.settlement_metadata(tenant, seed.run_shard)?)
        .execute(&pool)
        .await?;
    sqlx::query("UPDATE response_uploads SET eligible_at=now()-interval '1 minute', cleanup_token=gen_random_uuid()").execute(&pool).await?;
    let cancel = tokio_util::sync::CancellationToken::new();
    assert!(
        sweep(&pool, tenant, &binding, "tests", store.as_ref(), 1, &cancel)
            .await
            .is_err()
    );
    assert!(seed.storage.read(retained).await.is_ok());
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT eligible_at > now() FROM response_uploads")
            .fetch_one(&pool)
            .await?
    );
    Ok(())
}
