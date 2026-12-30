//! Restricted worker batch allocation, evidence, transitions and pooled reuse.
use std::time::Duration;

use futures_util::FutureExt;
use sqlx::{
    Postgres,
    Transaction,
    postgres::PgPoolOptions,
};

use super::{
    super::{
        renew_chunk_and_attempt_leases,
        summarize_chunk_execution_state,
    },
    *,
};
use crate::{
    db::workflows::run_shard_summary::test_support::record_queries,
    models::run_chunk::RunChunk,
};

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn worker_batches_preserve_verified_owner_and_atomic_results(pool: PgPool) {
    let tenant = Uuid::now_v7();
    let owned = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(move |c, _| {
            Box::pin(async move {
                sqlx::query("SELECT set_config('vigilo.tenant_id',$1,false)")
                    .bind(tenant.to_string())
                    .execute(c)
                    .await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let mut seed = seed_running_attempt(&owned, 120, 120).await;
    sqlx::query("UPDATE executions SET status='retry_scheduled',retry_after=now()-interval '1 second' WHERE id=$1").bind(seed.execution_id).execute(&owned).await.unwrap();
    sqlx::query("UPDATE execution_attempts SET leased_until=now()-interval '1 second' WHERE id=$1")
        .bind(seed.attempt_id)
        .execute(&owned)
        .await
        .unwrap();
    owned.close().await;
    let role = format!("worker_batch_{}", Uuid::now_v7().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'fixture'; GRANT USAGE ON SCHEMA public TO {role};"
    )))
    .execute(&pool)
    .await
    .unwrap();
    for table in [
        "run_snapshots",
        "local_shard_admissions",
        "run_chunks",
        "executions",
        "execution_attempts",
        "response_uploads",
        "evaluator_results",
        "evaluator_diagnostics",
        "execution_aggregates",
        "shard_move_captures",
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY; CREATE POLICY work ON {table} TO {role} USING(tenant_id=NULLIF(current_setting('vigilo.tenant_id',true),'')::uuid AND run_id=NULLIF(current_setting('vigilo.run_id',true),'')::uuid AND current_setting('vigilo.actor_id',true)='' AND COALESCE(current_setting('vigilo.run_batch',true),'')=''); GRANT SELECT,INSERT,UPDATE ON {table} TO {role};"))).execute(&pool).await.unwrap();
    }
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "GRANT DELETE ON response_uploads TO {role}"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let restricted=sqlx::postgres::PgPoolOptions::new().max_connections(1)
        .after_connect(|c,_|Box::pin(async move {sqlx::query("SELECT set_config('vigilo.tenant_id','',false),set_config('vigilo.run_id','',false),set_config('vigilo.actor_id','',false),set_config('vigilo.run_batch','',false)").execute(c).await?;Ok(())}))
        .connect_with(pool.connect_options().as_ref().clone().username(&role).password("fixture")).await.unwrap();
    let result = std::panic::AssertUnwindSafe(async {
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
            worker_id: seed.worker_id,
            worker_host: None,
            queue_message_id: Uuid::now_v7(),
            broker_message_id: None,
            lease_seconds: 120,
        };
        let (allocated, calls) = record_queries(allocate_execution_attempts_for_cases(
            &restricted,
            &seed.chunk,
            &lease,
            &profile, &fixture_catalog(),
            &[case],
            &[plan],
        ))
        .await;
        let allocated = allocated.unwrap();
        assert_eq!(allocated.len(), 1);
        assert!(allocated[0].should_process);
        assert_eq!(
            calls
                .iter()
                .filter(|s| s.contains("SET LOCAL vigilo.tenant_id"))
                .count(),
            1
        );
        seed.execution_id = allocated[0].execution_id;
        seed.attempt_id = allocated[0].attempt_id.unwrap();
        assert_eq!(
            renew(&restricted, &seed).await.unwrap().unwrap().1,
            1
        );
        let mut wrong = seed.chunk.clone();
        wrong.tenant_id = Uuid::now_v7();
        assert!(
            renew_chunk_and_attempt_leases(
                &restricted,
                &wrong,
                seed.worker_id,
                LEASE_SECONDS,
                LEASE_SECONDS,
            )
            .await
            .unwrap()
            .is_none()
        );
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
        let completed = CompletedExecutionPersistence {
            execution_id: seed.execution_id,
            attempt_id: seed.attempt_id,
            attempt_no: allocated[0].attempt_no,
            result_rows: vec![numeric_row],
            overall_status: "passed".into(),
            aggregate_score: Some(0.2),
            evaluator_result_count: 1,
            dimension_scores: json!({}),
            blocking_failures: json!([]),
            summary: json!({}),
        };
        assert!(
            persist_completed_execution_results_batch(
                &restricted,
                &wrong,
                seed.worker_id,
                std::slice::from_ref(&completed)
            )
            .await
            .is_err()
        );
        sqlx::raw_sql("CREATE FUNCTION worker_batch_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected batch failure'; END $$; CREATE TRIGGER worker_batch_failure BEFORE INSERT ON execution_aggregates FOR EACH ROW EXECUTE FUNCTION worker_batch_failure();").execute(&pool).await.unwrap();
        let error=persist_completed_execution_results_batch(&restricted,&seed.chunk,seed.worker_id,std::slice::from_ref(&completed)).await.unwrap_err();
        assert!(error.to_string().contains("injected batch failure"));
        assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM evaluator_results WHERE attempt_id=$1").bind(seed.attempt_id).fetch_one(&pool).await.unwrap(),0);
        sqlx::raw_sql("DROP TRIGGER worker_batch_failure ON execution_aggregates; DROP FUNCTION worker_batch_failure();").execute(&pool).await.unwrap();
        persist_completed_execution_results_batch(
            &restricted,
            &seed.chunk,
            seed.worker_id,
            &[completed],
        )
        .await
        .unwrap();
        let mut transition = terminal(&seed);
        transition.attempt_no = allocated[0].attempt_no;
        transition.completed = true;
        transition.error_message = None;
        assert!(
            finalize_execution_terminal_transitions(
                &restricted,
                Uuid::now_v7(),
                seed.run_id,
                seed.run_shard,
                seed.worker_id,
                2,
                std::slice::from_ref(&transition)
            )
            .await
            .is_err()
        );
        finalize_execution_terminal_transitions(
            &restricted,
            tenant,
            seed.run_id,
            seed.run_shard,
            seed.worker_id,
            2,
            &[transition],
        )
        .await
        .unwrap();
        assert_eq!(
            summarize_chunk_execution_state(
                &restricted,
                tenant,
                seed.run_id,
                seed.run_shard,
                &[seed.case_id]
            )
            .await
            .unwrap()
            .open_execution_count,
            0
        );
        for table in [
            "executions",
            "execution_attempts",
            "evaluator_results",
            "evaluator_diagnostics",
            "execution_aggregates",
        ] {
            assert!(
                sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
                    "SELECT count(*) FROM {table} WHERE tenant_id=$1 AND run_id=$2"
                )))
                .bind(tenant)
                .bind(seed.run_id)
                .fetch_one(&pool)
                .await
                .unwrap()
                    > 0,
                "{table}"
            );
            assert_eq!(
                sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
                    .fetch_one(&restricted)
                    .await
                    .unwrap(),
                0
            );
        }
    })
    .catch_unwind()
    .await;
    restricted.close().await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role}; DROP ROLE {role};"
    )))
    .execute(&pool)
    .await
    .unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

const LEASE_SECONDS: i32 = 120;
const LOCK_WAIT: Duration = Duration::from_secs(8);

async fn renew(pool: &PgPool, seed: &SeededAttempt) -> anyhow::Result<Option<(RunChunk, u64)>> {
    renew_chunk_and_attempt_leases(
        pool,
        &seed.chunk,
        seed.worker_id,
        LEASE_SECONDS,
        LEASE_SECONDS,
    )
    .await
}

async fn add_running_case(pool: &PgPool, chunk: RunChunk, worker_id: Uuid) -> SeededAttempt {
    let profile = run_profile(vec![case_group(
        "default",
        "classification",
        vec!["sentiment"],
        "test/evaluator:1.0.0",
        AggregationMethod::WeightedMean,
    )]);
    let mut case = worker_case(None);
    case.case_id = Uuid::now_v7();
    case.case_ordinal = 1;
    let plan = evaluation_plan_for_case(&profile, &case).unwrap();
    let lease = AttemptLeaseContext {
        worker_id,
        worker_host: None,
        queue_message_id: Uuid::now_v7(),
        broker_message_id: None,
        lease_seconds: LEASE_SECONDS,
    };
    let allocated = allocate_execution_attempts_for_cases(
        pool,
        &chunk,
        &lease,
        &profile,
        &fixture_catalog(),
        &[case],
        &[plan],
    )
    .await
    .unwrap();
    assert_eq!(allocated[0].attempt_no, 1);
    SeededAttempt {
        storage: crate::response_storage::Storage::new(
            crate::blob_storage::test_store().await,
            chunk.tenant_id,
            chunk.run_id,
            chunk.run_shard,
            "d".repeat(64),
            "tests".into(),
        )
        .unwrap(),
        run_id: chunk.run_id,
        run_shard: chunk.run_shard,
        chunk_id: chunk.id,
        chunk,
        case_id: allocated[0].case_id,
        execution_id: allocated[0].execution_id,
        attempt_id: allocated[0].attempt_id.unwrap(),
        worker_id,
    }
}

async fn settle(
    pool: &PgPool,
    seed: &SeededAttempt,
    cases: &[&SeededAttempt],
) -> anyhow::Result<()> {
    let transitions = cases
        .iter()
        .map(|case| {
            let mut transition = terminal(case);
            transition.completed = true;
            transition.error_message = None;
            transition
        })
        .collect::<Vec<_>>();
    finalize_execution_terminal_transitions(
        pool,
        seed.chunk.tenant_id,
        seed.run_id,
        seed.run_shard,
        seed.worker_id,
        1,
        &transitions,
    )
    .await
}

async fn assert_original_attempts_completed(pool: &PgPool, cases: &[&SeededAttempt]) {
    let run = cases[0];
    let actual: Vec<(Uuid, Uuid, bool)> = sqlx::query_as(
        "SELECT e.case_id, a.id,
                e.current_attempt_id IS NOT DISTINCT FROM a.id
                AND e.current_attempt_no=1 AND a.attempt_no=1
                AND e.status='completed' AND a.status='completed'
         FROM executions e JOIN execution_attempts a
           ON (e.run_id, e.run_shard, e.id) = (a.run_id, a.run_shard, a.execution_id)
         WHERE e.run_id=$1 AND e.run_shard=$2 AND e.chunk_id=$3 ORDER BY e.case_id",
    )
    .bind(run.run_id)
    .bind(run.run_shard)
    .bind(run.chunk_id)
    .fetch_all(pool)
    .await
    .unwrap();
    let mut expected = cases
        .iter()
        .map(|case| (case.case_id, case.attempt_id, true))
        .collect::<Vec<_>>();
    expected.sort_unstable_by_key(|state| state.0);
    assert_eq!(actual, expected);
}

async fn session(pool: &PgPool) -> (PgPool, i32) {
    let session = PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::raw_sql("SET statement_timeout='15s'; SET deadlock_timeout='100ms';")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let pid = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&session)
        .await
        .unwrap();
    (session, pid)
}

async fn wait_until_blocked(pool: &PgPool, waiter: i32, blocker: i32) {
    tokio::time::timeout(LOCK_WAIT, async {
        loop {
            let waiting: bool = sqlx::query_scalar("SELECT $2::int = ANY(pg_blocking_pids($1))")
                .bind(waiter)
                .bind(blocker)
                .fetch_one(pool)
                .await
                .unwrap();
            if waiting {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("session {waiter} did not wait behind session {blocker}"));
}

async fn hold_attempt_barrier(pool: &PgPool) -> (Transaction<'static, Postgres>, i32) {
    let mut gate = pool.begin().await.unwrap();
    let gate_pid =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM pg_advisory_xact_lock(-1608, 0)")
            .fetch_one(&mut *gate)
            .await
            .unwrap();
    (gate, gate_pid)
}

fn sqlstate(error: &anyhow::Error) -> Option<std::borrow::Cow<'_, str>> {
    error
        .downcast_ref::<sqlx::Error>()?
        .as_database_error()?
        .code()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn heartbeat_and_terminal_settlement_complete_on_the_original_attempts(pool: PgPool) {
    let mut first = seed_running_attempt(&pool, 60, 60).await;
    crate::db::test_support::rewrite_fixture(
        &pool,
        "run_chunks",
        sqlx::query("UPDATE run_chunks SET ordinal_end=2 WHERE id=$1").bind(first.chunk_id),
    )
    .await
    .unwrap();
    first.chunk.ordinal_end = 2;
    let second = add_running_case(&pool, first.chunk.clone(), first.worker_id).await;
    let cases = [&first, &second];
    for case in cases {
        insert_passing_aggregate(&pool, case).await;
    }

    // A BEFORE ROW update trigger runs with the attempt tuple already locked.
    // Announce which row the heartbeat locked first, then wait for the test gate.
    // Pin settlement's opposite attempt order after its real chunk lock so the
    // interleaving does not depend on PostgreSQL's chosen join or scan plan.
    sqlx::raw_sql(
        r#"
        CREATE FUNCTION pause_heartbeat() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock(hashtextextended(OLD.id::text, -1608));
            PERFORM pg_advisory_xact_lock(-1608, 0);
            RETURN NEW;
        END $$;
        CREATE TRIGGER pause_heartbeat BEFORE UPDATE OF heartbeat_at ON execution_attempts
            FOR EACH ROW EXECUTE FUNCTION pause_heartbeat();

        CREATE FUNCTION order_settlement() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM 1 FROM execution_attempts
            WHERE run_id=current_setting('vigilo.run_id')::uuid
              AND id=current_setting('vigilo_test.settle_first')::uuid
            FOR NO KEY UPDATE;
            RETURN NULL;
        END $$;
        CREATE TRIGGER order_settlement BEFORE UPDATE OF completed_at ON execution_attempts
            FOR EACH STATEMENT EXECUTE FUNCTION order_settlement();
        "#,
    )
    .execute(&pool)
    .await
    .unwrap();

    let (heartbeat, heartbeat_pid) = session(&pool).await;
    let (settlement, settlement_pid) = session(&pool).await;
    let (gate, gate_pid) = hold_attempt_barrier(&pool).await;
    let settle_second = async {
        wait_until_blocked(&pool, heartbeat_pid, gate_pid).await;
        let available: Uuid = sqlx::query_scalar(
            "SELECT id FROM unnest($1::uuid[]) AS candidate(id)
             WHERE pg_try_advisory_xact_lock(hashtextextended(id::text, -1608))",
        )
        .bind([first.attempt_id, second.attempt_id])
        .fetch_one(&pool)
        .await
        .unwrap();
        sqlx::query("SELECT set_config('vigilo_test.settle_first', $1, false)")
            .bind(available.to_string())
            .execute(&settlement)
            .await
            .unwrap();
        settle(&settlement, &first, &cases).await
    };
    let release_gate = async {
        wait_until_blocked(&pool, settlement_pid, heartbeat_pid).await;
        gate.commit().await.unwrap();
    };
    let (renewed, settled, ()) =
        tokio::join!(renew(&heartbeat, &first), settle_second, release_gate);
    assert!(
        renewed.is_ok() && settled.is_ok(),
        "heartbeat {renewed:?} (SQLSTATE {:?}); settlement {settled:?} (SQLSTATE {:?})",
        renewed.as_ref().err().and_then(sqlstate),
        settled.as_ref().err().and_then(sqlstate)
    );
    assert_eq!(renewed.unwrap().unwrap().1, 2);
    assert_original_attempts_completed(&pool, &cases).await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn heartbeat_waits_for_settlement_and_skips_completed_attempts(pool: PgPool) {
    let seed = seed_running_attempt(&pool, 60, 60).await;
    insert_passing_aggregate(&pool, &seed).await;
    sqlx::raw_sql(
        r#"
        CREATE FUNCTION pause_settlement() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock(-1608, 0);
            RETURN NULL;
        END $$;
        CREATE TRIGGER pause_settlement BEFORE UPDATE OF completed_at ON execution_attempts
            FOR EACH STATEMENT EXECUTE FUNCTION pause_settlement();
        "#,
    )
    .execute(&pool)
    .await
    .unwrap();
    let (heartbeat, heartbeat_pid) = session(&pool).await;
    let (settlement, settlement_pid) = session(&pool).await;
    let (gate, gate_pid) = hold_attempt_barrier(&pool).await;
    let cases = [&seed];
    let renew_second = async {
        wait_until_blocked(&pool, settlement_pid, gate_pid).await;
        renew(&heartbeat, &seed).await
    };
    let release_gate = async {
        wait_until_blocked(&pool, heartbeat_pid, settlement_pid).await;
        gate.commit().await.unwrap();
    };
    let (settled, renewed, ()) = tokio::join!(
        settle(&settlement, &seed, &cases),
        renew_second,
        release_gate
    );
    settled.unwrap();
    assert_eq!(renewed.unwrap().unwrap().1, 0);
    assert_original_attempts_completed(&pool, &cases).await;
}

async fn lease_rows(pool: &PgPool, seed: &SeededAttempt) -> (serde_json::Value, serde_json::Value) {
    sqlx::query_as(
        "SELECT to_jsonb(c), (
            SELECT jsonb_agg(to_jsonb(a) ORDER BY a.id)
            FROM executions e JOIN execution_attempts a
              ON (e.run_id, e.run_shard, e.id) = (a.run_id, a.run_shard, a.execution_id)
            WHERE (e.run_id, e.run_shard, e.chunk_id) = (c.run_id, c.run_shard, c.id)
         ) FROM run_chunks c WHERE c.run_id=$1 AND c.run_shard=$2 AND c.id=$3",
    )
    .bind(seed.run_id)
    .bind(seed.run_shard)
    .bind(seed.chunk_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn heartbeat_leaves_leases_unchanged_after_losing_authority(pool: PgPool) {
    for (case, change) in [
        (
            "expired lease",
            "UPDATE run_chunks SET leased_until=now()-interval '1 second' WHERE run_id=$1",
        ),
        (
            "replaced claim token",
            "UPDATE run_chunks SET lease_token=gen_random_uuid() WHERE run_id=$1",
        ),
        (
            "changed placement write epoch",
            "UPDATE local_shard_admissions SET write_epoch=write_epoch+1 WHERE run_id=$1",
        ),
    ] {
        let seed = seed_running_attempt(&pool, 60, 60).await;
        sqlx::query(change)
            .bind(seed.run_id)
            .execute(&pool)
            .await
            .unwrap();
        let before = lease_rows(&pool, &seed).await;
        assert!(renew(&pool, &seed).await.unwrap().is_none(), "{case}");
        assert_eq!(lease_rows(&pool, &seed).await, before, "{case}");
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn failed_attempt_renewal_rolls_back_the_chunk_lease(pool: PgPool) {
    let seed = seed_running_attempt(&pool, 60, 60).await;
    sqlx::raw_sql(
        r#"
        CREATE FUNCTION fail_attempt_renewal() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'injected attempt renewal failure';
        END $$;
        CREATE TRIGGER fail_attempt_renewal BEFORE UPDATE OF heartbeat_at ON execution_attempts
            FOR EACH ROW EXECUTE FUNCTION fail_attempt_renewal();
        "#,
    )
    .execute(&pool)
    .await
    .unwrap();
    let before = lease_rows(&pool, &seed).await;
    let error = renew(&pool, &seed).await.unwrap_err();
    assert_eq!(sqlstate(&error).as_deref(), Some("P0001"));
    assert!(
        error
            .to_string()
            .contains("injected attempt renewal failure")
    );
    assert_eq!(lease_rows(&pool, &seed).await, before);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn heartbeat_on_another_chunk_proceeds_while_the_first_chunk_is_locked(pool: PgPool) {
    let first = seed_running_attempt(&pool, 60, 60).await;
    let sibling = sqlx::query_as::<_, RunChunk>(
        "INSERT INTO run_chunks (tenant_id, id, run_id, run_shard, dataset_version_id, profile_group_id,
                ordinal_start, ordinal_end, status, lease_token, leased_until)
         SELECT tenant_id, gen_random_uuid(), run_id, run_shard, dataset_version_id, profile_group_id,
                1, 2, 'leased', gen_random_uuid(), leased_until
         FROM run_chunks WHERE id=$1 RETURNING *, $2::bigint AS write_epoch",
    )
    .bind(first.chunk_id)
    .bind(first.chunk.write_epoch)
    .fetch_one(&pool)
    .await
    .unwrap();
    let sibling = add_running_case(&pool, sibling, first.worker_id).await;

    let (heartbeat, heartbeat_pid) = session(&pool).await;
    let mut lock = pool.begin().await.unwrap();
    let blocker_pid =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM run_chunks WHERE id=$1 FOR UPDATE")
            .bind(first.chunk_id)
            .fetch_one(&mut *lock)
            .await
            .unwrap();
    let renew_sibling = async {
        wait_until_blocked(&pool, heartbeat_pid, blocker_pid).await;
        let renewal = tokio::time::timeout(LOCK_WAIT, renew(&pool, &sibling))
            .await
            .expect("heartbeat on the same shard but a different chunk was blocked")
            .unwrap()
            .unwrap();
        assert_eq!(renewal.1, 1);
        lock.commit().await.unwrap();
    };
    let (renewed, ()) = tokio::join!(renew(&heartbeat, &first), renew_sibling);
    assert_eq!(renewed.unwrap().unwrap().1, 1);
}
