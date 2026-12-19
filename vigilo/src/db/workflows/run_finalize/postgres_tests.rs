// PostgreSQL-backed workflow scenarios and fixtures.

use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    tests::terminal_summary,
    *,
};

#[derive(sqlx::FromRow)]
struct PersistedRun {
    status: String,
    gate_status: String,
    expected_execution_count: i32,
    terminal_execution_count: i32,
    passed_execution_count: i32,
    failed_execution_count: i32,
    errored_execution_count: i32,
    summary: Value,
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn finalization_rejects_missing_frozen_plan(pool: PgPool) {
    let run = Uuid::now_v7();
    let owner = Uuid::now_v7();
    seed_run(&pool, run, Uuid::now_v7(), Uuid::now_v7(), "finalizing").await;
    seed_dispatch_cursor(&pool, run, 0, "drained").await;
    set_finalization_lease(&pool, run, owner, "60 seconds").await;
    crate::db::test_support::rewrite_fixture(&pool,"runs",sqlx::query("UPDATE runs SET expected_execution_count=1,config_snapshot=config_snapshot-'settlement_plan' WHERE id=$1")
        .bind(run)).await.unwrap();
    assert!(
        finalize_claimed_run_from_summaries(
            &pool,
            Uuid::nil(),
            run,
            owner,
            "aggregation-hash",
            &[terminal_summary(run, 0, "completed")]
        )
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='run.completed'")
        .bind(run).fetch_one(&pool).await.unwrap(), 0);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx finalization tests"]
async fn finalize_claimed_run_from_summaries_combines_terminal_shards(pool: PgPool) {
    let run_id = Uuid::now_v7();
    let coordinator_id = Uuid::now_v7();
    let dataset_id = Uuid::now_v7();
    let dataset_version_id = Uuid::now_v7();

    seed_run(&pool, run_id, dataset_id, dataset_version_id, "finalizing").await;
    set_finalization_lease(&pool, run_id, coordinator_id, "60 seconds").await;
    seed_dispatch_cursor(&pool, run_id, 3, "drained").await;
    seed_dispatch_cursor(&pool, run_id, 7, "drained").await;

    let mut first_summary = terminal_summary(run_id, 3, "completed");
    first_summary.expected_execution_count = 2;
    first_summary.execution_count = 2;
    first_summary.aggregate_count = 2;
    first_summary.terminal_execution_count = 2;
    first_summary.passed_execution_count = 2;

    let mut second_summary = terminal_summary(run_id, 7, "failed");
    second_summary.failed_execution_count = 1;

    crate::db::test_support::rewrite_fixture(&pool,"runs",sqlx::query("UPDATE runs SET config_snapshot=jsonb_set(config_snapshot,'{settlement_plan,shards,3,case_count}','2') WHERE id=$1")
        .bind(run_id)).await.unwrap();
    let summaries = vec![first_summary, second_summary];

    let finalized = finalize_claimed_run_from_summaries(
        &pool,
        Uuid::nil(),
        run_id,
        coordinator_id,
        "aggregation-hash",
        &summaries,
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(finalized.id, run_id);
    assert_eq!(finalized.gate_status, "fail");
    assert_eq!(finalized.terminal_execution_count, 3);
    assert_eq!(finalized.passed_execution_count, 2);
    assert_eq!(finalized.failed_execution_count, 1);
    assert_eq!(finalized.errored_execution_count, 0);

    let row = sqlx::query_as::<_, PersistedRun>(
        r#"
            SELECT
                status::text AS status,
                gate_status::text AS gate_status,
                expected_execution_count,
                terminal_execution_count,
                passed_execution_count,
                failed_execution_count,
                errored_execution_count,
                summary
            FROM runs
            WHERE id = $1::uuid
            "#,
    )
    .bind(run_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    assert_eq!(row.status, "completed");
    assert_eq!(row.gate_status, "fail");
    assert_eq!(row.expected_execution_count, 3);
    assert_eq!(row.terminal_execution_count, 3);
    assert_eq!(row.passed_execution_count, 2);
    assert_eq!(row.failed_execution_count, 1);
    assert_eq!(row.errored_execution_count, 0);
    assert_eq!(row.summary["shard_summary_count"], Value::from(2));
    assert_eq!(row.summary["coverage_complete"], Value::from(true));

    let (policy_hash, shard_count, scorecard_passed) =
        sqlx::query_as::<_, (String, i32, bool)>(
            "SELECT aggregation_policy_hash, shard_count, passed FROM run_scorecards WHERE run_id = $1::uuid",
        )
        .bind(run_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(policy_hash, "aggregation-hash");
    assert_eq!(shard_count, 2);
    assert!(scorecard_passed);

    let cursor_status = sqlx::query_scalar::<_, String>(
        r#"
            SELECT status
            FROM run_shard_dispatch_cursors
            WHERE run_id = $1::uuid
              AND run_shard = 3
            "#,
    )
    .bind(run_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(cursor_status, "drained");

    let events = sqlx::query_scalar::<_, Value>(
        "SELECT payload FROM outbox_events WHERE aggregate_id=$1 AND event_type='run.completed'",
    )
    .bind(run_id)
    .fetch_all(&pool)
    .await
    .unwrap();
    let [payload] = events.as_slice() else {
        panic!("expected one completion event, got {events:?}");
    };
    assert_eq!(payload["schema_version"], 1);
    assert_eq!(payload["tenant_id"], Uuid::nil().to_string());
    assert_eq!(payload["run_id"], run_id.to_string());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx finalization tests"]
async fn finalize_claimed_run_from_summaries_waits_for_running_summary(pool: PgPool) {
    let run_id = Uuid::now_v7();
    let coordinator_id = Uuid::now_v7();
    let dataset_id = Uuid::now_v7();
    let dataset_version_id = Uuid::now_v7();

    seed_run(&pool, run_id, dataset_id, dataset_version_id, "finalizing").await;
    set_finalization_lease(&pool, run_id, coordinator_id, "60 seconds").await;
    let mut summary = terminal_summary(run_id, 3, "running");
    summary.expected_execution_count = 2;
    summary.terminal_execution_count = 1;
    let summaries = vec![summary];

    let finalized = finalize_claimed_run_from_summaries(
        &pool,
        Uuid::nil(),
        run_id,
        coordinator_id,
        "aggregation-hash",
        &summaries,
    )
    .await
    .unwrap();

    assert!(finalized.is_none());

    let status = sqlx::query_scalar::<_, String>(
        r#"
            SELECT status::text
            FROM runs
            WHERE id = $1::uuid
            "#,
    )
    .bind(run_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(status, "finalizing");
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx finalization tests"]
async fn stale_or_expired_finalization_owner_cannot_commit(pool: PgPool) {
    let run_id = Uuid::now_v7();
    let stale_coordinator_id = Uuid::now_v7();
    let current_coordinator_id = Uuid::now_v7();

    seed_run(&pool, run_id, Uuid::now_v7(), Uuid::now_v7(), "finalizing").await;
    set_finalization_lease(&pool, run_id, current_coordinator_id, "60 seconds").await;
    seed_dispatch_cursor(&pool, run_id, 0, "drained").await;
    sqlx::query("UPDATE runs SET expected_execution_count = 1 WHERE id = $1")
        .bind(run_id)
        .execute(&pool)
        .await
        .unwrap();
    let summaries = [terminal_summary(run_id, 0, "completed")];

    let finalized = finalize_claimed_run_from_summaries(
        &pool,
        Uuid::nil(),
        run_id,
        stale_coordinator_id,
        "aggregation-hash",
        &summaries,
    )
    .await
    .unwrap();

    assert!(finalized.is_none());
    set_finalization_lease(&pool, run_id, stale_coordinator_id, "-1 second").await;
    let expired = finalize_claimed_run_from_summaries(
        &pool,
        Uuid::nil(),
        run_id,
        stale_coordinator_id,
        "aggregation-hash",
        &summaries,
    )
    .await
    .unwrap();
    assert!(expired.is_none());

    let status =
        sqlx::query_scalar::<_, String>("SELECT status::text FROM runs WHERE id = $1::uuid")
            .bind(run_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(status, "finalizing");
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn finalization_rechecks_lease_after_waiting_for_run_lock(pool: PgPool) {
    use std::time::Duration;

    let run = Uuid::now_v7();
    let owner = Uuid::now_v7();
    seed_run(&pool, run, Uuid::now_v7(), Uuid::now_v7(), "finalizing").await;
    seed_dispatch_cursor(&pool, run, 0, "drained").await;
    sqlx::query("UPDATE runs SET expected_execution_count=1 WHERE id=$1")
        .bind(run)
        .execute(&pool)
        .await
        .unwrap();
    set_finalization_lease(&pool, run, owner, "4 seconds").await;
    let summaries = [terminal_summary(run, 0, "completed")];

    let mut blocker = pool.begin().await.unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid() FROM runs WHERE id=$1 FOR UPDATE")
        .bind(run)
        .fetch_one(&mut *blocker)
        .await
        .unwrap();

    let (old, ()) = tokio::time::timeout(Duration::from_secs(15), async {
        let release = async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
                     AND $1=ANY(pg_blocking_pids(pid)))",
                )
                .bind(pid)
                .fetch_one(&pool)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            sqlx::query(
                "SELECT pg_sleep(GREATEST(0, EXTRACT(EPOCH FROM coordinator_leased_until
                   - clock_timestamp()))::double precision + 0.01) FROM runs WHERE id=$1",
            )
            .bind(run)
            .execute(&mut *blocker)
            .await
            .unwrap();
            blocker.commit().await.unwrap();
        };
        tokio::join!(
            finalize_claimed_run_from_summaries(
                &pool,
                Uuid::nil(),
                run,
                owner,
                "aggregation-hash",
                &summaries,
            ),
            release
        )
    })
    .await
    .expect("finalization must queue behind the held run lock");
    assert!(
        old.unwrap().is_none(),
        "expired owner finalized after waiting"
    );

    let replacement = Uuid::now_v7();
    assert!(
        claim_finalization_candidate(&pool, run, replacement, 60)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        finalize_claimed_run_from_summaries(
            &pool,
            Uuid::nil(),
            run,
            replacement,
            "aggregation-hash",
            &summaries,
        )
        .await
        .unwrap()
        .is_some()
    );
    let effects: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM run_scorecards WHERE run_id=$1),
                (SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='run.completed')",
    )
    .bind(run)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(effects, (1, 1));
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx finalization tests"]
async fn select_finalization_candidate_backlog_matches_control_cursor_gate(pool: PgPool) {
    let ready_run_id = Uuid::now_v7();
    let open_run_id = Uuid::now_v7();
    let leased_run_id = Uuid::now_v7();

    seed_run(
        &pool,
        ready_run_id,
        Uuid::now_v7(),
        Uuid::now_v7(),
        "running",
    )
    .await;
    seed_dispatch_cursor(&pool, ready_run_id, 3, "drained").await;

    seed_run(
        &pool,
        open_run_id,
        Uuid::now_v7(),
        Uuid::now_v7(),
        "running",
    )
    .await;
    seed_dispatch_cursor(&pool, open_run_id, 5, "open").await;

    seed_run(
        &pool,
        leased_run_id,
        Uuid::now_v7(),
        Uuid::now_v7(),
        "finalizing",
    )
    .await;
    seed_dispatch_cursor(&pool, leased_run_id, 7, "drained").await;
    sqlx::query(
        r#"
            UPDATE runs
            SET coordinator_leased_until = now() + interval '60 seconds'
            WHERE id = $1::uuid
            "#,
    )
    .bind(leased_run_id)
    .execute(&pool)
    .await
    .unwrap();

    let backlog = select_finalization_candidate_backlog(&pool).await.unwrap();

    assert_eq!(backlog.candidate_count, 1);
    assert!(backlog.oldest_candidate_lag_seconds.unwrap() >= 0);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for sqlx finalization tests"]
async fn checked_finalization_candidate_rotates_behind_unchecked_candidate(pool: PgPool) {
    let older_run_id = Uuid::now_v7();
    let newer_run_id = Uuid::now_v7();

    for run_id in [older_run_id, newer_run_id] {
        seed_run(&pool, run_id, Uuid::now_v7(), Uuid::now_v7(), "running").await;
        seed_dispatch_cursor(&pool, run_id, 0, "drained").await;
    }

    sqlx::query(
        r#"
            UPDATE runs
            SET coordinator_heartbeat_at = CASE id
                WHEN $1::uuid THEN now() - interval '2 hours'
                WHEN $2::uuid THEN now() - interval '1 hour'
            END
            WHERE id IN ($1::uuid, $2::uuid)
            "#,
    )
    .bind(older_run_id)
    .bind(newer_run_id)
    .execute(&pool)
    .await
    .unwrap();

    let selected = select_next_finalization_candidate(&pool, &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(selected.id, older_run_id);

    assert!(
        mark_finalization_candidate_checked(&pool, Uuid::nil(), older_run_id)
            .await
            .unwrap()
    );

    let rotated = select_next_finalization_candidate(&pool, &[])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rotated.id, newer_run_id);

    let excluded = select_next_finalization_candidate(&pool, &[newer_run_id])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(excluded.id, older_run_id);
}

async fn seed_run(
    pool: &PgPool,
    run_id: Uuid,
    dataset_id: Uuid,
    dataset_version_id: Uuid,
    status: &str,
) {
    sqlx::query(
        r#"
            INSERT INTO dataset_versions (dataset_version_id, dataset_id, dataset_version)
            VALUES ($1::uuid, $2::uuid, 'dataset')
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
                expected_execution_count
            )
            VALUES (
                $1::uuid,
                $2,
                $3::uuid,
                $4::uuid,
                'dataset',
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
                $5::run_status,
                3
            )
            "#,
    )
    .bind(run_id)
    .bind(format!("run-{run_id}"))
    .bind(dataset_id)
    .bind(dataset_version_id)
    .bind(status)
    .execute(pool)
    .await
    .unwrap();
}

async fn seed_dispatch_cursor(pool: &PgPool, run_id: Uuid, run_shard: i16, status: &str) {
    crate::db::test_support::rewrite_fixture(pool,"runs",sqlx::query("UPDATE runs SET config_snapshot=jsonb_set(config_snapshot,'{settlement_plan}',jsonb_build_object('version',1,'shards',COALESCE(config_snapshot #> '{settlement_plan,shards}','{}'::jsonb) || jsonb_build_object($2::text,jsonb_build_object('hash',$3::text,'case_count',1,'chunk_count',1)))) WHERE id=$1")
        .bind(run_id).bind(run_shard.to_string()).bind(format!("planned-{run_shard}"))).await.unwrap();
    sqlx::query("INSERT INTO shard_placements (run_id,run_shard,database_alias,status) VALUES ($1,$2,'primary','active')")
        .bind(run_id).bind(run_shard).execute(pool).await.unwrap();
    sqlx::query(
        r#"
            INSERT INTO run_shard_dispatch_cursors (run_id, run_shard, status)
            VALUES ($1::uuid, $2, $3)
            "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .bind(status)
    .execute(pool)
    .await
    .unwrap();
}

async fn set_finalization_lease(
    pool: &PgPool,
    run_id: Uuid,
    coordinator_id: Uuid,
    lease_interval: &str,
) {
    sqlx::query(
        r#"
            UPDATE runs
            SET coordinator_id = $2::uuid,
                coordinator_leased_until = now() + $3::text::interval
            WHERE id = $1::uuid
            "#,
    )
    .bind(run_id)
    .bind(coordinator_id)
    .bind(lease_interval)
    .execute(pool)
    .await
    .unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires a PostgreSQL DATABASE_URL for finalization membership tests"]
async fn finalization_requires_exact_control_membership_and_frozen_plan(pool: PgPool) {
    let run = Uuid::now_v7();
    let owner = Uuid::now_v7();
    seed_run(&pool, run, Uuid::now_v7(), Uuid::now_v7(), "finalizing").await;
    set_finalization_lease(&pool, run, owner, "60 seconds").await;
    seed_dispatch_cursor(&pool, run, 0, "open").await;
    crate::db::test_support::rewrite_fixture(&pool,"runs",sqlx::query("UPDATE runs SET expected_execution_count=1,config_snapshot=$2 WHERE id=$1")
        .bind(run).bind(serde_json::json!({"settlement_plan":{"version":1,"shards":{"0":{"hash":"expected-plan","case_count":1,"chunk_count":1}}}}))
        ).await.unwrap();
    let mut summary = terminal_summary(run, 0, "completed");
    summary.planned_chunk_hash = "expected-plan".into();
    assert!(
        finalize_claimed_run_from_summaries(
            &pool,
            Uuid::nil(),
            run,
            owner,
            "aggregation-hash",
            &[summary.clone()]
        )
        .await
        .unwrap()
        .is_none()
    );
    sqlx::query("UPDATE run_shard_dispatch_cursors SET status='drained' WHERE run_id=$1")
        .bind(run)
        .execute(&pool)
        .await
        .unwrap();
    summary.planned_chunk_hash = "changed-plan".into();
    assert!(
        finalize_claimed_run_from_summaries(
            &pool,
            Uuid::nil(),
            run,
            owner,
            "aggregation-hash",
            &[summary.clone()]
        )
        .await
        .unwrap()
        .is_none()
    );
    summary.planned_chunk_hash = "expected-plan".into();
    sqlx::query("UPDATE shard_placements SET run_shard=1 WHERE run_id=$1")
        .bind(run)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        finalize_claimed_run_from_summaries(
            &pool,
            Uuid::nil(),
            run,
            owner,
            "aggregation-hash",
            &[summary.clone()]
        )
        .await
        .unwrap()
        .is_none()
    );
    sqlx::query("UPDATE shard_placements SET run_shard=0 WHERE run_id=$1")
        .bind(run)
        .execute(&pool)
        .await
        .unwrap();
    // Two owners attempting the same sealed report can emit only one event.
    let first = [summary.clone()];
    let second = [summary];
    let (a, b) = tokio::join!(
        finalize_claimed_run_from_summaries(
            &pool,
            Uuid::nil(),
            run,
            owner,
            "aggregation-hash",
            &first
        ),
        finalize_claimed_run_from_summaries(
            &pool,
            Uuid::nil(),
            run,
            owner,
            "aggregation-hash",
            &second
        )
    );
    assert_eq!(
        usize::from(a.unwrap().is_some()) + usize::from(b.unwrap().is_some()),
        1
    );
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='run.completed'").bind(run).fetch_one(&pool).await.unwrap(),1);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn restricted_finalization_claims_preserve_permissions_and_locks(pool: PgPool) {
    let run = Uuid::now_v7();
    let coordinator = Uuid::now_v7();
    seed_run(&pool, run, Uuid::now_v7(), Uuid::now_v7(), "running").await;
    seed_dispatch_cursor(&pool, run, 0, "drained").await;
    let role = format!("finalization_caller_{}", Uuid::new_v4().simple());
    let owner = format!("finalization_owner_{}", Uuid::new_v4().simple());
    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role} NOLOGIN; GRANT USAGE ON SCHEMA public TO {role}; SET LOCAL ROLE {role};"
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::raw_sql("DO $$ BEGIN
        BEGIN PERFORM * FROM public.vigilo_next_finalization_candidate(ARRAY[]::uuid[]); RAISE EXCEPTION 'unexpected discovery access'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
        BEGIN PERFORM * FROM public.vigilo_claim_finalization(gen_random_uuid(),gen_random_uuid(),60); RAISE EXCEPTION 'unexpected claim access'; EXCEPTION WHEN insufficient_privilege THEN NULL; END;
        END $$;").execute(&mut *tx).await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("RESET ROLE; CREATE ROLE {owner} NOLOGIN;
        GRANT USAGE ON SCHEMA public TO {owner};
        GRANT SELECT ON public.runs, public.run_shard_dispatch_cursors TO {owner};
        GRANT UPDATE ON public.runs TO {owner};
        ALTER FUNCTION public.vigilo_next_finalization_candidate(uuid[]) OWNER TO {owner};
        ALTER FUNCTION public.vigilo_claim_finalization(uuid,uuid,integer) OWNER TO {owner};
        GRANT EXECUTE ON FUNCTION public.vigilo_next_finalization_candidate(uuid[]), public.vigilo_claim_finalization(uuid,uuid,integer) TO {role};
        SET LOCAL ROLE {role};"))).execute(&mut *tx).await.unwrap();
    let access: bool = sqlx::query_scalar("SELECT has_table_privilege(current_user,'public.runs','SELECT') OR has_table_privilege(current_user,'public.runs','UPDATE') OR has_table_privilege(current_user,'public.run_shard_dispatch_cursors','SELECT')")
        .fetch_one(&mut *tx).await.unwrap();
    assert!(!access);
    let (selected, calls) = crate::db::workflows::run_shard_summary::test_support::record_queries(
        sqlx::query_scalar::<_, Uuid>(
            "SELECT id FROM public.vigilo_next_finalization_candidate(ARRAY[]::uuid[])",
        )
        .fetch_one(&mut *tx),
    )
    .await;
    assert_eq!(selected.unwrap(), run);
    assert_eq!(calls.len(), 1);
    let (claimed, calls) = crate::db::workflows::run_shard_summary::test_support::record_queries(
        sqlx::query_scalar::<_, Uuid>("SELECT id FROM public.vigilo_claim_finalization($1,$2,60)")
            .bind(run)
            .bind(coordinator)
            .fetch_one(&mut *tx),
    )
    .await;
    assert_eq!(claimed.unwrap(), run);
    assert_eq!(calls.len(), 1);
    assert!(
        claim_finalization_candidate(&pool, run, Uuid::now_v7(), 60)
            .await
            .unwrap()
            .is_none()
    );
    tx.rollback().await.unwrap();
    // Rollback removes the lease as well as the role/grant fixture.
    assert!(
        claim_finalization_candidate(&pool, run, coordinator, 60)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        claim_finalization_candidate(&pool, run, Uuid::now_v7(), 60)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        select_next_finalization_candidate(&pool, &[])
            .await
            .unwrap()
            .is_none()
    );
    set_finalization_lease(&pool, run, coordinator, "-1 second").await;
    assert_eq!(
        select_next_finalization_candidate(&pool, &[])
            .await
            .unwrap()
            .unwrap()
            .id,
        run
    );
    let replacement = Uuid::now_v7();
    assert!(
        claim_finalization_candidate(&pool, run, replacement, 60)
            .await
            .unwrap()
            .is_some()
    );
    let actual: Uuid = sqlx::query_scalar("SELECT coordinator_id FROM runs WHERE id=$1")
        .bind(run)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(actual, replacement);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn finalization_functions_recheck_control_and_reject_invalid_arguments(pool: PgPool) {
    let run = Uuid::now_v7();
    seed_run(&pool, run, Uuid::now_v7(), Uuid::now_v7(), "running").await;
    assert!(
        select_next_finalization_candidate(&pool, &[])
            .await
            .unwrap()
            .is_none()
    );
    seed_dispatch_cursor(&pool, run, 0, "open").await;
    assert!(
        select_next_finalization_candidate(&pool, &[])
            .await
            .unwrap()
            .is_none()
    );
    sqlx::query("UPDATE run_shard_dispatch_cursors SET status='drained' WHERE run_id=$1")
        .bind(run)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        select_next_finalization_candidate(&pool, &[run])
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        select_next_finalization_candidate(&pool, &[])
            .await
            .unwrap()
            .is_some()
    );
    for control in ["paused", "revoked"] {
        sqlx::query("UPDATE runs SET execution_control=$2::execution_control WHERE id=$1")
            .bind(run)
            .bind(control)
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            select_next_finalization_candidate(&pool, &[])
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            claim_finalization_candidate(&pool, run, Uuid::now_v7(), 60)
                .await
                .unwrap()
                .is_none()
        );
    }
    sqlx::query("UPDATE runs SET execution_control='enabled' WHERE id=$1")
        .bind(run)
        .execute(&pool)
        .await
        .unwrap();
    // Dispatch's lifecycle share lock must not stall another coordinator.
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM runs WHERE id=$1 FOR SHARE")
        .bind(run)
        .execute(&mut *tx)
        .await
        .unwrap();
    assert!(
        claim_finalization_candidate(&pool, run, Uuid::now_v7(), 60)
            .await
            .unwrap()
            .is_none()
    );
    tx.rollback().await.unwrap();
    for sql in [
        "SELECT * FROM vigilo_next_finalization_candidate(NULL)",
        "SELECT * FROM vigilo_next_finalization_candidate(ARRAY[NULL]::uuid[])",
        "SELECT * FROM vigilo_next_finalization_candidate(array_fill(gen_random_uuid(),ARRAY[100001]))",
        "SELECT * FROM vigilo_claim_finalization(NULL,gen_random_uuid(),60)",
        "SELECT * FROM vigilo_claim_finalization(gen_random_uuid(),NULL,60)",
        "SELECT * FROM vigilo_claim_finalization(gen_random_uuid(),gen_random_uuid(),NULL)",
        "SELECT * FROM vigilo_claim_finalization(gen_random_uuid(),gen_random_uuid(),0)",
        "SELECT * FROM vigilo_claim_finalization(gen_random_uuid(),gen_random_uuid(),86401)",
    ] {
        let error = sqlx::query(sql).execute(&pool).await.unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("22023")
        );
    }
}
