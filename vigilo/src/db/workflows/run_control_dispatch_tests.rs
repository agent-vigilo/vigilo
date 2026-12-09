//! Checks execution-control delivery against concurrent routed dispatch.

use std::{
    collections::BTreeMap,
    time::Duration,
};

use sqlx::postgres::PgPoolOptions;

use super::*;
use crate::{
    context::database::{
        Config,
        FixedPlacementPool,
        PlacementConfig,
    },
    db::{
        migrations,
        workflows::run_dispatch,
    },
    models::database_placement::{
        DATABASE_PLACEMENT_ROLE_CONTROL_AND_SHARD,
        DATABASE_PLACEMENT_ROLE_SHARD,
    },
};

async fn wait_until_blocked(pool: &PgPool, waiter: i32, blocker: i32) -> anyhow::Result<()> {
    loop {
        if sqlx::query_scalar("SELECT $2 = ANY(pg_blocking_pids($1))")
            .bind(waiter)
            .bind(blocker)
            .fetch_one(pool)
            .await?
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn resume_delivery_and_routed_dispatch_complete_without_deadlock(
    control: PgPool,
) -> anyhow::Result<()> {
    // A second schema keeps the two placement catalogs isolated inside the
    // disposable SQLx database while exercising the separate-placement route.
    sqlx::query("CREATE SCHEMA execution")
        .execute(&control)
        .await?;
    let execution_options = control
        .connect_options()
        .as_ref()
        .clone()
        .options([("search_path", "execution"), ("statement_timeout", "15s")]);
    let execution = PgPoolOptions::new()
        .connect_with(execution_options.clone())
        .await?;
    migrations::migrate(&execution, None).await?;

    let run = Uuid::now_v7();
    let dataset = Uuid::now_v7();
    seed_run(&control, run, dataset).await;
    seed_run(&execution, run, dataset).await;
    sqlx::query(
        "INSERT INTO database_placements(alias,role,status,database_url_env)
         VALUES ('shard_001','shard','active','VIGILO_SHARD_001_DATABASE_URL')",
    )
    .execute(&control)
    .await?;
    sqlx::query(
        "INSERT INTO shard_placements(run_id,run_shard,database_alias,status)
         VALUES ($1,0,'shard_001','active')",
    )
    .bind(run)
    .execute(&control)
    .await?;
    sqlx::query(
        "INSERT INTO run_shard_dispatch_cursors(run_id,run_shard,status) VALUES ($1,0,'open')",
    )
    .bind(run)
    .execute(&control)
    .await?;
    sqlx::query(
        "INSERT INTO local_shard_admissions(run_id,run_shard,database_alias,write_epoch,state)
         VALUES ($1,0,'shard_001',1,'open')",
    )
    .bind(run)
    .execute(&execution)
    .await?;
    // The physical row order can differ from the dispatch window's ordinal order.
    sqlx::query(
        "INSERT INTO run_chunks(id,run_id,run_shard,dataset_version_id,profile_group_id,ordinal_start,ordinal_end)
         SELECT ('00000000-0000-0000-0000-' || lpad(ordinal::text,12,'0'))::uuid,
                $1,0,$2,'default',ordinal,ordinal+1
         FROM generate_series(1,0,-1) AS chunks(ordinal)",
    )
    .bind(run)
    .bind(dataset)
    .execute(&execution)
    .await?;

    let resume = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(execution_options.clone())
        .await?;
    let dispatch = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(execution_options)
        .await?;
    let router = DatabaseRouter::from_fixed_pools(
        Config::new(
            String::new(),
            4,
            Duration::from_secs(5),
            Default::default(),
            PlacementConfig::new(
                "primary".into(),
                "shard_001".into(),
                "single-default".into(),
            )?,
        ),
        BTreeMap::from([
            (
                "primary".into(),
                FixedPlacementPool {
                    pool: control.clone(),
                    role: DATABASE_PLACEMENT_ROLE_CONTROL_AND_SHARD,
                },
            ),
            (
                "shard_001".into(),
                FixedPlacementPool {
                    pool: dispatch.clone(),
                    role: DATABASE_PLACEMENT_ROLE_SHARD,
                },
            ),
        ]),
    )?;
    request(&control, run, ExecutionControl::Paused).await?;
    deliver(&router, Some(run)).await?;
    assert_eq!(progress(&control, run).await?.applied_placement_count, 1);
    request(&control, run, ExecutionControl::Enabled).await?;
    let resume_delivery: Delivery =
        sqlx::query_as("SELECT * FROM vigilo_claim_control_deliveries($1)")
            .bind(run)
            .fetch_one(&control)
            .await?;
    let mut claim = run_dispatch::claim_next_dispatch_route(&control, &[])
        .await?
        .context("resumed run must have a dispatch cursor")?;
    let snapshot = run_dispatch::prepare_dispatch_run_snapshot_with(
        &mut claim.control_tx,
        &claim.route,
        Uuid::now_v7(),
        60,
    )
    .await?
    .context("resumed run must have a dispatch snapshot")?;
    let route = router
        .execution_route_from_placements(&snapshot.shard_placement, &snapshot.database_placement)
        .await?;

    sqlx::raw_sql(
        "ANALYZE run_chunks;
         CREATE FUNCTION hold_resume() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(-1609,0);
             RETURN NEW;
         END $$;
         CREATE TRIGGER hold_resume BEFORE UPDATE OF control_revision ON run_chunks_p000
         FOR EACH ROW WHEN (NEW.control_revision = 2 AND OLD.ordinal_start = 1)
         EXECUTE FUNCTION hold_resume();",
    )
    .execute(&execution)
    .await?;
    let mut gate = execution.begin().await?;
    let gate_pid =
        sqlx::query_scalar("SELECT pg_backend_pid() FROM pg_advisory_xact_lock(-1609,0)")
            .fetch_one(&mut *gate)
            .await?;
    let resume_pid = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&resume)
        .await?;
    let dispatch_pid = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&dispatch)
        .await?;

    let (applied, dispatched) = tokio::time::timeout(Duration::from_secs(10), async {
        let overlap = async {
            // Resume is holding its first row lock before dispatch reaches its first conflict.
            wait_until_blocked(&execution, resume_pid, gate_pid).await?;
            let dispatch_window = async {
                Ok(run_dispatch::dispatch_admitted_run_window(
                    &router,
                    claim.control_tx,
                    &route,
                    2,
                    &claim.route,
                    &snapshot,
                )
                .await?)
            };
            let release = async {
                wait_until_blocked(&execution, dispatch_pid, resume_pid).await?;
                gate.rollback().await?;
                Ok::<_, anyhow::Error>(())
            };
            let (result, ()) = tokio::try_join!(dispatch_window, release)?;
            Ok::<_, anyhow::Error>(result)
        };
        tokio::join!(apply(&resume, &resume_delivery), overlap)
    })
    .await
    .context("resume and dispatch did not finish within the lock wait budget")?;
    assert!(applied.context("resume delivery failed")?);
    assert_eq!(
        dispatched?
            .context("dispatch window was empty")?
            .chunks_marked_dispatched,
        2
    );

    let chunk_states: Vec<(i64, ExecutionControl, bool)> = sqlx::query_as(
        "SELECT control_revision, execution_control, dispatched_at IS NOT NULL
         FROM run_chunks WHERE run_id=$1 ORDER BY ordinal_start",
    )
    .bind(run)
    .fetch_all(&execution)
    .await?;
    assert_eq!(chunk_states, vec![(2, ExecutionControl::Enabled, true); 2]);
    let ready_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='run.chunk.ready'",
    )
    .bind(run)
    .fetch_one(&execution)
    .await?;
    assert_eq!(ready_count, 2);
    Ok(())
}
