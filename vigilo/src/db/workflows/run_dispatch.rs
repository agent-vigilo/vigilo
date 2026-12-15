//! Run dispatch workflow helpers.
//!
//! Coordinators use this module to start pending runs in the control database,
//! prepare execution-local run snapshots, and insert one outbox event record per
//! chunk in a bounded dispatch window. Dispatch cursors stay in the control
//! database and serialize route claims while execution databases own chunk
//! scans and chunk-ready outbox event records.

use sqlx::{
    PgPool,
    Postgres,
    Transaction,
};
use uuid::Uuid;

use super::run_shard_summary;
use crate::context::database::{
    self,
    DispatchExecutionRoute,
};

mod queries;

#[cfg(test)]
use queries::claim_exact_dispatch_cursor;
#[cfg(test)]
pub(crate) use queries::select_next_dispatch_route;
pub(crate) use queries::{
    claim_next_dispatch_route,
    claim_target_dispatch_route,
    count_dispatch_cursor_backlog,
    prepare_dispatch_run_snapshot_with,
};
use queries::{
    dispatch_run_window,
    recover_expired_chunks,
    update_dispatch_cursor,
};

/// Run projection returned after a coordinator dispatches one shard window.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct DispatchedRun {
    pub(crate) id: Uuid,
    pub(crate) run_key: String,
    pub(crate) run_shard: i16,
    pub(crate) chunk_ready_event_records_inserted: i64,
    pub(crate) chunks_marked_dispatched: i64,
    pub(crate) run_started_event_records_inserted: i64,
    pub(crate) has_remaining_chunks: bool,
}

/// Immutable run context copied from the control database before execution dispatch.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct DispatchRunSnapshot {
    /// Live routing records read with the claimed cursor's existing scope.
    pub(crate) shard_placement: sqlx::types::Json<crate::models::shard_placement::ShardPlacement>,
    pub(crate) database_placement:
        sqlx::types::Json<crate::models::database_placement::DatabasePlacement>,
    pub(crate) tenant_id: Uuid,
    pub(crate) run_id: Uuid,
    pub(crate) run_shard: i16,
    pub(crate) run_key: String,
    pub(crate) dataset_id: Uuid,
    pub(crate) dataset_version_id: Uuid,
    pub(crate) dataset_version: String,
    pub(crate) evaluation_profile_id: String,
    pub(crate) evaluation_profile_version: String,
    pub(crate) profile_version_id: String,
    pub(crate) profile_hash: String,
    pub(crate) aggregation_policy_id: String,
    pub(crate) aggregation_policy_version: String,
    pub(crate) aggregation_policy_hash: String,
    pub(crate) agent_provider: String,
    pub(crate) agent_name: String,
    pub(crate) agent_version: Option<String>,
    pub(crate) prompt_config_id: String,
    pub(crate) prompt_config_version: String,
    pub(crate) config_snapshot: serde_json::Value,
    pub(crate) run_started_event_records_inserted: i64,
}

/// Control-database route selected for one dispatch attempt.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct DispatchRoute {
    pub(crate) tenant_id: Uuid,
    pub(crate) run_id: Uuid,
    pub(crate) run_shard: i16,
    pub(crate) database_alias: String,
    pub(crate) placement_status: String,
    pub(crate) route_version: i64,
    pub(crate) write_epoch: i64,
}

pub(crate) struct ClaimedDispatchRoute {
    pub(crate) route: DispatchRoute,
    pub(crate) control_tx: Transaction<'static, Postgres>,
}

#[derive(Debug, Clone, sqlx::FromRow)]
struct DispatchedRunWindow {
    id: Uuid,
    run_key: String,
    run_shard: i16,
    chunk_ready_event_records_inserted: i64,
    chunks_marked_dispatched: i64,
    run_started_event_records_inserted: i64,
    has_remaining_chunks: bool,
}

impl From<&DispatchedRunWindow> for DispatchedRun {
    fn from(dispatched: &DispatchedRunWindow) -> Self {
        Self {
            id: dispatched.id,
            run_key: dispatched.run_key.clone(),
            run_shard: dispatched.run_shard,
            chunk_ready_event_records_inserted: dispatched.chunk_ready_event_records_inserted,
            chunks_marked_dispatched: dispatched.chunks_marked_dispatched,
            run_started_event_records_inserted: dispatched.run_started_event_records_inserted,
            has_remaining_chunks: dispatched.has_remaining_chunks,
        }
    }
}

/// Counts returned after one expired chunk lease recovery pass.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ChunkLeaseRecoveryStats {
    pub(crate) recovered_chunks: i64,
    pub(crate) failed_chunks: i64,
}

/// Identifies which database boundary failed during a routed dispatch.
///
/// Execution write failures are safe for the coordinator to isolate because
/// the control cursor transaction rolls back and leaves the cursor open.
/// Control failures remain cycle-fatal because cursor ownership can no longer
/// be determined reliably.
#[derive(Debug, thiserror::Error)]
pub(crate) enum RoutedDispatchError {
    #[error("dispatch invariant failed: {0}")]
    Invariant(#[source] anyhow::Error),
    #[error("control database dispatch operation failed: {0}")]
    Control(#[source] anyhow::Error),
    #[error("execution placement dispatch write failed: {0}")]
    ExecutionWrite(#[source] anyhow::Error),
}

fn validate_dispatch_snapshot_route(
    route_run_id: Uuid,
    route_run_shard: i16,
    snapshot_run_id: Uuid,
    snapshot_run_shard: i16,
) -> Result<(), RoutedDispatchError> {
    if snapshot_run_id != route_run_id || snapshot_run_shard != route_run_shard {
        return Err(RoutedDispatchError::Invariant(anyhow::anyhow!(
            "dispatch snapshot route mismatch: route {} shard {}, snapshot {} shard {}",
            route_run_id,
            route_run_shard,
            snapshot_run_id,
            snapshot_run_shard
        )));
    }

    Ok(())
}

fn dispatch_cursor_status(has_remaining_chunks: bool) -> &'static str {
    if has_remaining_chunks {
        "open"
    } else {
        "drained"
    }
}

/// Recovers expired worker chunk leases for prepared run snapshots.
///
/// Recovered chunks are moved back to `pending` and receive a fresh
/// `run.chunk.ready` outbox record with a recovery-scoped dedupe key. Chunks that have
/// already reached the recovery limit are marked failed so finalization can
/// terminate the run instead of leaving it blocked by a dead lease forever.
///
/// Query behavior:
/// - Runs in one transaction so recovery and poison-chunk failure see a
///   consistent lease snapshot. The restricted claim supplies an exact run/owner
///   map for batch-scoped follow-up statements; no ownership lookup is needed.
/// - Empty discovery ends the transaction without follow-up SQL. Nonempty
///   discovery installs batch context once, regardless of the number of runs.
/// - First query locks a bounded oldest-expired set below `max_recoveries`,
///   resets those chunks to `pending`, increments recovery metadata, and emits
///   idempotent recovery-scoped chunk-ready outbox records.
/// - Second query locks a bounded oldest-expired set already at the recovery
///   limit and marks them `failed`.
/// - `SKIP LOCKED` lets multiple coordinators run recovery without blocking
///   each other on the same chunk rows.
/// - Exhausted chunks commit immutable settlement receipts with retired attempt
///   authority before commit; coordinators aggregate them asynchronously.
/// - Recovery clears the chunk's opaque claim token, fencing a worker from
///   allocating attempts or persisting results after reassignment.
#[cfg(test)]
pub(crate) async fn recover_expired_chunk_leases(
    db: &PgPool,
    max_recoveries: i32,
    batch_size: i64,
) -> anyhow::Result<ChunkLeaseRecoveryStats> {
    recover_expired_work(db, max_recoveries, batch_size, false)
        .await
        .map(|(stats, _)| stats)
}

/// Reuses the placement's chunk recovery read for bounded standalone discovery.
pub(crate) async fn recover_expired_work(
    db: &PgPool,
    max_recoveries: i32,
    batch_size: i64,
    standalone: bool,
) -> anyhow::Result<(
    ChunkLeaseRecoveryStats,
    Vec<super::execution_processing::deferred_jobs::Job>,
)> {
    use super::execution_processing::deferred_jobs;
    let mut tx = db.begin().await?;

    // Acquire shared movement admission before chunk locks. The following SQL
    // takes a fresh snapshot and rechecks local state after these nonblocking
    // claims, so a completed move cannot leave recovery writing the old owner.
    type RecoveryRow = (
        Uuid,
        i16,
        Uuid,
        Option<sqlx::types::Json<deferred_jobs::Job>>,
    );
    let (candidates, jobs) = if standalone {
        let rows: Vec<RecoveryRow> = sqlx::query_as(deferred_jobs::DISCOVER)
            .bind(max_recoveries)
            .bind(batch_size)
            .bind(deferred_jobs::DISCOVERY_LIMIT)
            .fetch_all(&mut *tx)
            .await?;
        let mut recoveries = Vec::new();
        let mut jobs = Vec::new();
        for (run, shard, tenant, job) in rows {
            match job {
                Some(sqlx::types::Json(job)) => jobs.push(job),
                None => recoveries.push((run, shard, tenant)),
            }
        }
        (recoveries, jobs)
    } else {
        let rows = sqlx::query_as(
            "SELECT run_id, run_shard, tenant_id FROM vigilo_claim_chunk_recovery($1,$2)",
        )
        .bind(max_recoveries)
        .bind(batch_size)
        .fetch_all(&mut *tx)
        .await?;
        (rows, Vec::new())
    };
    if candidates.is_empty() {
        tx.commit().await?;
        return Ok((ChunkLeaseRecoveryStats::default(), jobs));
    }
    let mut owners = std::collections::BTreeMap::new();
    let mut admitted_runs = Vec::with_capacity(candidates.len());
    let mut admitted_shards = Vec::with_capacity(candidates.len());
    for (run, shard, tenant) in candidates {
        if let Some(previous) = owners.insert(run, tenant) {
            anyhow::ensure!(
                previous == tenant,
                "conflicting recovery ownership for run {run}"
            );
        }
        admitted_runs.push(run);
        admitted_shards.push(shard);
    }
    crate::db::scope::set_system_batch(&mut tx, &owners).await?;
    let (recovered, failed_rows) = recover_expired_chunks(
        &mut tx,
        max_recoveries,
        batch_size,
        &admitted_runs,
        &admitted_shards,
    )
    .await?;

    for &(run_id, run_shard, chunk_id) in &failed_rows {
        run_shard_summary::settle_chunk_with(&mut tx, run_id, run_shard, chunk_id).await?;
    }
    tx.commit().await?;

    Ok((
        ChunkLeaseRecoveryStats {
            recovered_chunks: recovered,
            failed_chunks: i64::try_from(failed_rows.len())?,
        },
        jobs,
    ))
}

/// Starts a dispatchable run in the control database and returns its snapshot.
///
/// The returned data is copied into the execution database by
/// [`dispatch_admitted_run_window`] before worker-visible chunk events are
/// inserted. `run.started` is a control-database outbox record, so it is inserted here.
#[cfg(test)]
pub(crate) async fn prepare_dispatch_run_snapshot(
    db: &PgPool,
    route: &DispatchRoute,
    coordinator_id: Uuid,
    lease_seconds: i32,
) -> anyhow::Result<Option<DispatchRunSnapshot>> {
    let mut tx = db.begin().await?;
    let snapshot =
        prepare_dispatch_run_snapshot_with(&mut tx, route, coordinator_id, lease_seconds).await?;
    tx.commit().await?;
    Ok(snapshot)
}

/// Claims one dispatch cursor and processes a bounded chunk window for its shard.
///
/// The caller claims one open control cursor and prepares its control-owned
/// [`DispatchRunSnapshot`] in the same transaction. The execution write copies
/// that snapshot, scans only that shard's pending chunks, and then releases or
/// drains the held cursor.
///
/// Query behavior:
/// - Upserts the execution-local snapshot before worker-visible events.
/// - Keeps the control cursor claim through the execution write.
/// - Selects a bounded chunk window inside one `run_id + run_shard`, emits
///   idempotent `run.chunk.ready` events, and advances each chunk's
///   `dispatched_at` cursor in the same statement.
/// - Releases the control cursor if more undispatched chunks remain, or marks it
///   drained when that shard has no undispatched pending chunks left.
#[cfg(test)]
async fn dispatch_next_run_window(
    db: &PgPool,
    coordinator_id: Uuid,
    lease_seconds: i32,
    chunk_window_size: i64,
) -> anyhow::Result<Option<DispatchedRun>> {
    let Some(mut claim) = claim_next_dispatch_route(db, &[]).await? else {
        return Ok(None);
    };
    let route = claim.route.clone();
    let Some(snapshot) = prepare_dispatch_run_snapshot_with(
        &mut claim.control_tx,
        &route,
        coordinator_id,
        lease_seconds,
    )
    .await?
    else {
        claim.control_tx.rollback().await?;
        return Ok(None);
    };
    let execution_tx = db.begin().await?;

    Ok(dispatch_routed_run_window_with_transactions(
        claim.control_tx,
        execution_tx,
        chunk_window_size,
        &route,
        &snapshot,
    )
    .await?)
}

/// Dispatches one claimed run-shard through fenced write admission. Colocated
/// work commits its cursor and execution writes together.
pub(crate) async fn dispatch_admitted_run_window(
    database_router: &database::DatabaseRouter,
    mut control_tx: Transaction<'static, Postgres>,
    execution_route: &DispatchExecutionRoute,
    chunk_window_size: i64,
    route: &DispatchRoute,
    snapshot: &DispatchRunSnapshot,
) -> Result<Option<DispatchedRun>, RoutedDispatchError> {
    validate_dispatch_snapshot_route(
        route.run_id,
        route.run_shard,
        snapshot.run_id,
        snapshot.run_shard,
    )?;
    let placement = execution_route.placement();
    if snapshot.tenant_id != route.tenant_id
        || placement.run_id != route.run_id
        || placement.run_shard != route.run_shard
        || placement.database_alias != route.database_alias
        || placement.write_epoch != route.write_epoch
        || placement.route_version != route.route_version
    {
        return Err(RoutedDispatchError::Invariant(anyhow::anyhow!(
            "dispatch execution route or snapshot ownership mismatch"
        )));
    }
    match execution_route {
        DispatchExecutionRoute::Colocated(placement) => {
            database_router
                .admit_colocated_dispatch(placement, &mut control_tx)
                .await
                .map_err(RoutedDispatchError::ExecutionWrite)?;
            let dispatched =
                write_dispatch_window(&mut control_tx, chunk_window_size, route, snapshot).await?;
            commit_dispatch_cursor(control_tx, dispatched.as_ref()).await?;
            Ok(dispatched.as_ref().map(DispatchedRun::from))
        }
        DispatchExecutionRoute::Separate(execution_route) => {
            let execution_tx = database_router
                .begin_dispatch_admission(execution_route, route.tenant_id, &mut control_tx)
                .await
                .map_err(RoutedDispatchError::ExecutionWrite)?;
            dispatch_routed_run_window_with_transactions(
                control_tx,
                execution_tx,
                chunk_window_size,
                route,
                snapshot,
            )
            .await
        }
    }
}

#[cfg(test)]
async fn dispatch_routed_run_window(
    control_db: &PgPool,
    execution_db: &PgPool,
    chunk_window_size: i64,
    route: &DispatchRoute,
    snapshot: &DispatchRunSnapshot,
) -> Result<Option<DispatchedRun>, RoutedDispatchError> {
    let Some(control_tx) = claim_exact_dispatch_cursor(control_db, route).await? else {
        return Ok(None);
    };
    let execution_tx = execution_db
        .begin()
        .await
        .map_err(anyhow::Error::from)
        .map_err(RoutedDispatchError::ExecutionWrite)?;

    dispatch_routed_run_window_with_transactions(
        control_tx,
        execution_tx,
        chunk_window_size,
        route,
        snapshot,
    )
    .await
}

/// Commits the separate execution placement before advancing its control cursor.
async fn dispatch_routed_run_window_with_transactions(
    control_tx: Transaction<'static, Postgres>,
    mut execution_tx: Transaction<'static, Postgres>,
    chunk_window_size: i64,
    route: &DispatchRoute,
    snapshot: &DispatchRunSnapshot,
) -> Result<Option<DispatchedRun>, RoutedDispatchError> {
    let dispatched =
        write_dispatch_window(&mut execution_tx, chunk_window_size, route, snapshot).await?;
    execution_tx
        .commit()
        .await
        .map_err(anyhow::Error::from)
        .map_err(RoutedDispatchError::ExecutionWrite)?;
    commit_dispatch_cursor(control_tx, dispatched.as_ref()).await?;
    Ok(dispatched.as_ref().map(DispatchedRun::from))
}

/// Writes a bounded window while the caller retains placement admission.
async fn write_dispatch_window(
    execution_tx: &mut Transaction<'static, Postgres>,
    chunk_window_size: i64,
    route: &DispatchRoute,
    snapshot: &DispatchRunSnapshot,
) -> Result<Option<DispatchedRunWindow>, RoutedDispatchError> {
    validate_dispatch_snapshot_route(
        route.run_id,
        route.run_shard,
        snapshot.run_id,
        snapshot.run_shard,
    )?;

    let dispatched = dispatch_run_window(execution_tx, chunk_window_size, route, snapshot).await?;

    if let Some(dispatched) = &dispatched {
        run_shard_summary::insert_run_shard_summary_with(
            execution_tx,
            dispatched.id,
            dispatched.run_shard,
        )
        .await
        .map_err(RoutedDispatchError::ExecutionWrite)?;
    }
    Ok(dispatched)
}

/// Advances or releases the held cursor together with all control-side writes.
async fn commit_dispatch_cursor(
    mut control_tx: Transaction<'static, Postgres>,
    dispatched: Option<&DispatchedRunWindow>,
) -> Result<(), RoutedDispatchError> {
    if let Some(dispatched) = dispatched {
        let next_status = dispatch_cursor_status(dispatched.has_remaining_chunks);
        update_dispatch_cursor(
            &mut control_tx,
            dispatched.id,
            dispatched.run_shard,
            next_status,
        )
        .await
        .map_err(RoutedDispatchError::Control)?;
        control_tx
            .commit()
            .await
            .map_err(anyhow::Error::from)
            .map_err(RoutedDispatchError::Control)?;
    } else {
        control_tx
            .rollback()
            .await
            .map_err(anyhow::Error::from)
            .map_err(RoutedDispatchError::Control)?;
    }

    Ok(())
}

#[cfg(test)]
#[path = "run_dispatch/postgres_tests.rs"]
pub(super) mod postgres_tests;
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dispatch_snapshot_must_match_the_claimed_route() {
        let run_id = Uuid::nil();
        let other_run_id = Uuid::from_u128(1);

        assert!(validate_dispatch_snapshot_route(run_id, 4, run_id, 4).is_ok());
        for (snapshot_run_id, snapshot_run_shard) in [(other_run_id, 4), (run_id, 5)] {
            assert!(matches!(
                validate_dispatch_snapshot_route(run_id, 4, snapshot_run_id, snapshot_run_shard),
                Err(RoutedDispatchError::Invariant(_))
            ));
        }
    }

    #[test]
    fn dispatch_cursor_stays_open_only_while_chunks_remain() {
        assert_eq!(dispatch_cursor_status(true), "open");
        assert_eq!(dispatch_cursor_status(false), "drained");
    }
}
