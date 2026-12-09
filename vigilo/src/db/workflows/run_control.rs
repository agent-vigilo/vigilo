//! Durable, revision-fenced execution control delivery.
//!
//! The control transaction changes one run and records its physical destinations.
//! Coordinators claim bounded deliveries, release the control connection before
//! remote I/O, and acknowledge only the claimed revision after the local commit.
//! Worker quiescence is observed separately from application. Retries never undo a
//! newer revision and a disconnected caller cannot discard committed intent.
//! Each delivery follow-up binds its claimed identity on an owned transaction;
//! no control transaction stays open across execution-database I/O.
use anyhow::{
    Context,
    ensure,
};
use futures_util::{
    StreamExt,
    stream,
};
use sqlx::{
    PgPool,
    Postgres,
    Transaction,
};
use uuid::Uuid;

use crate::{
    context::database::DatabaseRouter,
    operations::{
        ControlOutcome,
        ExecutionControl,
    },
};

#[derive(sqlx::FromRow)]
struct Delivery {
    tenant_id: Uuid,
    run_id: Uuid,
    database_alias: String,
    revision: i64,
    execution_control: ExecutionControl,
    claim_token: Uuid,
    applied: bool,
}

/// Records a transition and its destinations under the same run-row lock used by
/// admission. Repeated requests preserve the revision and outstanding retries.
pub(crate) async fn request(
    pool: &PgPool,
    run_id: Uuid,
    next: ExecutionControl,
) -> anyhow::Result<ControlOutcome> {
    let mut tx = pool.begin().await?;
    let result = request_with(&mut tx, run_id, next).await?;
    tx.commit().await?;
    Ok(result)
}

/// Caller-owned control never performs scheduler delivery with user credentials.
pub(crate) async fn request_as(
    pool: &PgPool,
    caller: crate::db::scope::UserContext,
    run_id: Uuid,
    next: ExecutionControl,
) -> anyhow::Result<ControlOutcome> {
    let mut tx = crate::db::scope::begin(pool, caller, run_id).await?;
    let result = request_with(&mut tx, run_id, next).await?;
    tx.commit().await?;
    Ok(result)
}
pub(crate) async fn progress_as(
    pool: &PgPool,
    caller: crate::db::scope::UserContext,
    run_id: Uuid,
) -> anyhow::Result<ControlOutcome> {
    let mut tx = crate::db::scope::begin(pool, caller, run_id).await?;
    let result = progress_with(&mut *tx, run_id).await?;
    tx.commit().await?;
    Ok(result)
}
async fn request_with(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    next: ExecutionControl,
) -> anyhow::Result<ControlOutcome> {
    let (tenant, previous, revision, status): (Uuid, ExecutionControl, i64, String) = sqlx::query_as(
        "SELECT tenant_id,execution_control,control_revision,status::text FROM runs WHERE id=$1 AND tenant_id=NULLIF(current_setting('vigilo.tenant_id',true),'')::uuid FOR UPDATE")
        .bind(run_id).fetch_optional(&mut **tx).await?.context("accessible run not found")?;
    ensure!(
        previous.permits_transition(next),
        "revoked execution cannot be restored"
    );
    ensure!(
        matches!(
            status.as_str(),
            "creating" | "pending" | "running" | "finalizing"
        ) || previous == next,
        "terminal run cannot change execution control"
    );
    if previous != next {
        let revision = revision
            .checked_add(1)
            .context("control revision exhausted")?;
        sqlx::query("UPDATE runs SET execution_control=$2,control_revision=$3,control_reason=CASE WHEN $2='revoked' THEN 'run execution permission revoked' ELSE NULL END,updated_at=clock_timestamp() WHERE id=$1")
            .bind(run_id).bind(next).bind(revision).execute(&mut **tx).await?;
        enqueue(tx, tenant, run_id, revision, next).await?;
    }
    let result = progress_with(&mut **tx, run_id).await?;
    Ok(result)
}

async fn enqueue(
    tx: &mut Transaction<'_, Postgres>,
    tenant: Uuid,
    run: Uuid,
    revision: i64,
    control: ExecutionControl,
) -> anyhow::Result<()> {
    // Frozen assignments cover admission not yet published as shard placements;
    // active movement adds both ends until the move is completely settled.
    sqlx::query(r#"
        INSERT INTO run_control_deliveries(tenant_id,run_id,database_alias,revision,execution_control)
        SELECT $1,$2,alias,$3,$4 FROM (
            SELECT database_alias AS alias FROM shard_placements WHERE run_id=$2
            UNION SELECT a->>'database_alias' FROM run_plans p CROSS JOIN LATERAL jsonb_array_elements(p.assignments) a WHERE p.run_id=$2
            UNION SELECT source_database_alias FROM shard_move_operations WHERE run_id=$2 AND status='active'
            UNION SELECT target_database_alias FROM shard_move_operations WHERE run_id=$2 AND status='active'
        ) destinations
        ON CONFLICT (tenant_id,run_id,database_alias) DO UPDATE SET
            revision=EXCLUDED.revision,execution_control=EXCLUDED.execution_control,
            applied_at=NULL,quiescent_at=NULL,available_at=clock_timestamp(),
            attempts=0,claim_token=NULL,claimed_until=NULL,last_error=NULL
        WHERE run_control_deliveries.revision < EXCLUDED.revision
    "#).bind(tenant).bind(run).bind(revision).bind(control).execute(&mut **tx).await?;
    Ok(())
}

async fn progress_with<'e, E>(executor: E, run: Uuid) -> anyhow::Result<ControlOutcome>
where
    E: sqlx::Executor<'e, Database = Postgres>,
{
    let (execution_control,revision,status,settled_revision,placement_count,applied_placement_count,quiescent_placement_count):
        (ExecutionControl,i64,String,i64,i64,i64,i64) = sqlx::query_as(r#"
        SELECT r.execution_control,r.control_revision,r.status::text,r.control_settled_revision,
               count(d.database_alias),count(d.applied_at),count(d.quiescent_at)
        FROM runs r LEFT JOIN run_control_deliveries d ON d.tenant_id=r.tenant_id AND d.run_id=r.id AND d.revision=r.control_revision
        WHERE r.id=$1 GROUP BY r.id
    "#).bind(run).fetch_one(executor).await?;
    Ok(ControlOutcome {
        run_id: run,
        execution_control,
        revision,
        placement_count,
        applied_placement_count,
        quiescent_placement_count,
        settled: matches!(status.as_str(), "completed" | "cancelled" | "failed")
            && (execution_control != ExecutionControl::Revoked || settled_revision == revision),
    })
}

/// One bounded shared scheduler pass; no scan or pool per tenant or case.
pub(crate) async fn deliver(
    router: &DatabaseRouter,
    run_id: Option<Uuid>,
) -> anyhow::Result<Vec<super::run_cancel::CancelRunOutcome>> {
    let pool = router.control().await?;
    let deliveries: Vec<Delivery> =
        sqlx::query_as("SELECT * FROM vigilo_claim_control_deliveries($1)")
            .bind(run_id)
            .fetch_all(pool)
            .await?;
    let outcomes = stream::iter(deliveries).map(|delivery| async move {
        let applied = router.run_database_operation(&delivery.database_alias,"run_control_delivery",async {
            let local = router.execution_database(&delivery.database_alias).await?;
            if delivery.applied {
                observe_quiescence(&local, &delivery).await
            } else {
                apply(&local, &delivery).await
            }
        }).await;
        match applied {
            Ok(quiescent) => {
                acknowledge(pool, &delivery, quiescent).await?;
            }
            Err(error) => {
                tracing::warn!(run_id=%delivery.run_id,database_alias=%delivery.database_alias,error=%error,"execution control delivery deferred");
                defer(pool, &delivery).await?;
            }
        }
        Ok::<_,anyhow::Error>(())
    }).buffer_unordered(16).collect::<Vec<_>>().await;
    for outcome in outcomes {
        outcome?;
    }
    settle_revocations(router, run_id).await
}

async fn apply(pool: &PgPool, delivery: &Delivery) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let Some((revision, state)) = apply_destination_root(
        &mut tx,
        delivery.tenant_id,
        delivery.run_id,
        delivery.revision,
        delivery.execution_control,
    )
    .await?
    else {
        tx.commit().await?;
        return Ok(true);
    };
    // A move can copy rows after an earlier delivery. Reconcile those rows to
    // the newest local root; a stale retry must never repair them backwards.
    sqlx::query("UPDATE run_chunks SET execution_control=$3,control_revision=$4 WHERE tenant_id=$1 AND run_id=$2 AND control_revision<$4")
        .bind(delivery.tenant_id).bind(delivery.run_id).bind(state).bind(revision).execute(&mut *tx).await?;
    let quiet:bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM run_chunks WHERE tenant_id=$1 AND run_id=$2 AND status='leased' AND leased_until>=clock_timestamp())")
        .bind(delivery.tenant_id).bind(delivery.run_id).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok(quiet)
}

/// Locks the local run row and takes the exclusive advisory lock for the run
/// before repairing its chunks. Routed dispatch shares that advisory lock.
async fn apply_destination_root(
    tx: &mut Transaction<'_, Postgres>,
    tenant_id: Uuid,
    run_id: Uuid,
    revision: i64,
    state: ExecutionControl,
) -> anyhow::Result<Option<(i64, ExecutionControl)>> {
    // The fixed lock statement follows scope installation in the same submission.
    // A non-key lock serializes control changes while allowing finishing results
    // to check their parent FK before releasing the chunk that delivery needs.
    // Keep the row lock first, matching dispatch when both routes share a database.
    let control_lock = crate::db::scope::execution_control_lock_key(run_id);
    let sql = format!(
        "{}WITH locked_run AS MATERIALIZED (
             SELECT control_revision, execution_control FROM runs
             WHERE tenant_id='{tenant_id}'::uuid AND id='{run_id}'::uuid FOR NO KEY UPDATE
         )
         SELECT control_revision, execution_control, pg_advisory_xact_lock({control_lock})
         FROM locked_run",
        crate::db::scope::system_settings(tenant_id, run_id),
    );
    let row = sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .fetch_optional(&mut **tx)
        .await?;
    let local = row
        .as_ref()
        .map(<(i64, ExecutionControl) as sqlx::FromRow<_>>::from_row)
        .transpose()?;
    // No local root means no admitted work. Canonical control fences admission;
    // no existing queue work can claim a nonexistent chunk.
    let Some((local_revision, local_state)) = local else {
        return Ok(None);
    };
    ensure!(
        local_revision != revision || local_state == state,
        "control revision has conflicting contents"
    );
    if local_revision <= revision {
        sqlx::query("UPDATE runs SET execution_control=$3,control_revision=$4,control_reason=CASE WHEN $3='revoked' THEN 'run execution permission revoked' ELSE NULL END WHERE tenant_id=$1 AND id=$2 AND control_revision<$4")
            .bind(tenant_id).bind(run_id).bind(state).bind(revision).execute(&mut **tx).await?;
    }
    Ok(Some(if local_revision > revision {
        (local_revision, local_state)
    } else {
        (revision, state)
    }))
}

/// Retries terminal cleanup only after every recorded destination is quiescent.
/// Cleanup is idempotent and an interrupted acknowledgment remains selectable.
async fn settle_revocations(
    router: &DatabaseRouter,
    run_id: Option<Uuid>,
) -> anyhow::Result<Vec<super::run_cancel::CancelRunOutcome>> {
    let pool = router.control().await?;
    let runs: Vec<Settlement> =
        sqlx::query_as("SELECT * FROM vigilo_claim_revocation_settlements($1)")
            .bind(run_id)
            .fetch_all(pool)
            .await?;
    let outcomes = stream::iter(runs).map(|claim| async move {
        match super::run_cancel::cancel_claimed_run_routed(router,claim.tenant_id,claim.run_id).await {
            Ok(Some(outcome)) => {
                acknowledge_settlement(pool,claim.tenant_id,claim.run_id,claim.revision,claim.claim_token).await?;
                Ok(Some(outcome))
            }
            outcome => {
                tracing::warn!(run_id=%claim.run_id,error=?outcome,"revocation settlement deferred");
                defer_settlement(pool,&claim).await?;
                Ok::<_,anyhow::Error>(None)
            }
        }
    }).buffer_unordered(8).collect::<Vec<_>>().await;
    let mut settled = Vec::new();
    for outcome in outcomes {
        if let Some(outcome) = outcome? {
            settled.push(outcome);
        }
    }

    Ok(settled)
}

/// A stale cleanup owner cannot acknowledge a replacement claim or revision.
async fn acknowledge_settlement(
    pool: &PgPool,
    tenant: Uuid,
    run: Uuid,
    revision: i64,
    token: Uuid,
) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    crate::db::scope::set_system(&mut tx, tenant, run).await?;
    let result = sqlx::query("UPDATE runs SET control_settled_revision=$2,control_settlement_token=NULL,control_settlement_until=NULL WHERE id=$1 AND control_revision=$2 AND execution_control='revoked' AND control_settlement_token=$3")
        .bind(run).bind(revision).bind(token).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(result.rows_affected() == 1)
}

#[cfg(test)]
#[path = "run_control_tests.rs"]
mod postgres_tests;

/// Reconciles copied state before a destination admits work. Invoked after the
/// last copy/replay, including ambiguous cutover recovery. Concurrent newer
/// delivery wins through the same revision fence.
pub(crate) async fn synchronize_destination(
    control: &PgPool,
    target: &PgPool,
    run_id: Uuid,
) -> anyhow::Result<()> {
    let (tenant_id, revision, execution_control) = destination_revision(control, run_id).await?;
    if revision > 0 {
        apply(
            target,
            &Delivery {
                tenant_id,
                run_id,
                database_alias: String::new(),
                revision,
                execution_control,
                claim_token: Uuid::nil(),
                applied: false,
            },
        )
        .await?;
    }
    Ok(())
}

pub(crate) async fn destination_revision(
    control: &PgPool,
    run_id: Uuid,
) -> anyhow::Result<(Uuid, i64, ExecutionControl)> {
    Ok(
        sqlx::query_as("SELECT tenant_id,control_revision,execution_control FROM runs WHERE id=$1")
            .bind(run_id)
            .fetch_one(control)
            .await?,
    )
}

/// Reconciles one prepared shard page. The mover holds the target write fence.
/// A newer local revision invalidates the cursor and restarts the bounded scan.
pub(crate) async fn synchronize_destination_shard_page(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
    run_shard: i16,
    (tenant, revision, state): (Uuid, i64, ExecutionControl),
    cursor: Option<(i64, Uuid)>,
    page_size: i64,
) -> anyhow::Result<(i64, i64, Option<Uuid>)> {
    let (revision, state) = apply_destination_root(tx, tenant, run_id, revision, state)
        .await?
        .context("prepared shard has no local run root")?;
    let after = cursor
        .filter(|cursor| cursor.0 == revision)
        .map(|cursor| cursor.1);
    let (examined, last_id) = sqlx::query_as(
        "WITH page AS MATERIALIZED (
          SELECT id, ctid FROM run_chunks WHERE run_id=$2 AND run_shard=$3
            AND ($7::uuid IS NULL OR id>$7) ORDER BY id LIMIT $6
         ), repaired AS (
           UPDATE run_chunks SET execution_control=$4,control_revision=$5
           WHERE tenant_id=$1 AND run_id=$2 AND run_shard=$3 AND control_revision<$5
             AND ctid=ANY(ARRAY(SELECT ctid FROM page))
         ) SELECT count(*), (SELECT id FROM page ORDER BY id DESC LIMIT 1) FROM page",
    )
    .bind(tenant)
    .bind(run_id)
    .bind(run_shard)
    .bind(state)
    .bind(revision)
    .bind(page_size)
    .bind(after)
    .persistent(false)
    .fetch_one(&mut **tx)
    .await?;
    Ok((revision, examined, last_id))
}

/// Adds newly published placements to the same durable revision while holding
/// the canonical run lock. Concurrent requests either include the route or run
/// after this transaction; neither can miss the destination.
pub(crate) async fn include_current_destinations(
    tx: &mut Transaction<'_, Postgres>,
    run_id: Uuid,
) -> anyhow::Result<()> {
    let (tenant, revision, state): (Uuid, i64, ExecutionControl) = sqlx::query_as(
        "SELECT tenant_id,control_revision,execution_control FROM runs WHERE id=$1 FOR UPDATE",
    )
    .bind(run_id)
    .fetch_one(&mut **tx)
    .await?;
    if revision > 0 {
        enqueue(tx, tenant, run_id, revision, state).await?;
    }
    Ok(())
}

/// Read-only control progress. Canonical lifecycle status alone does not attest
/// that all cross-database cleanup and its acknowledgment have committed.
pub(crate) async fn progress(pool: &PgPool, run_id: Uuid) -> anyhow::Result<ControlOutcome> {
    progress_with(pool, run_id).await
}

/// Already-applied destinations only need a lease observation, not another
/// mass update. Lost application acknowledgments still replay the full apply.
async fn observe_quiescence(pool: &PgPool, delivery: &Delivery) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    let sql = format!(
        "{}SELECT NOT EXISTS(SELECT 1 FROM run_chunks WHERE tenant_id='{}'::uuid AND run_id='{}'::uuid AND status='leased' AND leased_until>=clock_timestamp())",
        crate::db::scope::system_settings(delivery.tenant_id, delivery.run_id),
        delivery.tenant_id,
        delivery.run_id,
    );
    let row = sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .fetch_one(&mut *tx)
        .await?;
    let (quiet,) = <(bool,) as sqlx::FromRow<_>>::from_row(&row)?;
    tx.commit().await?;
    Ok(quiet)
}

/// Acknowledge only the revision and lease actually applied. Lost acknowledgments
/// replay safely; a delayed sender cannot clear a replacement claim or revision.
async fn acknowledge(pool: &PgPool, delivery: &Delivery, quiescent: bool) -> anyhow::Result<bool> {
    let mut tx = delivery.begin(pool).await?;
    let result = sqlx::query("UPDATE run_control_deliveries SET applied_at=coalesce(applied_at,clock_timestamp()),quiescent_at=CASE WHEN $6 THEN clock_timestamp() ELSE NULL END,claim_token=NULL,claimed_until=NULL,available_at=clock_timestamp()+interval '2 seconds',last_error=NULL WHERE tenant_id=$1 AND run_id=$2 AND database_alias=$3 AND revision=$4 AND claim_token=$5")
        .bind(delivery.tenant_id).bind(delivery.run_id).bind(&delivery.database_alias).bind(delivery.revision).bind(delivery.claim_token).bind(quiescent).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(result.rows_affected() == 1)
}

impl Delivery {
    /// Scope one parameterized acknowledgement or retry mutation to its claim.
    /// SQLx owns the transaction before setup, so cancellation rolls it back.
    async fn begin(&self, pool: &PgPool) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
        let mut tx = pool.begin().await?;
        crate::db::scope::set_system(&mut tx, self.tenant_id, self.run_id).await?;
        Ok(tx)
    }
}

/// Defer only this revision/token; a newer claim cannot be cleared by an old sender.
/// Persist a bounded non-secret reason; full diagnostics stay in trusted logs.
async fn defer(pool: &PgPool, delivery: &Delivery) -> anyhow::Result<bool> {
    let mut tx = delivery.begin(pool).await?;
    let result=sqlx::query("UPDATE run_control_deliveries SET claim_token=NULL,claimed_until=NULL,available_at=clock_timestamp()+least(attempts,30)*interval '1 second',last_error='placement control delivery unavailable' WHERE tenant_id=$1 AND run_id=$2 AND database_alias=$3 AND revision=$4 AND claim_token=$5")
        .bind(delivery.tenant_id).bind(delivery.run_id).bind(&delivery.database_alias).bind(delivery.revision).bind(delivery.claim_token).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(result.rows_affected() == 1)
}

/// Identity and replay fence returned by the bounded settlement claim.
#[derive(sqlx::FromRow)]
struct Settlement {
    tenant_id: Uuid,
    run_id: Uuid,
    revision: i64,
    claim_token: Uuid,
}

/// Retain retry timing only for the same settlement revision and owner.
async fn defer_settlement(pool: &PgPool, claim: &Settlement) -> anyhow::Result<bool> {
    let mut tx = pool.begin().await?;
    crate::db::scope::set_system(&mut tx, claim.tenant_id, claim.run_id).await?;
    let result=sqlx::query("UPDATE runs SET updated_at=clock_timestamp(),control_settlement_until=clock_timestamp()+interval '10 seconds' WHERE id=$1 AND control_revision=$2 AND control_settlement_token=$3")
        .bind(claim.run_id).bind(claim.revision).bind(claim.claim_token).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(result.rows_affected() == 1)
}
