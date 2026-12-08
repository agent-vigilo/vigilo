//! Lease-fenced admission of immutable plan metadata to execution placements.
//!
//! Local commits precede control acknowledgements and are exactly replayable.
//! Only an exact, fully seeded plan can publish routes and dispatch cursors in
//! the activation transaction. Case payloads and per-case lists never enter SQL.
pub(crate) mod placement;

use std::collections::BTreeMap;

use anyhow::{
    Result,
    ensure,
};
use sqlx::{
    PgPool,
    Postgres,
    Transaction,
};
use uuid::Uuid;

use super::{
    Lease,
    bounded,
    queries,
};
use crate::db::workflows::run_shard_summary::plan::Manifest;

/// Durably accepts the exact published plan on behalf of a trusted caller.
/// The caller verifies immutable inputs before this boundary. Recovery cannot
/// call it to manufacture approval. Locking the run serializes cancellation;
/// an identical retry is safe after an uncertain commit.
pub(crate) async fn accept<'e, E: sqlx::Executor<'e, Database = Postgres>>(
    db: E,
    id: Uuid,
    manifest: &crate::contracts::case_storage::ObjectRef,
) -> Result<()> {
    bounded(async {
        let n = sqlx::query(queries::ACCEPT_PLAN)
            .bind(id)
            .bind(sqlx::types::Json(manifest))
            .execute(db)
            .await?
            .rows_affected();
        ensure!(
            n == 1,
            "run acceptance requires the exact published plan of an accessible creating run"
        );
        Ok(())
    })
    .await
}
pub(crate) async fn claim(db: &PgPool, id: Uuid) -> Result<Lease> {
    try_claim(db, id, None)
        .await?
        .ok_or_else(|| anyhow::anyhow!("run admission is leased or terminal, or plan is not ready"))
}

/// An exact scheduler target must match the owner before committing its lease.
pub(crate) async fn try_claim(
    db: &PgPool,
    id: Uuid,
    expected_owner: Option<Uuid>,
) -> Result<Option<Lease>> {
    bounded(async {
        let mut tx = db.begin().await?;
        let owner = Uuid::now_v7();
        let claimed: Option<(Uuid, Uuid, Uuid, i64)> =
            sqlx::query_as("SELECT * FROM vigilo_claim_admission($1,$2)")
                .bind(id)
                .bind(owner)
                .fetch_optional(&mut *tx)
                .await?;
        let Some((tenant_id, run_id, owner, generation)) =
            claimed.filter(|row| expected_owner.is_none_or(|expected| row.0 == expected))
        else {
            tx.rollback().await?;
            return Ok(None);
        };
        tx.commit().await?;
        Ok(Some(Lease {
            tenant_id,
            run_id,
            owner,
            generation,
            caller: None,
        }))
    })
    .await
}
async fn guard(tx: &mut Transaction<'_, Postgres>, lease: Lease) -> Result<()> {
    lease.lock(tx).await?;
    let n = sqlx::query(sqlx::AssertSqlSafe(
        queries::RENEW_RUN.replace("'preparing'", "'ready' AND accepted_manifest = manifest"),
    ))
    .bind(lease.run_id)
    .bind(lease.owner)
    .bind(lease.generation)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    ensure!(n == 1, "execution admission lost its live creation lease");
    Ok(())
}
pub(crate) async fn renew(db: &PgPool, lease: Lease) -> Result<()> {
    bounded(async {
        let mut tx = db.begin().await?;
        guard(&mut tx, lease).await?;
        tx.commit().await?;
        Ok(())
    })
    .await
}
/// Acknowledges one contiguous page only after every placement commits it.
pub(crate) async fn acknowledge(
    db: &PgPool,
    lease: Lease,
    start: i32,
    end: i32,
    state: &BTreeMap<i16, Manifest>,
) -> Result<()> {
    ensure!(
        end > start && state.len() <= 128,
        "invalid admission checkpoint"
    );
    bounded(async {
        let mut tx=db.begin().await?;
        guard(&mut tx,lease).await?;
        let n=sqlx::query("UPDATE run_plans SET admission_cursor=$3,admission_state=$4 WHERE run_id=$1 AND admission_cursor=$2 AND chunk_cursor >= $3")
            .bind(lease.run_id).bind(start).bind(end).bind(serde_json::to_value(state)?).execute(&mut *tx).await?.rows_affected();
        ensure!(n == 1, "admission checkpoint is not contiguous");
        tx.commit().await?; Ok(())
    }).await
}
/// Publishes all routes and cursors with pending status under live authority.
/// The caller has independently checked each local shard's exact chunk hash.
pub(crate) async fn activate(
    db: &PgPool,
    lease: Lease,
    expected: &BTreeMap<i16, Manifest>,
) -> Result<()> {
    bounded(async {
        let mut tx=db.begin().await?;
        guard(&mut tx,lease).await?;
        let (cursor,total,state):(i32,i32,serde_json::Value)=sqlx::query_as("SELECT admission_cursor,chunk_cursor,admission_state FROM run_plans WHERE run_id=$1")
            .bind(lease.run_id).fetch_one(&mut *tx).await?;
        let actual: BTreeMap<i16,Manifest>=serde_json::from_value(state)?;
        ensure!(cursor == total && total > 0 && actual == *expected, "execution placements are not fully admitted");
        let rows:Vec<(i16,i32,i32,String,String)>=sqlx::query_as("SELECT run_shard,case_count,chunk_count,planned_chunk_hash,database_alias FROM run_plan_shards WHERE run_id=$1 ORDER BY run_shard")
            .bind(lease.run_id).fetch_all(&mut *tx).await?;
        ensure!(rows.len() == actual.len() && rows.iter().all(|(s,c,n,h,_)| actual.get(s).is_some_and(|p| p.case_count == *c && p.chunk_count == *n && p.hash == *h)), "admission differs from published plan");
        // Install routes from the same bounded shard rows whose identities passed
        // validation, preserving their published order and database aliases.
        let assignments=rows.into_iter().map(|(run_shard,_,_,_,database_alias)|super::run_create::RunShardPlacementAssignment{run_shard,database_alias}).collect::<Vec<_>>();
        super::run_create::bulk_insert_shard_placements(&mut tx,lease.run_id,&assignments).await?;
        let representatives=expected.values().map(|m|{
            let c=m.last.as_ref().expect("nonempty verified shard");
            crate::models::run_chunk::RunChunkDraft{chunk_id:c.chunk_id,run_shard:c.run_shard,profile_group_id:"default".into(),ordinal_start:c.ordinal_start,ordinal_end:c.ordinal_end}
        }).collect::<Vec<_>>();
        super::run_create::bulk_insert_run_shard_dispatch_cursors(&mut tx,lease.run_id,&representatives).await?;
        sqlx::query("UPDATE runs SET status='pending',coordinator_id=NULL,coordinator_leased_until=NULL,coordinator_heartbeat_at=NULL,error_message=NULL,updated_at=clock_timestamp() WHERE id=$1")
            .bind(lease.run_id).execute(&mut *tx).await?;
        tx.commit().await?; Ok(())
    }).await
}

/// Stops deterministic seed conflicts under current creation authority. A
/// cancellation or replacement owner always wins over this failure transition.
pub(crate) async fn fail(db: &PgPool, lease: Lease, error: &str) -> Result<()> {
    let error = error.chars().take(4096).collect::<String>();
    bounded(async {
        let mut tx=db.begin().await?;
        guard(&mut tx,lease).await?;
        sqlx::query("UPDATE runs SET status='failed',error_message=$2,completed_at=clock_timestamp(),coordinator_id=NULL,coordinator_leased_until=NULL,coordinator_heartbeat_at=NULL,updated_at=clock_timestamp() WHERE id=$1")
            .bind(lease.run_id).bind(error).execute(&mut *tx).await?;
        tx.commit().await?;Ok(())
    }).await
}

/// Read the accepted plan using ownership returned by admission, including on
/// recovery where discovery alone grants no access to protected table rows.
pub(crate) async fn load(db: &PgPool, lease: Lease) -> Result<Option<super::Plan>> {
    bounded(async {
        let mut tx = db.begin().await?;
        let sql = format!(
            "{}{}",
            crate::db::scope::system_settings(lease.tenant_id, lease.run_id),
            queries::SELECT_PLAN.replace("$1", &format!("'{}'::uuid", lease.run_id))
        );
        let row = sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .fetch_optional(&mut *tx)
            .await?;
        let plan = row
            .as_ref()
            .map(<super::Plan as sqlx::FromRow<_>>::from_row)
            .transpose()?;
        tx.commit().await?;
        Ok(plan)
    })
    .await
}

/// Load the frozen run under the same claimed identity as its plan.
pub(crate) async fn draft(db: &PgPool, lease: Lease) -> Result<crate::models::run::RunDraft> {
    bounded(async {
        let mut tx = db.begin().await?;
        let sql = format!(
            "{}SELECT * FROM runs WHERE id='{}'::uuid AND status='creating'",
            crate::db::scope::system_settings(lease.tenant_id, lease.run_id),
            lease.run_id
        );
        let row = sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .fetch_one(&mut *tx)
            .await?;
        let draft = sqlx::FromRow::from_row(&row)?;
        tx.commit().await?;
        Ok(draft)
    })
    .await
}
