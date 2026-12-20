//! Placement-local renewal of published version receipts. Claims are short
//! SQL statements. Network work runs outside a transaction, followed by one
//! fenced checkpoint for verified successes. A lost worker leaves retryable
//! work and never changes the immutable source evidence.
use std::{
    collections::BTreeMap,
    time::Duration,
};

use anyhow::{
    Result,
    ensure,
};
use futures_util::{
    StreamExt,
    stream,
};
use sqlx::{
    PgPool,
    types::Json,
};
use tokio::time::timeout;
use tracing::{
    error,
    warn,
};
use uuid::Uuid;

use crate::blob_storage::{
    config::OwnerConfig,
    s3::S3Transport,
};

const DAY: i64 = 86_400;
const WINDOW: i64 = 365 * DAY;
const LEAD: i64 = 30 * DAY;
const PAGE: i64 = 64;
const WIDTH: usize = 4;

#[derive(sqlx::FromRow)]
struct Job {
    id: i64,
    object_key: String,
    version_id: String,
    byte_count: i64,
    retain_until: i64,
    due_at: i64,
}

/// Counts for one bounded pass. Failed versions remain due after the claim
/// timeout. Expired counts describe gaps observed before recovery.
#[derive(Debug, Default)]
pub struct Renewal {
    pub verified: usize,
    pub failed: usize,
    pub expired: usize,
    pub full_page: bool,
}

/// Trusted maintenance for one database placement and storage binding.
/// Supply operator-owned TOML only. It may reference local credential
/// variables and CA files. Repeat while `full_page` is true. Schedule daily
/// and retry failures after five minutes, including for former bindings.
pub async fn renew_page(pool: &PgPool, storage_toml: &str) -> Result<Renewal> {
    let owner = super::datasets::owner(storage_toml, false)?;
    let store = open_transport(&owner).await?;
    page(pool, &owner.binding_hash()?, &store, now(pool).await?).await
}

pub(crate) async fn open_transport(owner: &OwnerConfig) -> Result<S3Transport> {
    let store = owner.maintenance_transport().await?;
    timeout(Duration::from_secs(30), store.audit_retention()).await??;
    Ok(store)
}

/// Hold a fixed discovery horizon so concurrent uploads and failed claims
/// cannot keep one placement busy indefinitely. Resume on the next pass.
pub(crate) async fn sweep(pool: &PgPool, stores: &BTreeMap<String, S3Transport>) -> Result<bool> {
    let cutoff = now(pool).await?;
    let configured: Vec<_> = stores.keys().cloned().collect();
    let missing=sqlx::query_scalar::<_,bool>(
        "SELECT EXISTS(SELECT FROM storage_retention WHERE check_at <= $1 AND NOT(binding=ANY($2)))")
        .bind(cutoff).bind(&configured).fetch_one(pool).await?;
    if missing {
        error!("due storage retention work has no audited binding");
    }
    let mut complete = !missing;
    for (binding, store) in stores {
        // Cap a pass at 32,768 versions per binding. A degraded endpoint
        // also yields to other placements after one page of failures.
        for index in 1..=512 {
            let report = page(pool, binding, store, cutoff).await?;
            if report.verified > 0 || report.failed > 0 {
                tracing::info!(
                    verified = report.verified,
                    failed = report.failed,
                    expired = report.expired,
                    "storage retention checkpoint"
                );
            }
            if report.failed > 0 {
                complete = false;
                if report.verified == 0 {
                    break;
                }
            }
            if !report.full_page {
                break;
            }
            if index == 512 {
                complete = false;
            }
        }
    }
    let outstanding: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT FROM storage_retention WHERE claim IS NOT NULL)")
            .fetch_one(pool)
            .await?;
    Ok(complete && !outstanding)
}

async fn now(pool: &PgPool) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT floor(extract(epoch FROM clock_timestamp()))::bigint")
            .fetch_one(pool)
            .await?,
    )
}

async fn claim(pool: &PgPool, binding: &str, cutoff: i64, token: Uuid) -> Result<Vec<Job>> {
    Ok(sqlx::query_as(
        "WITH due AS (
            SELECT id, check_at AS due_at FROM storage_retention r
            WHERE binding=$1 AND check_at <= $2 AND CASE source
              WHEN 'dataset' THEN EXISTS(SELECT FROM dataset_catalog d WHERE d.id=r.owner_id)
              WHEN 'plan' THEN EXISTS(SELECT FROM run_plans p WHERE p.run_id=r.owner_id AND p.status='ready')
              WHEN 'artifact' THEN EXISTS(SELECT FROM cell_evaluator_artifacts a WHERE a.id=r.owner_id AND a.state='ready' AND a.idle_after IS NULL)
              ELSE true END
            ORDER BY check_at,id LIMIT $3 FOR UPDATE SKIP LOCKED
        )
        UPDATE storage_retention r SET claim=$4,check_at=floor(extract(epoch FROM clock_timestamp()))+300
        FROM due WHERE r.id=due.id
        RETURNING r.id,object_key,version_id,byte_count,retain_until,due_at")
        .bind(binding).bind(cutoff).bind(PAGE).bind(token).fetch_all(pool).await?)
}

async fn checkpoint(pool: &PgPool, token: Uuid, verified: &[(i64, i64)]) -> Result<()> {
    if verified.is_empty() {
        return Ok(());
    }
    let updated = sqlx::query(
        "UPDATE storage_retention r SET retain_until=(v->>1)::bigint,
            check_at=(v->>1)::bigint-$3,claim=NULL
         FROM jsonb_array_elements($2) v
         WHERE claim=$1 AND r.id=(v->>0)::bigint",
    )
    .bind(token)
    .bind(Json(verified))
    .bind(LEAD)
    .execute(pool)
    .await?;
    ensure!(
        updated.rows_affected() == verified.len() as u64,
        "retention claim replaced"
    );
    Ok(())
}

async fn page(pool: &PgPool, binding: &str, store: &S3Transport, cutoff: i64) -> Result<Renewal> {
    let token = Uuid::now_v7();
    let jobs = claim(pool, binding, cutoff, token).await?;
    let mut report = Renewal {
        full_page: jobs.len() == PAGE as usize,
        ..Default::default()
    };
    let mut verified = Vec::with_capacity(jobs.len());
    let count = jobs.len();
    let mut work = stream::iter(jobs)
        .map(|job| async move {
            if job.retain_until <= cutoff {
                error!(receipt = job.id, "storage retention expired");
            } else if job.retain_until < cutoff + DAY || job.due_at < cutoff - DAY {
                warn!(
                    receipt = job.id,
                    "storage retention renewal is late or has less than one day remaining"
                );
            }
            let result = timeout(
                Duration::from_secs(15),
                store.renew(
                    &job.object_key,
                    &job.version_id,
                    job.byte_count,
                    job.retain_until,
                    cutoff + WINDOW,
                ),
            )
            .await;
            (job, result)
        })
        .buffer_unordered(WIDTH);
    while let Some((job, result)) = work.next().await {
        report.expired += usize::from(job.retain_until <= cutoff);
        match result {
            Ok(Ok(deadline)) => verified.push((job.id, deadline)),
            Ok(Err(e)) => error!(receipt=job.id,error=%e,"storage retention verification failed"),
            Err(_) => error!(receipt = job.id, "storage retention request timed out"),
        }
    }
    checkpoint(pool, token, &verified).await?;
    report.verified = verified.len();
    report.failed = count - verified.len();
    Ok(report)
}

#[cfg(test)]
mod tests;
