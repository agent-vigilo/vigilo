//! Local ownership of response objects between admission and settlement.
//!
//! Every PUT gets a fresh database-issued identity. The guarded terminal write
//! consumes its row atomically. Cleanup competes for that row, never for an
//! attempt or a prefix. It permanently fences publication before remote I/O.
//! Only failed or abandoned uploads survive here after a shard moves.

use sqlx::PgPool;

use super::*;
use crate::blob_storage::DEFAULT_OPERATION_SECONDS;

pub(super) enum Authority<'a> {
    Chunk(&'a PgPool, &'a RunChunk),
    #[cfg(test)]
    Fixture,
}

impl Authority<'_> {
    /// Commit the reservation before any object I/O. The grace period covers
    /// the complete bounded writer lifetime plus another reconciliation window.
    pub(super) async fn reserve(&self, binding: &str, digest: &str, bytes: u64) -> Result<Uuid> {
        let (db, chunk) = match self {
            Self::Chunk(db, chunk) => (*db, *chunk),
            #[cfg(test)]
            Self::Fixture => return Ok(Uuid::now_v7()),
        };
        let mut tx = db.begin().await?;
        crate::db::scope::lock_system_shard(
            &mut tx,
            chunk.tenant_id,
            chunk.run_id,
            chunk.run_shard,
        )
        .await?;
        let id = sqlx::query_scalar::<_,Uuid>(
            "INSERT INTO response_uploads
             (tenant_id,run_id,run_shard,chunk_id,lease_token,write_epoch,binding,digest,byte_count,eligible_at)
             SELECT c.tenant_id,c.run_id,c.run_shard,c.id,c.lease_token,a.write_epoch,$7,$8,$9,
                    clock_timestamp() + make_interval(secs => $10)
             FROM run_chunks c JOIN local_shard_admissions a USING (tenant_id,run_id,run_shard)
             WHERE c.tenant_id=$1 AND c.run_id=$2 AND c.run_shard=$3 AND c.id=$4
               AND c.status='leased' AND c.lease_token=$5 AND c.leased_until > clock_timestamp()
               AND a.write_epoch=$6 AND a.state IN ('open','draining')
             FOR SHARE OF c
             RETURNING upload_id"
        ).bind(chunk.tenant_id).bind(chunk.run_id).bind(chunk.run_shard).bind(chunk.id)
         .bind(chunk.lease_token).bind(chunk.write_epoch).bind(binding).bind(digest)
         .bind(i64::try_from(bytes)?).bind((2 * DEFAULT_OPERATION_SECONDS) as f64)
         .fetch_optional(&mut *tx).await?
         .ok_or_else(|| anyhow::anyhow!("lost response upload authority"))?;
        tx.commit().await?;
        Ok(id)
    }
}

#[derive(sqlx::FromRow)]
struct Candidate {
    upload_id: Uuid,
    run_id: Uuid,
    run_shard: i16,
    digest: String,
    byte_count: i64,
    retained: bool,
}

/// Inspect at most one indexed page. Rotate still-live leases to the back of
/// the queue, so a long-running chunk cannot starve later cleanup. A crashed
/// or cancelled sweep leaves a retryable claim, never a publishable row.
pub(crate) async fn sweep(
    db: &PgPool,
    tenant: Uuid,
    binding: &str,
    alias: &str,
    store: &dyn BlobStorage,
    limit: u16,
    cancel: &CancellationToken,
) -> Result<usize> {
    validate_digest(binding)?;
    ensure!(
        (1..=100).contains(&limit),
        "invalid response cleanup page size"
    );
    ensure!(!cancel.is_cancelled(), "response cleanup cancelled");
    let token = Uuid::now_v7();
    // A restricted view could hide a lease or even a single surviving member.
    // Use the pack membership index in the same bounded claim statement.
    let mut tx = db.begin().await?;
    sqlx::query("SET LOCAL row_security = off")
        .execute(&mut *tx)
        .await?;
    let candidates = sqlx::query_as::<_, Candidate>(
        "WITH page AS MATERIALIZED (
            SELECT upload_id FROM response_uploads
            WHERE tenant_id=$1 AND binding=$2 AND eligible_at <= statement_timestamp()
            ORDER BY eligible_at, upload_id LIMIT $3 FOR UPDATE SKIP LOCKED
         ), claimed AS (
            UPDATE response_uploads u
            SET eligible_at=clock_timestamp()+make_interval(secs => $4),
                cleanup_token=CASE WHEN u.cleanup_token IS NULL AND EXISTS (
                    SELECT 1 FROM run_chunks c
                    WHERE c.run_id=u.run_id AND c.run_shard=u.run_shard AND c.id=u.chunk_id
                      AND c.tenant_id=u.tenant_id AND c.status='leased'
                      AND c.lease_token=u.lease_token AND c.leased_until > clock_timestamp()
                ) THEN NULL ELSE $5 END
            FROM page WHERE u.upload_id=page.upload_id
            RETURNING u.*
         )
         SELECT upload_id,run_id,run_shard,digest,byte_count,
                EXISTS (
                    SELECT 1 FROM execution_attempts a
                    WHERE a.run_id=u.run_id AND a.run_shard=u.run_shard
                      AND a.response_evidence ? 'location'
                      AND (a.response_evidence #>> '{location,upload_id}')::uuid=u.upload_id
                ) AS retained
         FROM claimed u WHERE cleanup_token=$5",
    )
    .bind(tenant)
    .bind(binding)
    .bind(i64::from(limit))
    .bind((2 * DEFAULT_OPERATION_SECONDS) as f64)
    .bind(token)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let mut removed = Vec::with_capacity(candidates.len());
    let mut failure = None;
    for candidate in candidates {
        if candidate.retained {
            failure.get_or_insert_with(|| {
                anyhow::anyhow!(
                    "response upload {} has committed members",
                    candidate.upload_id
                )
            });
            continue;
        }
        validate_digest(&candidate.digest)?;
        let reference = ObjectRef {
            storage_alias: alias.to_owned(),
            key: objects::key(
                tenant,
                candidate.run_id,
                candidate.run_shard,
                binding,
                candidate.upload_id,
                &candidate.digest,
            ),
            schema: StorageFormat::ResponsePack,
            hash_scheme: HashScheme::Blake3,
            digest: candidate.digest,
            byte_count: u64::try_from(candidate.byte_count)?,
            revision: None,
        };
        // One unavailable object must not keep the rest of this page
        // permanently queued. Preserve every uncertain claim for retry.
        match store
            .remove_owned(&reference, Budget::standard(), cancel)
            .await
        {
            Ok(()) => removed.push(candidate.upload_id),
            Err(error) => {
                failure.get_or_insert(error.into());
                if cancel.is_cancelled() {
                    break;
                }
            }
        }
    }
    if !removed.is_empty() {
        let result=sqlx::query("DELETE FROM response_uploads WHERE tenant_id=$1 AND binding=$2 AND cleanup_token=$3 AND upload_id=ANY($4)")
            .bind(tenant).bind(binding).bind(token).bind(&removed).execute(db).await?;
        ensure!(
            result.rows_affected() == removed.len() as u64,
            "lost response cleanup claim"
        );
    }
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(removed.len())
}
