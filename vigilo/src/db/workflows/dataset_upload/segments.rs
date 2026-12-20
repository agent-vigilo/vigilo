//! Placement-local segment claims. A key is registered and locked before an
//! upload can adopt it. Cleanup uses the same lock to release a claim or
//! reserve the last key for deletion. The reservation survives remote failures
//! without holding a database connection during storage I/O.

use anyhow::{
    Result,
    ensure,
};
use sqlx::{
    Postgres,
    Transaction,
};

use super::{
    Lease,
    Object,
    Upload,
    access::Access,
    bounded,
    guard,
    validate_object,
};

type Pin = Option<sqlx::types::Json<crate::contracts::case_storage::StorageVersion>>;

/// Lock exact keys in a consistent order before creating their live claims.
pub(super) async fn lock(
    tx: &mut Transaction<'_, Postgres>,
    upload: &Upload,
    keys: &[String],
) -> Result<std::collections::HashMap<String, Pin>> {
    sqlx::query(
        "INSERT INTO dataset_segments(tenant_id,object_key)
         SELECT $1,key FROM unnest($2::text[]) AS key ORDER BY key ON CONFLICT DO NOTHING",
    )
    .bind(upload.tenant_id)
    .bind(keys)
    .execute(&mut **tx)
    .await?;
    let rows: Vec<(String, bool, Option<uuid::Uuid>, Pin)> = sqlx::query_as(
        "SELECT object_key,verified,retiring_upload_id,revision FROM dataset_segments
         WHERE tenant_id=$1 AND object_key=ANY($2) ORDER BY object_key FOR UPDATE",
    )
    .bind(upload.tenant_id)
    .bind(keys)
    .fetch_all(&mut **tx)
    .await?;
    ensure!(
        rows.len() == keys.len(),
        "segment registry changed during admission"
    );
    ensure!(
        rows.iter().all(|(_, _, retiring, _)| retiring.is_none()),
        "segment cleanup is in progress; retry after cleanup completes"
    );
    Ok(rows
        .into_iter()
        .filter_map(|(key, verified, _, pin)| verified.then_some((key, pin)))
        .collect())
}

/// A verified segment is reusable across uploads while any claim protects it.
pub(super) async fn verify(
    tx: &mut Transaction<'_, Postgres>,
    upload: &Upload,
    objects: &[Object],
) -> Result<()> {
    sqlx::query(
        "WITH pending AS (
             SELECT s.object_key, o.reference->'revision' AS revision FROM dataset_segments s
             JOIN jsonb_to_recordset($2) AS o(object_key text,reference jsonb) USING(object_key)
             WHERE s.tenant_id=$1 AND NOT s.verified
             ORDER BY s.object_key FOR UPDATE OF s
         )
         UPDATE dataset_segments SET verified=true, revision=NULLIF(pending.revision,'null'::jsonb) FROM pending
         WHERE tenant_id=$1 AND dataset_segments.object_key=pending.object_key",
    )
    .bind(upload.tenant_id)
    .bind(sqlx::types::Json(objects))
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Release a non-last claim immediately. A last claim stays live until the
/// storage deletion is confirmed under the same upload lease.
pub(crate) async fn retire(db: Access<'_>, lease: Lease, object: &Object) -> Result<bool> {
    bounded(async {
        let mut tx = db.begin().await?;
        let upload = guard(&mut tx, lease, true).await?;
        validate_object(&upload, object)?;
        let (claims, retiring, can_delete): (i64, Option<uuid::Uuid>, bool) = sqlx::query_as(
            "SELECT claim_count, retiring_upload_id,
                    COALESCE(delete_retry_after <= clock_timestamp(), true)
             FROM dataset_segments
             WHERE tenant_id=$1 AND object_key=$2 FOR UPDATE",
        )
        .bind(upload.tenant_id)
        .bind(&object.object_key)
        .fetch_one(&mut *tx)
        .await?;
        ensure!(
            claims > 0 && retiring.is_none_or(|id| id == upload.id),
            "segment has no claim or is reserved by another cleanup"
        );
        ensure!(
            can_delete,
            "segment deletion is waiting for its retry quarantine"
        );
        let shared = claims > 1;
        if shared {
            mark_cleaned(&mut tx, &upload, object).await?;
        }
        let updated = sqlx::query(
            "UPDATE dataset_segments
                 SET claim_count=claim_count-$3, retiring_upload_id=$4,
                     delete_retry_after=CASE WHEN $4::uuid IS NOT NULL
                         THEN clock_timestamp()+interval '120 seconds' END
                 WHERE tenant_id=$1 AND object_key=$2",
        )
        .bind(upload.tenant_id)
        .bind(&object.object_key)
        .bind(i64::from(shared))
        .bind((!shared).then_some(upload.id))
        .execute(&mut *tx)
        .await?;
        ensure!(
            updated.rows_affected() == 1,
            "segment cleanup could not update its claim"
        );
        tx.commit().await?;
        Ok(!shared)
    })
    .await
}

/// Drop the reservation only after deletion, allowing a future upload to
/// safely recreate the exact key. A lost lease leaves the reservation for retry.
pub(crate) async fn retired(db: Access<'_>, lease: Lease, object: &Object) -> Result<()> {
    bounded(async {
        let mut tx = db.begin().await?;
        let upload = guard(&mut tx, lease, true).await?;
        let removed = sqlx::query(
            "DELETE FROM dataset_segments
             WHERE tenant_id=$1 AND object_key=$2 AND retiring_upload_id=$3",
        )
        .bind(upload.tenant_id)
        .bind(&object.object_key)
        .bind(upload.id)
        .execute(&mut *tx)
        .await?;
        ensure!(
            removed.rows_affected() == 1,
            "segment cleanup reservation changed"
        );
        mark_cleaned(&mut tx, &upload, object).await?;
        tx.commit().await?;
        Ok(())
    })
    .await
}

async fn mark_cleaned(
    tx: &mut Transaction<'_, Postgres>,
    upload: &Upload,
    object: &Object,
) -> Result<()> {
    let updated = sqlx::query(
        "UPDATE dataset_upload_objects SET cleaned=true
         WHERE upload_id=$1 AND object_key=$2 AND kind='segment' AND NOT cleaned",
    )
    .bind(upload.id)
    .bind(&object.object_key)
    .execute(&mut **tx)
    .await?;
    ensure!(updated.rows_affected() == 1, "segment claim disappeared");
    Ok(())
}
