//! Bounded, atomic checkpoints for contiguous dataset case segments.
//!
//! Registration owns every exact key before remote I/O. Acknowledgement checks
//! every persisted identity and advances one contiguous verified prefix in one
//! transaction. The upload lock serializes cleanup, takeover, and checkpoints;
//! its live fence is checked after lock acquisition. No payload enters SQL and
//! no transaction spans remote work. Single metadata objects use the parent API.
use anyhow::{
    Context,
    Result,
    ensure,
};
use sqlx::types::Json;

use super::{
    Lease,
    Object,
    access::Access,
    bounded,
    guard,
    segments,
    validate_object,
};

pub(crate) const MAX_FILES: usize = 64;
pub(crate) const MAX_PAYLOAD_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) const MAX_METADATA_BYTES: usize = 256 * 1024;

/// Size the SQL argument without retaining case bytes. The array punctuation
/// is charged by callers as well as checked again at the database boundary.
pub(crate) fn metadata_bytes(object: &Object) -> Result<usize> {
    Ok(serde_json::to_vec(object)?.len() + 1)
}

fn argument(objects: &[Object]) -> Result<serde_json::Value> {
    ensure!(
        !objects.is_empty() && objects.len() <= MAX_FILES,
        "invalid segment checkpoint file count"
    );
    let mut bytes = 0_u64;
    let mut previous = None;
    let mut keys = std::collections::BTreeSet::new();
    for object in objects {
        ensure!(
            object.kind == "segment" && object.level == 0,
            "checkpoint contains non-segment object"
        );
        let start = object.range_start.context("segment start missing")?;
        let end = object.range_end.context("segment end missing")?;
        ensure!(
            start >= 0 && end > start && previous.is_none_or(|p| p == start),
            "checkpoint ranges are not contiguous"
        );
        ensure!(keys.insert(&object.object_key), "duplicate checkpoint key");
        previous = Some(end);
        bytes = bytes
            .checked_add(object.reference.byte_count)
            .context("checkpoint byte overflow")?;
    }
    ensure!(
        bytes <= MAX_PAYLOAD_BYTES,
        "checkpoint payload exceeds byte limit"
    );
    let encoded = serde_json::to_vec(objects)?;
    ensure!(
        encoded.len() <= MAX_METADATA_BYTES,
        "checkpoint metadata exceeds byte limit"
    );
    Ok(serde_json::from_slice(&encoded)?)
}

fn same_object(old: &Object, expected: &Object) -> bool {
    old.object_key == expected.object_key
        && old.kind == expected.kind
        && old.level == expected.level
        && old.range_start == expected.range_start
        && old.range_end == expected.range_end
        && old.first_case_id == expected.first_case_id
        && old.end_case_id == expected.end_case_id
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WriteState {
    Missing,
    Verified,
    Acknowledged,
}

/// Register a bounded group in one fenced transaction. Each state indicates
/// whether transfer or acknowledgement is needed. Conflicts roll back the group.
pub(crate) async fn plan<'a>(
    db: impl Into<Access<'a>> + Send,
    lease: Lease,
    objects: &[Object],
) -> Result<Vec<WriteState>> {
    Ok(reserve(db.into(), lease, objects)
        .await?
        .into_iter()
        .map(|(state, _)| state)
        .collect())
}

pub(crate) async fn reserve(
    db: Access<'_>,
    lease: Lease,
    objects: &[Object],
) -> Result<Vec<(WriteState, crate::contracts::case_storage::ObjectRef)>> {
    let argument = argument(objects)?;
    bounded(async {
        let mut tx = db.begin().await?;
        let upload = guard(&mut tx, lease, false).await?;
        for object in objects {
            validate_object(&upload, object)?;
        }
        let keys: Vec<_> = objects.iter().map(|o| o.object_key.clone()).collect();
        let verified = segments::lock(&mut tx, &upload, &keys).await?;
        let registered: bool = sqlx::query_scalar(REGISTER)
            .bind(lease.id)
            .bind(Json(&argument))
            .bind(upload.tenant_id)
            .fetch_one(&mut *tx)
            .await?;
        ensure!(registered, "segment claim registration was incomplete");
        let starts: Vec<_> = objects.iter().map(|o| o.range_start.unwrap()).collect();
        let old: Vec<Object> = sqlx::query_as(REPLAY)
            .bind(lease.id)
            .bind(&keys)
            .bind(&starts)
            .fetch_all(&mut *tx)
            .await?;
        ensure!(
            old.len() == objects.len()
                && old
                    .iter()
                    .zip(objects)
                    .all(|(a, b)| same_object(a, b) && a.matches_plan(b)),
            "segment checkpoint replay changed content or range"
        );
        let states = old
            .into_iter()
            .map(|o| {
                let mut reference = o.reference.0;
                let state = if o.acknowledged {
                    WriteState::Acknowledged
                } else if let Some(pin) = verified.get(&o.object_key) {
                    reference.revision = pin.as_ref().map(|p| p.0.clone());
                    WriteState::Verified
                } else {
                    WriteState::Missing
                };
                (state, reference)
            })
            .collect();
        tx.commit().await?;
        Ok(states)
    })
    .await
}

/// Commit only files whose complete bytes have been verified by the caller.
/// A replay may contain an acknowledged prefix followed by contiguous new files.
/// Any gap, missing key, changed identity or lost authority leaves all progress intact.
pub(crate) async fn acknowledge<'a>(
    db: impl Into<Access<'a>> + Send,
    lease: Lease,
    objects: &[Object],
) -> Result<()> {
    let db = db.into();
    argument(objects)?;
    bounded(async {
        let mut tx = db.begin().await?;
        let upload = guard(&mut tx, lease, false).await?;
        let keys: Vec<_> = objects.iter().map(|o| o.object_key.clone()).collect();
        let old: Vec<Object> = sqlx::query_as(LOCK)
            .bind(lease.id)
            .bind(&keys)
            .fetch_all(&mut *tx)
            .await?;
        ensure!(
            old.len() == objects.len()
                && old
                    .iter()
                    .zip(objects)
                    .all(|(a, b)| same_object(a, b) && a.can_acknowledge(b)),
            "segment acknowledgement identity changed or missing"
        );
        let mut cursor = upload.case_cursor;
        let mut count = 0_i32;
        for object in &old {
            let end = object.range_end.context("missing segment end")?;
            if object.acknowledged {
                ensure!(
                    count == 0 && end <= upload.case_cursor,
                    "acknowledged segment lies beyond progress"
                );
            } else {
                ensure!(
                    object.range_start == Some(cursor) && end <= upload.identity.case_count,
                    "segment acknowledgement gap, overlap or excess"
                );
                cursor = end;
                count += 1;
            }
        }
        if count > 0 {
            segments::verify(&mut tx, &upload, objects).await?;
            sqlx::query(ADVANCE)
                .bind(lease.id)
                .bind(cursor)
                .bind(count)
                .execute(&mut *tx)
                .await?;
            let changed = sqlx::query(ACKNOWLEDGE)
                .bind(lease.id)
                .bind(Json(objects))
                .execute(&mut *tx)
                .await?;
            ensure!(
                changed.rows_affected() == count as u64,
                "segment acknowledgement count changed"
            );
        }
        tx.commit().await?;
        Ok(())
    })
    .await
}

const REGISTER: &str = r#"
WITH claimed AS (
    INSERT INTO dataset_upload_objects(tenant_id,upload_id,object_key,kind,level,range_start,range_end,reference,first_case_id,end_case_id)
    SELECT $3,$1,r.object_key,r.kind,r.level,r.range_start,r.range_end,r.reference,r.first_case_id,r.end_case_id
    FROM jsonb_to_recordset($2) AS r(object_key text,kind text,level smallint,range_start integer,range_end integer,reference jsonb,first_case_id uuid,end_case_id uuid)
    ON CONFLICT DO NOTHING RETURNING object_key
), counted AS (
    UPDATE dataset_segments AS segment SET claim_count=claim_count+1
    FROM claimed WHERE segment.tenant_id=$3 AND segment.object_key=claimed.object_key
    RETURNING segment.object_key
)
SELECT (SELECT count(*) FROM claimed) = (SELECT count(*) FROM counted)
"#;
// Matching both keys and logical slots detects conflicting retries even when
// ON CONFLICT suppressed an insertion. Uniqueness bounds this to at most 128 rows.
const REPLAY: &str = r#"
SELECT * FROM dataset_upload_objects WHERE upload_id=$1
AND (object_key=ANY($2) OR (kind='segment' AND level=0 AND range_start=ANY($3)))
ORDER BY range_start LIMIT 129
"#;
const LOCK: &str = r#"
SELECT * FROM dataset_upload_objects WHERE upload_id=$1 AND object_key=ANY($2)
ORDER BY range_start LIMIT 65 FOR UPDATE
"#;
const ADVANCE: &str =
    "UPDATE dataset_uploads SET case_cursor=$2,segment_count=segment_count+$3 WHERE id=$1";
const ACKNOWLEDGE: &str = "UPDATE dataset_upload_objects d SET acknowledged=true,reference=o.reference FROM jsonb_to_recordset($2) AS o(object_key text,reference jsonb) WHERE d.upload_id=$1 AND d.object_key=o.object_key AND NOT d.acknowledged";
