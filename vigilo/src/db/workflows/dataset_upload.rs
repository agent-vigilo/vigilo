//! Durable dataset-upload authority and compact file progress in the control DB.
//!
//! Every mutation locks one upload and checks its live generation/owner fence.
//! No transaction spans storage I/O. Objects are recorded before PUT and acknowledged
//! afterward; segment acknowledgements advance only contiguous ordinal coverage.
//! Publication atomically inserts a catalog reference and closes the upload.
//! Abort/expiry revoke authority and quarantine exact-key cleanup beyond the last
//! possible 120-second request deadline. SQL tombstones remain for retention policy.
use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::Serialize;
use sqlx::{
    PgPool,
    Postgres,
    Transaction,
    types::Json,
};
use uuid::Uuid;
pub(crate) mod access;
pub(crate) mod checkpoints;
mod queries;
pub(crate) mod segments;
use access::Access;
// Abort/expiry SQL quarantines writes for 120 seconds. Changing the shared
// operation default requires updating and re-verifying that cleanup contract.
const _: () = assert!(crate::blob_storage::DEFAULT_OPERATION_SECONDS == 120);

use crate::contracts::case_storage::{
    DatasetManifest,
    FormatLimits,
    ObjectRef,
    identity::DatasetIdentity,
};

#[derive(Debug, Clone, sqlx::FromRow, Serialize)]
pub(crate) struct Upload {
    #[serde(skip)]
    pub tenant_id: Uuid,
    pub id: Uuid,
    pub status: String,
    pub storage_alias: String,
    pub binding_hash: String,
    #[serde(skip)]
    pub base_upload_id: Option<Uuid>,
    pub identity: Json<DatasetIdentity>,
    pub limits: Json<FormatLimits>,
    pub case_cursor: i32,
    pub segment_count: i32,
    pub generation: i64,
    pub lease_owner: Option<Uuid>,
    pub leased_until: Option<chrono::DateTime<chrono::Utc>>,
    pub expires_at: chrono::DateTime<chrono::Utc>,
    pub cleanup_after: Option<chrono::DateTime<chrono::Utc>>,
    pub cleaned_at: Option<chrono::DateTime<chrono::Utc>>,
}
impl Upload {
    pub(crate) fn dataset_prefix(&self) -> String {
        format!(
            "tenants/{}/storage/{}/datasets/{}",
            self.tenant_id, self.binding_hash, self.identity.dataset_id
        )
    }

    pub(crate) fn asset_key(
        &self,
        schema: crate::contracts::case_storage::StorageFormat,
        digest: &str,
    ) -> String {
        let kind = if schema == crate::contracts::case_storage::StorageFormat::AssetPack {
            "packs"
        } else {
            "pages"
        };
        format!(
            "{}/assets/{}/{kind}/{digest}",
            self.dataset_prefix(),
            self.id
        )
    }

    pub(crate) fn segment_key(&self, digest: &str) -> String {
        format!("{}/segments/{digest}", self.dataset_prefix())
    }

    pub(crate) fn publication_key(
        &self,
        kind: &str,
        level: i16,
        start: i32,
        end: i32,
        digest: &str,
    ) -> String {
        format!(
            "{}/versions/{}/publications/{}/{kind}/{level}/{start}-{end}/{digest}",
            self.dataset_prefix(),
            self.identity.dataset_version_id,
            self.id
        )
    }
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct Lease {
    pub id: Uuid,
    pub owner: Uuid,
    pub generation: i64,
}
#[derive(Debug, Clone, sqlx::FromRow, Serialize)]
pub(crate) struct Object {
    pub object_key: String,
    pub kind: String,
    pub level: i16,
    pub range_start: Option<i32>,
    pub range_end: Option<i32>,
    pub reference: Json<ObjectRef>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_members: Option<Json<Vec<ObjectRef>>>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_case_id: Option<Uuid>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_case_id: Option<Uuid>,
    pub acknowledged: bool,
}
impl Object {
    fn matches_plan(&self, planned: &Self) -> bool {
        self.reference.matches_plan(&planned.reference)
            && match (&self.asset_members, &planned.asset_members) {
                (None, None) => true,
                (Some(a), Some(b)) => {
                    a.len() == b.len() && a.iter().zip(b.iter()).all(|(a, b)| a.matches_plan(b))
                }
                _ => false,
            }
    }

    fn can_acknowledge(&self, written: &Self) -> bool {
        if self.acknowledged {
            self.reference == written.reference && self.asset_members == written.asset_members
        } else {
            written.matches_plan(self)
        }
    }

    /// Run preparation and dataset ingestion use the same disposable probe
    /// format. A kind label alone cannot make a retained file disposable.
    pub(crate) fn validate_probe(
        &self,
        owner: Uuid,
        alias: &str,
        limits: &FormatLimits,
    ) -> Result<()> {
        let suffix = self
            .object_key
            .strip_prefix(&format!("capability-probes/{owner}/"))
            .context("probe outside owner")?;
        let id = Uuid::parse_str(suffix).context("invalid probe identity")?;
        ensure!(
            id.get_version_num() == 7
                && id.to_string() == suffix
                && self.kind == "probe"
                && self.level == 0
                && self.range_start.is_none()
                && self.range_end.is_none()
                && self.reference.0
                    == ObjectRef::for_bytes(
                        alias.to_owned(),
                        self.object_key.clone(),
                        crate::contracts::case_storage::StorageFormat::DatasetManifest,
                        b"probe-a",
                        limits
                    )?,
            "invalid capability probe ownership"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, sqlx::FromRow, Serialize)]
pub(crate) struct Catalog {
    pub id: Uuid,
    pub manifest: Json<ObjectRef>,
}

/// Bound pool waits, lock waits and SQL execution as a single database operation.
async fn bounded<T>(future: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(std::time::Duration::from_secs(30), future).await?
}

pub(crate) async fn load<'e, E: sqlx::Executor<'e, Database = sqlx::Postgres>>(
    db: E,
    id: Uuid,
) -> Result<Upload> {
    bounded(async {
        Ok(sqlx::query_as::<_, Upload>(queries::SELECT_UPLOAD)
            .bind(id)
            .fetch_one(db)
            .await?)
    })
    .await
}
pub(crate) async fn catalog<'e, E: sqlx::Executor<'e, Database = sqlx::Postgres>>(
    db: E,
    id: Uuid,
) -> Result<Option<Catalog>> {
    bounded(async {
        Ok(sqlx::query_as(queries::SELECT_CATALOG)
            .bind(id)
            .fetch_optional(db)
            .await?)
    })
    .await
}
pub(crate) async fn reusable<'a>(
    db: impl Into<Access<'a>> + Send,
    alias: &str,
    binding: &str,
    identity: &DatasetIdentity,
    limits: &FormatLimits,
) -> Result<Option<Catalog>> {
    let db = db.into();
    bounded(async {
        let mut c = db.connection().await?;
        let result = sqlx::query_as(queries::FIND_REUSABLE)
            .bind(alias)
            .bind(binding)
            .bind(&identity.dataset_hash)
            .bind(Json(limits))
            .bind(identity.dataset_version_id)
            .bind(Json(identity))
            .fetch_optional(&mut *c)
            .await?;
        c.finish().await?;
        Ok(result)
    })
    .await
}

/// Creating/replaying an upload never changes its admitted identity or owner.
pub(crate) async fn begin<'a>(
    db: impl Into<Access<'a>> + Send,
    id: Uuid,
    alias: &str,
    binding: &str,
    identity: &DatasetIdentity,
    limits: &FormatLimits,
) -> Result<Upload> {
    register(db.into(), id, alias, binding, identity, limits, false).await
}

/// Resolve the winning UUID after concurrent registration. A stale or
/// changed source must fail before a lease or any storage access.
pub(crate) async fn begin_prepared<'a>(
    db: impl Into<Access<'a>> + Send,
    id: Uuid,
    alias: &str,
    binding: &str,
    prepared: &mut crate::dataset_ingestion::input::Prepared,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<Upload> {
    let db = db.into();
    if prepared.fields.generated_id.is_none() {
        return begin(db, id, alias, binding, &prepared.identity, &prepared.limits).await;
    }
    let row = register(
        db,
        id,
        alias,
        binding,
        &prepared.identity,
        &prepared.limits,
        true,
    )
    .await?;
    prepared.reconcile(&row.identity, cancel).await?;
    Ok(row)
}

async fn register(
    db: Access<'_>,
    id: Uuid,
    alias: &str,
    binding: &str,
    identity: &DatasetIdentity,
    limits: &FormatLimits,
    generated: bool,
) -> Result<Upload> {
    limits.validate()?;
    crate::contracts::case_storage::validate_digest(&identity.dataset_hash)?;
    ensure!(
        identity.case_count > 0
            && identity
                .dataset_version
                .as_ref()
                .is_none_or(|s| s.len() <= 1024),
        "invalid dataset identity"
    );
    bounded(async {
        let mut c = db.connection().await?;
        sqlx::query(queries::INSERT_UPLOAD)
            .bind(id)
            .bind(alias)
            .bind(binding)
            .bind(Json(identity))
            .bind(Json(limits))
            .execute(&mut *c)
            .await?;
        let row = load(&mut *c, id).await?;
        db.verify(&row)?;
        ensure!(
            row.storage_alias == alias
                && row.binding_hash == binding
                && (row.identity.0 == *identity
                    || (generated
                        && row.identity.dataset_hash == identity.dataset_hash
                        && row.identity.files_hash == identity.files_hash))
                && row.limits.0 == *limits,
            "upload replay changed identity, segmentation, or storage owner"
        );
        c.finish().await?;
        Ok(row)
    })
    .await
}
pub(crate) async fn claim<'a>(
    db: impl Into<Access<'a>> + Send,
    id: Uuid,
    cleanup: bool,
) -> Result<Lease> {
    let db = db.into();
    bounded(async {
        let mut c = db.connection().await?;
        let owner = Uuid::now_v7();
        let generation: Option<i64> = sqlx::query_scalar(queries::CLAIM_UPLOAD)
            .bind(id)
            .bind(owner)
            .bind(cleanup)
            .fetch_optional(&mut *c)
            .await?;
        let lease = Lease {
            id,
            owner,
            generation: generation.ok_or_else(|| {
                anyhow::anyhow!(
                    "upload is leased, terminal, expired, or waiting for cleanup quarantine"
                )
            })?,
        };
        c.finish().await?;
        Ok(lease)
    })
    .await
}
async fn guard(tx: &mut Transaction<'_, Postgres>, lease: Lease, cleanup: bool) -> Result<Upload> {
    let row = sqlx::query_as::<_, Upload>(queries::LOCK_LIVE_UPLOAD)
        .bind(lease.id)
        .bind(lease.owner)
        .bind(lease.generation)
        .bind(cleanup)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| anyhow::anyhow!("dataset upload authority lost"))?;
    // Re-check wall-clock authority after the row lock is acquired: time can
    // advance while SELECT FOR UPDATE waits even if the row itself is unchanged.
    let renewed = sqlx::query(queries::RENEW_LIVE_UPLOAD)
        .bind(lease.id)
        .bind(lease.owner)
        .bind(lease.generation)
        .bind(cleanup)
        .execute(&mut **tx)
        .await?;
    ensure!(
        renewed.rows_affected() == 1,
        "dataset upload authority expired during lock acquisition"
    );
    Ok(row)
}
pub(crate) async fn release<'a>(db: impl Into<Access<'a>> + Send, lease: Lease) -> Result<()> {
    let db = db.into();
    bounded(async {
        let mut c = db.connection().await?;
        sqlx::query(queries::YIELD_UPLOAD)
            .bind(lease.id)
            .bind(lease.owner)
            .bind(lease.generation)
            .execute(&mut *c)
            .await?;
        c.finish().await?;
        Ok(())
    })
    .await
}

/// Record exact ownership before I/O. A replay must match the same logical slot,
/// including its bytes, range, schema and owner. SQL stores no payload or case IDs.
pub(crate) async fn plan<'a>(
    db: impl Into<Access<'a>> + Send,
    lease: Lease,
    object: &Object,
    cleanup: bool,
) -> Result<bool> {
    let db = db.into();
    ensure!(
        !cleanup || object.kind == "probe",
        "cleanup cannot plan data"
    );
    if object.kind == "segment" {
        let states = checkpoints::plan(db, lease, std::slice::from_ref(object)).await?;
        return Ok(states[0] == checkpoints::WriteState::Acknowledged);
    }
    Ok(reserve(db, lease, object, cleanup).await?.acknowledged)
}

/// Return previously acknowledged pins in the same transaction as registration.
pub(crate) async fn reserve(
    db: Access<'_>,
    lease: Lease,
    object: &Object,
    cleanup: bool,
) -> Result<Object> {
    ensure!(
        object.kind != "segment" && (!cleanup || object.kind == "probe"),
        "invalid upload reservation"
    );
    bounded(async {
        let mut tx = db.begin().await?;
        let upload = guard(&mut tx, lease, cleanup).await?;
        validate_object(&upload, object)?;
        let inserted = sqlx::query_as(queries::REGISTER_OBJECT)
            .bind(lease.id)
            .bind(&object.object_key)
            .bind(&object.kind)
            .bind(object.level)
            .bind(object.range_start)
            .bind(object.range_end)
            .bind(&object.reference)
            .bind(&object.asset_members)
            .fetch_optional(&mut *tx)
            .await?;
        // A conflict can be on the key or the logical slot. Recover the stored
        // inventory and any acknowledged versions without rewriting the row.
        let old: Object = match inserted {
            Some(row) => row,
            None => {
                sqlx::query_as(queries::SELECT_OBJECT_SLOT)
                    .bind(lease.id)
                    .bind(&object.object_key)
                    .bind(&object.kind)
                    .bind(object.level)
                    .bind(object.range_start)
                    .fetch_one(&mut *tx)
                    .await?
            }
        };
        ensure!(
            old.matches_plan(object)
                && old.kind == object.kind
                && old.level == object.level
                && old.range_start == object.range_start
                && old.range_end == object.range_end,
            "object replay changed stored content or range"
        );
        tx.commit().await?;
        Ok(old)
    })
    .await
}
/// Validate the exact owned object independently of SQL segmentation.
pub(crate) fn validate_object(upload: &Upload, object: &Object) -> Result<()> {
    if object.kind == "probe" {
        return object.validate_probe(upload.id, &upload.storage_alias, &upload.limits);
    }
    object.reference.validate(&upload.limits)?;
    if object.kind == "assets" {
        use crate::contracts::case_storage::StorageFormat;
        let extra = object
            .asset_members
            .as_ref()
            .context("missing asset inventory")?;
        let start = object.range_start.context("missing asset batch ordinal")?;
        ensure!(
            start >= 0
                && object.range_end == start.checked_add(1)
                && object.level == 0
                && extra.len() < 64
                && object.object_key == object.reference.key,
            "invalid asset batch"
        );
        for member in std::iter::once(&object.reference.0).chain(extra.iter()) {
            member.validate(&upload.limits)?;
            ensure!(
                matches!(
                    member.schema,
                    StorageFormat::AssetPack | StorageFormat::AssetIndex
                ) && member.storage_alias == upload.storage_alias
                    && member.key == upload.asset_key(member.schema, &member.digest),
                "asset outside upload"
            );
        }
        return Ok(());
    }
    let expected_schema = match object.kind.as_str() {
        "segment" => crate::contracts::case_storage::StorageFormat::CaseSegment,
        "index" => crate::contracts::case_storage::StorageFormat::OrdinalIndex,
        "source" => crate::contracts::case_storage::StorageFormat::DatasetSourceFields,
        "manifest" => crate::contracts::case_storage::StorageFormat::DatasetManifest,
        _ => anyhow::bail!("unknown upload object kind"),
    };
    ensure!(
        object.reference.schema == expected_schema && (object.kind == "index" || object.level == 0),
        "upload object kind/schema mismatch"
    );
    ensure!(
        object.range_start.is_some_and(|s| s >= 0)
            && object.range_end.is_some_and(
                |e| e > object.range_start.unwrap_or(e) && e <= upload.identity.case_count
            ),
        "invalid upload object range"
    );
    ensure!(
        object.reference.storage_alias == upload.storage_alias
            && object.object_key == object.reference.key,
        "object owner mismatch"
    );
    let owned = match object.kind.as_str() {
        "segment" => object.object_key == upload.segment_key(&object.reference.digest),
        kind => {
            object.object_key
                == upload.publication_key(
                    kind,
                    object.level,
                    object.range_start.context("missing object range")?,
                    object.range_end.context("missing object range")?,
                    &object.reference.digest,
                )
        }
    };
    ensure!(owned, "object key is outside upload ownership");
    Ok(())
}
pub(crate) async fn acknowledge<'a>(
    db: impl Into<Access<'a>> + Send,
    lease: Lease,
    object: &Object,
    cleanup: bool,
) -> Result<()> {
    let db = db.into();
    if object.kind == "segment" {
        ensure!(!cleanup, "cleanup cannot acknowledge a segment");
        return checkpoints::acknowledge(db, lease, std::slice::from_ref(object)).await;
    }
    bounded(async {
        let mut tx = db.begin().await?;
        guard(&mut tx, lease, cleanup).await?;
        let old: Object = sqlx::query_as(queries::LOCK_OBJECT)
            .bind(lease.id)
            .bind(&object.object_key)
            .fetch_one(&mut *tx)
            .await?;
        ensure!(
            old.can_acknowledge(object),
            "acknowledgement identity changed"
        );
        ensure!(old.kind == object.kind, "acknowledgement kind changed");
        sqlx::query(queries::ACKNOWLEDGE_OBJECT)
            .bind(lease.id)
            .bind(&object.object_key)
            .bind(&object.reference)
            .bind(&object.asset_members)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    })
    .await
}
pub(crate) async fn objects<'a>(
    db: impl Into<Access<'a>> + Send,
    id: Uuid,
    kind: &str,
    level: i16,
    after: i32,
) -> Result<Vec<Object>> {
    let db = db.into();
    bounded(async {
        let mut c = db.connection().await?;
        let result = sqlx::query_as(queries::SELECT_OBJECT_PAGE)
            .bind(id)
            .bind(kind)
            .bind(level)
            .bind(after)
            .fetch_all(&mut *c)
            .await?;
        c.finish().await?;
        Ok(result)
    })
    .await
}
pub(crate) async fn pending_cleanup<'a>(
    db: impl Into<Access<'a>> + Send,
    id: Uuid,
    probes_only: bool,
    limit: i64,
) -> Result<Vec<Object>> {
    let db = db.into();
    ensure!((1..=256).contains(&limit), "invalid cleanup page limit");
    bounded(async {
        let mut c = db.connection().await?;
        let result = sqlx::query_as(queries::SELECT_CLEANUP_PAGE)
            .bind(id)
            .bind(probes_only)
            .bind(limit)
            .fetch_all(&mut *c)
            .await?;
        c.finish().await?;
        Ok(result)
    })
    .await
}
/// Preserve the first reference as the ledger key. Only remove an already
/// deleted suffix when a cleanup page ends inside a group.
pub(crate) async fn trim_assets(
    db: Access<'_>,
    lease: Lease,
    object: &Object,
    retain: usize,
) -> Result<()> {
    let members = object
        .asset_members
        .as_ref()
        .context("missing asset inventory")?;
    ensure!(retain < members.len(), "empty cleanup progress");
    bounded(async {
        let mut tx=db.begin().await?;
        guard(&mut tx,lease,true).await?;
        let result=sqlx::query("UPDATE dataset_upload_objects SET asset_members=$3
            WHERE upload_id=$1 AND object_key=$2 AND kind='assets' AND NOT cleaned AND asset_members=$4")
            .bind(lease.id).bind(&object.object_key).bind(Json(&members[..retain])).bind(members)
            .execute(&mut *tx).await?;
        ensure!(result.rows_affected()==1,"asset cleanup ownership changed");
        tx.commit().await?;
        Ok(())
    }).await
}

pub(crate) async fn cleaned<'a>(
    db: impl Into<Access<'a>> + Send,
    lease: Lease,
    key: &str,
    cleanup: bool,
) -> Result<()> {
    let db = db.into();
    bounded(async {
        let mut tx = db.begin().await?;
        guard(&mut tx, lease, cleanup).await?;
        sqlx::query(queries::MARK_OBJECT_CLEANED)
            .bind(lease.id)
            .bind(key)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    })
    .await
}
pub(crate) async fn finalizing<'a>(db: impl Into<Access<'a>> + Send, lease: Lease) -> Result<()> {
    let db = db.into();
    bounded(async {
        let mut tx = db.begin().await?;
        let row = guard(&mut tx, lease, false).await?;
        ensure!(
            row.case_cursor == row.identity.case_count,
            "dataset upload is incomplete"
        );
        sqlx::query(queries::BEGIN_FINALIZATION)
            .bind(lease.id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    })
    .await
}

/// Publish only a complete manifest under current authority. File and membership
/// verification precedes this transaction; neither a stale lease nor abort can win.
/// Recheck the whole selection in the caller transaction. Lock only the
/// resolved release IDs and recheck visibility after waiting for writers.
async fn guard_sources(
    tx: &mut sqlx::PgConnection,
    files: &[crate::contracts::case_storage::SourceFile],
) -> Result<()> {
    let mut pins = std::collections::BTreeMap::new();
    for origin in files.iter().filter_map(|f| f.origin.as_ref()) {
        if let Some(previous) = pins.insert(&origin.evaluator, origin) {
            ensure!(
                previous.archive_blake3 == origin.archive_blake3
                    && previous.publication_id == origin.publication_id,
                "conflicting bundled release pins"
            );
        }
    }
    if pins.is_empty() {
        return Ok(());
    }
    ensure!(pins.len() <= 64, "too many release pins");
    let expected = pins.len();
    let input = Json(pins.into_values().collect::<Vec<_>>());
    // Both reads must take fresh snapshots. Reject a stale transaction
    // before granting the version locks, even if every pin still matches.
    const SQL:&str="SELECT e.id FROM jsonb_to_recordset($1) p(evaluator text, publication_id text, archive_blake3 text)
    JOIN evaluators e ON e.registry_ref=p.evaluator
    JOIN evaluator_package_releases r ON r.attempt_id=e.id AND r.registry_ref=e.registry_ref
    CROSS JOIN LATERAL (SELECT vigilo_suite_stage(e.id,r.official_manifest_digest IS NOT NULL) AS stage OFFSET 0) local
    WHERE current_setting('transaction_isolation')='read committed'
      AND e.state IN ('active','deprecated','yanked') AND e.publisher_compromised_at IS NULL
      AND r.suite IS NOT NULL AND r.publication_id=p.publication_id AND r.descriptor#>>'{archive,blake3}'=p.archive_blake3
      AND (local.stage IS NULL OR EXISTS(SELECT FROM evaluator_suite_pages s WHERE s.attempt_id=local.stage AND s.kind='objects' AND s.page=0))
    ORDER BY e.id";
    let ids: Vec<Uuid> = sqlx::query_scalar(SQL)
        .bind(&input)
        .fetch_all(&mut *tx)
        .await?;
    ensure!(
        ids.len() == expected,
        "unavailable bundled evaluator release"
    );
    sqlx::query("SELECT vigilo_lock_case_sources($1)")
        .bind(&ids)
        .execute(&mut *tx)
        .await?;
    let current: Vec<Uuid> = sqlx::query_scalar(SQL).bind(&input).fetch_all(tx).await?;
    ensure!(ids == current, "bundled evaluator visibility changed");
    Ok(())
}
pub(crate) async fn check_sources(
    db: Access<'_>,
    files: &[crate::contracts::case_storage::SourceFile],
) -> Result<()> {
    if !files.iter().any(|f| f.origin.is_some()) {
        return Ok(());
    }
    bounded(async {
        let mut tx = db.begin().await?;
        guard_sources(&mut tx, files).await?;
        tx.commit().await?;
        Ok(())
    })
    .await
}

pub(crate) async fn publish<'a>(
    db: impl Into<Access<'a>> + Send,
    lease: Lease,
    manifest: &DatasetManifest,
    reference: &ObjectRef,
    asset_revision: Option<i64>,
    files: &[crate::contracts::case_storage::SourceFile],
) -> Result<Catalog> {
    let db = db.into();
    bounded(async {
        let mut tx = db.begin().await?;
        let row = guard(&mut tx, lease, false).await?;
        crate::contracts::case_storage::StorageDocument::validate(manifest, &row.limits)?;
        reference.validate(&row.limits)?;
        let encoded = crate::contracts::case_storage::encode(manifest, &row.limits)?;
        reference.verify(&encoded, &row.limits)?;
        ensure!(
            manifest.segment_limits == row.limits.segment
                && manifest.dataset_version == row.identity.dataset_version
                && manifest.source_fields.storage_alias == row.storage_alias
                && reference.schema
                    == crate::contracts::case_storage::StorageFormat::DatasetManifest,
            "manifest policy/owner mismatch"
        );
        ensure!(
            row.status == "finalizing" && row.case_cursor == row.identity.case_count,
            "upload is not finalizable"
        );
        ensure!(
            manifest.dataset_id == row.identity.dataset_id
                && manifest.dataset_version_id == row.identity.dataset_version_id
                && manifest.dataset_hash == row.identity.dataset_hash
                && manifest.case_count == row.identity.case_count,
            "manifest identity disagrees with upload"
        );
        guard_sources(&mut tx, files).await?;
        let ready: bool = sqlx::query_scalar(queries::CHECK_PUBLICATION_READY)
            .bind(lease.id)
            .bind(Json(reference))
            .bind(Json(&manifest.source_fields))
            .bind(Json(&manifest.segments.object))
            .bind(asset_revision)
            .bind(manifest.asset_root.as_ref().map(Json))
            .fetch_one(&mut *tx)
            .await?;
        ensure!(ready, "unverified upload objects remain");
        ensure!(
            asset_revision.is_some() == manifest.asset_root.is_some(),
            "asset revision missing"
        );
        let inserted = sqlx::query(queries::INSERT_CATALOG)
            .bind(lease.id)
            .bind(&row.storage_alias)
            .bind(&row.binding_hash)
            .bind(&manifest.dataset_hash)
            .bind(manifest.dataset_version_id)
            .bind(&row.limits)
            .bind(Json(reference))
            .bind(asset_revision.map(|_| manifest.dataset_id))
            .bind(asset_revision)
            .bind(manifest.asset_root.as_ref().map(Json))
            .execute(&mut *tx)
            .await?;
        if inserted.rows_affected() == 0 {
            sqlx::query(queries::ABORT_UPLOAD)
                .bind(lease.id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            anyhow::bail!("asset catalog advanced, upload aborted. Retry with a new upload ID");
        }
        let finalized = sqlx::query(queries::FINALIZE_UPLOAD)
            .bind(lease.id)
            .bind(lease.owner)
            .bind(lease.generation)
            .execute(&mut *tx)
            .await?;
        ensure!(
            finalized.rows_affected() == 1,
            "dataset publication authority expired before commit"
        );
        tx.commit().await?;
        Ok(Catalog {
            id: lease.id,
            manifest: Json(reference.clone()),
        })
    })
    .await
}
pub(crate) async fn abort<'a>(db: impl Into<Access<'a>> + Send, id: Uuid) -> Result<()> {
    let db = db.into();
    bounded(async {
        let mut c = db.connection().await?;
        let result = sqlx::query(queries::ABORT_UPLOAD)
            .bind(id)
            .execute(&mut *c)
            .await?;
        ensure!(
            result.rows_affected() == 1 || load(&mut *c, id).await?.status == "aborted",
            "finalized or expired upload cannot be aborted"
        );
        c.finish().await?;
        Ok(())
    })
    .await
}
/// One bounded expiry page per invocation; an operator/job scheduler repeats
/// cleanup. Expiry and cleanup never enlist a coordinator or scan blob buckets.
pub(crate) async fn expire(db: &PgPool) -> Result<Vec<Uuid>> {
    bounded(async {
        Ok(sqlx::query_scalar(queries::EXPIRE_UPLOADS)
            .fetch_all(db)
            .await?)
    })
    .await
}
pub(crate) async fn finish_cleanup<'a>(
    db: impl Into<Access<'a>> + Send,
    lease: Lease,
) -> Result<bool> {
    let db = db.into();
    bounded(async {
        let mut tx = db.begin().await?;
        guard(&mut tx, lease, true).await?;
        let remaining: bool = sqlx::query_scalar(queries::CHECK_CLEANUP_PENDING)
            .bind(lease.id)
            .fetch_one(&mut *tx)
            .await?;
        if !remaining {
            sqlx::query(queries::FINISH_CLEANUP)
                .bind(lease.id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(!remaining)
    })
    .await
}

#[cfg(test)]
pub(crate) mod postgres_tests;

/// Mint remote budgets before this renewal. A paused former owner cannot start
/// I/O after the live lease window because its monotonic request deadline expires.
pub(crate) async fn renew<'a>(
    db: impl Into<Access<'a>> + Send,
    lease: Lease,
    cleanup: bool,
) -> Result<()> {
    let db = db.into();
    bounded(async {
        let mut c = db.connection().await?;
        let changed = sqlx::query(queries::RENEW_LIVE_UPLOAD)
            .bind(lease.id)
            .bind(lease.owner)
            .bind(lease.generation)
            .bind(cleanup)
            .execute(&mut *c)
            .await?;
        ensure!(
            changed.rows_affected() == 1,
            "dataset upload authority lost"
        );
        c.finish().await?;
        Ok(())
    })
    .await
}

/// Read a finalized reference under the same caller domain as its upload.
pub(crate) async fn catalog_for(db: Access<'_>, id: Uuid) -> Result<Option<Catalog>> {
    let mut c = db.connection().await?;
    let row = catalog(&mut *c, id).await?;
    c.finish().await?;
    Ok(row)
}

#[derive(sqlx::FromRow)]
pub(crate) struct PageEdges {
    pub first_case_id: Option<Uuid>,
    pub end_case_id: Option<Uuid>,
    pub range_start: Option<i32>,
    pub range_end: Option<i32>,
}

/// Match a bounded batch of authored UUIDs against the registration-time
/// publication. The two indexes permit lookup even when whole files move.
/// A missing or inaccessible base must not silently change a retry's layout.
pub(crate) async fn page_edges(
    db: Access<'_>,
    upload: &Upload,
    ids: &[Uuid],
) -> Result<Vec<PageEdges>> {
    db.verify(upload)?;
    ensure!(
        !ids.is_empty() && ids.len() <= 4096,
        "invalid page lookup batch"
    );
    let base = upload.base_upload_id.context("missing base publication")?;
    bounded(async {
        let mut c = db.connection().await?;
        let rows = sqlx::query_as(
            "SELECT o.first_case_id,o.end_case_id,o.range_start,o.range_end
           FROM dataset_uploads b LEFT JOIN dataset_upload_objects o
             ON o.upload_id=b.id AND o.tenant_id=b.tenant_id AND o.kind='segment'
             AND o.acknowledged AND NOT o.cleaned
             AND (o.first_case_id=ANY($6) OR o.end_case_id=ANY($6))
           WHERE b.id=$1 AND b.tenant_id=$2 AND b.binding_hash=$3
             AND b.identity->>'dataset_id'=$4 AND b.limits=$5
             AND b.status='finalized' AND b.storage_alias=$7
           LIMIT 8193",
        )
        .bind(base)
        .bind(upload.tenant_id)
        .bind(&upload.binding_hash)
        .bind(upload.identity.dataset_id.to_string())
        .bind(&upload.limits)
        .bind(ids)
        .bind(&upload.storage_alias)
        .fetch_all(&mut *c)
        .await?;
        ensure!(
            !rows.is_empty() && rows.len() <= 2 * ids.len(),
            "invalid or inaccessible base publication"
        );
        c.finish().await?;
        Ok(rows)
    })
    .await
}

/// Read only published roots visible to this caller, binding and dataset.
/// A unique scoped revision fences racing commits without holding a transaction
/// during asset transfer. A losing candidate owns only its own private keys.
pub(crate) async fn asset_head(
    db: Access<'_>,
    upload: &Upload,
    lease: Lease,
) -> Result<(i64, Option<ObjectRef>)> {
    db.verify(upload)?;
    bounded(async {
        let mut tx = db.begin().await?;
        let row = guard(&mut tx,lease,false).await?;
        ensure!(row.id == upload.id && row.status=="finalizing","invalid asset publication");
        let (base,root): (i64, Option<Json<ObjectRef>>) = sqlx::query_as(
            "WITH pinned AS (
                UPDATE dataset_uploads SET asset_base_revision=COALESCE(asset_base_revision,
                    (SELECT max(asset_revision) FROM dataset_catalog
                     WHERE tenant_id=$1 AND storage_alias=$2 AND binding_hash=$3 AND asset_dataset_id=$4
                     AND asset_revision IS NOT NULL),0)
                WHERE id=$5 RETURNING asset_base_revision
            ) SELECT asset_base_revision,asset_root FROM pinned LEFT JOIN dataset_catalog
            ON tenant_id=$1 AND storage_alias=$2 AND binding_hash=$3 AND asset_dataset_id=$4
            AND asset_revision=asset_base_revision",
        )
        .bind(upload.tenant_id)
        .bind(&upload.storage_alias)
        .bind(&upload.binding_hash)
        .bind(upload.identity.dataset_id)
        .bind(upload.id)
        .fetch_one(&mut *tx).await?;
        ensure!((base==0)==root.is_none(),"missing pinned asset catalog");
        tx.commit().await?;
        Ok((base.checked_add(1).context("asset revision exhausted")?,root.map(|j|j.0)))
    }).await
}
