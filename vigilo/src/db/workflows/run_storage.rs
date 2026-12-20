//! Completed-run blob inventory and transfer fences. The control database
//! owns the immutable roots, current location and checkpoints. Execution
//! databases own packet membership. Never hold a transaction across blob I/O.

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::{
    Deserialize,
    Serialize,
};
use sqlx::{
    PgConnection,
    PgPool,
    types::Json,
};
use uuid::Uuid;

use crate::contracts::{
    case_storage::{
        FormatLimits,
        ObjectRef,
        StorageFormat,
    },
    response_retention::RetainedResponse,
};

mod assets;
pub(crate) use assets::Assets;

#[derive(sqlx::FromRow)]
pub(crate) struct Run {
    pub tenant_id: Uuid,
    pub run_id: Uuid,
    pub original: String,
    pub active: String,
    pub version: i64,
    pub alias: String,
    pub limits: Json<FormatLimits>,
    upload: Uuid,
    dataset_id: Uuid,
    dataset_version_id: Uuid,
    dataset: Json<ObjectRef>,
    asset_root: Option<Json<ObjectRef>>,
    plan: Json<ObjectRef>,
    shards: i64,
}

pub(crate) async fn load(db: &PgPool, tenant: Uuid, run: Uuid) -> Result<Run> {
    sqlx::query_as(
        "SELECT p.tenant_id,p.run_id,p.storage_binding_hash AS original,
        COALESCE(p.recovered_binding_hash,p.storage_binding_hash) AS active,p.storage_version AS version,
        d.storage_alias AS alias,p.limits,d.id AS upload,r.dataset_id,d.dataset_version_id,
        d.manifest AS dataset,d.asset_root,p.accepted_manifest AS plan,
        (SELECT count(*) FROM run_plan_shards s WHERE s.tenant_id=p.tenant_id AND s.run_id=p.run_id) AS shards
        FROM run_plans p JOIN runs r ON r.id=p.run_id AND r.tenant_id=p.tenant_id
        JOIN dataset_catalog d ON d.id=p.dataset_upload_id AND d.tenant_id=p.tenant_id
        WHERE p.tenant_id=$1 AND p.run_id=$2 AND r.status='completed'
        AND r.terminal_execution_count=r.expected_execution_count AND p.accepted_manifest=p.manifest
        AND d.binding_hash=p.storage_binding_hash AND d.dataset_version_id=r.dataset_version_id",
    )
    .bind(tenant)
    .bind(run)
    .fetch_optional(db)
    .await?
    .context("completed run storage unavailable")
}

#[derive(sqlx::FromRow, Serialize, PartialEq, Eq)]
pub(crate) struct Route {
    pub run_shard: i16,
    pub database_alias: String,
    route_version: i64,
    write_epoch: i64,
}

pub(crate) async fn routes(db: &mut PgConnection, run: &Run) -> Result<Vec<Route>> {
    let rows = sqlx::query_as(
        "SELECT p.run_shard,p.database_alias,p.route_version,p.write_epoch
        FROM shard_placements p JOIN run_plan_shards s USING(tenant_id,run_id,run_shard)
        WHERE p.tenant_id=$1 AND p.run_id=$2 AND p.status='active'
        ORDER BY p.run_shard FOR SHARE OF p",
    )
    .bind(run.tenant_id)
    .bind(run.run_id)
    .fetch_all(db)
    .await?;
    ensure!(
        !rows.is_empty() && rows.len() as i64 == run.shards,
        "run shard routes incomplete or moving"
    );
    Ok(rows)
}

/// Only a compact hash of the ordered route set and non-secret identities are persisted.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Intent {
    pub version: i64,
    pub source: Option<String>,
    pub target: String,
    pub routes: String,
}

/// Copying and proving readability from the destination are separate
/// resumable passes. Only the second pass can activate a new copy.
#[derive(Serialize, Deserialize, Clone)]
pub(crate) struct Checkpoint {
    pub cursor: Cursor,
    pub drill: bool,
}

#[derive(Serialize, Deserialize, Clone)]
pub(crate) enum Cursor {
    Dataset(String),
    Assets(i32, String),
    AssetBatches(String),
    Plan(String),
    Responses {
        index: usize,
        upload: Uuid,
        last: i64,
        offset: i64,
        partial: Option<ObjectRef>,
    },
    Done,
}

impl Cursor {
    fn responses(index: usize) -> Self {
        Self::Responses {
            index,
            upload: Uuid::nil(),
            last: -1,
            offset: 0,
            partial: None,
        }
    }
}

pub(crate) async fn resume(
    db: &PgPool,
    run: &Run,
    id: Uuid,
    intent: &Intent,
) -> Result<Checkpoint> {
    sqlx::query(
        "INSERT INTO run_storage_transfers(tenant_id,run_id,operation_id,intent,checkpoint)
        VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
    )
    .bind(run.tenant_id)
    .bind(run.run_id)
    .bind(id)
    .bind(Json(intent))
    .bind(Json(Checkpoint {
        cursor: Cursor::Dataset(String::new()),
        drill: false,
    }))
    .execute(db)
    .await?;
    let (Json(saved), Json(cursor)) = sqlx::query_as::<_, (Json<Intent>, Json<Checkpoint>)>(
        "SELECT intent,checkpoint FROM run_storage_transfers WHERE tenant_id=$1 AND run_id=$2 AND operation_id=$3",
    )
    .bind(run.tenant_id)
    .bind(run.run_id)
    .bind(id)
    .fetch_one(db)
    .await?;
    ensure!(saved == *intent, "storage operation or placement changed");
    Ok(cursor)
}

/// Evidence collected before entering the checkpoint transaction.
#[derive(Default)]
pub(crate) struct TransferPage {
    pub assets: Assets,
    pub copies: Vec<ObjectRef>,
}

/// A competing transfer, stale page or route change invalidates the entire commit.
pub(crate) async fn advance(
    db: &PgPool,
    run: &Run,
    id: Uuid,
    intent: &Intent,
    before: &Checkpoint,
    after: &Checkpoint,
    page: &TransferPage,
) -> Result<()> {
    let mut tx = db.begin().await?;
    let current: Option<i64> = sqlx::query_scalar(
        "SELECT p.storage_version FROM runs r
        JOIN run_plans p ON p.tenant_id=r.tenant_id AND p.run_id=r.id
        WHERE r.tenant_id=$1 AND r.id=$2 AND r.status='completed'
        AND COALESCE(p.recovered_binding_hash,p.storage_binding_hash)=$3 FOR UPDATE OF r,p",
    )
    .bind(run.tenant_id)
    .bind(run.run_id)
    .bind(&run.active)
    .fetch_optional(&mut *tx)
    .await?;
    ensure!(current == Some(intent.version), "stale storage version");
    ensure!(
        fingerprint(&routes(&mut tx, run).await?)? == intent.routes,
        "shard placement changed"
    );
    page.assets.save(&mut tx, run).await?;
    let copies = &page.copies;
    if !copies.is_empty() {
        let keys = copies.iter().map(|o| o.key.as_str()).collect::<Vec<_>>();
        sqlx::query("INSERT INTO run_storage_versions (tenant_id,run_id,binding,object_key,reference)
            SELECT $1,$2,$3,o->>'key',o FROM jsonb_array_elements($4) o ORDER BY o->>'key' ON CONFLICT DO NOTHING")
            .bind(run.tenant_id).bind(run.run_id).bind(&intent.target).bind(Json(copies)).execute(&mut *tx).await?;
        let saved = versions(&mut tx, run.tenant_id, run.run_id, &intent.target, &keys).await?;
        ensure!(
            copies.iter().all(|o| saved.get(&o.key) == Some(o)),
            "destination version changed"
        );
    }
    let result = sqlx::query(
        "UPDATE run_storage_transfers SET checkpoint=$6 WHERE tenant_id=$1
        AND run_id=$2 AND operation_id=$3 AND intent=$4 AND checkpoint=$5",
    )
    .bind(run.tenant_id)
    .bind(run.run_id)
    .bind(id)
    .bind(Json(intent))
    .bind(Json(before))
    .bind(Json(after))
    .execute(&mut *tx)
    .await?;
    ensure!(result.rows_affected() == 1, "storage checkpoint changed");
    if matches!(after.cursor, Cursor::Done) && intent.target != run.active {
        ensure!(
            intent.source.is_none() || after.drill,
            "archive restore drill incomplete"
        );
        sqlx::query(
            "UPDATE run_plans SET recovered_binding_hash=$3,storage_version=storage_version+1
            WHERE tenant_id=$1 AND run_id=$2",
        )
        .bind(run.tenant_id)
        .bind(run.run_id)
        .bind(&intent.target)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(crate) fn fingerprint(routes: &[Route]) -> Result<String> {
    Ok(blake3::hash(&serde_json::to_vec(routes)?)
        .to_hex()
        .to_string())
}

impl Run {
    /// Only acknowledged publication records count. Both roots must agree
    /// with the accepted catalog even if the final page has no rows.
    pub async fn inputs(
        &self,
        db: &PgPool,
        cursor: &mut Cursor,
        limit: i64,
    ) -> Result<Vec<ObjectRef>> {
        let (query, id, root, after, dataset) = match cursor {
            Cursor::Dataset(key) => (
                "SELECT object_key,reference,acknowledged AND NOT cleaned
                FROM dataset_upload_objects WHERE tenant_id=$1 AND upload_id=$2 AND object_key>$3
                AND kind NOT IN ('probe','assets') ORDER BY object_key LIMIT $4",
                self.upload,
                &self.dataset.0,
                key,
                true,
            ),
            Cursor::Plan(key) => (
                "SELECT object_key,reference,acknowledged
                FROM run_plan_objects WHERE tenant_id=$1 AND run_id=$2 AND object_key>$3
                AND kind<>'probe' ORDER BY object_key LIMIT $4",
                self.run_id,
                &self.plan.0,
                key,
                false,
            ),
            _ => anyhow::bail!("expected input inventory cursor"),
        };
        let rows = sqlx::query_as::<_, (String, Json<ObjectRef>, bool)>(query)
            .bind(self.tenant_id)
            .bind(id)
            .bind(&*after)
            .bind(limit)
            .fetch_all(db)
            .await?;
        let mut objects = Vec::new();
        for (key, Json(object), ready) in rows {
            ensure!(ready && key == object.key, "unverified input object");
            self.check_input(&object, dataset)?;
            ensure!(key != root.key || object == *root, "changed input root");
            *after = key;
            objects.push(object);
        }
        if objects.len() < limit as usize {
            let present: bool = sqlx::query_scalar(if dataset {
                "SELECT EXISTS(SELECT 1 FROM dataset_upload_objects WHERE tenant_id=$1 AND upload_id=$2
                AND object_key=$3 AND kind='manifest' AND acknowledged AND NOT cleaned AND reference=$4)"
            } else {
                "SELECT EXISTS(SELECT 1 FROM run_plan_objects WHERE tenant_id=$1 AND run_id=$2
                AND object_key=$3 AND kind='manifest' AND acknowledged AND reference=$4)"
            })
            .bind(self.tenant_id)
            .bind(id)
            .bind(&root.key)
            .bind(Json(root))
            .fetch_one(db)
            .await?;
            ensure!(present, "missing input root");
            *cursor = if dataset && self.asset_root.is_some() {
                Cursor::Assets(-1, String::new())
            } else if dataset {
                Cursor::Plan(String::new())
            } else {
                Cursor::responses(0)
            };
        }
        Ok(objects)
    }

    fn check_input(&self, object: &ObjectRef, dataset: bool) -> Result<()> {
        object.validate(&self.limits)?;
        let prefix = if dataset {
            let base = format!(
                "tenants/{}/storage/{}/datasets/{}/",
                self.tenant_id, self.original, self.dataset_id
            );
            if object.schema == StorageFormat::CaseSegment {
                format!("{base}segments/")
            } else {
                format!(
                    "{base}versions/{}/publications/{}/",
                    self.dataset_version_id, self.upload
                )
            }
        } else {
            format!("runs/{}/", self.run_id)
        };
        ensure!(
            object.storage_alias == self.alias
                && object.key.starts_with(&prefix)
                && object.key.ends_with(&object.digest),
            "wrong run input ownership"
        );
        Ok(())
    }

    /// Walk members in offset order. Carry at most one unfinished pack across
    /// pages and emit it exactly once, only after proving full byte coverage.
    pub async fn responses(
        &self,
        db: &PgPool,
        routes: &[Route],
        cursor: &mut Cursor,
        limit: i64,
    ) -> Result<Vec<ObjectRef>> {
        let Cursor::Responses {
            index,
            upload,
            last,
            offset,
            partial,
        } = cursor
        else {
            anyhow::bail!("expected response cursor")
        };
        let route = routes.get(*index).context("invalid response route")?;
        let mut tx = db.begin().await?;
        sqlx::query_scalar::<_, i16>(
            "SELECT run_shard FROM local_shard_admissions WHERE tenant_id=$1
            AND run_id=$2 AND run_shard=$3 AND database_alias=$4 AND write_epoch=$5 AND state='open' FOR SHARE",
        )
        .bind(self.tenant_id)
        .bind(self.run_id)
        .bind(route.run_shard)
        .bind(&route.database_alias)
        .bind(route.write_epoch)
        .fetch_optional(&mut *tx)
        .await?
        .context("stale execution database admission")?;
        let rows = sqlx::query_as::<_, (Uuid, Uuid, serde_json::Value)>(
            "SELECT id,execution_id,response_evidence
            FROM execution_attempts WHERE tenant_id=$1 AND run_id=$2 AND run_shard=$3 AND response_evidence ? 'location'
            AND ((response_evidence #>> '{location,upload_id}')::uuid,(response_evidence #>> '{location,offset}')::bigint)
                > ($4,$5)
            ORDER BY (response_evidence #>> '{location,upload_id}')::uuid,(response_evidence #>> '{location,offset}')::bigint
            LIMIT $6",
        )
        .bind(self.tenant_id)
        .bind(self.run_id)
        .bind(route.run_shard)
        .bind(*upload)
        .bind(*last)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        let end = rows.len() < limit as usize;
        let mut objects = Vec::new();
        for (attempt, execution, value) in rows {
            let packet = RetainedResponse::manifest(value, self.run_id, execution, attempt)?;
            let loc = packet.location().context("missing response location")?;
            loc.check(self.tenant_id, self.run_id, route.run_shard)?;
            loc.object.validate(&self.limits)?;
            ensure!(
                loc.binding == self.original && loc.object.storage_alias == self.alias,
                "wrong response binding"
            );
            if let Some(object) = partial.as_ref() {
                ensure!(
                    object == &loc.object
                        && loc.upload_id == *upload
                        && loc.offset == *offset as u64,
                    "incomplete response pack"
                );
            } else {
                ensure!(
                    loc.offset == 0 && (*offset == 0 || loc.upload_id != *upload),
                    "missing response pack start"
                );
            }
            *upload = loc.upload_id;
            *last = i64::try_from(loc.offset)?;
            *offset = i64::try_from(loc.offset + loc.length)?;
            if *offset as u64 == loc.object.byte_count {
                objects.push(loc.object.clone());
                *partial = None;
            } else {
                *partial = Some(loc.object.clone());
            }
        }
        if end {
            ensure!(partial.is_none(), "missing response pack end");
            *cursor = if *index + 1 == routes.len() {
                Cursor::Done
            } else {
                Cursor::responses(*index + 1)
            };
        }
        Ok(objects)
    }
}

/// Fetch a bounded page of physical identities without modifying source evidence.
pub(crate) async fn versions(
    db: &mut PgConnection,
    tenant: Uuid,
    run: Uuid,
    binding: &str,
    keys: &[&str],
) -> Result<std::collections::BTreeMap<String, ObjectRef>> {
    ensure!(keys.len() <= 8, "invalid storage receipt page");
    let rows = sqlx::query_as::<_, (String, Json<ObjectRef>)>(
        "SELECT object_key,reference FROM run_storage_versions
        WHERE tenant_id=$1 AND run_id=$2 AND binding=$3 AND object_key=ANY($4)",
    )
    .bind(tenant)
    .bind(run)
    .bind(binding)
    .bind(keys)
    .fetch_all(db)
    .await?;
    Ok(rows.into_iter().map(|(k, Json(o))| (k, o)).collect())
}

pub(crate) fn physical(
    logical: &ObjectRef,
    binding: &str,
    copies: &std::collections::BTreeMap<String, ObjectRef>,
) -> Result<ObjectRef> {
    if logical
        .revision
        .as_ref()
        .is_some_and(|v| v.binding == binding)
    {
        return Ok(logical.clone());
    }
    let saved = copies
        .get(&logical.key)
        .context("missing storage version")?;
    let mut plan = logical.clone();
    plan.revision = None;
    ensure!(
        saved.matches_plan(&plan)
            && saved
                .revision
                .as_ref()
                .is_some_and(|v| v.binding == binding),
        "invalid copy receipt"
    );
    Ok(saved.clone())
}

/// Exercise the same bounded dataset inventory before asset-backed run
/// creation is involved. The fixture supplies a real finalized publication.
#[cfg(test)]
pub(crate) async fn dataset_inventory(
    db: &PgPool,
    upload: &super::dataset_upload::Upload,
    store: &dyn crate::blob_storage::BlobStorage,
) -> Result<std::collections::BTreeSet<String>> {
    let (dataset, asset_root): (Json<ObjectRef>, Option<Json<ObjectRef>>) =
        sqlx::query_as("SELECT manifest,asset_root FROM dataset_catalog WHERE id=$1")
            .bind(upload.id)
            .fetch_one(db)
            .await?;
    let run = Run {
        tenant_id: upload.tenant_id,
        run_id: Uuid::now_v7(),
        original: upload.binding_hash.clone(),
        active: upload.binding_hash.clone(),
        version: 1,
        alias: upload.storage_alias.clone(),
        limits: upload.limits.clone(),
        upload: upload.id,
        dataset_id: upload.identity.dataset_id,
        dataset_version_id: upload.identity.dataset_version_id,
        plan: dataset.clone(),
        dataset,
        asset_root,
        shards: 1,
    };
    let mut cursor = Cursor::Dataset(String::new());
    let mut keys = std::collections::BTreeSet::new();
    for _ in 0..512 {
        let mut assets = Assets::default();
        let refs = if matches!(cursor, Cursor::AssetBatches(_)) {
            run.check_batches(db, &mut cursor, 1).await?
        } else if matches!(cursor, Cursor::Assets(..)) {
            run.assets(db, &mut cursor, 1, &mut assets).await?
        } else {
            run.inputs(db, &mut cursor, 1).await?
        };
        ensure!(refs.len() <= 1, "page exceeded its budget");
        for object in refs {
            let file = store
                .read(
                    &object,
                    crate::blob_storage::Budget::standard(),
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await?;
            assets.inspect(&run, &object, &file).await?;
            if object.key.contains("/assets/") {
                ensure!(keys.insert(object.key), "duplicate asset");
            }
        }
        let mut tx = db.begin().await?;
        assets.save(&mut tx, &run).await?;
        tx.commit().await?;
        if matches!(cursor, Cursor::Plan(_)) {
            return Ok(keys);
        }
    }
    anyhow::bail!("dataset inventory did not finish")
}
