//! Stages the frozen evaluator digests in a cell's run storage.
//!
//! Preparation reserves one generation per digest in a short, lease-fenced
//! transaction. Ready generations are shared by runs in the same tenant and
//! storage binding. Eviction retires a generation before deleting its exact
//! key. An unpublished generation belongs to one run lease. Only ready
//! objects receive run pins. Abandoned generations retain their own cleanup
//! deadline and a replacement never shares a key with a late write.

use std::{
    collections::BTreeMap,
    time::Duration,
};

use anyhow::{
    Context as _,
    Result,
    ensure,
};
use sqlx::{
    PgPool,
    types::Json,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    blob_storage::{
        BlobStorage,
        Budget,
    },
    context::Context,
    contracts::{
        case_storage::{
            FormatLimits,
            HashScheme,
            ObjectRef,
            StorageFormat,
        },
        evaluator_abi::ResolvedEvaluator,
    },
    db::workflows::run_plan::{
        self,
        Lease,
    },
    operations::evaluators::PackageObject,
};

#[derive(sqlx::FromRow)]
struct Generation {
    id: Uuid,
    tenant_id: Uuid,
    storage_alias: String,
    digest: String,
    byte_count: i64,
    state: String,
    revision: Option<Json<crate::contracts::case_storage::StorageVersion>>,
}

impl Generation {
    fn reference(&self, limits: &FormatLimits) -> Result<ObjectRef> {
        let reference = ObjectRef {
            storage_alias: self.storage_alias.clone(),
            key: format!(
                "evaluators/{}/{}/{}.wasm",
                self.tenant_id, self.digest, self.id
            ),
            schema: StorageFormat::EvaluatorWasm,
            hash_scheme: HashScheme::Blake3,
            digest: self.digest.clone(),
            byte_count: self.byte_count.try_into()?,
            revision: self.revision.as_ref().map(|p| p.0.clone()),
        };
        reference.validate(limits)?;
        Ok(reference)
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn stage(
    context: &Context,
    db: &PgPool,
    lease: Lease,
    store: &dyn BlobStorage,
    binding: &str,
    alias: &str,
    limits: &FormatLimits,
    evaluators: &[ResolvedEvaluator],
    cancel: &CancellationToken,
) -> Result<BTreeMap<String, ObjectRef>> {
    let identities = crate::contracts::evaluator_abi::artifact_identities(evaluators)?;
    if identities.is_empty() {
        return Ok(BTreeMap::new());
    }
    let budget = Budget::standard();
    let work = async {
        let mut artifacts = BTreeMap::new();
        let mut pending = identities.clone();
        loop {
            let generations = pin(db, lease, binding, alias, &pending).await?;
            pending.clear();
            let mut waiting = Vec::new();
            let mut staged = Vec::new();
            for generation in &generations {
                if generation.state == "waiting" {
                    let (digest, entry) = identities
                        .get_key_value(generation.digest.as_str())
                        .context("unexpected staged digest")?;
                    pending.insert(*digest, *entry);
                    waiting.push(generation.id);
                    continue;
                }
                let reference = generation.reference(limits)?;
                if generation.state == "staging" {
                    staged.push(generation);
                } else {
                    let version = reference
                        .revision
                        .as_ref()
                        .context("missing staged evaluator version")?;
                    ensure!(
                        version.binding == binding,
                        "staged evaluator storage changed"
                    );
                    // The stored deadline is a lower bound. After it passes, prove
                    // the renewal on the exact version before reusing the generation.
                    if !version.current() {
                        store.read(&reference, budget, cancel).await?;
                    }
                }
                artifacts.insert(generation.digest.clone(), reference);
            }
            // Publish what we own before waiting on another run's overlapping set.
            if !staged.is_empty() {
                let ids = staged
                    .iter()
                    .map(|generation| identities[generation.digest.as_str()].0)
                    .collect::<Vec<_>>();
                let sources = sources(db, lease, &ids).await?;
                let registry = context.evaluator_registry_storage().await?;
                let mut pins = Vec::new();
                for generation in &staged {
                    let evaluator = identities[generation.digest.as_str()].0;
                    let (source_binding, object) = sources
                        .get(&evaluator)
                        .context("published evaluator has no registry Wasm object")?;
                    let reference = &artifacts[&generation.digest];
                    ensure!(
                        object.blake3 == reference.digest && object.bytes == reference.byte_count,
                        "registry Wasm differs from the frozen evaluator identity"
                    );
                    let _admission = registry.stage_permit().await?;
                    let bytes = registry.read_wasm(source_binding, object).await?;
                    let pinned = store
                        .create(
                            reference,
                            Box::new(std::io::Cursor::new(bytes)),
                            budget,
                            cancel,
                        )
                        .await?;
                    pins.push(serde_json::json!({"id":generation.id,"revision":pinned.revision}));
                    artifacts.insert(generation.digest.clone(), pinned);
                }
                publish(db, lease, pins).await?;
            }
            if waiting.is_empty() {
                return Ok(artifacts);
            }
            wait_for_writers(db, lease, &waiting).await?;
        }
    };
    let result = tokio::select! { biased;
        _ = cancel.cancelled() => Err(anyhow::anyhow!("evaluator staging cancelled")),
        _ = tokio::time::sleep_until(budget.deadline) => Err(anyhow::anyhow!("evaluator staging deadline exceeded")),
        result = work => result,
    };
    if result.is_err() {
        // Preserve the original error even if cleanup loses authority or the
        // database is unavailable. The reservation expires independently.
        let _ = tokio::time::timeout(Duration::from_secs(5), abandon(db, lease)).await;
    }
    result
}

/// Only the staging caller has artifact authority. Generic lease release also
/// serves admission roles that must never need access to this table.
async fn abandon(db: &PgPool, lease: Lease) -> Result<()> {
    let mut tx = db.begin().await?;
    run_plan::guard(&mut tx, lease).await?;
    sqlx::query(
        "WITH abandoned AS (
           SELECT id FROM cell_evaluator_artifacts
            WHERE tenant_id=$1 AND writer=$2 AND state='staging'
            ORDER BY digest FOR UPDATE
         )
         UPDATE cell_evaluator_artifacts a SET state='evicting',writer=NULL
         FROM abandoned b WHERE a.id=b.id",
    )
    .bind(lease.tenant_id)
    .bind(lease.owner)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// A pending set shares one backoff and deadline. Re-enter pin only when
/// every writer has settled or expired. No connection is held during sleep.
async fn wait_for_writers(db: &PgPool, lease: Lease, ids: &[Uuid]) -> Result<()> {
    let mut delay = Duration::from_millis(25);
    loop {
        tokio::time::sleep(delay).await;
        let query = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM cell_evaluator_artifacts
             WHERE tenant_id=$1 AND id=ANY($2) AND state='staging'
               AND write_until > statement_timestamp())",
        )
        .bind(lease.tenant_id)
        .bind(ids);
        let busy = if let Some(caller) = lease.caller {
            let mut tx = crate::db::scope::begin_read(db, caller, lease.run_id).await?;
            let busy = query.fetch_one(&mut *tx).await?;
            tx.commit().await?;
            busy
        } else {
            query.fetch_one(db).await?
        };
        if !busy {
            return Ok(());
        }
        delay = (delay * 2).min(Duration::from_secs(1));
    }
}

/// The acknowledgement and its first run pin commit together. A stale
/// writer can neither acknowledge a replacement nor change a ready version.
async fn publish(db: &PgPool, lease: Lease, pins: Vec<serde_json::Value>) -> Result<()> {
    let mut tx = db.begin().await?;
    run_plan::guard(&mut tx, lease).await?;
    let marked = sqlx::query(
        "WITH owned AS (
           SELECT a.id,p.revision FROM cell_evaluator_artifacts a
           JOIN jsonb_to_recordset($2) AS p(id uuid,revision jsonb) ON a.id=p.id
           WHERE a.tenant_id=$1 AND a.state='staging' AND a.writer=$3
             AND p.revision->>'binding'=a.binding_hash
           ORDER BY a.digest FOR UPDATE OF a
         ), marked AS (
           UPDATE cell_evaluator_artifacts a
              SET state='ready', revision=p.revision, writer=NULL, idle_after=NULL
             FROM owned p
            WHERE a.id=p.id AND a.write_until > clock_timestamp()
           RETURNING a.id
         )
         INSERT INTO cell_evaluator_pins(tenant_id,run_id,artifact_id)
         SELECT $1,$4,id FROM marked",
    )
    .bind(lease.tenant_id)
    .bind(Json(&pins))
    .bind(lease.owner)
    .bind(lease.run_id)
    .execute(&mut *tx)
    .await?;
    ensure!(
        marked.rows_affected() as usize == pins.len(),
        "staged evaluator ownership changed"
    );
    tx.commit().await?;
    Ok(())
}

async fn pin(
    db: &PgPool,
    lease: Lease,
    binding: &str,
    alias: &str,
    identities: &BTreeMap<&str, (Uuid, i64)>,
) -> Result<Vec<Generation>> {
    let mut tx = db.begin().await?;
    run_plan::guard(&mut tx, lease).await?;
    let mut remaining = identities.keys().copied().collect::<Vec<_>>();
    let mut lengths = identities
        .values()
        .map(|(_, bytes)| *bytes)
        .collect::<Vec<_>>();
    let mut rows = Vec::with_capacity(remaining.len());
    // The first upsert locks every requested digest in order. Expired
    // reservations leave the unique index before their replacement is
    // inserted, all in this transaction. Preserve their cleanup deadline.
    for _ in 0..2 {
        let batch = sqlx::query_as::<_, Generation>(
            "INSERT INTO cell_evaluator_artifacts AS a
                (id,tenant_id,binding_hash,storage_alias,digest,byte_count,state,writer,write_until,idle_after)
             SELECT gen_random_uuid(),$1,$2,$3,digest,bytes,'staging',$6,
                    clock_timestamp()+make_interval(secs => $7),clock_timestamp()+interval '5 minutes'
               FROM unnest($4::text[],$5::bigint[]) AS required(digest,bytes)
              ORDER BY digest
             ON CONFLICT (tenant_id,binding_hash,digest) WHERE state <> 'evicting'
             DO UPDATE SET idle_after=CASE WHEN a.state='ready' THEN NULL ELSE a.idle_after END,
                state=CASE WHEN a.state='staging' AND a.write_until <= clock_timestamp()
                           THEN 'evicting' ELSE a.state END
             WHERE a.byte_count=EXCLUDED.byte_count AND a.storage_alias=EXCLUDED.storage_alias
             RETURNING id,tenant_id,storage_alias,digest,byte_count,revision,
                CASE WHEN state='staging' AND writer IS DISTINCT FROM $6
                     THEN 'waiting' ELSE state END AS state")
            .bind(lease.tenant_id).bind(binding).bind(alias).bind(&remaining).bind(&lengths)
            .bind(lease.owner).bind(crate::blob_storage::DEFAULT_OPERATION_SECONDS as f64)
            .fetch_all(&mut *tx).await?;
        ensure!(
            batch.len() == remaining.len(),
            "staged evaluator metadata changed"
        );
        remaining.clear();
        lengths.clear();
        for row in batch {
            if row.state == "evicting" {
                let (digest, (_, size)) = identities
                    .get_key_value(row.digest.as_str())
                    .context("unexpected expired digest")?;
                remaining.push(*digest);
                lengths.push(*size);
            } else {
                rows.push(row);
            }
        }
        if remaining.is_empty() {
            break;
        }
    }
    ensure!(
        rows.len() == identities.len(),
        "incomplete evaluator reservation"
    );
    let ids = rows
        .iter()
        .filter(|g| g.state == "ready")
        .map(|g| g.id)
        .collect::<Vec<_>>();
    if !ids.is_empty() {
        sqlx::query(
            "INSERT INTO cell_evaluator_pins (tenant_id, run_id, artifact_id)
             SELECT $1, $2, id FROM unnest($3::uuid[]) AS artifact(id) ON CONFLICT DO NOTHING",
        )
        .bind(lease.tenant_id)
        .bind(lease.run_id)
        .bind(&ids)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(rows)
}

async fn sources(
    db: &PgPool,
    lease: Lease,
    ids: &[Uuid],
) -> Result<BTreeMap<Uuid, (String, PackageObject)>> {
    let mut tx = db.begin().await?;
    if let Some(caller) = lease.caller {
        sqlx::raw_sql(sqlx::AssertSqlSafe(caller.settings(lease.run_id)))
            .execute(&mut *tx)
            .await?;
    }
    let rows: Vec<(Uuid, String, Json<PackageObject>)> = sqlx::query_as(
        "SELECT attempt_id, descriptor->>'storage_binding', descriptor->'wasm'
         FROM evaluator_package_releases WHERE attempt_id = ANY($1)",
    )
    .bind(ids)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(rows
        .into_iter()
        .map(|(id, binding, Json(object))| (id, (binding, object)))
        .collect())
}

/// Decode cell references from the verified, immutable run configuration.
pub(crate) fn catalog(
    snapshot: &serde_json::Value,
    evaluators: &[ResolvedEvaluator],
    tenant: Uuid,
    limits: &FormatLimits,
) -> Result<BTreeMap<String, ObjectRef>> {
    let objects = crate::contracts::evaluator_abi::staged_objects(snapshot, evaluators, limits)?;
    for (digest, object) in &objects {
        let prefix = format!("evaluators/{tenant}/{digest}/");
        ensure!(
            object
                .key
                .strip_prefix(&prefix)
                .and_then(|key| key.strip_suffix(".wasm"))
                .is_some_and(|id| id.parse::<Uuid>().is_ok()),
            "staged evaluator reference differs from the tenant or generation"
        );
    }
    Ok(objects)
}

/// Retire one bounded page in the owning control database before deleting
/// exact object keys. Committed evictions remain discoverable after a crash.
pub(crate) async fn evict(
    db: &PgPool,
    owner: &crate::blob_storage::config::OwnerConfig,
    limit: u16,
    cancel: &CancellationToken,
) -> Result<(usize, usize)> {
    ensure!(
        (1..=256).contains(&limit),
        "invalid evaluator eviction page size"
    );
    let binding = owner.binding_hash()?;
    let budget = Budget::standard();
    let work = async {
        let mut tx = db.begin().await?;
        sqlx::query("SET LOCAL row_security = off")
            .execute(&mut *tx)
            .await?;
        let rows = sqlx::query_as::<_, Generation>(
            "WITH eligible AS (
               SELECT a.id FROM cell_evaluator_artifacts a
                WHERE a.binding_hash = $1 AND a.idle_after <= statement_timestamp()
                  AND a.write_until <= statement_timestamp()
                  AND NOT EXISTS (SELECT 1 FROM cell_evaluator_pins p
                                   WHERE (p.tenant_id, p.artifact_id) = (a.tenant_id, a.id))
                ORDER BY a.idle_after, a.id LIMIT $2 FOR UPDATE SKIP LOCKED
             )
             UPDATE cell_evaluator_artifacts a
                SET state = 'evicting', idle_after = clock_timestamp() + interval '5 minutes'
               FROM eligible
              WHERE a.id = eligible.id AND a.idle_after <= statement_timestamp()
                AND NOT EXISTS (SELECT 1 FROM cell_evaluator_pins p
                                 WHERE (p.tenant_id, p.artifact_id) = (a.tenant_id, a.id))
             RETURNING a.id, a.tenant_id, a.storage_alias, a.digest, a.byte_count, a.state, a.revision",
        )
        .bind(&binding)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        if rows.is_empty() {
            return Ok((0, 0));
        }
        let limits = FormatLimits::default();
        let store = owner.evaluator_registry().await?;
        let mut deleted = Vec::new();
        for row in &rows {
            let reference = row.reference(&limits)?;
            match store.registry_delete(&[reference.key]).await {
                Ok(()) => deleted.push(row.id),
                Err(error) => {
                    tracing::warn!(artifact = %row.id, %error, "cell evaluator eviction will retry")
                }
            }
        }
        // Only delete the exact retired generations. A concurrent pin can only
        // attach to a different generation and different object key.
        let mut tx = db.begin().await?;
        sqlx::query("SET LOCAL row_security = off")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM cell_evaluator_artifacts WHERE binding_hash = $1 AND id = ANY($2) AND state = 'evicting'")
            .bind(&binding).bind(&deleted).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok((deleted.len(), rows.len() - deleted.len()))
    };
    tokio::select! { biased;
        _ = cancel.cancelled() => anyhow::bail!("evaluator eviction cancelled"),
        _ = tokio::time::sleep_until(budget.deadline) => anyhow::bail!("evaluator eviction deadline exceeded"),
        result = work => result,
    }
}

#[cfg(test)]
mod postgres_tests;
