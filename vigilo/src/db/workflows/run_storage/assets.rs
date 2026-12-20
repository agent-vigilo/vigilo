//! Build the archive inventory from the pinned trie, never a bucket listing
//! or a scan of previous uploads. Each step expands at most one input page
//! of bounded trie nodes. A pack shared across leaves appears only once.
//! The next level becomes readable after its parents' checkpoint commits.
use std::collections::BTreeMap;

use tokio::io::AsyncReadExt;

use super::*;
use crate::{
    blob_storage::VerifiedFile,
    contracts::case_storage::{
        DatasetManifest,
        StorageDocument,
        asset_catalog::{
            Page,
            Scope,
        },
        decode,
    },
};

#[derive(Serialize, PartialEq, Eq)]
struct Link {
    owner: Uuid,
    prefix: Option<String>,
    reference: ObjectRef,
}

#[derive(Default)]
pub(crate) struct Assets {
    prefixes: BTreeMap<String, String>,
    discovered: BTreeMap<String, Link>,
}

impl Run {
    fn scope(&self) -> Scope<'_> {
        Scope {
            dataset: format!(
                "tenants/{}/storage/{}/datasets/{}",
                self.tenant_id, self.original, self.dataset_id
            ),
            alias: &self.alias,
            binding: &self.original,
            limits: &self.limits,
        }
    }

    /// Every locally reserved member must appear in the verified graph,
    /// including a root stored after the first object of a batch. Inherited
    /// pages retain their original owners and have no local reservation.
    pub(crate) async fn check_batches(
        &self,
        db: &PgPool,
        cursor: &mut Cursor,
        limit: i64,
    ) -> Result<Vec<ObjectRef>> {
        let Cursor::AssetBatches(after) = cursor else {
            anyhow::bail!("expected asset batch cursor")
        };
        let rows=sqlx::query_as::<_,(String,bool)>(
            "WITH batches AS MATERIALIZED (
                SELECT object_key,reference,asset_members,acknowledged,cleaned FROM dataset_upload_objects
                WHERE tenant_id=$1 AND upload_id=$2 AND kind='assets' AND object_key>$3
                ORDER BY object_key LIMIT $4
            )
            SELECT b.object_key,bool_and(b.acknowledged AND NOT b.cleaned AND a.object_key IS NOT NULL)
            FROM batches b CROSS JOIN LATERAL jsonb_array_elements(jsonb_build_array(b.reference)||b.asset_members) m
            LEFT JOIN dataset_archive_objects a ON a.upload_id=$2 AND a.object_key=m->>'key' AND a.reference=m
            GROUP BY b.object_key ORDER BY b.object_key")
            .bind(self.tenant_id).bind(self.upload).bind(&*after).bind(limit).fetch_all(db).await?;
        for (key, verified) in &rows {
            ensure!(*verified, "unverified archive asset batch");
            after.clone_from(key);
        }
        if rows.len() < limit as usize {
            *cursor = Cursor::Plan(String::new());
        }
        Ok(Vec::new())
    }

    pub(crate) async fn assets(
        &self,
        db: &PgPool,
        cursor: &mut Cursor,
        limit: i64,
        assets: &mut Assets,
    ) -> Result<Vec<ObjectRef>> {
        let Cursor::Assets(level, after) = cursor else {
            anyhow::bail!("expected asset cursor")
        };
        // Never cross a level within a batch. A parent in this very batch
        // may still introduce a key before an already discovered sibling.
        let rows = sqlx::query_as::<_, (i32, String, Option<String>, Json<ObjectRef>)>(
            "WITH next AS (SELECT level FROM dataset_archive_objects
              WHERE upload_id=$1 AND (level,object_key)>($2,$3) ORDER BY level,object_key LIMIT 1)
             SELECT a.level,a.object_key,a.prefix,a.reference
             FROM dataset_archive_objects a JOIN next USING(level)
             JOIN dataset_catalog d ON d.id=a.upload_id
             WHERE a.upload_id=$1 AND d.tenant_id=$4 AND (a.level,a.object_key)>($2,$3)
             ORDER BY a.object_key LIMIT $5",
        )
        .bind(self.upload)
        .bind(*level)
        .bind(&*after)
        .bind(self.tenant_id)
        .bind(limit)
        .fetch_all(db)
        .await?;
        if rows.is_empty() {
            ensure!(*level == 9, "incomplete asset tree");
            *cursor = Cursor::AssetBatches(String::new());
            return Ok(Vec::new());
        }
        let scope = self.scope();
        let mut objects = Vec::with_capacity(rows.len());
        for (depth, key, prefix, Json(object)) in rows {
            if let Some(prefix) = prefix {
                scope.check(&object, StorageFormat::AssetIndex)?;
                ensure!(
                    depth != 0 || self.asset_root.as_deref() == Some(&object),
                    "changed asset root"
                );
                assets.prefixes.insert(key.clone(), prefix);
            } else {
                scope.check(&object, StorageFormat::AssetPack)?;
            }
            *level = depth;
            *after = key;
            objects.push(object);
        }
        Ok(objects)
    }
}

impl Assets {
    fn add(
        &mut self,
        scope: &Scope<'_>,
        prefix: Option<String>,
        reference: ObjectRef,
    ) -> Result<()> {
        let schema = if prefix.is_some() {
            StorageFormat::AssetIndex
        } else {
            StorageFormat::AssetPack
        };
        let owner = scope.check(&reference, schema)?;
        let key = reference.key.clone();
        let link = Link {
            owner,
            prefix,
            reference,
        };
        if let Some(previous) = self.discovered.get(&key) {
            ensure!(previous == &link, "conflicting asset descriptors");
        } else {
            self.discovered.insert(key, link);
        }
        Ok(())
    }

    /// Decode only verified metadata. Asset and response bodies remain spooled.
    pub(crate) async fn inspect(
        &mut self,
        run: &Run,
        object: &ObjectRef,
        file: &VerifiedFile,
    ) -> Result<()> {
        if !matches!(
            object.schema,
            StorageFormat::DatasetManifest | StorageFormat::AssetIndex
        ) {
            return Ok(());
        }
        let mut bytes = Vec::with_capacity(object.byte_count as usize);
        file.reader()
            .await?
            .take(object.byte_count + 1)
            .read_to_end(&mut bytes)
            .await?;
        let verified = object.verify(&bytes, &run.limits)?;
        let scope = run.scope();
        if object.schema == StorageFormat::DatasetManifest {
            let manifest: DatasetManifest = decode(&verified)?;
            manifest.validate(&run.limits)?;
            ensure!(
                object == &run.dataset.0
                    && manifest.dataset_id == run.dataset_id
                    && manifest.dataset_version_id == run.dataset_version_id
                    && manifest.asset_root.as_ref() == run.asset_root.as_deref(),
                "changed dataset archive identity"
            );
            if let Some(root) = manifest.asset_root {
                self.add(&scope, Some(String::new()), root)?;
            }
        } else {
            let prefix = self
                .prefixes
                .remove(&object.key)
                .context("untracked asset page")?;
            match scope.decode(&prefix, verified.bytes())? {
                Page::Branch(children) => {
                    for (digit, child) in children {
                        self.add(&scope, Some(format!("{prefix}{digit}")), child)?;
                    }
                }
                Page::Leaf(entries) => {
                    for loc in entries.into_values() {
                        self.add(&scope, None, loc.object)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Admit the entire batch or roll back. Only the same dataset's finalized
    /// publications through this revision may contribute objects. A replay
    /// must agree with every descriptor already indexed by another reader.
    pub(super) async fn save(&self, db: &mut PgConnection, run: &Run) -> Result<()> {
        ensure!(self.prefixes.is_empty(), "asset page was not inspected");
        if self.discovered.is_empty() {
            return Ok(());
        }
        let links = Json(self.discovered.values().collect::<Vec<_>>());
        sqlx::query("INSERT INTO dataset_archive_objects(upload_id,object_key,prefix,reference)
            SELECT d.id, link.reference->>'key',link.prefix,link.reference
            FROM jsonb_to_recordset($1) AS link(owner uuid,prefix text,reference jsonb)
            JOIN dataset_catalog origin ON origin.id=link.owner
            JOIN dataset_catalog d ON d.id=$2 AND d.tenant_id=$3
              AND origin.tenant_id=d.tenant_id AND origin.binding_hash=d.binding_hash
              AND origin.asset_dataset_id=d.asset_dataset_id AND origin.asset_revision<=d.asset_revision
            ORDER BY link.reference->>'key' ON CONFLICT DO NOTHING")
            .bind(&links).bind(run.upload).bind(run.tenant_id).execute(&mut *db).await?;
        let matched: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM jsonb_to_recordset($1) AS link(prefix text,reference jsonb)
            JOIN dataset_archive_objects a ON a.upload_id=$2 AND a.object_key=link.reference->>'key'
              AND a.reference=link.reference AND a.prefix IS NOT DISTINCT FROM link.prefix",
        )
        .bind(&links)
        .bind(run.upload)
        .fetch_one(db)
        .await?;
        ensure!(
            matched as usize == self.discovered.len(),
            "unpublished or conflicting archive assets"
        );
        Ok(())
    }
}
