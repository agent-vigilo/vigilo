//! Operator-only, resumable verification and relocation of completed runs.
//! Configuration stays with the operator. A transfer changes only the physical
//! binding after the last verified page. The original object keys, frozen
//! documents and attempt provenance remain unchanged.

use anyhow::{
    Context,
    Result,
    ensure,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    Error,
    PlacementClient,
};
use crate::{
    blob_storage::{
        Budget,
        config::OwnerConfig,
    },
    db::workflows::run_storage::{
        self,
        Cursor,
        Intent,
    },
};

/// A completed run's immutable logical binding and current physical location.
#[derive(Debug, PartialEq, Eq)]
pub struct RunStorageLocation {
    pub original_binding: String,
    pub active_binding: String,
    pub version: i64,
}

/// Verification alone can never redirect reads.
#[derive(Clone, Copy)]
pub enum RunStorageAction<'a> {
    /// Verify and export the active location without changing it.
    Verify,
    /// Copy from the active store, then verify the entire inventory again
    /// using only the destination before switching the active binding.
    CopyFrom(&'a str),
    /// Verify and switch to an existing copy without contacting the active store.
    Restore,
}

/// Repeat the same request until completion. A different destination or
/// changed shard route requires a fresh operation ID and a full new pass.
pub struct RunStorageTransfer<'a> {
    pub tenant_id: Uuid,
    pub run_id: Uuid,
    pub operation_id: Uuid,
    pub expected_version: i64,
    pub action: RunStorageAction<'a>,
    /// Trusted operator configuration with the same logical storage alias.
    /// The verified destination becomes active on the last page.
    pub target_toml: &'a str,
    /// Maximum input objects or response members per call, from 1 through 8.
    pub page_size: u8,
}

/// Exact logical object identity under the selected binding.
#[derive(Debug, PartialEq, Eq, serde::Serialize)]
pub struct RunStorageObject {
    pub key: String,
    pub byte_count: u64,
    pub blake3: String,
}

/// A page can be empty during pack assembly, ledger checks or the
/// destination-only restore drill. Only `complete` signals completion.
pub struct RunStoragePage {
    pub objects: Vec<RunStorageObject>,
    pub complete: bool,
}

impl PlacementClient {
    /// Resolve physical storage before a completed-run verification or move.
    pub async fn run_storage_location(
        &self,
        tenant_id: Uuid,
        run_id: Uuid,
    ) -> Result<RunStorageLocation, Error> {
        let db = self.control().await?;
        let run = tokio::time::timeout(
            super::MOVE_STEP_TIMEOUT,
            run_storage::load(db, tenant_id, run_id),
        )
        .await
        .map_err(|e| Error::Dependency(e.into()))?
        .map_err(Error::Dependency)?;
        Ok(RunStorageLocation {
            original_binding: run.original,
            active_binding: run.active,
            version: run.version,
        })
    }

    /// Verify a bounded inventory page and commit its checkpoint. Cancellation
    /// can race the final commit. Recheck the location before starting a new
    /// transfer. No source or destination objects are ever removed.
    pub async fn transfer_run_storage(
        &self,
        request: &RunStorageTransfer<'_>,
        cancel: &CancellationToken,
    ) -> Result<RunStoragePage, Error> {
        if !(1..=8).contains(&request.page_size)
            || request.expected_version < 1
            || request.operation_id.is_nil()
        {
            return Err(Error::InvalidInput(
                "invalid storage transfer identity, version or page size",
            ));
        }
        let parse = |text: &str| {
            if text.len() > 65536 {
                return Err(Error::InvalidConfiguration(
                    "storage configuration exceeds 64 KiB",
                ));
            }
            toml::from_str::<OwnerConfig>(text)
                .map_err(|_| Error::InvalidConfiguration("invalid storage configuration"))
        };
        let source = match request.action {
            RunStorageAction::CopyFrom(config) => Some(parse(config)?),
            _ => None,
        };
        let target = parse(request.target_toml)?;
        let budget = Budget::standard();
        let operation = async {
            let db = self.client.database.control().await?;
            let run = run_storage::load(db, request.tenant_id, request.run_id).await?;
            let routes = run_storage::routes(&mut *db.acquire().await?, &run).await?;
            let intent = Intent {
                version: request.expected_version,
                source: source.as_ref().map(OwnerConfig::binding_hash).transpose()?,
                target: target.binding_hash()?,
                routes: run_storage::fingerprint(&routes)?,
            };
            ensure!(
                run.alias == target.alias()
                    && source.as_ref().is_none_or(|s| s.alias() == run.alias),
                "storage alias changed"
            );
            ensure!(
                matches!(request.action, RunStorageAction::Verify) == (intent.target == run.active),
                "verification requires the active binding and relocation requires a different binding"
            );
            target.validate(&run.limits)?;
            if let Some(s) = &source {
                s.validate(&run.limits)?;
            }
            ensure!(
                run.version == intent.version
                    && intent.source.as_ref().is_none_or(|s| *s == run.active),
                "stale storage source or version"
            );
            let before = run_storage::resume(db, &run, request.operation_id, &intent).await?;
            let mut after = before.clone();
            let cursor = &mut after.cursor;
            let mut page = run_storage::TransferPage::default();
            let limit = i64::from(request.page_size);
            let references = match &*cursor {
                Cursor::AssetBatches(_) => run.check_batches(db, cursor, limit).await?,
                Cursor::Assets(..) => run.assets(db, cursor, limit, &mut page.assets).await?,
                Cursor::Dataset(_) | Cursor::Plan(_) => run.inputs(db, cursor, limit).await?,
                Cursor::Responses { index, .. } => {
                    let route = routes.get(*index).context("missing response route")?;
                    let execution = self
                        .client
                        .database
                        .operator_execution_database(&route.database_alias, false, &self.bindings)
                        .await?;
                    run.responses(&execution, &routes, cursor, limit).await?
                }
                Cursor::Done => {
                    return Ok(RunStoragePage {
                        objects: vec![],
                        complete: true,
                    });
                }
            };
            let mut objects = Vec::new();

            if !references.is_empty() {
                let destination = target
                    .transfer_store(run.limits.0.clone(), budget, cancel)
                    .await?;
                let origin = match source.filter(|_| !before.drill) {
                    Some(config) => Some(
                        config
                            .transfer_store(run.limits.0.clone(), budget, cancel)
                            .await?,
                    ),
                    _ => None,
                };
                let keys = references
                    .iter()
                    .map(|o| o.key.as_str())
                    .collect::<Vec<_>>();
                let mut inventories = std::collections::BTreeMap::new();
                for binding in intent
                    .source
                    .iter()
                    .filter(|_| !before.drill)
                    .chain(std::iter::once(&intent.target))
                {
                    if *binding != run.original {
                        inventories.insert(
                            binding,
                            run_storage::versions(
                                &mut *db.acquire().await?,
                                run.tenant_id,
                                run.run_id,
                                binding,
                                &keys,
                            )
                            .await?,
                        );
                    }
                }
                let empty = Default::default();
                for object in references {
                    let resolve = |binding: &String| {
                        run_storage::physical(
                            &object,
                            binding,
                            inventories.get(binding).unwrap_or(&empty),
                        )
                    };
                    if let Some(store) = &origin {
                        let file = store.read(&resolve(&run.active)?, budget, cancel).await?;
                        page.assets.inspect(&run, &object, &file).await?;
                        if intent.target == run.original
                            || inventories
                                .get(&intent.target)
                                .is_some_and(|entries| entries.contains_key(&object.key))
                        {
                            destination
                                .read(&resolve(&intent.target)?, budget, cancel)
                                .await?;
                        } else {
                            let mut plan = object.clone();
                            plan.revision = None;
                            page.copies.push(
                                destination
                                    .create(&plan, Box::new(file.reader().await?), budget, cancel)
                                    .await?,
                            );
                        }
                    } else {
                        let file = destination
                            .read(&resolve(&intent.target)?, budget, cancel)
                            .await?;
                        page.assets.inspect(&run, &object, &file).await?;
                    }
                    if before.drill {
                        continue;
                    }
                    objects.push(RunStorageObject {
                        key: object.key,
                        byte_count: object.byte_count,
                        blake3: object.digest,
                    });
                }
            }
            if matches!(after.cursor, Cursor::Done) && intent.source.is_some() && !before.drill {
                after.cursor = Cursor::Dataset(String::new());
                after.drill = true;
            }
            if matches!(after.cursor, Cursor::Done) && intent.target != run.active {
                // Check bucket-wide protection at cutover, independently of
                // individual version metadata observed on the way here.
                crate::operations::retention::open_transport(&target).await?;
            }
            run_storage::advance(
                db,
                &run,
                request.operation_id,
                &intent,
                &before,
                &after,
                &page,
            )
            .await?;
            Ok(RunStoragePage {
                objects,
                complete: matches!(after.cursor, Cursor::Done),
            })
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            result = tokio::time::timeout_at(budget.deadline, operation) =>
                result.map_err(|e| Error::Dependency(e.into()))?.map_err(Error::Dependency),
        }
    }
}
