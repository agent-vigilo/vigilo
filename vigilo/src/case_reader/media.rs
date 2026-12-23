//! Worker-only authority for one case in a verified run. Follow only the
//! publication's pinned digest trie, including inherited pages. A selection
//! is resolved before delivery, never from paths or a mutable dataset head.
//! Attempts share verified bodies by digest but keep distinct role grants.
use std::{
    collections::BTreeMap,
    time::Duration,
};

use tokio::sync::{
    OwnedSemaphorePermit,
    Semaphore,
};

use super::*;
use crate::{
    blob_storage::AssetSpool,
    contracts::case_storage::{
        asset_catalog::{
            Location,
            Page,
            SMALL,
            Scope,
        },
        assets::Binding,
    },
};

/// Local worker budgets never enter the signed dataset or its identity.
#[derive(Clone, Copy, serde::Serialize)]
pub(crate) struct Limits {
    pub max_media_attempts: usize,
    pub preparation_seconds: u64,
    pub memory_bytes: u32,
    pub spool_bytes: u32,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_media_attempts: 4,
            preparation_seconds: 30,
            memory_bytes: 128 << 20,
            spool_bytes: 512 << 20,
        }
    }
}
impl Limits {
    pub(crate) const MAX: Self = Self {
        max_media_attempts: 16,
        preparation_seconds: 600,
        memory_bytes: 1 << 30,
        spool_bytes: 1 << 30,
    };
    pub(crate) fn validate(
        self,
        assets: crate::contracts::case_storage::assets::AssetLimits,
    ) -> Result<()> {
        ensure!(
            (1..=Self::MAX.max_media_attempts).contains(&self.max_media_attempts),
            "runtime.assets.max_media_attempts must be in 1..=16"
        );
        ensure!(
            (1..=Self::MAX.preparation_seconds).contains(&self.preparation_seconds),
            "runtime.assets.preparation_seconds must be in 1..=600"
        );
        let packed = assets
            .max_case_bytes
            .min(assets.max_per_case as u64 * SMALL.min(assets.max_file_bytes));
        ensure!(
            (packed..=u64::from(Self::MAX.memory_bytes)).contains(&u64::from(self.memory_bytes)),
            "runtime.assets.memory_bytes must cover one case of packed assets and be at most 1073741824"
        );
        ensure!(
            (assets.max_case_bytes..=u64::from(Self::MAX.spool_bytes))
                .contains(&u64::from(self.spool_bytes)),
            "runtime.assets.spool_bytes must cover max_case_bytes and be at most 1073741824"
        );
        Ok(())
    }
}

/// Shared by all shard and run contexts of one worker.
pub(super) struct BudgetPool {
    limits: Limits,
    attempts: Arc<Semaphore>,
    memory: Arc<Semaphore>,
    disk: Arc<Semaphore>,
}
impl BudgetPool {
    pub(super) fn new(limits: Limits) -> Self {
        Self {
            limits,
            attempts: Arc::new(Semaphore::new(limits.max_media_attempts)),
            memory: Arc::new(Semaphore::new(limits.memory_bytes as usize)),
            disk: Arc::new(Semaphore::new(limits.spool_bytes as usize)),
        }
    }
}

pub(super) struct Publication {
    root: ObjectRef,
    dataset: String,
    store: Arc<dyn BlobStorage>,
    limits: FormatLimits,
    cache: cache::Scope,
}

impl Publication {
    pub(super) fn bind(reader: &RunReader, tenant: Uuid) -> Result<Option<Arc<Self>>> {
        let Some(root) = &reader.dataset.asset_root else {
            return Ok(None);
        };
        let cache = reader
            .cache
            .as_ref()
            .context("missing worker storage binding")?;
        validate_digest(&cache.binding)?;
        let dataset = format!(
            "tenants/{tenant}/storage/{}/datasets/{}",
            cache.binding, reader.dataset.dataset_id
        );
        let manifest = &reader.manifest.dataset;
        let prefix = format!(
            "{dataset}/versions/{}/publications/",
            reader.dataset.dataset_version_id
        );
        ensure!(
            manifest.key.starts_with(&prefix)
                && manifest
                    .revision
                    .as_ref()
                    .is_none_or(|v| v.binding == cache.binding)
                && root.storage_alias == manifest.storage_alias,
            "asset publication owner mismatch"
        );
        let publication = Arc::new(Self {
            root: root.clone(),
            dataset,
            store: reader.store.clone(),
            limits: reader.limits.clone(),
            cache: cache.clone(),
        });
        publication.scope().check(root, StorageFormat::AssetIndex)?;
        Ok(Some(publication))
    }

    fn scope(&self) -> Scope<'_> {
        Scope {
            dataset: self.dataset.clone(),
            alias: &self.root.storage_alias,
            binding: &self.cache.binding,
            limits: &self.limits,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Pinned {
    publication: Arc<Publication>,
    bindings: Vec<Binding>,
}

impl std::fmt::Debug for Pinned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pinned")
            .field("count", &self.bindings.len())
            .finish_non_exhaustive()
    }
}

impl Pinned {
    pub(super) fn new(
        publication: Option<&Arc<Publication>>,
        bindings: Vec<Binding>,
    ) -> Result<Option<Self>> {
        if bindings.is_empty() {
            return Ok(None);
        }
        let publication = publication.context("asset bindings without a publication")?;
        Ok(Some(Self {
            publication: publication.clone(),
            bindings,
        }))
    }
}

/// Validate the complete set of required inputs at admission and dispatch.
/// Repeated multipart fields share one grant. Context is never implicit.
pub(crate) fn selection<'a>(
    harness: &'a vigilo::invocation::profile::Harness,
    bindings: &[Binding],
) -> Result<Vec<(&'a str, &'a str)>> {
    let mut selected = Vec::new();
    if let Some(request) = harness.request() {
        for (role, name) in request.assets() {
            let binding = bindings
                .iter()
                .find(|b| b.role == role && b.name == name)
                .context("harness.request selects an asset missing from this case")?;
            if let vigilo::invocation::payload::Request::Generic {
                media_type: Some(media),
                source: Some(_),
                ..
            } = request
            {
                ensure!(
                    media.eq_ignore_ascii_case("application/octet-stream")
                        || media.eq_ignore_ascii_case(&binding.media_type),
                    "raw request media type differs from case asset"
                );
            }
            if !selected.contains(&(role, name)) {
                selected.push((role, name));
            }
        }
    }
    ensure!(
        bindings
            .iter()
            .filter(|b| b.role == "input")
            .all(|b| selected.contains(&("input", b.name.as_str()))),
        "harness.request must select every input asset"
    );
    Ok(selected)
}

impl Pinned {
    pub(crate) fn bindings(&self) -> &[Binding] {
        &self.bindings
    }
}

mod attempt {
    use super::*;

    enum Body {
        Memory(bytes::Bytes),
        Disk(AssetSpool),
    }
    pub(crate) struct Prepared {
        grants: Vec<Binding>,
        shared: Arc<Verified>,
    }
    struct Verified {
        cancel: CancellationToken,
        bodies: BTreeMap<String, Body>,
        _permits: [OwnedSemaphorePermit; 3],
    }
    /// Each Wasm grant identifies just one verified member. The shared
    /// owner keeps the worker permits live through traps and cancellation.
    struct Grant {
        shared: Arc<Verified>,
        digest: String,
    }
    impl crate::contracts::evaluator::AssetReader for Grant {
        fn read(&self, offset: u64, length: usize) -> std::io::Result<Vec<u8>> {
            if self.shared.cancel.is_cancelled() {
                return Err(std::io::ErrorKind::Interrupted.into());
            }
            let invalid = || std::io::Error::from(std::io::ErrorKind::InvalidInput);
            match self.shared.bodies.get(&self.digest).ok_or_else(invalid)? {
                Body::Memory(bytes) => {
                    let start = usize::try_from(offset).map_err(|_| invalid())?;
                    let end = start.checked_add(length).ok_or_else(invalid)?;
                    Ok(bytes.get(start..end).ok_or_else(invalid)?.to_vec())
                }
                Body::Disk(file) => file.read_range(offset, length),
            }
        }
    }
    impl Prepared {
        /// Project only the explicitly selected HTTP grants. Reject expected
        /// files here even if a caller accidentally passes the full union.
        pub(crate) fn for_agent(
            &self,
            selected: &[(&str, &str)],
        ) -> Result<Arc<dyn crate::agent_client::files::Assets>> {
            let grants = self
                .grants
                .iter()
                .filter(|b| {
                    matches!(b.role.as_str(), "input" | "context")
                        && selected.contains(&(b.role.as_str(), b.name.as_str()))
                })
                .cloned()
                .collect::<Vec<_>>();
            ensure!(grants.len() == selected.len(), "invalid agent asset grant");
            Ok(Arc::new(AgentFiles(Self {
                grants,
                shared: self.shared.clone(),
            })))
        }

        pub(crate) fn for_evaluator(
            &self,
            requirements: &[vigilo::response::AssetRequirement],
        ) -> Result<Vec<crate::contracts::evaluator::Asset>> {
            requirements
                .iter()
                .map(|req| {
                    let b = self
                        .grants
                        .iter()
                        .find(|b| {
                            b.role == req.role.as_str()
                                && b.name == req.name
                                && req.accepts(&b.media_type)
                        })
                        .context("case asset outside evaluator grant")?;
                    Ok(crate::contracts::evaluator::Asset {
                        descriptor: crate::contracts::evaluator::AssetDescriptor {
                            media_type: b.media_type.clone(),
                            role: req.role,
                            name: req.name.clone(),
                        },
                        length: b.file.byte_length,
                        reader: Arc::new(Grant {
                            shared: self.shared.clone(),
                            digest: b.file.blake3.clone(),
                        }),
                    })
                })
                .collect()
        }

        /// Reopen only the granted member at byte zero. The HTTP body keeps
        /// this preparation alive until its final reader is dropped.
        pub(crate) async fn reader(
            &self,
            role: &str,
            name: &str,
        ) -> Result<(&Binding, Box<dyn tokio::io::AsyncRead + Send + Unpin>)> {
            let grant = self
                .grants
                .iter()
                .find(|b| b.role == role && b.name == name)
                .context("asset outside attempt selection")?;
            let body = self
                .shared
                .bodies
                .get(grant.file.blake3.as_str())
                .context("missing prepared asset")?;
            Ok((
                grant,
                match body {
                    Body::Memory(bytes) => Box::new(std::io::Cursor::new(bytes.clone())),
                    Body::Disk(file) => Box::new(file.reader().await?),
                },
            ))
        }
    }

    struct AgentFiles(Prepared);
    #[async_trait::async_trait]
    impl crate::agent_client::files::Assets for AgentFiles {
        fn info(&self, role: &str, name: &str) -> Option<(&str, u64)> {
            self.0
                .grants
                .iter()
                .find(|b| b.role == role && b.name == name)
                .map(|b| (b.media_type.as_str(), b.file.byte_length))
        }
        async fn open(
            &self,
            role: &str,
            name: &str,
        ) -> std::io::Result<crate::agent_client::files::Reader> {
            self.0
                .reader(role, name)
                .await
                .map(|(_, r)| r)
                .map_err(|_| std::io::Error::other("verified asset unavailable"))
        }
    }

    impl Pinned {
        /// Request the union needed by one attempt. Resolve every name locally
        /// before starting I/O. A failed preparation exposes no partial results.
        pub(crate) async fn prepare(
            &self,
            selection: &[(&str, &str)],
            cancel: &CancellationToken,
        ) -> Result<Prepared> {
            ensure!(
                !selection.is_empty() && selection.len() <= self.bindings.len(),
                "invalid asset selection"
            );
            let mut grants = Vec::new();
            let mut needed = BTreeMap::new();
            for &(role, name) in selection {
                let b = self
                    .bindings
                    .iter()
                    .find(|b| b.role == role && b.name == name)
                    .context("asset not bound to case")?;
                ensure!(!grants.contains(b), "duplicate asset selection");
                grants.push(b.clone());
                if let Some(length) = needed.insert(b.file.blake3.as_str(), b.file.byte_length) {
                    ensure!(length == b.file.byte_length, "conflicting asset lengths");
                }
            }
            let pool = &self.publication.cache.cache.assets;
            let (mut memory, mut disk) = (0u32, 0u32);
            for &length in needed.values() {
                let charge = if length <= SMALL {
                    &mut memory
                } else {
                    &mut disk
                };
                *charge = charge
                    .checked_add(u32::try_from(length)?)
                    .context("asset budget overflow")?;
            }
            ensure!(
                memory <= pool.limits.memory_bytes && disk <= pool.limits.spool_bytes,
                "asset selection exceeds worker budget"
            );
            let load = async {
                // Reserve the whole selection in a fixed order before any I/O.
                // No attempt waits to grow its reservation while holding files.
                let permits = [
                    pool.attempts.clone().acquire_owned().await?,
                    pool.memory.clone().acquire_many_owned(memory).await?,
                    pool.disk.clone().acquire_many_owned(disk).await?,
                ];
                let mut bodies = BTreeMap::new();
                let publication = &self.publication;
                let locations = publication.locations(&needed, cancel).await?;
                for (digest, loc) in locations {
                    let body = if loc.length <= SMALL {
                        Body::Memory(
                            publication
                                .store
                                .member(
                                    &loc.object,
                                    loc.offset,
                                    loc.length,
                                    digest,
                                    Budget::standard(),
                                    cancel,
                                )
                                .await?
                                .into(),
                        )
                    } else {
                        ensure!(
                            loc.offset == 0
                                && loc.length == loc.object.byte_count
                                && digest == loc.object.digest,
                            "invalid standalone asset"
                        );
                        Body::Disk(
                            publication
                                .store
                                .read(&loc.object, Budget::standard(), cancel)
                                .await?
                                .into_asset_spool(),
                        )
                    };
                    bodies.insert(digest.to_owned(), body);
                }
                Ok(Prepared {
                    grants,
                    shared: Arc::new(Verified {
                        cancel: cancel.clone(),
                        bodies,
                        _permits: permits,
                    }),
                })
            };
            tokio::select! {biased;
                _=cancel.cancelled()=>anyhow::bail!("asset preparation cancelled"),
                result=tokio::time::timeout(Duration::from_secs(pool.limits.preparation_seconds),load)=>result.context("asset preparation timed out")?,
            }
        }
    }

    impl Publication {
        /// Visit only selected prefixes, once each. The stack retains links,
        /// never decoded parent pages or the full catalog.
        async fn locations<'a>(
            &self,
            needed: &BTreeMap<&'a str, u64>,
            cancel: &CancellationToken,
        ) -> Result<BTreeMap<&'a str, Location>> {
            let scope = self.scope();
            let mut pending = vec![(String::new(), self.root.clone())];
            let mut found = BTreeMap::new();
            while let Some((prefix, object)) = pending.pop() {
                let bytes = self
                    .cache
                    .read(
                        self.store.as_ref(),
                        &object,
                        &self.limits,
                        Budget::standard(),
                        cancel,
                    )
                    .await?;
                match scope.decode(&prefix, &bytes)? {
                    Page::Branch(children) => {
                        for (digit, child) in children {
                            let next = format!("{prefix}{digit}");
                            if needed.keys().any(|d| d.starts_with(&next)) {
                                pending.push((next, child));
                            }
                        }
                    }
                    Page::Leaf(mut entries) => {
                        for (&digest, &length) in needed {
                            if !digest.starts_with(&prefix) {
                                continue;
                            }
                            let loc = entries
                                .remove(digest)
                                .context("missing asset in publication")?;
                            ensure!(loc.length == length, "asset length mismatch");
                            found.insert(digest, loc);
                        }
                    }
                }
            }
            ensure!(found.len() == needed.len(), "missing asset index branch");
            Ok(found)
        }
    }
}
