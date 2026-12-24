//! Immutable digest trie scoped to one authorized dataset and storage binding.
//! Only touched prefixes are fetched. Small new members share bounded packs.
//! The upload ledger reserves private keys in groups before PUT. Reused keys
//! belong to finalized publications and never enter this upload's cleanup set.
//! Siblings share reservations, but each parent is encoded only after its
//! children's verified storage versions are available.
use std::collections::BTreeMap;

use anyhow::{
    Context,
    Result,
    ensure,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{
    super::{
        Access,
        BlobStorage,
        Lease,
        Upload,
        checkpoints::ReadLease,
        ledger,
        object,
        read_bytes,
    },
    Fingerprint,
    PreparedAssets,
};
use crate::contracts::case_storage::{
    HashScheme,
    ObjectRef,
    StorageFormat,
    asset_catalog::{
        Entries,
        LEAF,
        Location,
        Page,
        SMALL,
        Scope,
    },
};

const MEMBERS: usize = 64;
const PACK: usize = 1 << 20;
// Bound deferred metadata separately from queued bodies. Each of at most
// eight branch levels can retain two leaves' worth of sibling descriptors.
const SIBLING_ENTRIES: usize = 2 * LEAF;
enum Body<'a> {
    Bytes(Vec<u8>),
    File(&'a str, &'a Fingerprint),
}
type Selection<'a> = Vec<(&'a str, &'a Fingerprint)>;

struct Writer<'a> {
    upload: &'a Upload,
    db: Access<'a>,
    lease: Lease,
    store: &'a dyn BlobStorage,
    source: &'a PreparedAssets,
    cancel: &'a CancellationToken,
    renewal: ReadLease,
    pending: Vec<(ObjectRef, Body<'a>)>,
    // Pins are consumed by the next bounded leaf or branch before encoding.
    pins: BTreeMap<String, ObjectRef>,
    resident: usize,
    batch: i32,
}

pub(in crate::dataset_ingestion) async fn publish(
    db: Access<'_>,
    store: &dyn BlobStorage,
    upload: &Upload,
    lease: Lease,
    source: &PreparedAssets,
    cancel: &CancellationToken,
) -> Result<(Option<ObjectRef>, Option<i64>)> {
    // Pinning the catalog renews this lease under lock. Charge any pool,
    // lock and commit delay against the interval before the first transfer.
    let pin_started = Instant::now();
    let (revision, root) = ledger::asset_head(db, upload, lease).await?;
    let mut writer = Writer {
        db,
        store,
        upload,
        lease,
        source,
        cancel,
        renewal: ReadLease::after_renewal(pin_started),
        pending: Vec::new(),
        pins: BTreeMap::new(),
        resident: 0,
        batch: 0,
    };
    let mut selected: Selection = source
        .files
        .iter()
        .map(|(path, (_, fp))| (path.as_str(), fp))
        .collect();
    selected.sort_unstable_by_key(|(path, fp)| (&fp.blake3, *path));
    let root = match writer
        .update(String::new(), root.as_ref(), &selected, Entries::new())
        .await?
    {
        None => root.context("missing unchanged asset root")?,
        Some(page) => {
            writer.flush().await?;
            let reference = writer.queue_page(page).await?;
            writer.flush().await?;
            writer
                .pins
                .remove(&reference.key)
                .context("missing asset root pin")?
        }
    };
    Ok((Some(root), Some(revision)))
}

impl<'a> Writer<'a> {
    async fn load(&mut self, prefix: &str, root: &ObjectRef) -> Result<Page> {
        let scope = Scope {
            dataset: self.upload.dataset_prefix(),
            alias: &self.upload.storage_alias,
            binding: &self.upload.binding_hash,
            limits: &self.upload.limits,
        };
        scope.check(root, StorageFormat::AssetIndex)?;
        let budget = self.renewal.budget(self.db, self.lease).await?;
        let bytes = read_bytes(self.store, root, budget, self.cancel).await?;
        scope.decode(prefix, &bytes)
    }

    /// A hit identifies a candidate. Verify each referenced immutable pack
    /// once per leaf before adopting any of its byte ranges.
    async fn verify_reuse(
        &mut self,
        entries: &Entries,
        selected: &[(&str, &Fingerprint)],
    ) -> Result<()> {
        let mut packs = BTreeMap::new();
        for group in selected.chunk_by(|a, b| a.1.blake3 == b.1.blake3) {
            let fp = group[0].1;
            if let Some(loc) = entries.get(&fp.blake3) {
                ensure!(loc.length == fp.byte_length, "asset length mismatch");
                packs
                    .entry(&loc.object.key)
                    .or_insert_with(Vec::new)
                    .push((fp, loc));
            }
        }
        for members in packs.into_values() {
            let object = &members[0].1.object;
            let budget = self.renewal.budget(self.db, self.lease).await?;
            let bytes = read_bytes(self.store, object, budget, self.cancel).await?;
            for (fp, loc) in members {
                ensure!(object == &loc.object, "conflicting pack descriptors");
                let range = loc.offset as usize..(loc.offset + loc.length) as usize;
                ensure!(
                    blake3::hash(&bytes[range]).to_hex().as_str() == fp.blake3,
                    "asset digest mismatch"
                );
            }
        }
        Ok(())
    }

    /// Route sorted selections down a bounded path. Reuse unchanged subtrees
    /// including historical members that have disappeared from the new cases.
    /// Return a changed page for the parent to batch, or None for an intact subtree.
    async fn update(
        &mut self,
        prefix: String,
        old: Option<&ObjectRef>,
        selected: &[(&'a str, &'a Fingerprint)],
        seed: Entries,
    ) -> Result<Option<Page>> {
        ensure!(prefix.len() <= 8, "asset index depth exceeded");
        let page = match old {
            Some(root) => self.load(&prefix, root).await?,
            None => Page::Leaf(seed),
        };
        // Partition large new selections before creating locations. At most
        // one existing leaf needs redistribution on a split.
        let mut groups = BTreeMap::<String, Entries>::new();
        let mut children = match page {
            Page::Leaf(entries)
                if selected
                    .chunk_by(|a, b| a.1.blake3 == b.1.blake3)
                    .filter(|g| !entries.contains_key(&g[0].1.blake3))
                    .take(LEAF + 1)
                    .count()
                    + entries.len()
                    > LEAF =>
            {
                ensure!(prefix.len() < 8, "asset index depth exceeded");
                for (key, value) in entries {
                    groups
                        .entry(key[prefix.len()..prefix.len() + 1].into())
                        .or_default()
                        .insert(key, value);
                }
                BTreeMap::new()
            }
            Page::Branch(children) => children,
            Page::Leaf(mut entries) => {
                self.verify_reuse(&entries, selected).await?;
                let before = entries.len();
                let mut pack = Vec::new();
                let mut members = Vec::new();
                let mut last = None;
                for &(path, fp) in selected {
                    if let Some(loc) = entries.get(&fp.blake3) {
                        ensure!(loc.length == fp.byte_length, "asset length mismatch");
                        self.source.reopen(path, fp, false, self.cancel).await?;
                    } else if last == Some(&fp.blake3) {
                        self.source.reopen(path, fp, false, self.cancel).await?;
                    } else if fp.byte_length > SMALL {
                        let object = self
                            .queue(StorageFormat::AssetPack, Body::File(path, fp))
                            .await?;
                        entries.insert(
                            fp.blake3.clone(),
                            Location {
                                object,
                                offset: 0,
                                length: fp.byte_length,
                            },
                        );
                    } else {
                        if members.len() == MEMBERS || pack.len() + fp.byte_length as usize > PACK {
                            self.pack(&mut entries, &mut pack, &mut members).await?;
                        }
                        let bytes = self.source.reopen(path, fp, true, self.cancel).await?;
                        members.push((fp, pack.len() as u64));
                        pack.extend_from_slice(&bytes);
                    }
                    last = Some(&fp.blake3);
                }
                self.pack(&mut entries, &mut pack, &mut members).await?;
                if entries.len() == before && old.is_some() {
                    return Ok(None);
                }
                return Ok(Some(Page::Leaf(entries)));
            }
        };

        // Include untouched entries redistributed by a split. Both sources
        // use the same digit order, independent of which paths were supplied.
        let mut selections = BTreeMap::new();
        for group in selected.chunk_by(|a, b| {
            a.1.blake3.as_bytes()[prefix.len()] == b.1.blake3.as_bytes()[prefix.len()]
        }) {
            let digit = &group[0].1.blake3[prefix.len()..prefix.len() + 1];
            selections.insert(digit.to_owned(), group);
        }
        for digit in groups.keys() {
            selections.entry(digit.clone()).or_insert(&[]);
        }

        let mut siblings = Vec::new();
        let mut descriptors = 0;
        for (digit, group) in selections {
            let seed = groups.remove(&digit).unwrap_or_default();
            let Some(child) = Box::pin(self.update(
                format!("{prefix}{digit}"),
                children.get(&digit),
                group,
                seed,
            ))
            .await?
            else {
                continue;
            };
            let count = match &child {
                Page::Leaf(entries) => entries.len(),
                Page::Branch(children) => children.len(),
            };
            if descriptors + count > SIBLING_ENTRIES {
                self.write_siblings(&mut siblings, &mut children).await?;
                descriptors = 0;
            }
            descriptors += count;
            siblings.push((digit, child));
        }
        if siblings.is_empty() {
            return Ok(None);
        }
        self.write_siblings(&mut siblings, &mut children).await?;
        Ok(Some(Page::Branch(children)))
    }

    /// Finish the children first, then let the normal object and byte limits
    /// partition the encoded siblings. Digest order keeps replay slots stable.
    async fn write_siblings(
        &mut self,
        siblings: &mut Vec<(String, Page)>,
        children: &mut BTreeMap<String, ObjectRef>,
    ) -> Result<()> {
        self.flush().await?;
        for (digit, page) in siblings.drain(..) {
            children.insert(digit, self.queue_page(page).await?);
        }
        self.flush().await
    }

    async fn pack(
        &mut self,
        entries: &mut Entries,
        bytes: &mut Vec<u8>,
        members: &mut Vec<(&Fingerprint, u64)>,
    ) -> Result<()> {
        if members.is_empty() {
            return Ok(());
        }
        let object = self
            .queue(StorageFormat::AssetPack, Body::Bytes(std::mem::take(bytes)))
            .await?;
        for (fp, offset) in members.drain(..) {
            entries.insert(
                fp.blake3.clone(),
                Location {
                    object: object.clone(),
                    offset,
                    length: fp.byte_length,
                },
            );
        }
        Ok(())
    }

    async fn queue_page(&mut self, mut page: Page) -> Result<ObjectRef> {
        match &mut page {
            Page::Leaf(entries) => {
                for loc in entries.values_mut() {
                    if let Some(pin) = self.pins.get(&loc.object.key) {
                        loc.object = pin.clone();
                    }
                }
                for loc in entries.values() {
                    self.pins.remove(&loc.object.key);
                }
            }
            Page::Branch(children) => {
                for child in children.values_mut() {
                    if let Some(pin) = self.pins.remove(&child.key) {
                        *child = pin;
                    }
                }
            }
        }
        self.queue(
            StorageFormat::AssetIndex,
            Body::Bytes(serde_json::to_vec(&page)?),
        )
        .await
    }

    async fn queue(&mut self, schema: StorageFormat, body: Body<'a>) -> Result<ObjectRef> {
        let (digest, byte_count, size) = match &body {
            Body::Bytes(bytes) => (
                blake3::hash(bytes).to_hex().to_string(),
                bytes.len() as u64,
                bytes.len(),
            ),
            Body::File(_, fp) => (fp.blake3.clone(), fp.byte_length, 0),
        };
        let reference = ObjectRef {
            storage_alias: self.upload.storage_alias.clone(),
            key: self.upload.asset_key(schema, &digest),
            schema,
            hash_scheme: HashScheme::Blake3,
            digest,
            byte_count,
            revision: None,
        };
        reference.validate(&self.upload.limits)?;
        if self.pending.len() == 64 || self.resident + size > 16 * PACK {
            self.flush().await?
        }
        self.resident += size;
        self.pending.push((reference.clone(), body));
        Ok(reference)
    }

    async fn flush(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let mut batch = object(
            self.pending[0].0.clone(),
            "assets",
            0,
            Some(self.batch),
            Some(self.batch + 1),
        );
        batch.asset_members = Some(sqlx::types::Json(
            self.pending
                .iter()
                .skip(1)
                .map(|(r, _)| r.clone())
                .collect(),
        ));
        batch = ledger::reserve(self.db, self.lease, &batch, false).await?;
        let acknowledged = batch.acknowledged;
        let refs = std::iter::once(&mut batch.reference.0).chain(
            batch
                .asset_members
                .as_mut()
                .context("missing asset inventory")?
                .iter_mut(),
        );
        for ((_, body), reference) in self.pending.drain(..).zip(refs) {
            let bytes = match body {
                Body::File(path, fp) => {
                    self.source
                        .reopen(path, fp, !acknowledged, self.cancel)
                        .await?
                }
                Body::Bytes(bytes) => bytes,
            };
            let budget = self.renewal.budget(self.db, self.lease).await?;
            if acknowledged {
                self.store.read(reference, budget, self.cancel).await?;
            } else {
                *reference = self
                    .store
                    .create(
                        reference,
                        Box::new(std::io::Cursor::new(bytes)),
                        budget,
                        self.cancel,
                    )
                    .await?;
            }
            self.pins.insert(reference.key.clone(), reference.clone());
        }
        if !acknowledged {
            ledger::acknowledge(self.db, self.lease, &batch, false).await?
        }
        self.resident = 0;
        self.batch += 1;
        Ok(())
    }
}
