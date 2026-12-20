//! Immutable digest trie scoped to one authorized dataset and storage binding.
//! Only touched prefixes are fetched. Small new members share bounded packs.
//! The upload ledger reserves private keys in groups before PUT. Reused keys
//! belong to finalized publications and never enter this upload's cleanup set.
use std::collections::BTreeMap;

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::{
    Deserialize,
    Serialize,
};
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
    strict_json,
    validate_digest,
};

const MEMBERS: usize = 64;
const SMALL: u64 = 256 << 10;
const PACK: usize = 1 << 20;
const LEAF: usize = 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Location {
    object: ObjectRef,
    offset: u64,
    length: u64,
}
type Entries = BTreeMap<String, Location>;
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Page {
    Leaf(Entries),
    Branch(BTreeMap<String, ObjectRef>),
}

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
    let (revision, root) = ledger::asset_head(db, upload, lease).await?;
    let mut writer = Writer {
        db,
        store,
        upload,
        lease,
        source,
        cancel,
        renewal: ReadLease::new(),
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
    let root = writer
        .update(String::new(), root, &selected, Entries::new())
        .await?;
    writer.flush().await?;
    Ok((
        Some(writer.pins.remove(&root.key).unwrap_or(root)),
        Some(revision),
    ))
}

impl<'a> Writer<'a> {
    fn check(&self, object: &ObjectRef, schema: StorageFormat) -> Result<()> {
        object.validate(&self.upload.limits)?;
        let scope = format!("{}/assets/", self.upload.dataset_prefix());
        let path = object
            .key
            .strip_prefix(&scope)
            .context("asset outside dataset")?;
        let (id, tail) = path.split_once('/').context("invalid asset owner")?;
        let kind = if schema == StorageFormat::AssetIndex {
            "pages"
        } else {
            "packs"
        };
        ensure!(
            object.storage_alias == self.upload.storage_alias
                && schema == object.schema
                && uuid::Uuid::parse_str(id).is_ok()
                && tail == format!("{kind}/{}", object.digest),
            "invalid asset reference"
        );
        Ok(())
    }

    async fn load(&mut self, prefix: &str, root: &ObjectRef) -> Result<Page> {
        self.check(root, StorageFormat::AssetIndex)?;
        let budget = self.renewal.budget(self.db, self.lease).await?;
        let bytes = read_bytes(self.store, root, budget, self.cancel).await?;
        let page = serde_json::from_value(strict_json(&bytes)?)?;
        match &page {
            Page::Leaf(entries) => {
                ensure!(
                    !entries.is_empty() && entries.len() <= LEAF,
                    "invalid asset leaf size"
                );
                for (digest, loc) in entries {
                    validate_digest(digest)?;
                    self.check(&loc.object, StorageFormat::AssetPack)?;
                    ensure!(
                        digest.starts_with(prefix)
                            && loc.length > 0
                            && loc
                                .offset
                                .checked_add(loc.length)
                                .is_some_and(|end| end <= loc.object.byte_count),
                        "invalid asset member"
                    );
                }
            }
            Page::Branch(children) => {
                ensure!(
                    !children.is_empty() && children.len() <= 16,
                    "invalid asset branch"
                );
                for (key, child) in children {
                    ensure!(
                        key.len() == 1 && b"0123456789abcdef".contains(&key.as_bytes()[0]),
                        "invalid asset prefix"
                    );
                    self.check(child, StorageFormat::AssetIndex)?;
                }
            }
        }
        Ok(page)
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
    async fn update(
        &mut self,
        prefix: String,
        old: Option<ObjectRef>,
        selected: &[(&'a str, &'a Fingerprint)],
        seed: Entries,
    ) -> Result<ObjectRef> {
        ensure!(prefix.len() <= 8, "asset index depth exceeded");
        let page = match &old {
            Some(root) => self.load(&prefix, root).await?,
            None => Page::Leaf(seed),
        };
        // Partition large new selections before creating locations. At most
        // one existing leaf needs redistribution on a split.
        let page = match page {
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
                let mut groups = BTreeMap::<String, Entries>::new();
                for (key, value) in entries {
                    groups
                        .entry(key[prefix.len()..prefix.len() + 1].into())
                        .or_default()
                        .insert(key, value);
                }
                let mut children = BTreeMap::new();
                for group in selected.chunk_by(|a, b| {
                    a.1.blake3.as_bytes()[prefix.len()] == b.1.blake3.as_bytes()[prefix.len()]
                }) {
                    let digit = &group[0].1.blake3[prefix.len()..prefix.len() + 1];
                    let seed = groups.remove(digit).unwrap_or_default();
                    let child =
                        Box::pin(self.update(format!("{prefix}{digit}"), None, group, seed))
                            .await?;
                    children.insert(digit.to_owned(), child);
                }
                for (digit, group) in groups {
                    children.insert(digit, self.page(Page::Leaf(group)).await?);
                }
                return self.page(Page::Branch(children)).await;
            }
            p => p,
        };
        let page = match page {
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
                    return old.context("empty asset page");
                }
                return self.page(Page::Leaf(entries)).await;
            }
            Page::Branch(mut children) => {
                let mut changed = false;
                for group in selected.chunk_by(|a, b| {
                    a.1.blake3.as_bytes()[prefix.len()] == b.1.blake3.as_bytes()[prefix.len()]
                }) {
                    let key = &group[0].1.blake3[prefix.len()..prefix.len() + 1];
                    let previous = children.get(key).cloned();
                    let child = Box::pin(self.update(
                        format!("{prefix}{key}"),
                        previous.clone(),
                        group,
                        Entries::new(),
                    ))
                    .await?;
                    changed |= previous.as_ref() != Some(&child);
                    children.insert(key.into(), child);
                }
                if !changed {
                    return old.context("missing asset branch");
                }
                Page::Branch(children)
            }
        };
        self.page(page).await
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

    async fn page(&mut self, mut page: Page) -> Result<ObjectRef> {
        self.flush().await?;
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
