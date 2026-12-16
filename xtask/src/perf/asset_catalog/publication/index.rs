//! Immutable Ceph pages for the publication fixture. A digest prefix only
//! selects candidate catalog pages. Exact member digests determine hits.
//! A publication stores ordered locations independently of the mutable head.

pub(in crate::perf) mod workers;

use std::collections::{
    BTreeMap,
    BTreeSet,
};

use serde::{
    Deserialize,
    Serialize,
};

use super::*;
use crate::perf::storage::parallel;

pub(super) const PAGE: usize = 1024;
const BINDINGS: usize = 64;
const ROOT_LIMIT: usize = 256 * 1024;
const MAX_PACK: usize = 1024 * 1024;
pub(super) type Hash = [u8; 32];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Object {
    version: i64,
    slot: usize,
    bytes: usize,
    hash: Hash,
}

impl Object {
    fn new(version: i64, slot: usize, bytes: &[u8]) -> Self {
        Self {
            version,
            slot,
            bytes: bytes.len(),
            hash: *blake3::hash(bytes).as_bytes(),
        }
    }

    fn verify(&self, bytes: &[u8]) -> Result<()> {
        ensure!(
            bytes.len() == self.bytes && blake3::hash(bytes).as_bytes() == &self.hash,
            "object integrity failure"
        );
        Ok(())
    }
}

#[derive(Default, Serialize)]
pub(super) struct Io {
    gets: u64,
    read: u64,
    pub(super) puts: u64,
    pub(super) written: u64,
}
impl Io {
    pub(super) fn merge(&mut self, other: Self) {
        self.gets += other.gets;
        self.read += other.read;
        self.puts += other.puts;
        self.written += other.written;
    }

    pub(super) fn add(&self, t: &mut Totals) {
        t.gets += self.gets;
        t.puts += self.puts;
        t.read += self.read;
        t.written += self.written;
    }
}

pub(super) struct Remote<'a> {
    pub(super) reader: &'a Reader,
    pub(super) scope: &'a str,
    pub(super) version: i64,
}

impl Remote<'_> {
    fn key(&self, kind: &str, o: &Object) -> String {
        format!("{}/{}/{}/{}", self.scope, o.version, kind, o.slot)
    }
    fn fetch(&self, kind: &str, o: &Object) -> Result<Vec<u8>> {
        ensure!(
            o.version > 0 && o.version <= self.version && (1..=MAX_PACK).contains(&o.bytes),
            "invalid object reference"
        );
        let bytes = self
            .reader
            .get_fixture(&self.key(kind, o), o.bytes as u64)?;
        o.verify(&bytes)?;
        Ok(bytes)
    }
    fn read(&self, kind: &str, objects: &[Object], io: &mut Io) -> Result<Vec<Vec<u8>>> {
        let data = parallel(objects.len(), |i| self.fetch(kind, &objects[i]))?;
        io.gets += objects.len() as u64;
        io.read += data.iter().map(|b| b.len() as u64).sum::<u64>();
        Ok(data)
    }
    fn store(&self, kind: &str, data: &[Vec<u8>], io: &mut Io) -> Result<Vec<Object>> {
        let objects: Vec<_> = data
            .iter()
            .enumerate()
            .map(|(i, b)| Object::new(self.version, i, b))
            .collect();
        parallel(data.len(), |i| {
            let o = &objects[i];
            self.reader
                .put_fixture(&self.key(kind, o), data[i].clone())?;
            ensure!(self.fetch(kind, o)? == data[i], "readback mismatch");
            Ok(Vec::new())
        })?;
        let total = data.iter().map(|v| v.len() as u64).sum::<u64>();
        io.gets += objects.len() as u64;
        io.puts += objects.len() as u64;
        io.written += total;
        io.read += total;
        Ok(objects)
    }
    fn root(&self, kind: &str, pointer: &[u8], io: &mut Io) -> Result<Vec<u8>> {
        let o: Object = serde_json::from_slice(pointer)?;
        ensure!(o.bytes <= ROOT_LIMIT, "oversized root");
        Ok(self.read(kind, &[o], io)?.remove(0))
    }
    fn save_root(&self, kind: &str, root: &impl Serialize, io: &mut Io) -> Result<Vec<u8>> {
        let bytes = serde_json::to_vec(root)?;
        ensure!(bytes.len() <= ROOT_LIMIT, "oversized root");
        Ok(serde_json::to_vec(&self.store(kind, &[bytes], io)?[0])?)
    }
}

// Both fixtures have uniform member lengths. Page rows encode the digest,
// creating version, pack slot, byte count, pack digest and offset.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Location {
    pub(super) digest: Hash,
    pack: Object,
    offset: usize,
}
const WIDTH: usize = 84;
fn encode(rows: &[Location]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(rows.len() * WIDTH);
    for row in rows {
        bytes.extend(row.digest);
        bytes.extend(row.pack.version.to_le_bytes());
        bytes.extend((row.pack.slot as u32).to_le_bytes());
        bytes.extend((row.pack.bytes as u32).to_le_bytes());
        bytes.extend(row.pack.hash);
        bytes.extend((row.offset as u32).to_le_bytes());
    }
    bytes
}
fn decode(bytes: &[u8], limit: usize) -> Result<Vec<Location>> {
    ensure!(
        !bytes.is_empty() && bytes.len().is_multiple_of(WIDTH) && bytes.len() / WIDTH <= limit,
        "invalid page length"
    );
    bytes
        .as_chunks::<WIDTH>()
        .0
        .iter()
        .map(|r| {
            Ok(Location {
                digest: r[..32].try_into()?,
                pack: Object {
                    version: i64::from_le_bytes(r[32..40].try_into()?),
                    slot: u32::from_le_bytes(r[40..44].try_into()?) as usize,
                    bytes: u32::from_le_bytes(r[44..48].try_into()?) as usize,
                    hash: r[48..80].try_into()?,
                },
                offset: u32::from_le_bytes(r[80..].try_into()?) as usize,
            })
        })
        .collect()
}

fn tag(hash: &Hash) -> u32 {
    u32::from_be_bytes([0, hash[0], hash[1], hash[2]])
}

#[derive(Serialize, Deserialize)]
struct Page {
    object: Object,
    tags: Vec<u32>,
}

#[derive(Default)]
pub(super) struct Index {
    pages: Vec<Page>,
    pub(super) known: BTreeMap<Hash, Location>,
    tail: Vec<Location>,
}

impl Index {
    /// The last partial page is needed only when appending new members.
    pub(super) fn load(
        remote: &Remote<'_>,
        root: &[u8],
        keys: &[Hash],
        routed: bool,
        append: bool,
        io: &mut Io,
    ) -> Result<Self> {
        let pages: Vec<Page> = if root.is_empty() {
            Vec::new()
        } else {
            serde_json::from_slice(&remote.root("catalog", root, io)?)?
        };
        ensure!(pages.len() <= 8, "catalog exceeds fixture bound");
        let wanted: BTreeSet<_> = keys.iter().map(tag).collect();
        let selected: Vec<_> = pages
            .iter()
            .enumerate()
            .filter(|(i, page)| {
                !routed
                    || (append && *i + 1 == pages.len() && page.tags.len() < PAGE)
                    || page.tags.iter().any(|v| wanted.contains(v))
            })
            .collect();
        let refs: Vec<_> = selected.iter().map(|(_, p)| p.object.clone()).collect();
        let mut tail = Vec::new();
        let mut known = BTreeMap::new();
        for ((i, page), data) in selected.into_iter().zip(remote.read("entries", &refs, io)?) {
            let rows = decode(&data, PAGE)?;
            ensure!(
                page.tags
                    .iter()
                    .copied()
                    .eq(rows.iter().map(|r| tag(&r.digest))),
                "bad catalog routes"
            );
            for row in &rows {
                ensure!(
                    known.insert(row.digest, row.clone()).is_none(),
                    "duplicate entry"
                );
            }
            if rows.len() < PAGE {
                ensure!(i + 1 == pages.len(), "partial interior page");
                tail = rows;
            }
        }
        Ok(Self { pages, known, tail })
    }

    pub(super) fn append(
        &mut self,
        remote: &Remote<'_>,
        added: Vec<Location>,
        io: &mut Io,
    ) -> Result<Vec<u8>> {
        ensure!(!added.is_empty(), "empty append");
        if !self.tail.is_empty() {
            self.pages.pop();
        }
        for row in added {
            ensure!(
                self.known.insert(row.digest, row.clone()).is_none(),
                "asset already indexed"
            );
            self.tail.push(row);
        }
        let data: Vec<_> = self.tail.chunks(PAGE).map(encode).collect();
        for (object, rows) in remote
            .store("entries", &data, io)?
            .into_iter()
            .zip(self.tail.chunks(PAGE))
        {
            self.pages.push(Page {
                object,
                tags: rows.iter().map(|r| tag(&r.digest)).collect(),
            });
        }
        remote.save_root("catalog", &self.pages, io)
    }
}

pub(super) fn upload(
    remote: &Remote<'_>,
    new: &[(Hash, Vec<u8>)],
    size: usize,
    io: &mut Io,
) -> Result<Vec<Location>> {
    let width = 64.min(MAX_PACK / size);
    let packs: Vec<Vec<u8>> = new
        .chunks(width)
        .map(|part| part.iter().flat_map(|(_, b)| b.iter().copied()).collect())
        .collect();
    let objects = remote.store("packs", &packs, io)?;
    Ok(new
        .iter()
        .enumerate()
        .map(|(i, (digest, _))| Location {
            digest: *digest,
            pack: objects[i / width].clone(),
            offset: i % width * size,
        })
        .collect())
}

pub(super) fn bind(
    remote: &Remote<'_>,
    prior: &[u8],
    rows: &[Location],
    io: &mut Io,
) -> Result<Vec<u8>> {
    let mut pages: Vec<Object> = if prior.is_empty() {
        Vec::new()
    } else {
        serde_json::from_slice(&remote.root("bindings", prior, io)?)?
    };
    let mut changed = Vec::new();
    let mut slots = Vec::new();
    for (i, chunk) in rows.chunks(BINDINGS).enumerate() {
        let data = encode(chunk);
        if pages
            .get(i)
            .is_some_and(|p| p.hash == *blake3::hash(&data).as_bytes())
        {
            continue;
        }
        slots.push(i);
        changed.push(data);
    }
    if slots.is_empty() {
        return Ok(prior.to_vec());
    }
    for (i, o) in slots.into_iter().zip(remote.store("order", &changed, io)?) {
        if i == pages.len() {
            pages.push(o);
        } else {
            pages[i] = o;
        }
    }
    remote.save_root("bindings", &pages, io)
}

/// Replay a publication using its binding reference alone, with one read per
/// referenced pack. Verify the original order even when many locations moved.
pub(super) fn replay(
    remote: &Remote<'_>,
    pointer: &[u8],
    expected: &[Hash],
    size: usize,
    io: &mut Io,
) -> Result<Io> {
    let pages: Vec<Object> = serde_json::from_slice(&remote.root("bindings", pointer, io)?)?;
    ensure!(
        pages.len() == expected.len().div_ceil(BINDINGS),
        "wrong binding page count"
    );
    let mut rows = Vec::new();
    for data in remote.read("order", &pages, io)? {
        rows.extend(decode(&data, BINDINGS)?);
    }
    ensure!(
        rows.iter().map(|r| r.digest).eq(expected.iter().copied()),
        "incorrect publication order"
    );
    let mut packs = BTreeMap::new();
    for row in &rows {
        packs.insert((row.pack.version, row.pack.slot), row.pack.clone());
    }
    let mut payload = Io::default();
    let refs: Vec<_> = packs.into_values().collect();
    let bodies = remote.read("packs", &refs, &mut payload)?;
    let blobs: BTreeMap<_, _> = refs
        .into_iter()
        .zip(bodies)
        .map(|(r, b)| ((r.version, r.slot), (r, b)))
        .collect();
    for row in rows {
        let (o, data) = &blobs[&(row.pack.version, row.pack.slot)];
        let end = row.offset.checked_add(size).context("member overflow")?;
        let bytes = data.get(row.offset..end).context("invalid member bounds")?;
        ensure!(
            *o == row.pack && blake3::hash(bytes).as_bytes() == &row.digest,
            "wrong member"
        );
    }
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publication_locations_preserve_digest_and_pack_bounds() -> Result<()> {
        let pack = Object::new(5, 3, b"abcdef");
        let a = Location {
            pack: pack.clone(),
            digest: *blake3::hash(b"abc").as_bytes(),
            offset: 0,
        };
        let b = Location {
            pack: pack.clone(),
            digest: *blake3::hash(b"def").as_bytes(),
            offset: 3,
        };
        let rows = [a, b];
        let bytes = encode(&rows);
        assert_eq!(decode(&bytes, 2)?, rows);
        assert!(decode(&bytes, 1).is_err());
        assert!(decode(&bytes[1..], 2).is_err());
        assert!(pack.verify(b"abcdex").is_err());
        assert!(pack.verify(b"abc").is_err());
        Ok(())
    }

    #[test]
    fn publication_routing_prefix_is_never_a_hit_by_itself() {
        let original = [0; 32];
        let mut other = original;
        other[31] = 1;
        assert_eq!(tag(&original), tag(&other));
        let mut index = Index::default();
        index.known.insert(
            original,
            Location {
                digest: original,
                offset: 0,
                pack: Object::new(1, 0, b"a"),
            },
        );
        assert!(!index.known.contains_key(&other));
    }
}
