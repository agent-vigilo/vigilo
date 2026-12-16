//! Compare verified individual asset objects and byte-limited immutable packs.
//! The same generated assets drive each layout. Edits append only changed data,
//! retaining both binding maps for independent replay. The oracle checks every
//! selected slice against its source, then reconciles I/O with the gateway.
//! This experiment starts after deduplication and excludes catalog and SQL work.

use std::{
    collections::BTreeMap,
    time::Instant,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use rand::{
    SeedableRng,
    rngs::StdRng,
    seq::SliceRandom,
};
use serde_json::{
    Value,
    json,
};

use super::{
    case_storage::ceph::{
        Totals,
        byte_gap,
        calibrate,
    },
    service::{
        ServiceHarness,
        storage_counter_delta,
    },
    storage::{
        PARALLEL,
        Reader,
        asset_campaign,
        parallel,
    },
};

const COUNT: usize = 128;
const KIB: usize = 1024;
const MIB: usize = 1024 * KIB;
const SMALL: usize = 256 * KIB;
const MEMBERS: usize = 64;
const CAPS: [usize; 3] = [0, MIB, 4 * MIB];
const ROUNDS: usize = 4;
const SEED: u64 = 20261215;

struct Asset {
    bytes: Vec<u8>,
    digest: blake3::Hash,
}

impl Asset {
    fn new(id: usize, size: usize) -> Self {
        let mut bytes = vec![0; size];
        blake3::Hasher::new()
            .update(b"vigilo/asset-packs/v1")
            .update(&(id as u64).to_le_bytes())
            .finalize_xof()
            .fill(&mut bytes);
        Self {
            digest: blake3::hash(&bytes),
            bytes,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Slice {
    object: usize,
    offset: usize,
}

struct Object {
    key: String,
    members: usize,
    digest: blake3::Hash,
    bytes: Vec<u8>,
}

#[derive(Default)]
struct Store {
    objects: Vec<Object>,
}

impl Store {
    /// Large assets and the individual layout always start a standalone object.
    /// A new publication may never fill a tail from an earlier publication.
    fn append(&mut self, prefix: &str, assets: &[Asset], cap: usize) -> Vec<Slice> {
        let mut locations = Vec::new();
        let mut index = 0;
        while index < assets.len() {
            let mut bytes = Vec::new();
            let start = index;
            while index < assets.len() && index - start < MEMBERS {
                let body = &assets[index].bytes;
                if index > start && (body.len() > SMALL || bytes.len() + body.len() > cap) {
                    break;
                }
                locations.push(Slice {
                    object: self.objects.len(),
                    offset: bytes.len(),
                });
                bytes.extend_from_slice(body);
                index += 1;
                if body.len() > SMALL || cap == 0 {
                    break;
                }
            }
            let digest = blake3::hash(&bytes);
            self.objects.push(Object {
                members: index - start,
                key: format!("{prefix}/{digest}"),
                digest,
                bytes,
            });
        }
        locations
    }
}

fn verify(bytes: &[u8], asset: &Asset) -> Result<()> {
    ensure!(
        bytes.len() == asset.bytes.len()
            && blake3::hash(bytes) == asset.digest
            && bytes == asset.bytes,
        "asset verification failed"
    );
    Ok(())
}

fn write(reader: &Reader, objects: &[Object], totals: &mut Totals) -> Result<Value> {
    let start = Instant::now();
    parallel(objects.len(), |i| {
        let o = &objects[i];
        reader.put_fixture(&o.key, o.bytes.clone())?;
        let bytes = reader.get_fixture(&o.key, o.bytes.len() as u64)?;
        ensure!(
            blake3::hash(&bytes) == o.digest && bytes == o.bytes,
            "object verification failed"
        );
        Ok(Vec::new())
    })?;
    let ns = start.elapsed().as_nanos() as u64;
    let bytes = objects.iter().map(|o| o.bytes.len() as u64).sum::<u64>();
    let count = objects.len() as u64;
    totals.gets += count;
    totals.puts += count;
    totals.written += bytes;
    totals.read += bytes;
    Ok(json!({"ns":ns,"puts":count,"gets":count,"written":bytes,"read":bytes}))
}

struct Publication<'a> {
    store: &'a Store,
    bindings: &'a [Slice],
    expected: &'a [&'a Asset],
}

impl Publication<'_> {
    /// Exact slices for sparse requests, or one complete read per touched object.
    /// Verify the pack digest on whole reads and the selected member on both paths.
    fn read(
        &self,
        reader: &Reader,
        ids: &[usize],
        whole: bool,
        totals: &mut Totals,
    ) -> Result<Value> {
        let start = Instant::now();
        let mut grouped = BTreeMap::new();
        let mut requests = Vec::new();
        let mut selection = Vec::new();
        for &id in ids {
            let location = self.bindings[id];
            let size = self.expected[id].bytes.len();
            let object = &self.store.objects[location.object];
            let (offset, n) = if whole {
                (0, object.bytes.len())
            } else {
                (location.offset, size)
            };
            let slot = *grouped
                .entry((location.object, offset, n))
                .or_insert_with(|| {
                    requests.push((object, offset, n));
                    requests.len() - 1
                });
            selection.push((slot, id, location.offset - offset));
        }
        let bodies = parallel(requests.len(), |i| {
            let (obj, offset, n) = requests[i];
            let len = obj.bytes.len() as u64;
            if n == obj.bytes.len() {
                let bytes = reader.get_fixture(&obj.key, len)?;
                if obj.members > 1 {
                    ensure!(blake3::hash(&bytes) == obj.digest, "pack digest changed");
                }
                Ok(bytes)
            } else {
                reader.get_range(&obj.key, len, offset as u64, n as u64)
            }
        })?;
        for (slot, id, start) in selection {
            let expected = self.expected[id];
            let bytes = bodies[slot]
                .get(start..start + expected.bytes.len())
                .context("invalid asset slice")?;
            verify(bytes, expected)?;
        }
        let ns = start.elapsed().as_nanos() as u64;
        let bytes = bodies.iter().map(|b| b.len() as u64).sum::<u64>();
        let needed = ids
            .iter()
            .map(|&id| self.expected[id].bytes.len() as u64)
            .sum::<u64>();
        ensure!(
            if whole {
                bytes >= needed
            } else {
                bytes == needed
            },
            "unexpected transfer size"
        );
        totals.gets += requests.len() as u64;
        totals.read += bytes;
        Ok(json!({"ns":ns,"gets":requests.len(),"read":bytes,"requested":needed}))
    }
}

struct Fixture {
    assets: Vec<Asset>,
    edits: Vec<Asset>,
    changed: Vec<usize>,
}

impl Fixture {
    fn new(sizes: &[usize]) -> Self {
        let assets = sizes
            .iter()
            .enumerate()
            .map(|(id, &n)| Asset::new(id, n))
            .collect();
        let changed: Vec<_> = (5..sizes.len()).step_by(16).collect();
        let edits = changed
            .iter()
            .map(|&id| Asset::new(sizes.len() + id, sizes[id]))
            .collect();
        Self {
            assets,
            edits,
            changed,
        }
    }

    fn trial(
        &self,
        reader: &Reader,
        totals: &mut Totals,
        prefix: &str,
        cap: usize,
        round: usize,
    ) -> Result<Value> {
        let mut store = Store::default();
        let start = Instant::now();
        let base = store.append(prefix, &self.assets, cap);
        let pack_ns = start.elapsed().as_nanos() as u64;
        let initial = store.objects.len();
        let fresh = write(reader, &store.objects, totals)?;
        let start = Instant::now();
        let delta = store.append(prefix, &self.edits, cap);
        let edit_pack_ns = start.elapsed().as_nanos() as u64;
        let edit = write(reader, &store.objects[initial..], totals)?;
        let retained = store.objects.iter().map(|o| o.bytes.len()).sum::<usize>();
        let source = self.assets.iter().map(|a| a.bytes.len()).sum::<usize>();
        let changed = self
            .changed
            .iter()
            .map(|&i| self.assets[i].bytes.len())
            .sum::<usize>();
        ensure!(
            retained == source + changed
                && fresh["written"] == source
                && edit["written"] == changed,
            "rewritten neighbors or missing bytes"
        );
        let original = self.assets.iter().collect::<Vec<_>>();
        let mut current = original.clone();
        let mut updated = base.clone();
        for (i, &id) in self.changed.iter().enumerate() {
            updated[id] = delta[i];
            current[id] = &self.edits[i];
        }
        let pinned = Publication {
            store: &store,
            bindings: &base,
            expected: &original,
        };
        let latest = Publication {
            store: &store,
            bindings: &updated,
            expected: &current,
        };
        let all = (0..COUNT).collect::<Vec<_>>();
        let mut random = all.clone();
        random.shuffle(&mut StdRng::seed_from_u64(SEED + round as u64));
        let mut reads = json!({});
        for (label, ids) in [("single", &[37usize][..]), ("random", &random[..8])] {
            for whole in [!round.is_multiple_of(2), round.is_multiple_of(2)] {
                let key = format!("{label}_{}", if whole { "whole" } else { "exact" });
                reads[key] = pinned.read(reader, ids, whole, totals)?;
            }
        }
        for old in [!round.is_multiple_of(2), round.is_multiple_of(2)] {
            let (label, version) = if old {
                ("original", &pinned)
            } else {
                ("edited", &latest)
            };
            reads[label] = version.read(reader, &all, true, totals)?;
        }
        Ok(
            json!({"round":round,"cap":cap,"pack_ns":pack_ns,"edit_pack_ns":edit_pack_ns,
            "fresh":fresh,"edit":edit,"reads":reads,"retained":retained,"objects":store.objects.len()}),
        )
    }
}

fn campaign(services: &mut ServiceHarness) -> Result<Value> {
    let reader = services.storage_reader()?;
    reader.probe()?;
    let probes = calibrate(services, &reader)?;
    let gap = byte_gap(&probes)?;
    let baseline = services.storage_counters()?;
    let mut totals = Totals::default();
    let mut samples = Vec::new();
    let mut mixed = vec![16 * KIB; COUNT];
    mixed[31] = 4 * MIB;
    mixed[95] = 4 * MIB;
    for (name, sizes) in [
        ("4k", vec![4 * KIB; COUNT]),
        ("64k", vec![64 * KIB; COUNT]),
        ("256k", vec![256 * KIB; COUNT]),
        ("mixed", mixed),
    ] {
        let fixture = Fixture::new(&sizes);
        for round in 0..=ROUNDS {
            for step in 0..CAPS.len() {
                let cap = CAPS[(step + round) % CAPS.len()];
                let mut sample = fixture.trial(
                    &reader,
                    &mut totals,
                    &format!("assets/{name}/{round}/{cap}"),
                    cap,
                    round,
                )?;
                if round > 0 {
                    sample["fixture"] = name.into();
                    samples.push(sample);
                }
            }
        }
        eprintln!("Verified {name} asset pack trials");
    }
    let delta = storage_counter_delta(&services.storage_counters()?, &baseline)?;
    totals.check(&delta, gap)?;
    Ok(
        json!({"schema":"asset-packs/v1","samples":samples,"gateway":delta,"gap_per_get":gap,"calibration":probes,
        "rounds":ROUNDS,"parallel":PARALLEL,"member_limit":MEMBERS,"small_bytes":SMALL,"seed":SEED,"debug_assertions":cfg!(debug_assertions)}),
    )
}

pub(super) fn execute() -> Result<u8> {
    asset_campaign("asset-packs", &[include_bytes!("asset_packs.rs")], campaign)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asset_packs_enforce_byte_member_and_standalone_limits() {
        let assets = Fixture::new(&[SMALL, SMALL, SMALL, SMALL, 1, SMALL + 1, 1, 1]).assets;
        let mut store = Store::default();
        let bindings = store.append("scope", &assets, MIB);
        assert_eq!(
            store.objects.iter().map(|o| o.members).collect::<Vec<_>>(),
            [4, 1, 1, 2]
        );
        assert_eq!(bindings[3].offset, 3 * SMALL);
        assert_eq!(bindings[6].offset, 0);
        let tiny = Fixture::new(&[1; MEMBERS + 1]).assets;
        let more = store.append("scope", &tiny, MIB);
        assert_eq!(more[0].object, 4);
        assert_eq!(more[MEMBERS].object, 5);
        let mut single = Store::default();
        single.append("scope", &tiny, 0);
        assert_eq!(single.objects.len(), tiny.len());
    }

    #[test]
    fn asset_packs_preserve_pinned_bytes_after_edits() -> Result<()> {
        let f = Fixture::new(&[64; COUNT]);
        let mut store = Store::default();
        let old = store.append("test", &f.assets, MIB);
        let changes = store.append("test", &f.edits, MIB);
        assert_eq!(store.objects.len(), 3);
        for (i, &id) in f.changed.iter().enumerate() {
            let orig = old[id];
            let after = changes[i];
            let bytes = &store.objects[orig.object].bytes[orig.offset..orig.offset + 64];
            let updated = &store.objects[after.object].bytes[after.offset..after.offset + 64];
            verify(bytes, &f.assets[id])?;
            verify(updated, &f.edits[i])?;
            assert!(verify(updated, &f.assets[id]).is_err());
            assert!(verify(&bytes[..63], &f.assets[id]).is_err());
        }
        Ok(())
    }
}
