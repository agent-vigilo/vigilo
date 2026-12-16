//! Local publication histories for the asset design. Each step reopens files,
//! resolves immutable objects, writes verified deltas and advances one control
//! root. A separate source oracle checks new objects, ordered replay and pins.
//! Disposable fixture ownership replaces crash recovery in this single-writer
//! benchmark. No production data or deployment configuration is used.

pub(in crate::perf) mod contention;
mod index;

use std::{
    collections::BTreeSet,
    fs,
    path::Path,
};

use anyhow::Context;
pub(in crate::perf) use index::workers;
use index::{
    Hash,
    Index,
    Io,
    Remote,
};
use rand::{
    SeedableRng,
    rngs::StdRng,
    seq::SliceRandom,
};

use super::*;
use crate::perf::artifact;

const STEPS: usize = 16;
const HALFWAY: usize = STEPS / 2 + 2;
const REPLACED: usize = STEPS + 2;
const RESTORE: usize = REPLACED + 1;

#[derive(Clone, Copy)]
struct Shape {
    count: usize,
    size: usize,
}

fn source(id: usize, edited: bool, size: usize) -> Vec<u8> {
    let mut bytes = vec![0; size];
    blake3::Hasher::new()
        .update(b"vigilo/asset-publication/v1")
        .update(&(id as u64).to_le_bytes())
        .update(&[u8::from(edited)])
        .finalize_xof()
        .fill(&mut bytes);
    bytes
}

/// Split the first stride into a one-file change and the rest. Subsequent
/// strides replace every remaining original exactly once before restoration.
fn edits(step: usize, count: usize) -> Vec<usize> {
    match step {
        0 | RESTORE => (0..count).collect(),
        1 => Vec::new(),
        2 => vec![0],
        3 => (STEPS..count).step_by(STEPS).collect(),
        _ => (step - 3..count).step_by(STEPS).collect(),
    }
}

struct Sources<'a> {
    dir: &'a Path,
    shape: Shape,
    expected: Vec<Hash>,
}
impl Sources<'_> {
    fn change(&mut self, step: usize) -> Result<usize> {
        let changed = edits(step, self.shape.count);
        for &i in &changed {
            let bytes = source(i, step != 0 && step != RESTORE, self.shape.size);
            self.expected[i] = *blake3::hash(&bytes).as_bytes();
            fs::write(self.dir.join(i.to_string()), bytes)?;
        }
        Ok(if step == RESTORE { 0 } else { changed.len() })
    }

    fn read(&self, i: usize) -> Result<Vec<u8>> {
        use std::io::Read;
        let mut bytes = Vec::with_capacity(self.shape.size);
        fs::File::open(self.dir.join(i.to_string()))?
            .take(self.shape.size as u64 + 1)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() == self.shape.size, "source length changed");
        Ok(bytes)
    }

    fn prepare(&self) -> Result<Vec<Hash>> {
        (0..self.shape.count)
            .map(|i| Ok(*blake3::hash(&self.read(i)?).as_bytes()))
            .collect()
    }

    fn revalidate(&self, keys: &[Hash], known: &Index) -> Result<Vec<(Hash, Vec<u8>)>> {
        let mut uploads = Vec::new();
        let mut seen = BTreeSet::new();
        for (i, key) in keys.iter().enumerate() {
            let bytes = self.read(i)?;
            ensure!(
                blake3::hash(&bytes).as_bytes() == key,
                "source changed between passes"
            );
            if !known.known.contains_key(key) && seen.insert(*key) {
                uploads.push((*key, bytes));
            }
        }
        Ok(uploads)
    }
}

/// Compare identical cold-client probes against the same committed catalog.
/// Rotate the requested positions across rounds.
fn probes(
    remote: &Remote<'_>,
    root: &[u8],
    keys: &[Hash],
    round: usize,
    totals: &mut Totals,
) -> Result<Vec<Value>> {
    let mut pairs = Vec::new();
    let mut keys = keys.to_vec();
    keys.shuffle(&mut StdRng::seed_from_u64(20261215 + round as u64));
    for count in [1, 8, 64] {
        let wanted = &keys[..count];
        for routed in [round.is_multiple_of(2), !round.is_multiple_of(2)] {
            let mut io = Io::default();
            let start = Instant::now();
            let index = Index::load(remote, root, wanted, routed, false, &mut io)?;
            let hits: Vec<_> = wanted.iter().map(|k| index.known.get(k)).collect();
            let nanos = start.elapsed().as_nanos() as u64;
            ensure!(hits.iter().all(Option::is_some), "missing historical hit");
            io.add(totals);
            pairs.push(json!({"requested":count,"routed":routed,"io":io,"ns":nanos}));
        }
    }
    Ok(pairs)
}

fn replay(
    db: &mut Control,
    remote: &Remote<'_>,
    version: i64,
    expected: &[Hash],
    size: usize,
) -> Result<Value> {
    let mut metadata = Io::default();
    let start = Instant::now();
    let binding = db.binding(version)?;
    let payload = index::replay(remote, &binding, expected, size, &mut metadata)?;
    let ns = start.elapsed().as_nanos() as u64;
    metadata.add(&mut db.totals);
    payload.add(&mut db.totals);
    Ok(json!({"version":version,"ns":ns,"payload":payload,"metadata":metadata}))
}

fn history(
    db: &mut Control,
    reader: &Reader,
    dir: &Path,
    shape: Shape,
    round: usize,
) -> Result<Value> {
    db.reset()?;
    let scope = format!("publication/{}/{round}", shape.count);
    let mut files = Sources {
        dir,
        shape,
        expected: vec![[0; 32]; shape.count],
    };
    let mut inventory = BTreeSet::new();
    let mut pins = Vec::new();
    let mut samples = Vec::new();
    for step in 0..=RESTORE {
        let expected_new = files.change(step)?;
        let baseline = db.before()?;
        let start = Instant::now();
        let keys = files.prepare()?;
        let prepare_ns = start.elapsed().as_nanos() as u64;
        let (version, root, previous) = db.publication_head()?;
        let remote = Remote {
            reader,
            scope: &scope,
            version: version + 1,
        };
        let mut catalog = Io::default();
        let mut payload = Io::default();
        let mut bindings = Io::default();
        let mut index = Index::load(&remote, &root, &keys, true, true, &mut catalog)?;
        let source_start = Instant::now();
        let new = files.revalidate(&keys, &index)?;
        let recheck_ns = source_start.elapsed().as_nanos() as u64;
        let added = index::upload(&remote, &new, shape.size, &mut payload)?;
        let next = if added.is_empty() {
            root.clone()
        } else {
            index.append(&remote, added, &mut catalog)?
        };
        let rows = keys
            .iter()
            .map(|key| index.known.get(key).cloned().context("unresolved asset"))
            .collect::<Result<Vec<_>>>()?;
        let pointer = index::bind(&remote, &previous, &rows, &mut bindings)?;
        db.commit(version, &next, &pointer, &[], false)?;
        let elapsed = start.elapsed().as_nanos() as u64;
        let control = db.after(baseline, None)?;
        db.verify(version, &next, &pointer)?;
        ensure!(
            version == step as i64 && keys == files.expected,
            "invalid source identity"
        );
        let missing: Vec<_> = files
            .expected
            .iter()
            .filter(|h| !inventory.contains(*h))
            .copied()
            .collect();
        ensure!(
            missing.len() == expected_new && new.iter().map(|(d, _)| *d).eq(missing),
            "unexpected delta"
        );
        inventory.extend(files.expected.iter().copied());
        let width = 64.min(1024 * 1024 / shape.size);
        ensure!(
            payload.puts == expected_new.div_ceil(width) as u64
                && payload.written == (expected_new * shape.size) as u64,
            "payload write amplification"
        );
        if expected_new == 0 {
            ensure!(
                root == next && catalog.puts == 0,
                "unexpected catalog mutation"
            );
        }
        if step == 1 {
            ensure!(
                pointer == previous && bindings.puts == 0,
                "unchanged binding rewrite"
            );
        }
        for io in [&catalog, &payload, &bindings] {
            io.add(&mut db.totals);
        }
        let scan = replay(db, &remote, version + 1, &files.expected, shape.size)?;
        // Every stride leaves at least one live member in every original
        // pack until the last stride. Then only the replacement packs remain.
        let live = if step < REPLACED {
            inventory.len()
        } else {
            shape.count
        };
        ensure!(
            scan["payload"]["read"] == live * shape.size,
            "unexpected replay amplification"
        );
        let mut lookups = Vec::new();
        if matches!(step, 0 | HALFWAY | REPLACED) {
            let mut check = Io::default();
            let all = Index::load(&remote, &next, &[], false, false, &mut check)?;
            ensure!(
                all.known.keys().eq(inventory.iter()),
                "retained inventory mismatch"
            );
            check.add(&mut db.totals);
            lookups = probes(
                &remote,
                &next,
                &inventory.iter().copied().collect::<Vec<_>>(),
                round,
                &mut db.totals,
            )?;
            pins.push((version + 1, files.expected.clone()));
        }
        samples.push(
            json!({"step":step,"ns":elapsed,"prepare_ns":prepare_ns,"recheck_ns":recheck_ns,"retained":inventory.len(),"control":control,
            "catalog":catalog,"payload":payload,"bindings":bindings,"scan":scan,"lookups":lookups}),
        );
    }
    let remote = Remote {
        reader,
        scope: &scope,
        version: RESTORE as i64 + 1,
    };
    for (version, expected) in pins {
        replay(db, &remote, version, &expected, shape.size)?;
    }
    Ok(json!({"round":round,"count":shape.count,"bytes":shape.size,"samples":samples}))
}

fn campaign(services: &mut ServiceHarness) -> Result<Value> {
    let root = artifact::workspace_root()?.join("target/perf/runs");
    let mut db = Control::new(services)?;
    let reader = services.storage_reader()?;
    reader.probe()?;
    let calibration = calibrate(services, &reader)?;
    let gap = byte_gap(&calibration)?;
    let baseline = services.storage_counters()?;
    let mut histories = Vec::new();
    for shape in [
        Shape {
            count: 128,
            size: 65536,
        },
        Shape {
            count: 4096,
            size: 4096,
        },
    ] {
        for round in 0..=ROUNDS {
            let scratch = tempfile::tempdir_in(&root)?;
            let result = history(&mut db, &reader, scratch.path(), shape, round);
            scratch.close()?;
            let data = result?;
            if round > 0 {
                histories.push(data);
            }
            eprintln!("Verified {} assets, round {round}", shape.count);
        }
    }
    let delta = storage_counter_delta(&services.storage_counters()?, &baseline)?;
    db.totals.check(&delta, gap)?;
    Ok(
        json!({"schema":"asset-publication/v1","debug_assertions":cfg!(debug_assertions),
        "histories":histories,"calibration":calibration,"gap_per_get":gap,"gateway":delta,"rounds":ROUNDS}),
    )
}

pub(in crate::perf) fn execute() -> Result<u8> {
    crate::perf::storage::asset_campaign(
        "asset-publication",
        &[
            include_bytes!("publication.rs"),
            include_bytes!("publication/index.rs"),
            include_bytes!("database.rs"),
            include_bytes!("../asset_catalog.rs"),
        ],
        campaign,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publication_history_replaces_every_file_once() {
        for count in [128, 4096] {
            let mut changes = (2..=18)
                .flat_map(|step| edits(step, count))
                .collect::<Vec<_>>();
            changes.sort_unstable();
            assert_eq!(changes, edits(0, count));
            assert_eq!(edits(19, count), changes);
            assert_eq!(edits(2, count), [0]);
            assert!(edits(1, count).is_empty());
        }
    }

    #[test]
    fn publication_rechecks_duplicate_and_replaced_files() -> Result<()> {
        let scratch = tempfile::tempdir()?;
        let mut sources = Sources {
            dir: scratch.path(),
            shape: Shape { count: 2, size: 64 },
            expected: vec![[0; 32]; 2],
        };
        sources.change(0)?;
        let first = sources.prepare()?;
        fs::copy(scratch.path().join("0"), scratch.path().join("1"))?;
        let index = Index::default();
        assert!(sources.revalidate(&first, &index).is_err());
        assert_eq!(sources.revalidate(&sources.prepare()?, &index)?.len(), 1);
        fs::write(scratch.path().join("1"), [0; 65])?;
        assert!(sources.prepare().is_err());
        Ok(())
    }
}
