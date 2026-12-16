//! Compare authoritative asset inventories on an isolated PostgreSQL control
//! database and Ceph gateway. Both layouts publish the same ordered membership
//! fingerprint with an optimistic root update. Only catalog metadata moves.
//! Warmups probe locks and all samples must reconcile inventory, physical writes,
//! SQL statements and gateway counters before the campaign is accepted.

mod database;

use std::{
    collections::BTreeSet,
    path::Path,
    time::Instant,
};

use anyhow::{
    Result,
    ensure,
};
use database::Control;
use serde_json::{
    Value,
    json,
};

use super::{
    EXIT_PASS,
    artifact,
    case_storage::ceph::{
        Totals,
        byte_gap,
        calibrate,
    },
    service::{
        ServiceHarness,
        storage_counter_delta,
    },
    storage::Reader,
};

const ROUNDS: usize = 4;
const BATCH: usize = 256;
const MAX_ENTRIES: usize = 4097;
const ENTRY: usize = 40;
type Record = [u8; ENTRY];

/// Fixed record = content digest and length. Both layouts derive the fixture
/// object address from the dataset scope and digest.
fn record(i: usize) -> Record {
    let mut r = [0; ENTRY];
    r[..32].copy_from_slice(blake3::hash(&(i as u64).to_le_bytes()).as_bytes());
    r[32..].copy_from_slice(&((i + 1) as u64).to_le_bytes());
    r
}

fn fingerprint(entries: &[Record]) -> Vec<u8> {
    blake3::hash(entries.as_flattened()).as_bytes().to_vec()
}

#[derive(Clone, Copy, Debug)]
enum Layout {
    Sql,
    Pages(usize),
}

#[derive(Clone, Copy)]
struct Scenario {
    name: &'static str,
    first: usize,
    count: usize,
    misses: usize,
}

fn scenarios(count: usize) -> Vec<Scenario> {
    let mut cases = vec![
        Scenario {
            name: "fresh",
            first: 0,
            count,
            misses: count,
        },
        Scenario {
            name: "unchanged",
            first: 0,
            count,
            misses: 0,
        },
        Scenario {
            name: "edit",
            first: 1,
            count,
            misses: 1,
        },
    ];
    if count == 4096 {
        cases.push(Scenario {
            name: "subset",
            first: 0,
            count: 64,
            misses: 0,
        });
    }
    cases
}

#[derive(Default)]
struct Traffic {
    gets: u64,
    puts: u64,
    read: u64,
    written: u64,
}

impl Traffic {
    /// Every rewritten page and root gets one verification GET. Read-only
    /// publications must leave the previous catalog untouched.
    fn check(&self, layout: Layout, base: usize, added: usize) -> Result<()> {
        let (reads, writes) = match layout {
            Layout::Sql => (0, 0),
            Layout::Pages(width) => {
                let reads = if base == 0 {
                    0
                } else {
                    1 + base.div_ceil(width)
                };
                let writes = if added == 0 {
                    0
                } else {
                    1 + (base % width + added).div_ceil(width)
                };
                (reads, writes)
            }
        };
        ensure!(
            self.gets == (reads + writes) as u64 && self.puts == writes as u64,
            "unexpected catalog requests"
        );
        Ok(())
    }

    fn add_to(&self, totals: &mut Totals) {
        totals.gets += self.gets;
        totals.puts += self.puts;
        totals.read += self.read;
        totals.written += self.written;
    }
}

struct Catalog<'a> {
    reader: &'a Reader,
    scope: String,
    traffic: Traffic,
}

/// References are fixed-width digest/length pairs. Validate the descriptor
/// before issuing a GET and its digest before decoding any nested references.
fn decode(bytes: &[u8], reference: &Record, limit: usize) -> Result<Vec<Record>> {
    ensure!(
        !bytes.is_empty() && bytes.len().is_multiple_of(ENTRY) && bytes.len() / ENTRY <= limit,
        "invalid catalog framing"
    );
    ensure!(
        reference[32..] == (bytes.len() as u64).to_le_bytes()
            && blake3::hash(bytes).as_bytes() == &reference[..32],
        "invalid catalog digest or size"
    );
    Ok(bytes.as_chunks::<ENTRY>().0.to_vec())
}

fn reference(bytes: &[u8]) -> Record {
    let mut r = [0; ENTRY];
    r[..32].copy_from_slice(blake3::hash(bytes).as_bytes());
    r[32..].copy_from_slice(&(bytes.len() as u64).to_le_bytes());
    r
}

impl Catalog<'_> {
    fn key(&self, kind: &str, r: &Record) -> String {
        let digest = blake3::Hash::from_bytes(r[..32].try_into().unwrap());
        format!("{}/{kind}/{digest}", self.scope)
    }

    fn get(&mut self, kind: &str, r: &Record, limit: usize) -> Result<Vec<Record>> {
        let size = u64::from_le_bytes(r[32..].try_into().unwrap());
        ensure!(
            size > 0 && size <= (limit * ENTRY) as u64,
            "catalog read exceeds bounds"
        );
        let bytes = self.reader.get_fixture(&self.key(kind, r), size)?;
        self.traffic.gets += 1;
        self.traffic.read += size;
        decode(&bytes, r, limit)
    }

    fn put(&mut self, kind: &str, rows: &[Record]) -> Result<Record> {
        let bytes = rows.as_flattened();
        let r = reference(bytes);
        self.reader
            .put_fixture(&self.key(kind, &r), bytes.to_vec())?;
        self.traffic.puts += 1;
        self.traffic.written += bytes.len() as u64;
        ensure!(
            self.get(kind, &r, rows.len())? == rows,
            "catalog verification failed"
        );
        Ok(r)
    }

    fn load(&mut self, root: &[u8], width: usize) -> Result<Vec<Record>> {
        if root.is_empty() {
            return Ok(Vec::new());
        }
        let pages = self.get("root", &root.try_into()?, MAX_ENTRIES.div_ceil(width))?;
        let mut rows = Vec::new();
        for page in pages {
            let chunk = self.get("page", &page, width)?;
            ensure!(
                rows.len().is_multiple_of(width) && rows.len() + chunk.len() <= MAX_ENTRIES,
                "invalid catalog page boundary"
            );
            rows.extend(chunk);
        }
        Ok(rows)
    }

    /// New entries append in publication order. Reuse complete leading pages
    /// and replace a partial tail only when new records are present.
    fn append(&mut self, base: &[Record], added: &[Record], width: usize) -> Result<Vec<u8>> {
        let mut pages = Vec::new();
        let split = base.len() / width * width;
        for chunk in base[..split].chunks(width) {
            pages.push(reference(chunk.as_flattened()));
        }
        let tail = [&base[split..], added].concat();
        for chunk in tail.chunks(width) {
            pages.push(self.put("page", chunk)?);
        }
        Ok(self.put("root", &pages)?.to_vec())
    }
}

fn missing(found: &[Record], requested: &[Record]) -> Result<Vec<Record>> {
    let known: BTreeSet<_> = found.iter().copied().collect();
    ensure!(known.len() == found.len(), "duplicate catalog entry");
    Ok(requested
        .iter()
        .filter(|r| !known.contains(*r))
        .copied()
        .collect())
}

fn series(
    db: &mut Control,
    catalog: &mut Catalog<'_>,
    layout: Layout,
    count: usize,
    round: usize,
) -> Result<Vec<Value>> {
    db.reset()?;
    if round == 0 {
        db.check_guards()?;
    }
    let mut inventory = Vec::new();
    let mut samples = Vec::new();
    for case in scenarios(count) {
        let requested: Vec<_> = (case.first..case.first + case.count).map(record).collect();
        let membership = fingerprint(&requested);
        let start_counts = db.before()?;
        let start = Instant::now();
        let (version, root) = db.head()?;
        let found = match layout {
            Layout::Sql => db.lookup(&requested)?,
            Layout::Pages(width) => catalog.load(&root, width)?,
        };
        let added = missing(&found, &requested)?;
        let next = match layout {
            Layout::Pages(width) if !added.is_empty() => catalog.append(&found, &added, width)?,
            _ => root.clone(),
        };
        let inserts = if matches!(layout, Layout::Sql) {
            added.as_slice()
        } else {
            &[]
        };
        let locks = db.commit(version, &next, &membership, inserts, round == 0)?;
        let elapsed = start.elapsed().as_nanos() as u64;
        let metrics = db.after(start_counts, layout, case)?;
        let traffic = std::mem::take(&mut catalog.traffic);

        // Independent oracle. The edit replaces the first item with a new
        // digest. Even after that change the original asset must remain.
        ensure!(
            added == requested[case.count - case.misses..],
            "incorrect hit set"
        );
        let old_len = inventory.len();
        inventory.extend((old_len..old_len + case.misses).map(record));
        let expected = match layout {
            Layout::Sql => db.all()?,
            Layout::Pages(width) => {
                let rows = catalog.load(&next, width)?;
                catalog.traffic.add_to(&mut db.totals);
                catalog.traffic = Traffic::default();
                rows
            }
        };
        let mut ordered = inventory.clone();
        if matches!(layout, Layout::Sql) {
            ordered.sort_unstable();
        }
        ensure!(expected == ordered, "retained catalog mismatch");
        traffic.check(layout, old_len, case.misses)?;
        db.verify(version, &next, &membership)?;
        traffic.add_to(&mut db.totals);
        samples.push(json!({"layout":format!("{layout:?}"),"initial":count,"scenario":case.name,"round":round,
            "wall_ns":elapsed,"locks":locks,"control":metrics,"get":traffic.gets,"put":traffic.puts,
            "read_bytes":traffic.read,"written_bytes":traffic.written}));
    }
    Ok(samples)
}

fn campaign(services: &mut ServiceHarness) -> Result<Value> {
    let mut db = Control::new(services)?;
    let reader = services.storage_reader()?;
    reader.probe()?;
    let probes = calibrate(services, &reader)?;
    let gap = byte_gap(&probes)?;
    let before = services.storage_counters()?;
    let mut samples = Vec::new();
    let layouts = [Layout::Sql, Layout::Pages(64), Layout::Pages(1024)];
    for count in [64, 4096] {
        for round in 0..=ROUNDS {
            for step in 0..layouts.len() {
                let layout = layouts[(step + round) % layouts.len()];
                let mut catalog = Catalog {
                    reader: &reader,
                    scope: format!("catalog/{count}/{round}/{step}"),
                    traffic: Traffic::default(),
                };
                samples.extend(series(&mut db, &mut catalog, layout, count, round)?);
            }
        }
        eprintln!("Verified {count} asset catalog entries");
    }
    let delta = storage_counter_delta(&services.storage_counters()?, &before)?;
    db.totals.check(&delta, gap)?;
    Ok(
        json!({"schema":"asset-catalog/v1","samples":samples,"rounds":ROUNDS,"gateway":delta,"gap_per_get":gap,
        "calibration":probes,"sql_batch":BATCH,"debug_assertions":cfg!(debug_assertions)}),
    )
}

pub(super) fn execute() -> Result<u8> {
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let id = format!("catalog-{:032x}", rand::random::<u128>());
    let output = artifact::create_run_dir(
        &root,
        Some(Path::new(&format!("target/perf/runs/{id}"))),
        "catalog",
    )?;
    let scratch = tempfile::tempdir_in(&output)?;
    let mut services = ServiceHarness::start(&root, scratch.path(), &id, "good", 256, false)?;
    let result = campaign(&mut services);
    services.stop()?;
    scratch.close()?;
    let mut data = result?;
    let mut hash = blake3::Hasher::new();
    for file in [
        include_bytes!("asset_catalog.rs").as_slice(),
        include_bytes!("asset_catalog/database.rs"),
        include_bytes!("storage.rs"),
        include_bytes!("case_storage/ceph.rs"),
        include_bytes!("service.rs"),
    ] {
        hash.update(file);
    }
    data["benchmark_blake3"] = hash.finalize().to_hex().to_string().into();
    let path = output.join("asset-catalog.json");
    artifact::atomic_json(&path, &data)?;
    println!(
        "{} {}",
        artifact::digest_file(&path)?,
        path.strip_prefix(root)?.display()
    );
    Ok(EXIT_PASS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_counts_only_changed_pages_and_verification_reads() {
        let edit = Traffic {
            gets: 7,
            puts: 2,
            ..Default::default()
        };
        assert!(edit.check(Layout::Pages(1024), 4096, 1).is_ok());
        assert!(edit.check(Layout::Pages(1024), 4096, 0).is_err());
        assert!(edit.check(Layout::Sql, 4096, 1).is_err());
    }

    #[test]
    fn catalog_rejects_invalid_pages() {
        let data = [record(0), record(1)];
        let bytes = data.as_flattened();
        let r = reference(bytes);
        assert_eq!(decode(bytes, &r, 2).unwrap(), data);
        assert!(decode(bytes, &r, 1).is_err());
        assert!(decode(&bytes[1..], &r, 2).is_err());
        assert!(decode(&[], &reference(&[]), 2).is_err());
        let mut swapped = data;
        swapped.reverse();
        assert!(decode(swapped.as_flattened(), &r, 2).is_err());
        let mut bad = r;
        bad[32] ^= 1;
        assert!(decode(bytes, &bad, 2).is_err());
    }

    #[test]
    fn catalog_preserves_removed_assets_for_reuse() -> Result<()> {
        let mut inventory = Vec::new();
        for c in scenarios(4096) {
            let requested: Vec<_> = (c.first..c.first + c.count).map(record).collect();
            let added = missing(&inventory, &requested)?;
            ensure!(added.len() == c.misses);
            inventory.extend(added);
        }
        assert_eq!(inventory.len(), MAX_ENTRIES);
        assert!(missing(&inventory, &[record(0)])?.is_empty());
        assert!(missing(&[record(0), record(0)], &[]).is_err());
        Ok(())
    }
}
