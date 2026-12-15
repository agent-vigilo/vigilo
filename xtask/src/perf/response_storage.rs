//! Compare a single settlement batch across several retention layouts.
//! Every trial uses the same response identities and metadata queries. No
//! trial shares objects with another. Verify all data before admitting times
//! and reconcile traffic with the isolated gateway before publishing.

pub(super) mod ranges;

use std::{
    collections::BTreeMap,
    path::Path,
    time::Instant,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use postgres::{
    Client,
    NoTls,
};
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

const MIB: usize = 1024 * 1024;
const PACK_BYTES: usize = 4 * MIB;
const WIDTHS: [usize; 4] = [0, 1, 10, 100];
const ROUNDS: usize = 8;
const PARALLEL: usize = 4;

struct Body {
    bytes: Vec<u8>,
    hash: Vec<u8>,
}

fn fixture(sizes: &[usize]) -> Vec<Body> {
    sizes
        .iter()
        .enumerate()
        .map(|(i, &size)| {
            let mut bytes = vec![0; size];
            blake3::Hasher::new()
                .update(&(i as u64).to_le_bytes())
                .finalize_xof()
                .fill(&mut bytes);
            if size <= PACK_BYTES {
                for b in &mut bytes {
                    *b = b' ' + *b % 95;
                }
            }
            let hash = blake3::hash(&bytes).as_bytes().to_vec();
            Body { bytes, hash }
        })
        .collect()
}

struct Object {
    key: String,
    bytes: Vec<u8>,
}

struct Batch {
    objects: Vec<Object>,
    keys: Vec<Option<String>>,
    offsets: Vec<i32>,
    inline: Vec<Option<Vec<u8>>>,
}

impl Batch {
    /// Width zero represents PostgreSQL for buffered responses. A large
    /// response always owns a separate object, even between two small ones.
    fn build(prefix: &str, bodies: &[Body], width: usize) -> Self {
        let mut batch = Self {
            objects: vec![],
            keys: vec![],
            offsets: vec![],
            inline: vec![],
        };
        let mut count = 0;
        for body in bodies {
            if width == 0 && body.bytes.len() <= PACK_BYTES {
                batch.inline.push(Some(body.bytes.clone()));
                batch.keys.push(None);
                batch.offsets.push(0);
                continue;
            }
            if count >= width
                || batch
                    .objects
                    .last()
                    .is_none_or(|o| o.bytes.len() + body.bytes.len() > PACK_BYTES)
            {
                batch.objects.push(Object {
                    key: format!("{prefix}/{}", batch.objects.len()),
                    bytes: vec![],
                });
                count = 0;
            }
            let object = batch.objects.last_mut().unwrap();
            batch.keys.push(Some(object.key.clone()));
            batch.offsets.push(object.bytes.len() as i32);
            batch.inline.push(None);
            object.bytes.extend_from_slice(&body.bytes);
            count += 1;
        }
        batch
    }
}

/// Use one client pool, at most four concurrent signed operations and a
/// complete verification GET for each conditional PUT.
fn transfer(reader: &Reader, objects: &[&Object], write: bool) -> Result<Vec<Vec<u8>>> {
    parallel(objects.len(), |i| {
        let obj = objects[i];
        if write {
            reader.put_fixture(&obj.key, obj.bytes.clone())?;
        }
        let bytes = reader.get_fixture(&obj.key, obj.bytes.len() as u64)?;
        ensure!(
            blake3::hash(&bytes) == blake3::hash(&obj.bytes),
            "object verification failed"
        );
        Ok(if write { Vec::new() } else { bytes })
    })
}

fn parallel(count: usize, fetch: impl Fn(usize) -> Result<Vec<u8>> + Sync) -> Result<Vec<Vec<u8>>> {
    let workers = PARALLEL.min(count);
    let mut output = vec![Vec::new(); count];
    let fetch = &fetch;
    std::thread::scope(|scope| -> Result<()> {
        let jobs = (0..workers)
            .map(|worker| {
                scope.spawn(move || -> Result<Vec<_>> {
                    (worker..count)
                        .step_by(workers)
                        .map(|i| Ok((i, fetch(i)?)))
                        .collect()
                })
            })
            .collect::<Vec<_>>();
        for job in jobs {
            for (i, bytes) in job
                .join()
                .map_err(|_| anyhow::anyhow!("transfer worker panicked"))??
            {
                output[i] = bytes;
            }
        }
        Ok(())
    })?;
    Ok(output)
}

fn verify(bytes: &[u8], expected: &Body, hash: &[u8]) -> Result<()> {
    ensure!(
        expected.hash == hash && blake3::hash(bytes).as_bytes() == hash && bytes == expected.bytes,
        "response identity or content mismatch"
    );
    Ok(())
}

fn read(
    db: &mut Client,
    reader: &Reader,
    batch: &Batch,
    bodies: &[Body],
    one: Option<i32>,
    totals: &mut Totals,
) -> Result<Value> {
    let start = Instant::now();
    let rows = db.query(
        "SELECT id, n, digest, object_key, off, body FROM evidence
         WHERE $1::int IS NULL OR id=$1 ORDER BY id",
        &[&one],
    )?;
    ensure!(
        rows.len() == one.map_or(bodies.len(), |_| 1),
        "missing response"
    );
    let mut selected = BTreeMap::new();
    for (index, row) in rows.iter().enumerate() {
        let id = one.unwrap_or(index as i32);
        ensure!(row.get::<_, i32>(0) == id, "wrong attempt");
        let key: Option<String> = row.get(3);
        ensure!(
            key == batch.keys[id as usize] && row.get::<_, i32>(4) == batch.offsets[id as usize],
            "wrong object location"
        );
        if let Some(key) = key {
            let next = selected.len();
            selected.entry(key).or_insert(next);
        }
    }
    let objects = batch
        .objects
        .iter()
        .filter(|obj| selected.contains_key(&obj.key))
        .collect::<Vec<_>>();
    ensure!(objects.len() == selected.len(), "missing object");
    let downloads = transfer(reader, &objects, false)?;
    let mut received = 0;
    for (i, object) in objects.iter().enumerate() {
        selected.insert(object.key.clone(), i);
        received += downloads[i].len() as u64;
    }
    for row in rows {
        let id = row.get::<_, i32>(0) as usize;
        let n = row.get::<_, i32>(1) as usize;
        let off = row.get::<_, i32>(4) as usize;
        let digest: &[u8] = row.get(2);
        let bytes = match (
            row.get::<_, Option<&str>>(3),
            row.get::<_, Option<&[u8]>>(5),
        ) {
            (None, Some(bytes)) => bytes,
            (Some(key), None) => downloads[selected[key]]
                .get(off..off + n)
                .context("invalid offset")?,
            _ => anyhow::bail!("ambiguous storage"),
        };
        ensure!(n == bytes.len(), "wrong response length");
        verify(bytes, &bodies[id], digest)?;
    }
    totals.gets += objects.len() as u64;
    totals.read += received;
    Ok(json!({"ns":start.elapsed().as_nanos() as u64,"gets":objects.len(),"object_bytes":received}))
}

fn trial(
    db: &mut Client,
    reader: &Reader,
    bodies: &[Body],
    width: usize,
    prefix: &str,
    totals: &mut Totals,
) -> Result<Value> {
    db.batch_execute("TRUNCATE evidence")?;
    let ids = (0..bodies.len() as i32).collect::<Vec<_>>();
    let sizes = bodies
        .iter()
        .map(|b| b.bytes.len() as i32)
        .collect::<Vec<_>>();
    let hashes = bodies.iter().map(|b| &b.hash).collect::<Vec<_>>();
    let bytes = sizes.iter().map(|v| i64::from(*v)).sum::<i64>();
    let start = Instant::now();
    let batch = Batch::build(prefix, bodies, width);
    let objects = batch.objects.iter().collect::<Vec<_>>();
    transfer(reader, &objects, true)?;
    let sql = Instant::now();
    let inserted = db.execute(
        "INSERT INTO evidence SELECT * FROM unnest(
            $1::int[], $2::int[], $3::bytea[], $4::text[], $5::int[], $6::bytea[])",
        &[
            &ids,
            &sizes,
            &hashes,
            &batch.keys,
            &batch.offsets,
            &batch.inline,
        ],
    )?;
    let sql_ns = sql.elapsed().as_nanos() as u64;
    let write_ns = start.elapsed().as_nanos() as u64;
    ensure!(inserted == ids.len() as u64, "incomplete settlement");
    let written = objects.iter().map(|o| o.bytes.len() as u64).sum::<u64>();
    totals.puts += objects.len() as u64;
    totals.gets += objects.len() as u64;
    totals.written += written;
    totals.read += written;
    let start = Instant::now();
    let row = db.query_one("SELECT count(*),sum(n),max(n) FROM evidence", &[])?;
    let analytics_ns = start.elapsed().as_nanos() as u64;
    ensure!(
        row.get::<_, i64>(0) == ids.len() as i64
            && row.get::<_, i64>(1) == bytes
            && row.get::<_, i32>(2) == *sizes.iter().max().unwrap(),
        "analytics mismatch"
    );
    let pg_bytes: i64 = db
        .query_one("SELECT pg_total_relation_size('evidence')", &[])?
        .get(0);
    let point = read(db, reader, &batch, bodies, Some(0), totals)?;
    let scan = read(db, reader, &batch, bodies, None, totals)?;
    Ok(
        json!({"width":width,"responses":ids.len(),"logical_bytes":bytes,"pg_bytes":pg_bytes,"object_bytes":written,
        "puts":objects.len(),"verification_gets":objects.len(),"write_ns":write_ns,"sql_ns":sql_ns,"analytics_ns":analytics_ns,"point":point,"scan":scan}),
    )
}

fn campaign(services: &mut ServiceHarness) -> Result<Value> {
    let mut db = Client::connect(&services.create_database("responses")?, NoTls)?;
    db.batch_execute("SET statement_timeout='30s'; SET lock_timeout='5s';
        CREATE TABLE evidence(id int PRIMARY KEY,n int NOT NULL,digest bytea NOT NULL,object_key text,off int NOT NULL,body bytea,
        CHECK((object_key IS NULL) <> (body IS NULL)))")?;
    let reader = services.storage_reader()?;
    reader.probe()?;
    let probes = calibrate(services, &reader)?;
    let gap = byte_gap(&probes)?;
    let baseline = services.storage_counters()?;
    let mut totals = Totals::default();
    let mut samples = Vec::new();
    let mut mixed = vec![1024; 100];
    mixed[49] = 5 * MIB;
    mixed[99] = 8 * MIB;
    for (name, sizes) in [
        ("small", vec![1024; 100]),
        ("4k", vec![4096; 100]),
        ("16k", vec![16384; 100]),
        ("medium", vec![65536; 100]),
        ("mixed", mixed),
        ("large", vec![5 * MIB, 8 * MIB, 5 * MIB, 8 * MIB]),
    ] {
        let bodies = fixture(&sizes);
        for round in 0..=ROUNDS {
            for step in 0..WIDTHS.len() {
                let width = WIDTHS[(round + step) % WIDTHS.len()];
                let prefix = format!("responses/{name}/{round}/{width}");
                let mut data = trial(&mut db, &reader, &bodies, width, &prefix, &mut totals)?;
                if round > 0 {
                    data["workload"] = name.into();
                    data["round"] = round.into();
                    samples.push(data);
                }
            }
        }
        eprintln!("Verified {name} response storage trials");
    }
    let delta = storage_counter_delta(&services.storage_counters()?, &baseline)?;
    totals.check(&delta, gap)?;
    Ok(
        json!({"samples":samples,"gateway":delta,"calibration":probes,"gap_per_get":gap,"rounds":ROUNDS,"parallel":PARALLEL,"pack_bytes":PACK_BYTES}),
    )
}

pub(super) fn execute() -> Result<u8> {
    run("response-storage", campaign)
}

fn run(name: &str, measure: fn(&mut ServiceHarness) -> Result<Value>) -> Result<u8> {
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let id = format!("responses-{:032x}", rand::random::<u128>());
    let output = artifact::create_run_dir(
        &root,
        Some(Path::new(&format!("target/perf/runs/{id}"))),
        "responses",
    )?;
    let scratch = tempfile::tempdir_in(&output)?;
    let mut services = ServiceHarness::start(&root, scratch.path(), &id, "good", 256, false)?;
    let result = measure(&mut services);
    services
        .stop()
        .context("remove response storage topology")?;
    scratch.close()?;
    let mut report = result?;
    let mut hash = blake3::Hasher::new();
    for file in [
        include_bytes!("response_storage.rs").as_slice(),
        include_bytes!("response_storage/ranges.rs"),
        include_bytes!("storage.rs"),
        include_bytes!("case_storage/ceph.rs"),
        include_bytes!("service.rs"),
    ] {
        hash.update(file);
    }
    report["benchmark_blake3"] = hash.finalize().to_hex().to_string().into();
    report["schema"] = format!("{name}/v1").into();
    report["debug_assertions"] = cfg!(debug_assertions).into();
    let path = output.join(format!("{name}.json"));
    artifact::atomic_json(&path, &report)?;
    println!(
        "{} {}",
        artifact::digest_file(&path)?,
        path.strip_prefix(&root)?.display()
    );
    Ok(EXIT_PASS)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn response_storage_preserves_boundaries_and_excludes_large_neighbors() {
        let bodies = fixture(&[1, PACK_BYTES - 1, 1, PACK_BYTES + 1, 2, 2]);
        for (width, count) in [(0, 1), (1, 6), (2, 4), (100, 4)] {
            let b = Batch::build("scope", &bodies, width);
            assert_eq!(b.objects.len(), count);
            for (i, body) in bodies.iter().enumerate() {
                if let Some(key) = &b.keys[i] {
                    let obj = b.objects.iter().find(|o| o.key == *key).unwrap();
                    let start = b.offsets[i] as usize;
                    assert_eq!(&obj.bytes[start..start + body.bytes.len()], body.bytes);
                    if body.bytes.len() > PACK_BYTES {
                        assert_eq!(obj.bytes, body.bytes);
                    }
                } else {
                    assert_eq!(b.inline[i].as_ref().unwrap(), &body.bytes);
                }
            }
        }
    }
    #[test]
    fn response_storage_pack_width_is_independent_of_bytes() {
        let bodies = fixture(&[1024; 100]);
        for (width, expected) in [(0, 0), (1, 100), (10, 10), (100, 1)] {
            let b = Batch::build("scope", &bodies, width);
            assert_eq!(b.objects.len(), expected);
            for obj in b.objects {
                assert_eq!(obj.bytes.len(), width * 1024);
            }
        }
    }

    #[test]
    fn response_storage_rejects_swapped_digests_and_bad_payloads() {
        let b = fixture(&[20, 20]);
        assert!(verify(&b[0].bytes, &b[0], &b[0].hash).is_ok());
        assert!(verify(&b[0].bytes, &b[0], &b[1].hash).is_err());
        assert!(verify(&b[1].bytes, &b[0], &b[0].hash).is_err());
        assert!(verify(&b[0].bytes[..19], &b[0], &b[0].hash).is_err());
    }
}
