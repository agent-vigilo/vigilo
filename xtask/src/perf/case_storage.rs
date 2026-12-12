//! Service-free sequential segment benchmark. Replay deterministic file edits
//! against a local content-addressed directory. Only segment bytes are in scope:
//! SQL, index objects, network and production CLI overhead belong to service runs.
//! The storage oracle independently checks each publication before accepting it.

use std::{
    collections::BTreeSet,
    fs,
    path::Path,
    time::Instant,
};

use anyhow::{
    Result,
    ensure,
};
use serde::Serialize;
use serde_json::{
    Value,
    json,
};

use super::{
    EXIT_PASS,
    artifact,
    fixture::stable_uuid,
    storage::parse_segment,
};

const WIDTH: usize = 100;
const MAX_BYTES: usize = 8 * 1024 * 1024;
const SEED: usize = 20261024;
const DATASET: &str = "018f1111-1111-7111-8111-111111111111";

#[derive(Debug, clap::Args, Serialize)]
pub(super) struct Args {
    /// Initial case count from the ingestion baseline.
    #[arg(long, default_value_t = 1000)]
    cases: usize,
    /// Input padding in bytes.
    #[arg(long, default_value_t = 1024)]
    payload: usize,
    /// Number of incremental publications per history.
    #[arg(long, default_value_t = 100)]
    publications: usize,
}

#[derive(Clone, Copy, Debug, Serialize)]
enum Shape {
    Single,
    Balanced,
    Uneven,
}

#[derive(Clone, Copy, Debug, Serialize)]
enum Change {
    Fresh,
    Unchanged,
    Insert,
    Delete,
    Reorder,
    Move,
    Append,
    Edit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Case {
    id: usize,
    revision: usize,
}

impl Case {
    fn source(self, padding: &str) -> Value {
        json!({"id":stable_uuid(&format!("case-storage:{}",self.id)),
            "task_type":"classification","input":{"payload":padding,"revision":self.revision}})
    }
}

type Files = Vec<Vec<Case>>;

fn initial(shape: Shape, n: usize) -> Files {
    let sizes = match shape {
        Shape::Single => vec![n],
        Shape::Balanced => vec![n / 10; 10],
        Shape::Uneven => vec![n / 2, n / 4, n / 8, n - n / 2 - n / 4 - n / 8],
    };
    let mut cases = (0..n).map(|id| Case { id, revision: 0 });
    sizes
        .into_iter()
        .map(|size| cases.by_ref().take(size).collect())
        .collect()
}

// Use the same case IDs and revision sequence regardless of storage layout.
fn change(files: &mut Files, kind: Change, n: usize, step: usize) {
    let new = Case {
        id: n + step,
        revision: 0,
    };
    let file = (SEED + step * 17) % files.len();
    match kind {
        Change::Fresh | Change::Unchanged => (),
        Change::Append => files[file].push(new),
        Change::Insert => {
            let index = files[0].len() / 2;
            files[0].insert(index, new);
        }
        Change::Delete => {
            let index = files[0].len() / 2;
            files[0].remove(index);
        }
        Change::Reorder => files.reverse(),
        Change::Move => {
            let item = files[0].remove(0);
            files.last_mut().unwrap().push(item);
        }
        Change::Edit => {
            let index = (SEED + step * 7919) % n;
            files.iter_mut().flatten().nth(index).unwrap().revision = step;
        }
    }
}

#[derive(Debug, Clone)]
struct Segment {
    digest: String,
    size: usize,
}

#[derive(Debug, Serialize, Default)]
struct Sample {
    segments: usize,
    bytes: usize,
    written: usize,
    written_bytes: usize,
    publish_us: u64,
}

fn encode(start: usize, records: &[Case], padding: &str) -> Result<Vec<u8>> {
    encode_sources(start, records.iter().map(|case| case.source(padding)))
}

fn encode_sources(start: usize, records: impl ExactSizeIterator<Item = Value>) -> Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(
        &json!({"schema":"vigilo/case-segment/v1","dataset_id":DATASET,
        "ordinal_start":start,"ordinal_end":start+records.len()}),
    )?;
    bytes.push(b'\n');
    for (i, source) in records.enumerate() {
        let mut tags = source["tags"].as_array().cloned().unwrap_or_default();
        tags.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
        let normalized = json!({"task_type":source["task_type"],"input":source["input"],"case_group":source["case_group"],
            "expected_output":source["expected"],"context":source["context"],"tags":tags,
            "metadata":source.get("metadata").cloned().unwrap_or_else(||json!({}))});
        let hash = blake3::hash(&serde_json::to_vec(&normalized)?)
            .to_hex()
            .to_string();
        serde_json::to_writer(
            &mut bytes,
            &json!({"source":source,"case_hash":hash,"case_ordinal":start+i}),
        )?;
        bytes.push(b'\n');
    }
    ensure!(
        bytes.len() <= MAX_BYTES,
        "fixture exceeds segment byte budget"
    );
    Ok(bytes)
}

fn preflight() -> Result<()> {
    let golden = include_bytes!("../../../vigilo/fixtures/examples/case-storage/cases.jsonl");
    let records = parse_segment(golden, DATASET, 0, 3)?;
    let encoded = encode_sources(
        0,
        records
            .into_iter()
            .map(|mut record| record["source"].take()),
    )?;
    ensure!(
        encoded == golden,
        "sequential encoder differs from the canonical case segment"
    );
    Ok(())
}

fn publish(dir: &Path, files: &Files, padding: &str) -> Result<(Vec<Segment>, Sample)> {
    let mut sample = Sample::default();
    let mut segments = Vec::new();
    let mut cases = files.iter().flatten().copied();
    let started = Instant::now();
    loop {
        let records: Vec<_> = cases.by_ref().take(WIDTH).collect();
        if records.is_empty() {
            break;
        }
        let bytes = encode(segments.len() * WIDTH, &records, padding)?;
        let digest = blake3::hash(&bytes).to_hex().to_string();
        let path = dir.join(&digest);
        if !path.try_exists()? {
            fs::write(path, &bytes)?;
            sample.written += 1;
            sample.written_bytes += bytes.len();
        }
        sample.bytes += bytes.len();
        segments.push(Segment {
            digest,
            size: bytes.len(),
        });
    }
    sample.publish_us = started.elapsed().as_micros().try_into()?;
    sample.segments = segments.len();
    Ok((segments, sample))
}

fn read(dir: &Path, segment: &Segment) -> Result<Vec<u8>> {
    let path = dir.join(&segment.digest);
    ensure!(
        fs::metadata(&path)?.len() == segment.size as u64,
        "unexpected segment size"
    );
    let bytes = fs::read(path)?;
    ensure!(
        blake3::hash(&bytes).to_hex().as_str() == segment.digest,
        "invalid segment digest"
    );
    Ok(bytes)
}

fn verify(dir: &Path, segments: &[Segment], files: &Files, padding: &str) -> Result<()> {
    let mut expected = files.iter().flatten();
    let count = expected.clone().count();
    ensure!(
        segments.len() == count.div_ceil(WIDTH),
        "unexpected segment count"
    );
    for (i, segment) in segments.iter().enumerate() {
        let start = i * WIDTH;
        let bytes = read(dir, segment)?;
        let records = parse_segment(
            &bytes,
            DATASET,
            start.try_into()?,
            count.min(start + WIDTH).try_into()?,
        )?;
        for record in records {
            ensure!(
                Some(&record["source"])
                    == expected.next().map(|case| case.source(padding)).as_ref(),
                "unexpected case or revision"
            );
        }
    }
    ensure!(expected.next().is_none(), "incomplete snapshot");
    Ok(())
}

// A cold access starts with no application buffer. The immediate replay
// reuses the verified bytes. Neither measurement evicts the OS page cache.
fn scan(dir: &Path, segments: &[Segment], count: usize) -> Result<Value> {
    let mut cold = Vec::new();
    let mut warm = Vec::new();
    for (i, segment) in segments.iter().enumerate() {
        let start = i * WIDTH;
        let end = count.min(start + WIDTH);
        let now = Instant::now();
        let bytes = read(dir, segment)?;
        std::hint::black_box(parse_segment(
            &bytes,
            DATASET,
            start.try_into()?,
            end.try_into()?,
        )?);
        cold.push(now.elapsed().as_nanos() as u64);
        let now = Instant::now();
        std::hint::black_box(parse_segment(
            &bytes,
            DATASET,
            start.try_into()?,
            end.try_into()?,
        )?);
        warm.push(now.elapsed().as_nanos() as u64);
    }
    fn distribution(mut ns: Vec<u64>) -> Value {
        ns.sort_unstable();
        json!({"p50_ns":ns[ns.len().div_ceil(2)-1],"p95_ns":ns[(ns.len()*95).div_ceil(100)-1],
            "total_ns":ns.iter().sum::<u64>()})
    }
    Ok(json!({"chunks":segments.len(),"cold":distribution(cold),"warm":distribution(warm)}))
}

fn history(root: &Path, args: &Args, shape: Shape, kind: Change) -> Result<Vec<Value>> {
    let scratch = tempfile::tempdir_in(root)?;
    let dir = scratch.path();
    let padding = "x".repeat(args.payload);
    let base = initial(shape, args.cases);
    let (original, fresh) = publish(dir, &base, &padding)?;
    verify(dir, &original, &base, &padding)?;
    let pinned: BTreeSet<_> = original.iter().map(|s| &s.digest).collect();
    let mut rows =
        vec![json!({"shape":shape,"history":kind,"change":Change::Fresh,"step":0,"sample":fresh})];
    let mut previous = Vec::<Segment>::new();
    let mut files = base.clone();
    let repeated = matches!(kind, Change::Append | Change::Edit);
    let steps = if repeated { args.publications } else { 1 };
    for step in 1..=steps {
        change(&mut files, kind, args.cases, step);
        let (segments, sample) = publish(dir, &files, &padding)?;
        verify(dir, &segments, &files, &padding)?;
        let mut row =
            json!({"shape":shape,"history":kind,"change":kind,"step":step,"sample":sample});
        if repeated && (matches!(step, 1 | 10 | 50 | 100) || step == steps) {
            row["reads"] = scan(dir, &segments, files.iter().map(Vec::len).sum())?;
        }
        rows.push(row);
        // Retain the initial snapshot and the latest publication only.
        let live: BTreeSet<_> = segments.iter().map(|s| &s.digest).collect();
        for old in previous {
            if !pinned.contains(&old.digest) && !live.contains(&old.digest) {
                fs::remove_file(dir.join(old.digest))?;
            }
        }
        previous = segments;
    }
    verify(dir, &original, &base, &padding)?;
    scratch.close()?;
    Ok(rows)
}

fn validate(args: &Args) -> Result<()> {
    ensure!(
        matches!(
            (args.cases, args.payload),
            (1000 | 10000, 1024 | 16384) | (50000, 1024)
        ),
        "unsupported ingestion baseline dimensions"
    );
    ensure!(
        (1..=100).contains(&args.publications),
        "expected 1..=100 publications"
    );
    Ok(())
}

pub(super) fn execute(args: Args) -> Result<u8> {
    validate(&args)?;
    preflight()?;
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let output = artifact::create_run_dir(&root, None, "case-storage")?;
    let mut rows = Vec::new();
    for shape in [Shape::Single, Shape::Balanced, Shape::Uneven] {
        for kind in [
            Change::Unchanged,
            Change::Insert,
            Change::Delete,
            Change::Reorder,
            Change::Move,
            Change::Append,
            Change::Edit,
        ] {
            if matches!(shape, Shape::Single) && matches!(kind, Change::Reorder | Change::Move) {
                continue;
            }
            rows.extend(history(&output, &args, shape, kind)?);
        }
    }
    let report = output.join("case-storage.json");
    artifact::atomic_json(
        &report,
        &json!({"schema":"case-storage-comparison/v1","layout":"sequential",
        "seed":SEED,"args":args,"segment_cases":WIDTH,"segment_bytes":MAX_BYTES,
        "benchmark_blake3":blake3::hash(include_bytes!("case_storage.rs")).to_hex().to_string(),
        "platform":std::env::consts::OS,"arch":std::env::consts::ARCH,
        "debug_assertions":cfg!(debug_assertions),"samples":rows}),
    )?;
    println!("{} {}", artifact::digest_file(&report)?, report.display());
    Ok(EXIT_PASS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn middle_insertion_changes_suffix_and_preserves_pinned_snapshot() -> Result<()> {
        preflight()?;
        let temp = tempfile::tempdir()?;
        let mut files = initial(Shape::Single, 1000);
        let (first, fresh) = publish(temp.path(), &files, "")?;
        assert_eq!(fresh.written, 10);
        let original = files.clone();
        assert_eq!(publish(temp.path(), &files, "")?.1.written, 0);
        change(&mut files, Change::Insert, 1000, 1);
        let (next, sample) = publish(temp.path(), &files, "")?;
        assert_eq!((sample.segments, sample.written), (11, 6));
        verify(temp.path(), &first, &original, "")?;
        verify(temp.path(), &next, &files, "")?;
        assert!(verify(temp.path(), &next, &original, "").is_err());
        fs::write(temp.path().join(&first[0].digest), b"bad")?;
        assert!(verify(temp.path(), &first, &original, "").is_err());
        Ok(())
    }

    #[test]
    fn replay_checks_changes_and_removes_owned_files() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let args = Args {
            cases: 1000,
            payload: 1024,
            publications: 2,
        };
        validate(&args)?;
        for (kind, written) in [
            (Change::Unchanged, 0),
            (Change::Delete, 5),
            (Change::Edit, 1),
            (Change::Append, 1),
        ] {
            let rows = history(temp.path(), &args, Shape::Single, kind)?;
            assert_eq!(rows[1]["sample"]["written"], written);
            assert_eq!(fs::read_dir(temp.path())?.count(), 0);
        }
        assert!(
            validate(&Args {
                publications: 101,
                ..args
            })
            .is_err()
        );
        assert!(
            validate(&Args {
                payload: usize::MAX,
                ..args
            })
            .is_err()
        );
        Ok(())
    }
}
