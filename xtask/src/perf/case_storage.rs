//! Service-free case storage layout comparison. Replay deterministic file edits
//! against a local content-addressed directory. Only segment bytes are in scope:
//! SQL, index objects, network and production CLI overhead belong to service runs.
//! The storage oracle independently checks each publication before accepting it.

mod append_only;

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    fs,
    path::Path,
    time::Instant,
};

use anyhow::{
    Context,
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
    /// Choose a storage layout for the same ordered publication histories.
    #[arg(long, value_enum, default_value_t = Layout::Sequential)]
    layout: Layout,
    /// Initial case count from the ingestion baseline.
    #[arg(long, default_value_t = 1000)]
    cases: usize,
    /// Input padding in bytes.
    #[arg(long, default_value_t = 1024)]
    payload: usize,
    /// Number of incremental publications per append, edit or middle-insert history.
    #[arg(long, default_value_t = 100)]
    publications: usize,
}

#[derive(Clone, Copy, Debug, Serialize, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
enum Layout {
    Sequential,
    PerFile,
    CopyOnWrite,
    AppendOnly,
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
    MiddleInserts,
    Delete,
    Reorder,
    Move,
    Append,
    Edit,
}

impl Change {
    fn repeated(self) -> bool {
        matches!(self, Self::Append | Self::Edit | Self::MiddleInserts)
    }
    fn steps(self, args: &Args) -> usize {
        if self.repeated() {
            args.publications
        } else {
            1
        }
    }
    fn checkpoint(self, step: usize, steps: usize) -> bool {
        self.repeated() && (matches!(step, 1 | 10 | 50 | 100) || step == steps)
    }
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

#[derive(Clone)]
struct SourceFile {
    // Stable stand-in for the source path, independent of publication order.
    key: usize,
    cases: Vec<Case>,
}

type Files = Vec<SourceFile>;

fn initial(shape: Shape, n: usize) -> Files {
    let sizes = match shape {
        Shape::Single => vec![n],
        Shape::Balanced => vec![n / 10; 10],
        Shape::Uneven => vec![n / 2, n / 4, n / 8, n - n / 2 - n / 4 - n / 8],
    };
    let mut cases = (0..n).map(|id| Case { id, revision: 0 });
    sizes
        .into_iter()
        .enumerate()
        .map(|(key, size)| SourceFile {
            key,
            cases: cases.by_ref().take(size).collect(),
        })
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
        Change::Append => files[file].cases.push(new),
        Change::Insert | Change::MiddleInserts => {
            let index = files[0].cases.len() / 2;
            files[0].cases.insert(index, new);
        }
        Change::Delete => {
            let index = files[0].cases.len() / 2;
            files[0].cases.remove(index);
        }
        Change::Reorder => files.reverse(),
        Change::Move => {
            let item = files[0].cases.remove(0);
            files.last_mut().unwrap().cases.push(item);
        }
        Change::Edit => {
            let index = (SEED + step * 7919) % n;
            files
                .iter_mut()
                .flat_map(|f| &mut f.cases)
                .nth(index)
                .unwrap()
                .revision = step;
        }
    }
}

#[derive(Debug, Clone)]
struct Segment {
    // Only the encoded position belongs to the immutable object. Global
    // positions live in the publication and may shift without rewriting it.
    global: usize,
    local: usize,
    count: usize,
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
    cold_scan_reads: usize,
    cold_scan_bytes: usize,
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

/// The benchmark holds only IDs and page lengths from the preceding publication.
/// Every layout still encodes the full input and writes only missing digests.
#[derive(Default)]
struct FilePages {
    ids: Vec<usize>,
    counts: Vec<usize>,
}

type PageIndex = BTreeMap<usize, FilePages>;

impl FilePages {
    /// Each fixture step inserts or deletes at most one ID per file. Refuse
    /// other transitions rather than silently repacking unaffected pages.
    fn update(&mut self, file: &SourceFile) -> Result<()> {
        let ids: Vec<_> = file.cases.iter().map(|case| case.id).collect();
        if self.ids.is_empty() {
            self.counts = ids.chunks(WIDTH).map(<[usize]>::len).collect();
        } else if self.ids != ids {
            let pos = self
                .ids
                .iter()
                .zip(&ids)
                .take_while(|(a, b)| a == b)
                .count();
            let inserting = ids.len() == self.ids.len() + 1 && ids[pos + 1..] == self.ids[pos..];
            let deleting = self.ids.len() == ids.len() + 1 && self.ids[pos + 1..] == ids[pos..];
            ensure!(
                inserting || deleting,
                "unsupported multi-change page history"
            );
            if pos == self.ids.len() {
                // Preserve a full tail on append. A partially filled tail grows in place.
                let tail = self.counts.last_mut().context("missing tail page")?;
                if *tail == WIDTH {
                    self.counts.push(1)
                } else {
                    *tail += 1
                }
            } else {
                // At a boundary the insertion belongs to the page on the right.
                let mut end = 0;
                let page = self
                    .counts
                    .iter()
                    .position(|n| {
                        end += n;
                        pos < end
                    })
                    .context("missing changed page")?;
                if deleting {
                    self.counts[page] -= 1;
                    if self.counts[page] == 0 {
                        self.counts.remove(page);
                    }
                } else if self.counts[page] == WIDTH {
                    self.counts[page] = WIDTH / 2;
                    self.counts.insert(page + 1, WIDTH + 1 - WIDTH / 2);
                } else {
                    self.counts[page] += 1;
                }
            }
        }
        self.ids = ids;
        Ok(())
    }
}

/// Each pair is the starting ordinal encoded in the object and its case count.
/// Page-relative ordinals let later objects survive movement as a unit.
fn boundaries(files: &Files, layout: Layout, index: &mut PageIndex) -> Result<Vec<(usize, usize)>> {
    let mut result = Vec::new();
    let mut fixed = |length: usize| {
        result.extend(
            (0..length)
                .step_by(WIDTH)
                .map(|start| (start, WIDTH.min(length - start))),
        );
    };
    match layout {
        Layout::AppendOnly => anyhow::bail!("append-only logs have no fixed page boundaries"),
        Layout::Sequential => fixed(files.iter().map(|file| file.cases.len()).sum()),
        Layout::PerFile => {
            for file in files {
                fixed(file.cases.len());
            }
        }
        Layout::CopyOnWrite => {
            for file in files {
                let pages = index.entry(file.key).or_default();
                pages.update(file)?;
                result.extend(pages.counts.iter().map(|count| (0, *count)));
            }
        }
    }
    Ok(result)
}

fn publish(
    dir: &Path,
    files: &Files,
    padding: &str,
    layout: Layout,
    index: &mut PageIndex,
) -> Result<(Vec<Segment>, Sample)> {
    let mut sample = Sample::default();
    let mut segments = Vec::new();
    let mut cases = files.iter().flat_map(|f| &f.cases).copied();
    let mut global = 0;
    let started = Instant::now();
    for (local, count) in boundaries(files, layout, index)? {
        let records: Vec<_> = cases.by_ref().take(count).collect();
        let bytes = encode(local, &records, padding)?;
        let digest = blake3::hash(&bytes).to_hex().to_string();
        let path = dir.join(&digest);
        if !path.try_exists()? {
            fs::write(path, &bytes)?;
            sample.written += 1;
            sample.written_bytes += bytes.len();
        }
        sample.bytes += bytes.len();
        segments.push(Segment {
            global,
            local,
            count,
            digest,
            size: bytes.len(),
        });
        global += count;
    }
    sample.publish_us = started.elapsed().as_micros().try_into()?;
    sample.segments = segments.len();
    // Count one fetch per distinct chunk touching a segment. Check this
    // projection against actual local reads at each timed checkpoint.
    for segment in &segments {
        let reads = (segment.global + segment.count - 1) / WIDTH - segment.global / WIDTH + 1;
        sample.cold_scan_reads += reads;
        sample.cold_scan_bytes += reads * segment.size;
    }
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

fn decode(segment: &Segment, bytes: &[u8]) -> Result<Vec<Value>> {
    parse_segment(
        bytes,
        DATASET,
        segment.local.try_into()?,
        (segment.local + segment.count).try_into()?,
    )
}

fn verify(
    dir: &Path,
    segments: &[Segment],
    files: &Files,
    padding: &str,
    layout: Layout,
) -> Result<()> {
    let mut expected = files.iter().flat_map(|f| &f.cases);
    let count = files.iter().map(|f| f.cases.len()).sum::<usize>();
    let mut global = 0;
    let mut file_start = 0;
    let mut file_end = 0;
    let mut lengths = files.iter().map(|f| f.cases.len());
    for segment in segments {
        let (local, remaining) = match layout {
            Layout::AppendOnly => anyhow::bail!("append-only storage requires log replay"),
            Layout::Sequential => (global, count - global),
            Layout::PerFile | Layout::CopyOnWrite => {
                while global == file_end {
                    file_start = file_end;
                    file_end += lengths
                        .next()
                        .ok_or_else(|| anyhow::anyhow!("extra file segment"))?;
                }
                let local = if matches!(layout, Layout::CopyOnWrite) {
                    0
                } else {
                    global - file_start
                };
                (local, file_end - global)
            }
        };
        let valid_count = match layout {
            Layout::CopyOnWrite => (1..=remaining.min(WIDTH)).contains(&segment.count),
            _ => segment.count == remaining.min(WIDTH),
        };
        ensure!(
            segment.global == global && segment.local == local && valid_count && remaining > 0,
            "incorrect segment boundary"
        );
        for record in decode(segment, &read(dir, segment)?)? {
            ensure!(
                Some(&record["source"])
                    == expected.next().map(|case| case.source(padding)).as_ref(),
                "unexpected case or revision"
            );
        }
        global += segment.count;
    }
    ensure!(
        global == count && expected.next().is_none(),
        "incomplete snapshot"
    );
    Ok(())
}

// A cold access starts with no application buffer. The immediate replay
// reuses the verified bytes. Neither measurement evicts the OS page cache.
fn scan(
    dir: &Path,
    segments: &[Segment],
    files: &Files,
    padding: &str,
    sample: &Sample,
) -> Result<Value> {
    let mut cold = Vec::new();
    let mut warm = Vec::new();
    let mut reads = 0;
    let mut traffic = 0;
    let mut expected = files.iter().flat_map(|f| &f.cases);
    let count = expected.clone().count();
    for start in (0..count).step_by(WIDTH) {
        let end = count.min(start + WIDTH);
        let first = segments.partition_point(|s| s.global + s.count <= start);
        let last = segments.partition_point(|s| s.global < end);
        let span = &segments[first..last];
        ensure!(
            (1..=4).contains(&span.len()),
            "chunk exceeds the four-segment buffer budget"
        );
        let now = Instant::now();
        let buffers = span
            .iter()
            .map(|s| read(dir, s))
            .collect::<Result<Vec<_>>>()?;
        let decode_chunk = || -> Result<Vec<Value>> {
            let mut result = Vec::with_capacity(end - start);
            for (segment, bytes) in span.iter().zip(&buffers) {
                let records = decode(segment, bytes)?;
                result.extend(
                    records
                        .into_iter()
                        .take(end - segment.global)
                        .skip(start.saturating_sub(segment.global)),
                );
            }
            Ok(result)
        };
        let records = decode_chunk()?;
        cold.push(now.elapsed().as_nanos() as u64);
        let now = Instant::now();
        let replay = decode_chunk()?;
        warm.push(now.elapsed().as_nanos() as u64);
        reads += buffers.len();
        traffic += buffers.iter().map(Vec::len).sum::<usize>();
        ensure!(
            records.len() == end - start && records == replay,
            "incorrect chunk replay"
        );
        for record in records {
            ensure!(
                Some(&record["source"])
                    == expected.next().map(|case| case.source(padding)).as_ref(),
                "incorrect chunk membership"
            );
        }
    }
    ensure!(
        expected.next().is_none()
            && reads == sample.cold_scan_reads
            && traffic == sample.cold_scan_bytes,
        "cold scan disagrees with publication"
    );
    Ok(
        json!({"chunks":cold.len(),"segment_reads":reads,"bytes":traffic,"cold":distribution(cold),"warm":distribution(warm)}),
    )
}

fn distribution(mut ns: Vec<u64>) -> Value {
    ns.sort_unstable();
    json!({"p50_ns":ns[ns.len().div_ceil(2)-1],"p95_ns":ns[(ns.len()*95).div_ceil(100)-1],
            "total_ns":ns.iter().sum::<u64>()})
}

fn history(root: &Path, args: &Args, shape: Shape, kind: Change) -> Result<Vec<Value>> {
    if matches!(args.layout, Layout::AppendOnly) {
        return append_only::history(root, args, shape, kind);
    }
    let scratch = tempfile::tempdir_in(root)?;
    let dir = scratch.path();
    let padding = "x".repeat(args.payload);
    let base = initial(shape, args.cases);
    let mut index = PageIndex::new();
    let (original, fresh) = publish(dir, &base, &padding, args.layout, &mut index)?;
    verify(dir, &original, &base, &padding, args.layout)?;
    let pinned: BTreeSet<_> = original.iter().map(|s| &s.digest).collect();
    let mut rows =
        vec![json!({"shape":shape,"history":kind,"change":Change::Fresh,"step":0,"sample":fresh})];
    let mut previous = Vec::<Segment>::new();
    let mut files = base.clone();
    let steps = kind.steps(args);
    for step in 1..=steps {
        change(&mut files, kind, args.cases, step);
        let (segments, sample) = publish(dir, &files, &padding, args.layout, &mut index)?;
        verify(dir, &segments, &files, &padding, args.layout)?;
        let mut row =
            json!({"shape":shape,"history":kind,"change":kind,"step":step,"sample":sample});
        if kind.checkpoint(step, steps) {
            row["reads"] = scan(dir, &segments, &files, &padding, &sample)?;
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
    verify(dir, &original, &base, &padding, args.layout)?;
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
    // The printed report location can be shared without exposing the host
    // path, process ID or exact time of the run.
    let run = format!(
        "target/perf/runs/case-storage-{:032x}",
        rand::random::<u128>()
    );
    let output = artifact::create_run_dir(&root, Some(Path::new(&run)), "case-storage")?;
    let mut rows = Vec::new();
    for shape in [Shape::Single, Shape::Balanced, Shape::Uneven] {
        for kind in [
            Change::Unchanged,
            Change::Insert,
            Change::MiddleInserts,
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
    let mut source = blake3::Hasher::new();
    source.update(include_bytes!("case_storage.rs"));
    source.update(include_bytes!("case_storage/append_only.rs"));
    artifact::atomic_json(
        &report,
        &json!({"schema":"case-storage-comparison/v1","layout":args.layout,
        "seed":SEED,"args":args,"segment_cases":WIDTH,"segment_bytes":MAX_BYTES,
        "benchmark_blake3":source.finalize().to_hex().to_string(),
        "debug_assertions":cfg!(debug_assertions),"samples":rows}),
    )?;
    println!(
        "{} {}",
        artifact::digest_file(&report)?,
        report.strip_prefix(&root)?.display()
    );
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
        let (first, fresh) = publish(
            temp.path(),
            &files,
            "",
            Layout::Sequential,
            &mut PageIndex::new(),
        )?;
        assert_eq!(fresh.written, 10);
        let original = files.clone();
        assert_eq!(
            publish(
                temp.path(),
                &files,
                "",
                Layout::Sequential,
                &mut PageIndex::new()
            )?
            .1
            .written,
            0
        );
        change(&mut files, Change::Insert, 1000, 1);
        let (next, sample) = publish(
            temp.path(),
            &files,
            "",
            Layout::Sequential,
            &mut PageIndex::new(),
        )?;
        assert_eq!((sample.segments, sample.written), (11, 6));
        verify(temp.path(), &first, &original, "", Layout::Sequential)?;
        verify(temp.path(), &next, &files, "", Layout::Sequential)?;
        assert!(verify(temp.path(), &next, &original, "", Layout::Sequential).is_err());
        fs::write(temp.path().join(&first[0].digest), b"bad")?;
        assert!(verify(temp.path(), &first, &original, "", Layout::Sequential).is_err());
        Ok(())
    }

    #[test]
    fn file_boundaries_isolate_changes_and_preserve_cross_file_reads() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path();
        let mut files = initial(Shape::Balanced, 1000);
        let base = files.clone();
        let (first, _) = publish(dir, &base, "", Layout::PerFile, &mut PageIndex::new())?;
        files[0].cases.push(Case {
            id: 1000,
            revision: 0,
        });
        let (mut next, sample) = publish(dir, &files, "", Layout::PerFile, &mut PageIndex::new())?;
        assert_eq!((sample.written, sample.segments), (1, 11));
        assert_eq!(sample.cold_scan_reads, 20);
        verify(dir, &next, &files, "", Layout::PerFile)?;
        let reads = scan(dir, &next, &files, "", &sample)?;
        assert_eq!(reads["chunks"], 11);
        assert_eq!(reads["segment_reads"], 20);
        assert!(verify(dir, &next, &files, "", Layout::Sequential).is_err());
        next[2].local = 101;
        assert!(verify(dir, &next, &files, "", Layout::PerFile).is_err());
        files.reverse();
        let (reordered, stats) = publish(dir, &files, "", Layout::PerFile, &mut PageIndex::new())?;
        assert_eq!(stats.written, 0);
        verify(dir, &reordered, &files, "", Layout::PerFile)?;
        verify(dir, &first, &base, "", Layout::PerFile)?;
        Ok(())
    }

    #[test]
    fn copy_on_write_splits_only_the_edited_page_and_pins_the_original() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path();
        let mut files = initial(Shape::Single, 1000);
        let base = files.clone();
        let layout = Layout::CopyOnWrite;
        let mut index = PageIndex::new();
        let (first, _) = publish(dir, &files, "", layout, &mut index)?;
        change(&mut files, Change::MiddleInserts, 1000, 1);
        let (next, sample) = publish(dir, &files, "", layout, &mut index)?;
        assert_eq!((sample.segments, sample.written), (11, 2));
        assert_eq!((next[5].count, next[6].count), (50, 51));
        assert_eq!(next[7].digest, first[6].digest);
        verify(dir, &next, &files, "", layout)?;
        scan(dir, &next, &files, "", &sample)?;
        change(&mut files, Change::MiddleInserts, 1000, 2);
        let (mut latest, sample) = publish(dir, &files, "", layout, &mut index)?;
        assert_eq!(sample.written, 1);
        assert_eq!(latest[6].digest, next[6].digest);
        verify(dir, &latest, &files, "", layout)?;
        latest[5].count = 0;
        assert!(verify(dir, &latest, &files, "", layout).is_err());
        verify(dir, &first, &base, "", layout)?;
        Ok(())
    }

    #[test]
    fn copy_on_write_keeps_file_identity_and_rejects_unmodelled_edits() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let mut files = initial(Shape::Uneven, 1000);
        let layout = Layout::CopyOnWrite;
        let mut index = PageIndex::new();
        let dir = temp.path();
        publish(dir, &files, "", layout, &mut index)?;
        change(&mut files, Change::Delete, 1000, 1);
        let (after_delete, sample) = publish(dir, &files, "", layout, &mut index)?;
        assert_eq!(sample.written, 1);
        verify(dir, &after_delete, &files, "", layout)?;
        files.reverse();
        let (after_reorder, sample) = publish(dir, &files, "", layout, &mut index)?;
        assert_eq!(sample.written, 0);
        verify(dir, &after_reorder, &files, "", layout)?;
        files[0].cases.swap(0, 1);
        assert!(publish(dir, &files, "", layout, &mut index).is_err());
        Ok(())
    }

    #[test]
    fn replay_checks_changes_and_removes_owned_files() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let args = Args {
            layout: Layout::Sequential,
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
