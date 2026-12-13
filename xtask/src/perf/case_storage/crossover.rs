//! Offline workload comparison over verified publication histories. Sum cold
//! reads across the same 100 changes, keeping request counts separate from
//! transfer bytes. Optional retention evidence models a separate cleanup policy
//! where historical objects remain available for reuse until the final prune.

use std::{
    io::Read,
    path::PathBuf,
};

use serde::Deserialize;

use super::*;

const LAYOUTS: [&str; 4] = ["sequential", "per-file", "copy-on-write", "append-only"];
const HISTORIES: [&str; 3] = ["Append", "Edit", "MiddleInserts"];
const STEPS: [usize; 4] = [1, 10, 50, 100];
const LIMIT: u64 = 32 * 1024 * 1024;

#[derive(Debug, clap::Args)]
pub(in crate::perf) struct Inputs {
    /// Release case-browsing.json with complete storage histories and page traffic.
    #[arg(long)]
    browsing: PathBuf,
    /// Matching case-retention.json for delayed cleanup and pinned snapshots.
    #[arg(long)]
    retention: Option<PathBuf>,
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq, Serialize)]
struct Cost {
    bytes: u64,
    requests: u64,
}

impl Cost {
    fn plus(self, other: Self) -> Self {
        Self {
            bytes: self.bytes + other.bytes,
            requests: self.requests + other.requests,
        }
    }
}

#[derive(Deserialize)]
struct Header {
    schema: String,
    cases: usize,
    padding: usize,
    files: usize,
    seed: usize,
    publications: usize,
    debug_assertions: bool,
}

impl Header {
    fn check(&self, schema: &str) -> Result<()> {
        ensure!(
            self.schema == schema
                && !self.debug_assertions
                && self.seed == SEED
                && self.files == 10
                && self.publications == 100,
            "incompatible {schema} fixture"
        );
        validate(&Args {
            layout: Layout::Sequential,
            cases: self.cases,
            payload: self.padding,
            publications: self.publications,
        })
    }
}

#[derive(Deserialize)]
struct Browsing {
    #[serde(flatten)]
    header: Header,
    page_size: usize,
    storage: Vec<History>,
    samples: Vec<Checkpoint>,
}

#[derive(Deserialize)]
struct History {
    layout: String,
    history: String,
    samples: Vec<Publication>,
}
#[derive(Deserialize)]
struct Publication {
    step: usize,
    change: String,
    shape: String,
    history: String,
    sample: Writes,
    alignment: BTreeMap<String, Scan>,
    maintenance: Option<Maintenance>,
    before: Option<Scan>,
}
#[derive(Deserialize)]
struct Writes {
    written: u32,
    written_bytes: u32,
    cold_scan_reads: u32,
    cold_scan_bytes: u64,
    segments: u32,
    bytes: u64,
}
#[derive(Deserialize)]
struct Scan {
    cases: usize,
    chunks: usize,
    segment_reads: u32,
    bytes: u64,
}
#[derive(Deserialize)]
struct Maintenance {
    read: Traffic,
    written: u32,
    written_bytes: u32,
}

#[derive(Deserialize)]
struct Checkpoint {
    layout: String,
    history: String,
    step: usize,
    traversals: Vec<Traversal>,
}
#[derive(Deserialize)]
struct Traversal {
    order: String,
    file: Option<i32>,
    cases: usize,
    pages: Vec<Page>,
}
#[derive(Deserialize)]
struct Page {
    count: usize,
    traffic: Traffic,
}
#[derive(Deserialize)]
struct Traffic {
    reads: u32,
    bytes: u64,
}

fn reads(count: u32, bytes: u64) -> Result<Cost> {
    ensure!(
        count > 0 && bytes >= count as u64 && bytes <= count as u64 * MAX_BYTES as u64,
        "invalid object traffic"
    );
    Ok(Cost {
        bytes,
        requests: count.into(),
    })
}

#[derive(Deserialize)]
struct Retention {
    #[serde(flatten)]
    header: Header,
    pins: Vec<usize>,
    delta_limit: usize,
    samples: Vec<Retained>,
}
#[derive(Deserialize)]
struct Retained {
    layout: String,
    history: String,
    compact: bool,
    phases: BTreeMap<String, Inventory>,
    compactions: usize,
    staging_reclaimed_bytes: u64,
    compaction_written_bytes: u64,
    compaction_reads: Traffic,
}
#[derive(Deserialize)]
struct Inventory {
    objects: u32,
    bytes: u64,
    deleted: u32,
    reclaimed_bytes: u64,
}

fn one<'a, T>(mut items: impl Iterator<Item = &'a T>) -> Result<&'a T> {
    let first = items.next().context("missing workload")?;
    ensure!(items.next().is_none(), "duplicate workload");
    Ok(first)
}

#[derive(Default, Serialize)]
struct Work {
    puts: Cost,
    compaction_gets: Cost,
    compaction_puts: Cost,
    scans: Cost,
    packed: Cost,
    fixed_tasks: usize,
    packed_tasks: usize,
    authored_first: Cost,
    sorted_first: Cost,
    sorted_full: Cost,
    retained: BTreeMap<String, Policy>,
}

/// Only request bodies at four observed checkpoints. The full sorted scan
/// includes every projected page, even when latency was sampled sparsely.
fn pages(cp: &Checkpoint, cases: usize, work: &mut Work) -> Result<()> {
    for order in ["Authored", "Revision"] {
        let t = one(cp
            .traversals
            .iter()
            .filter(|t| t.file.is_none() && t.order == order))?;
        ensure!(
            t.cases == cases && t.pages.len() == cases.div_ceil(50),
            "incomplete traversal"
        );
        for (i, p) in t.pages.iter().enumerate() {
            ensure!(
                p.count == (cases - i * 50).min(50) && p.traffic.reads as usize <= p.count,
                "invalid page"
            );
            let cost = reads(p.traffic.reads, p.traffic.bytes)?;
            if order == "Revision" {
                work.sorted_full = work.sorted_full.plus(cost);
                if i == 0 {
                    work.sorted_first = work.sorted_first.plus(cost);
                }
            } else if i == 0 {
                work.authored_first = work.authored_first.plus(cost);
            }
        }
    }
    Ok(())
}

fn summarize(input: &Browsing, history: &History, retention: Option<&Retention>) -> Result<Work> {
    let mut work = Work::default();
    ensure!(history.samples.len() == 101, "incomplete history");
    let mut staging = Cost::default();
    for (i, row) in history.samples.iter().enumerate() {
        let expected = if i == 0 { "Fresh" } else { &history.history };
        ensure!(
            row.step == i
                && row.change == expected
                && row.history == history.history
                && row.shape == "Balanced",
            "wrong publication"
        );
        let cases = input.header.cases + if history.history == "Edit" { 0 } else { i };
        let s = &row.sample;
        let scan = row.alignment.get("fixed").context("missing fixed plan")?;
        ensure!(
            scan.cases == cases
                && scan.chunks == cases.div_ceil(WIDTH)
                && scan.segment_reads == s.cold_scan_reads
                && scan.bytes == s.cold_scan_bytes
                && scan.segment_reads as usize <= cases,
            "incorrect fixed scan"
        );
        ensure!(
            s.segments > 0
                && s.segments as usize <= cases + 100
                && s.bytes > 0
                && s.bytes <= s.segments as u64 * MAX_BYTES as u64
                && s.written > 0
                && s.written as usize <= cases
                && s.written_bytes > 0
                && row.before.is_some() == row.maintenance.is_some(),
            "inconsistent publication counters"
        );
        if i == 0 {
            ensure!(
                row.maintenance.is_none()
                    && s.written == s.segments
                    && s.written_bytes as u64 == s.bytes,
                "invalid initial publication"
            );
            continue;
        }
        let writes = Cost {
            bytes: s.written_bytes.into(),
            requests: s.written.into(),
        };
        work.puts = work.puts.plus(writes);
        work.scans = work.scans.plus(reads(scan.segment_reads, scan.bytes)?);
        let packed = row.alignment.get("packed").context("missing packed plan")?;
        ensure!(
            packed.cases == cases
                && (scan.chunks..=cases).contains(&packed.chunks)
                && (packed.chunks..=cases).contains(&(packed.segment_reads as usize)),
            "incorrect packed scan"
        );
        work.fixed_tasks += scan.chunks;
        work.packed_tasks += packed.chunks;
        work.packed = work.packed.plus(reads(packed.segment_reads, packed.bytes)?);
        if let Some(m) = &row.maintenance {
            ensure!(
                history.layout == "append-only" && s.written == 1 && m.read.reads as usize <= cases,
                "unexpected compaction"
            );
            staging = staging.plus(writes);
            work.compaction_gets = work
                .compaction_gets
                .plus(reads(m.read.reads, m.read.bytes)?);
            work.compaction_puts = work.compaction_puts.plus(Cost {
                requests: m.written.into(),
                bytes: m.written_bytes.into(),
            });
        }
        if STEPS.contains(&i) {
            let cp = one(input.samples.iter().filter(|c| {
                c.layout == history.layout && c.history == history.history && c.step == i
            }))?;
            pages(cp, cases, &mut work)?;
        }
    }
    if let Some(report) = retention {
        let r = one(report.samples.iter().filter(|r| {
            r.layout == history.layout
                && r.history == history.history
                && r.compact == (history.layout == "append-only")
        }))?;
        work.retained = prune(
            &work,
            &history.samples[0].sample,
            &history.samples[100].sample,
            r,
            staging,
        )?;
    }
    Ok(work)
}

/// The browsing fixture releases obsolete objects during replay. A retained
/// history can reuse a digest previously evicted there. Recover PUTs from the
/// all-pinned union plus the single staging delta per verified compaction.
fn prune(
    work: &Work,
    base: &Writes,
    last: &Writes,
    r: &Retained,
    staging: Cost,
) -> Result<BTreeMap<String, Policy>> {
    ensure!(
        r.compactions as u64 == staging.requests
            && r.staging_reclaimed_bytes == staging.bytes
            && r.compaction_written_bytes == work.compaction_puts.bytes
            && r.compaction_reads.bytes == work.compaction_gets.bytes
            && r.compaction_reads.reads as u64 == work.compaction_gets.requests,
        "inconsistent compaction"
    );
    let all = r.phases.get("all").context("missing full inventory")?;
    ensure!(
        all.objects >= base.segments
            && all.bytes >= base.bytes
            && all.bytes <= work.puts.bytes + work.compaction_puts.bytes + base.bytes,
        "invalid retained inventory"
    );
    let puts = Cost {
        bytes: all.bytes - base.bytes,
        requests: (all.objects - base.segments).into(),
    }
    .plus(staging);
    let original = work.puts.plus(work.compaction_puts);
    ensure!(
        puts.bytes <= original.bytes && puts.requests <= original.requests,
        "excess retained writes"
    );
    let mut result = BTreeMap::new();
    let mut previous = all;
    for name in [
        "all",
        "ten_with_pins",
        "latest_with_pins",
        "latest",
        "empty",
    ] {
        let phase = r.phases.get(name).context("missing retention phase")?;
        ensure!(
            phase.objects.checked_add(phase.deleted) == Some(previous.objects)
                && phase.bytes.checked_add(phase.reclaimed_bytes) == Some(previous.bytes),
            "inconsistent reclamation"
        );
        previous = phase;
        if name == "empty" {
            ensure!(phase.objects == 0 && phase.bytes == 0, "incomplete cleanup");
            break;
        }
        if name == "latest" {
            ensure!(
                phase.objects == last.segments && phase.bytes == last.bytes,
                "different final publication"
            );
        }
        let deletes = (all.objects - phase.objects) as u64 + staging.requests;
        let mut fixed = puts.plus(work.compaction_gets);
        fixed.requests += deletes;
        result.insert(
            name.into(),
            Policy {
                retained_bytes: phase.bytes,
                puts,
                deletes,
                fixed,
            },
        );
    }
    Ok(result)
}

#[derive(Serialize)]
struct Policy {
    retained_bytes: u64,
    puts: Cost,
    deletes: u64,
    fixed: Cost,
}

#[derive(Serialize, Clone, Copy)]
struct Line {
    fixed: Cost,
    scans: Cost,
}

impl Line {
    fn at(self, runs: u64) -> Cost {
        self.fixed.plus(Cost {
            bytes: self.scans.bytes * runs,
            requests: self.scans.requests * runs,
        })
    }
}

/// Exact nonnegative intersection and winner on either side. A zero
/// intersection is a tie only at zero runs. Parallel lines never cross.
fn crossover(a: (u64, u64), b: (u64, u64)) -> Value {
    use std::cmp::Ordering::*;
    let label = |order| match order {
        Less => "left",
        Equal => "tie",
        Greater => "right",
    };
    let start = a.0.cmp(&b.0);
    let slope = a.1.cmp(&b.1);
    let crossing = if slope != Equal && start != slope {
        json!({"numerator":a.0.abs_diff(b.0),"denominator":a.1.abs_diff(b.1)})
    } else {
        Value::Null
    };
    json!({"at_zero":label(start),"eventual":label(if slope==Equal{start}else{slope}),"runs":crossing})
}

fn compare(lines: &[Line]) -> Value {
    let mut pairs = Vec::new();
    for (i, &a) in lines.iter().enumerate() {
        for (j, &b) in lines.iter().enumerate().skip(i + 1) {
            pairs.push(json!({"left":LAYOUTS[i],"right":LAYOUTS[j],
                "bytes":crossover((a.fixed.bytes,a.scans.bytes),(b.fixed.bytes,b.scans.bytes)),
                "requests":crossover((a.fixed.requests,a.scans.requests),(b.fixed.requests,b.scans.requests))}));
        }
    }
    let totals: Vec<_> = [0, 1, 10]
        .into_iter()
        .map(|runs| {
            json!({"runs_per_publication":runs,
        "totals":lines.iter().map(|line|line.at(runs)).collect::<Vec<_>>()})
        })
        .collect();
    json!({"totals":totals,"crossovers":pairs})
}

fn analyze(input: &Browsing, retention: Option<&Retention>) -> Result<Vec<Value>> {
    input.header.check("case-browsing/v1")?;
    ensure!(
        input.page_size == 50 && input.samples.len() == 48 && input.storage.len() == 12,
        "incomplete browsing fixture"
    );
    if let Some(r) = retention {
        r.header.check("case-retention/v1")?;
        ensure!(
            r.header.cases == input.header.cases
                && r.header.padding == input.header.padding
                && r.pins == [0, 50]
                && r.delta_limit == 8,
            "mismatched retention fixture"
        );
    }
    let mut results = Vec::new();
    for kind in HISTORIES {
        let mut work = Vec::new();
        for layout in LAYOUTS {
            let h = one(input
                .storage
                .iter()
                .filter(|h| h.layout == layout && h.history == kind))?;
            work.push(summarize(input, h, retention)?);
        }
        let mut scenarios = BTreeMap::new();
        for mode in [
            "metadata",
            "authored_first",
            "sorted_first",
            "sorted_full",
            "packed",
        ] {
            let lines: Vec<_> = work
                .iter()
                .map(|w| {
                    let browse = match mode {
                        "authored_first" => w.authored_first,
                        "sorted_first" => w.sorted_first,
                        "sorted_full" => w.sorted_full,
                        _ => Cost::default(),
                    };
                    Line {
                        fixed: w
                            .puts
                            .plus(w.compaction_puts)
                            .plus(w.compaction_gets)
                            .plus(browse),
                        scans: if mode == "packed" { w.packed } else { w.scans },
                    }
                })
                .collect();
            scenarios.insert(mode, compare(&lines));
        }
        for name in work[0].retained.keys() {
            let lines: Vec<_> = work
                .iter()
                .map(|w| Line {
                    fixed: w.retained[name].fixed,
                    scans: w.scans,
                })
                .collect();
            scenarios.insert(name, compare(&lines));
        }
        results.push(json!({"history":kind,"work":work,"scenarios":scenarios}));
    }
    Ok(results)
}

fn load<T: serde::de::DeserializeOwned>(path: &Path) -> Result<(T, String)> {
    ensure!(path.is_file(), "expected regular report file");
    let mut data = Vec::new();
    fs::File::open(path)?
        .take(LIMIT + 1)
        .read_to_end(&mut data)?;
    ensure!(data.len() as u64 <= LIMIT, "report exceeds 32 MiB");
    Ok((
        serde_json::from_slice(&data)?,
        blake3::hash(&data).to_hex().to_string(),
    ))
}

pub(in crate::perf) fn execute(args: Inputs) -> Result<u8> {
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let (input, digest) = load::<Browsing>(&args.browsing)?;
    let retained = args
        .retention
        .as_deref()
        .map(load::<Retention>)
        .transpose()?;
    let results = analyze(&input, retained.as_ref().map(|r| &r.0))?;
    let run = format!(
        "target/perf/runs/case-crossover-{:032x}",
        rand::random::<u128>()
    );
    let output = artifact::create_run_dir(&root, Some(Path::new(&run)), "case-crossover")?;
    let path = output.join("case-crossover.json");
    artifact::atomic_json(
        &path,
        &json!({"schema":"case-crossover/v1","cases":input.header.cases,"padding":input.header.padding,
        "publications":100,"checkpoints":STEPS,"layouts":LAYOUTS,"histories":results,"browsing_blake3":digest,
        "retention_blake3":retained.map(|r|r.1),"analysis_blake3":blake3::hash(include_bytes!("crossover.rs")).to_hex().as_str()}),
    )?;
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
    fn intersections_handle_fractional_rates_ties_and_dominance() {
        assert_eq!(
            crossover((10, 5), (12, 2)),
            json!({"at_zero":"left","eventual":"right","runs":{"numerator":2,"denominator":3}})
        );
        assert_eq!(crossover((42, 8), (42, 7))["runs"]["numerator"], 0);
        assert_eq!(crossover((10, 5), (10, 5))["eventual"], "tie");
        assert_eq!(crossover((0, 4), (5, 4))["eventual"], "left");
        assert!(crossover((10, 5), (9, 4))["runs"].is_null());
        assert!(crossover((12, 4), (13, 4))["runs"].is_null());
    }

    #[test]
    fn execution_frequency_does_not_multiply_publication_or_browsing() {
        let line = Line {
            fixed: Cost {
                requests: 20,
                bytes: 40,
            },
            scans: Cost {
                requests: 10,
                bytes: 300,
            },
        };
        assert_eq!(line.at(0), line.fixed);
        assert_eq!(
            line.at(10),
            Cost {
                requests: 120,
                bytes: 3040
            }
        );
    }

    #[test]
    fn delayed_pruning_reuses_old_digests_and_counts_deletes_once() -> Result<()> {
        let writes = Writes {
            written: 1,
            written_bytes: 50,
            cold_scan_reads: 1,
            cold_scan_bytes: 50,
            segments: 1,
            bytes: 50,
        };
        let mut phases = BTreeMap::new();
        for (name, objects, deleted) in [
            ("all", 4, 0),
            ("ten_with_pins", 4, 0),
            ("latest_with_pins", 3, 1),
            ("latest", 1, 2),
            ("empty", 0, 1),
        ] {
            phases.insert(
                name.to_owned(),
                Inventory {
                    objects,
                    bytes: objects as u64 * 50,
                    deleted,
                    reclaimed_bytes: deleted as u64 * 50,
                },
            );
        }
        let mut report = Retained {
            layout: "copy-on-write".into(),
            history: "MiddleInserts".into(),
            compact: false,
            phases,
            compactions: 0,
            staging_reclaimed_bytes: 0,
            compaction_written_bytes: 0,
            compaction_reads: Traffic { reads: 0, bytes: 0 },
        };
        let work = Work {
            puts: Cost {
                requests: 4,
                bytes: 200,
            },
            ..Work::default()
        };
        let policy = prune(&work, &writes, &writes, &report, Cost::default())?;
        assert_eq!(
            policy["all"].fixed,
            Cost {
                bytes: 150,
                requests: 3
            }
        );
        assert_eq!(
            policy["latest"].fixed,
            Cost {
                bytes: 150,
                requests: 6
            }
        );
        report.phases.get_mut("latest").unwrap().deleted = 3;
        assert!(prune(&work, &writes, &writes, &report, Cost::default()).is_err());
        Ok(())
    }

    #[test]
    fn invalid_or_missing_evidence_is_rejected() {
        assert!(one([1, 2].iter()).is_err());
        assert!(one([0; 0].iter()).is_err());
        assert!(reads(0, 0).is_err());
        assert!(reads(1, MAX_BYTES as u64 + 1).is_err());
        let mut work = Work::default();
        let mut cp = Checkpoint {
            layout: "sequential".into(),
            history: "Edit".into(),
            step: 1,
            traversals: vec![],
        };
        for order in ["Authored", "Revision"] {
            cp.traversals.push(Traversal {
                order: order.into(),
                file: None,
                cases: 51,
                pages: vec![
                    Page {
                        count: 50,
                        traffic: Traffic {
                            reads: 2,
                            bytes: 20,
                        },
                    },
                    Page {
                        count: 1,
                        traffic: Traffic { reads: 1, bytes: 5 },
                    },
                ],
            });
        }
        pages(&cp, 51, &mut work).unwrap();
        assert_eq!(
            work.sorted_full,
            Cost {
                bytes: 25,
                requests: 3
            }
        );
        assert_eq!(work.sorted_first, work.authored_first);
        cp.traversals[1].pages.pop();
        assert!(pages(&cp, 51, &mut Work::default()).is_err());
    }
}
