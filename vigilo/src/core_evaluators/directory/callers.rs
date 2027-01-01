//! Local qualification of pinned read-only callers. Compare exact selections
//! and work against independent expectations on both backends before sampling.
//! Generated claims measure preflight only. They cannot authorize an install.
use std::{
    fs,
    path::Path,
    sync::Arc,
    time::{
        Duration,
        Instant,
    },
};

use anyhow::{
    Context,
    Result,
    bail,
    ensure,
};
use tokio_util::sync::CancellationToken;

use super::{
    Snapshot,
    Trust,
    budget::Operation,
    resolve::Resolver,
};
use crate::{
    contracts::official::{
        Exact,
        Name,
        Position,
        Query,
        Search,
        Selection,
        SnapshotPin,
        paging::PageRequest,
    },
    core_evaluators::{
        online::Registry,
        source::{
            Budget,
            Reader,
            Source,
        },
    },
};

const NATIVE: &str = "sentiment-basic-en";
const HISTORY: &[u8] =
    include_bytes!("../../../fixtures/examples/evaluator-distribution/sentiment-basic-en.json");

#[derive(Debug, Default, PartialEq, Eq)]
struct Outcome {
    selections: Vec<String>,
    scanned: usize,
    next: Option<usize>,
    archives: u64,
}

#[derive(Clone, Copy, Debug)]
struct Case {
    pin_file: &'static str,
    op: Operation,
    warm: bool,
    start: usize,
}
impl Case {
    const fn new(pin_file: &'static str, op: Operation) -> Self {
        Self {
            pin_file,
            op,
            warm: false,
            start: 0,
        }
    }

    fn work(
        self,
        source: &mut Source,
        root: Snapshot,
        trust: &Trust,
        pin: &str,
    ) -> Result<Outcome> {
        let mut limits = self.op.limits();
        let mut result = Outcome::default();
        match self.op {
            Operation::Search => {
                let query = Query::Search(Search::parse("sentiment")?);
                let pin = SnapshotPin::parse(pin)?;
                let mut req = PageRequest::new(query, None, Some(pin), None)?;
                if self.start != 0 {
                    let cursor = req.continuation(
                        pin,
                        Position::Page {
                            index: self.start,
                            offset: 0,
                        },
                    )?;
                    req = PageRequest::new(
                        Query::Search(Search::parse("sentiment")?),
                        None,
                        None,
                        Some(cursor.as_str()),
                    )?;
                }
                let before = limits.rows;
                let page = super::browse::names(source, &root, &mut limits, &req)?;
                result.scanned = before - limits.rows;
                result.next = match page.next {
                    Some(Position::Page { index, offset: 0 }) => Some(index),
                    None => None,
                    _ => bail!("unexpected sparse continuation"),
                };
                result.selections = page
                    .items
                    .into_iter()
                    .map(|item| item.name.as_str().to_owned())
                    .collect();
            }
            op => {
                let selection = match op {
                    Operation::Exact => {
                        Selection::Exact(Exact::parse("vigilo/sentiment-basic-en:0.2.0")?)
                    }
                    Operation::Latest => Selection::LatestCompatible(Name::parse(NATIVE)?),
                    Operation::Bulk => Selection::All,
                    Operation::Search => unreachable!(),
                };
                let before = limits.rows;
                let plan = Resolver::new(source, &mut limits, trust).plan(
                    root,
                    &selection,
                    self.warm.then_some(HISTORY),
                )?;
                result.scanned = before - limits.rows;
                result.archives = plan.archive_bytes();
                for item in plan.releases() {
                    let row = &item.release.version;
                    let reference = row
                        .reference
                        .as_str()
                        .strip_prefix("vigilo/")
                        .context("expected official name")?;
                    result
                        .selections
                        .push(format!("{reference}@{}", row.advertised_publication_id));
                }
            }
        }
        Ok(result)
    }

    fn expected(self) -> (Outcome, u64, u64) {
        let native = format!(
            "{NATIVE}:0.2.0@v1:fe5bd2bedfebda46634efde6fc571b0c8c0ad42ec7cbf8283e72ac03e3f14e10"
        );
        let mut result = Outcome::default();
        // Logical reads and locator count. Every locator adds 71 offline
        // bytes. Online, manifests need three exchanges and blobs four.
        let (reads, locators) = match self.op {
            Operation::Search if self.start == 0 => {
                result.scanned = 800;
                result.next = Some(4);
                (11, 4)
            }
            Operation::Search => {
                result.scanned = 200;
                result.selections.push(NATIVE.into());
                (5, 1)
            }
            Operation::Bulk => {
                for i in 0..14 {
                    let name = format!("bulk-{i:02}");
                    result
                        .selections
                        .push(format!("{name}:0.2.0@v1:{}", blake3::hash(name.as_bytes())));
                }
                result.selections.push("sample:1.0.0@v1:de09f3ad87eaffdf78185864142d8e73a140cc62722ce8c24bd03f8ec2353bfe".into());
                result.selections.push(native);
                result.archives = 15 * 644 + 472;
                result.scanned = 16;
                (83, 16)
            }
            Operation::Exact | Operation::Latest => {
                result.selections.push(native);
                result.archives = 644;
                result.scanned = if self.op == Operation::Latest { 800 } else { 1 };
                if self.warm {
                    (6, 0)
                } else if self.op == Operation::Latest {
                    (14, 4)
                } else {
                    (8, 1)
                }
            }
        };
        (result, reads, locators)
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Sample {
    outcome: Outcome,
    reads: u64,
    bytes: u64,
    exchanges: u64,
}

struct Run {
    case: Case,
    reader: Reader,
    keys: Arc<Trust>,
    exchanges: u64,
}

impl Run {
    fn new(case: Case, path: &Path, ports: Option<[u16; 3]>, keys: Arc<Trust>) -> Result<Self> {
        let pin = fs::read_to_string(path.join(case.pin_file))?;
        let exchanges = if ports.is_some() {
            case.op.limits().exchanges()
        } else {
            0
        };
        let reader = match ports {
            Some(ports) => Reader::online(
                Registry::loopback(ports, exchanges)?,
                Some(pin),
                Default::default(),
                Default::default(),
            )?,
            None => Reader::offline(path.to_owned(), pin, Default::default(), Default::default())?,
        };
        Ok(Self {
            case,
            reader,
            keys,
            exchanges,
        })
    }

    async fn once(&self) -> Result<Sample> {
        let case = self.case;
        let cap = case.op.limits();
        let exchanges = self.exchanges;
        let keys = self.keys.clone();
        self.reader
            .read_with_pin(
                keys.clone(),
                Budget {
                    reads: cap.reads,
                    bytes: cap.bytes,
                    deadline: Instant::now() + Duration::from_secs(cap.seconds),
                },
                &CancellationToken::new(),
                move |s, root, pin| {
                    let outcome = case.work(s, root, &keys, pin)?;
                    let (reads, bytes, left) = s.remaining();
                    Ok(Sample {
                        outcome,
                        reads: cap.reads - reads,
                        bytes: cap.bytes - bytes,
                        exchanges: exchanges - left,
                    })
                },
            )
            .await
            .map(|(_, sample)| sample)
    }
}

pub(in crate::core_evaluators) async fn measure(
    path: &Path,
    ports: [u16; 3],
    keys: Arc<Trust>,
) -> Result<()> {
    let exact = Case::new("pin", Operation::Exact);
    let sparse = Case::new("sparse", Operation::Search);
    let mut qualified = Vec::new();
    for case in [
        exact,
        Case {
            warm: true,
            ..exact
        },
        sparse,
        Case { start: 4, ..sparse },
        Case::new("latest", Operation::Latest),
        Case::new("bulk", Operation::Bulk),
    ] {
        let local = Run::new(case, path, None, keys.clone())?;
        let remote = Run::new(case, path, Some(ports), keys.clone())?;
        let a = local.once().await?;
        let b = remote.once().await?;
        let (expected, reads, locators) = case.expected();
        let manifests = 1
            + locators
            + if case.op == Operation::Search {
                0
            } else {
                expected.selections.len() as u64
            };
        ensure!(
            a.outcome == expected
                && b.outcome == expected
                && a.reads == reads
                && b.reads == reads
                && b.exchanges == 4 * reads - manifests
                && a.exchanges == 0
                // Each challenge returns one 61-byte token document.
                && a.bytes + 61 * reads == b.bytes + 71 * locators,
            "{case:?}: {a:?} {b:?}"
        );
        qualified.extend([(local, a), (remote, b)]);
    }
    for (file, op, reason) in [
        ("too-deep", Operation::Latest, "history scan budget"),
        ("unsupported", Operation::Latest, "no compatible"),
        ("mismatch", Operation::Latest, "release differs"),
        ("incomplete", Operation::Bulk, "no compatible"),
        ("too-many", Operation::Bulk, "too many selected releases"),
    ] {
        for backend in [None, Some(ports)] {
            let run = Run::new(Case::new(file, op), path, backend, keys.clone())?;
            let error = run.once().await.unwrap_err();
            ensure!(format!("{error:#}").contains(reason), "{file}: {error:#}");
        }
    }
    for (run, expected) in qualified {
        let mut samples = Vec::new();
        for _ in 0..9 {
            let start = Instant::now();
            let actual = run.once().await?;
            samples.push(start.elapsed());
            ensure!(actual == expected, "caller outcome changed");
        }
        samples.sort();
        println!(
            "{:?} reads={} exchanges={} bytes={} median={:?}",
            run.case, expected.reads, expected.exchanges, expected.bytes, samples[4]
        );
    }
    Ok(())
}
