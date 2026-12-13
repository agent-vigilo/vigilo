//! Measure keyset pages independently from the cost of loading their cases.
//! Each campaign owns one PostgreSQL table. A second session commits a
//! reordered publication between page requests. The source files, not the
//! database, determine the expected sequence and content of every page.
//! At scale, verify every indexed location and project full traffic, then
//! compare the projection with reads of evenly spaced pages.

use std::{
    sync::Arc,
    time::Duration,
};

use base64::{
    Engine,
    engine::general_purpose::URL_SAFE_NO_PAD,
};
use postgres::{
    Client,
    NoTls,
};
use serde::Deserialize;

use super::*;

pub(in crate::perf) mod publication;

const PAGE: usize = 50;
const PUBLICATIONS: usize = 100;
const BODY_SAMPLES: usize = 5;

#[derive(Clone, Copy, Debug, clap::Args)]
pub(in crate::perf) struct BrowsingArgs {
    /// Initial case count from the ingestion baseline.
    #[arg(long, default_value_t = 1000)]
    cases: usize,
    /// Payload padding in bytes.
    #[arg(long, default_value_t = 1024)]
    payload: usize,
}

impl BrowsingArgs {
    pub(super) fn storage(self, layout: Layout) -> Args {
        Args {
            layout,
            cases: self.cases,
            payload: self.payload,
            publications: PUBLICATIONS,
        }
    }

    /// Keep full reads for the original fixture. At scale, include the first
    /// and last page plus the three quartiles, even with a short final page.
    fn read_body(self, page: usize, pages: usize) -> bool {
        self.cases == 1000
            || pages <= BODY_SAMPLES
            || (0..BODY_SAMPLES).any(|i| page == i * (pages - 1) / (BODY_SAMPLES - 1))
    }
}

#[derive(Clone, Copy, Serialize, Debug)]
enum Order {
    Authored,
    Revision,
}

#[derive(Clone, Copy, Serialize)]
struct Scope {
    actor: u32,
    publication: uuid::Uuid,
    order: Order,
    file: Option<i32>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    scope: String,
    key: i32,
    id: uuid::Uuid,
}

impl Scope {
    fn digest(self) -> Result<String> {
        Ok(
            blake3::Hasher::new_derive_key("vigilo performance case browsing v1")
                .update(&serde_json::to_vec(&self)?)
                .finalize()
                .to_hex()
                .to_string(),
        )
    }

    fn resume(self, token: &str) -> Result<Cursor> {
        ensure!(token.len() <= 512, "oversize cursor");
        let c: Cursor = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(token)?)?;
        ensure!(
            c.scope == self.digest()? && c.key >= 0 && !c.id.is_nil(),
            "invalid cursor"
        );
        Ok(c)
    }

    fn token(self, key: i32, id: uuid::Uuid) -> Result<String> {
        Ok(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&Cursor {
            scope: self.digest()?,
            key,
            id,
        })?))
    }
}

struct Entry {
    ordinal: i32,
    file: i32,
    case: Case,
    id: uuid::Uuid,
    segment: Arc<Segment>,
    slot: i32,
}

fn entries(files: &Files, locations: &[(&Segment, usize)]) -> Result<Vec<Entry>> {
    let mut objects = BTreeMap::new();
    let cases = files
        .iter()
        .flat_map(|f| f.cases.iter().map(move |&case| (f.key, case)));
    ensure!(
        cases.clone().count() == locations.len(),
        "incomplete publication"
    );
    cases
        .zip(locations)
        .enumerate()
        .map(|(i, ((file, case), &(segment, slot)))| {
            ensure!(slot < segment.count, "invalid slot");
            Ok(Entry {
                ordinal: i.try_into()?,
                file: file.try_into()?,
                case,
                id: stable_uuid(&format!("case-storage:{}", case.id)),
                segment: Arc::clone(
                    objects
                        .entry(&segment.digest)
                        .or_insert_with(|| Arc::new(segment.clone())),
                ),
                slot: slot.try_into()?,
            })
        })
        .collect()
}

fn expected(rows: &[Entry], scope: Scope) -> Vec<&Entry> {
    let mut result: Vec<_> = rows
        .iter()
        .filter(|r| scope.file.is_none_or(|f| r.file == f))
        .collect();
    if matches!(scope.order, Order::Revision) {
        result.sort_unstable_by_key(|r| (r.case.revision, r.id));
    }
    result
}

// No application DSN or remote host is accepted. Credentials never enter
// command arguments, samples, or the report.
fn connect() -> Result<Client> {
    let mut db = postgres::Config::new()
        .host("127.0.0.1")
        .port(std::env::var("VIGILO_PERF_PG_PORT")?.parse()?)
        .dbname("vigilo_perf_browse")
        .user("postgres")
        .password(std::env::var("VIGILO_PERF_PG_PASSWORD")?)
        .connect_timeout(Duration::from_secs(5))
        .connect(NoTls)?;
    db.batch_execute("SET statement_timeout='15s'; SET lock_timeout='3s'")?;
    Ok(db)
}

struct Index {
    reader: Client,
    writer: Client,
    table: String,
}

impl Index {
    fn new() -> Result<Self> {
        let reader = connect()?;
        let mut writer = connect()?;
        let table = format!("public.vigilo_perf_{:032x}", rand::random::<u128>());
        writer.batch_execute(&format!(
            "CREATE TABLE {table} (
                publication uuid NOT NULL, ordinal int NOT NULL, file_no int NOT NULL,
                id uuid NOT NULL, revision int NOT NULL, digest text NOT NULL, slot int NOT NULL,
                PRIMARY KEY (publication,id), UNIQUE(publication,ordinal));
             CREATE INDEX ON {table}(publication,revision,id);
             CREATE INDEX ON {table}(publication,file_no,revision,id);"
        ))?;
        Ok(Self {
            reader,
            writer,
            table,
        })
    }

    fn load(&mut self, publication: uuid::Uuid, rows: &[Entry]) -> Result<()> {
        let mut tx = self.writer.transaction()?;
        let insert = tx.prepare(&format!(
            "INSERT INTO {} SELECT $1::text::uuid,ordinal,file_no,id::uuid,revision,digest,slot
            FROM unnest($2::int[],$3::int[],$4::text[],$5::int[],$6::text[],$7::int[])
            AS v(ordinal,file_no,id,revision,digest,slot)",
            self.table
        ))?;
        for batch in rows.chunks(256) {
            let count = tx.execute(
                &insert,
                &[
                    &publication.to_string(),
                    &batch.iter().map(|r| r.ordinal).collect::<Vec<_>>(),
                    &batch.iter().map(|r| r.file).collect::<Vec<_>>(),
                    &batch.iter().map(|r| r.id.to_string()).collect::<Vec<_>>(),
                    &batch
                        .iter()
                        .map(|r| r.case.revision as i32)
                        .collect::<Vec<_>>(),
                    &batch.iter().map(|r| &r.segment.digest).collect::<Vec<_>>(),
                    &batch.iter().map(|r| r.slot).collect::<Vec<_>>(),
                ],
            )?;
            ensure!(count == batch.len() as u64, "incomplete index batch");
        }
        tx.commit()?;
        self.writer
            .batch_execute(&format!("ANALYZE {}", self.table))?;
        Ok(())
    }

    /// Commit an alternate order after issuing the first continuation. This
    /// checks the cursor across transactions without holding a read snapshot.
    fn reorder(&mut self, scope: Scope, count: usize) -> Result<()> {
        let newer = stable_uuid(&scope.digest()?).to_string();
        let n = self.writer.execute(
            &format!(
                "INSERT INTO {0}
            SELECT $1::text::uuid, $2::int-ordinal, file_no, id, revision, digest, slot
            FROM {0} WHERE publication=$3::text::uuid",
                self.table
            ),
            &[&newer, &(count as i32 - 1), &scope.publication.to_string()],
        )?;
        ensure!(n == count as u64, "incomplete concurrent publication");
        Ok(())
    }

    fn traverse(
        &mut self,
        dir: &Path,
        scope: Scope,
        rows: &[Entry],
        warmup: bool,
        args: BrowsingArgs,
    ) -> Result<Value> {
        let wanted = expected(rows, scope);
        let objects: BTreeMap<_, _> = rows
            .iter()
            .map(|r| (r.segment.digest.as_str(), r.segment.as_ref()))
            .collect();
        let key = match scope.order {
            Order::Authored => "ordinal",
            Order::Revision => "revision",
        };
        let filter = if scope.file.is_some() {
            "AND file_no=$5"
        } else {
            ""
        };
        let statement = self.reader.prepare(&format!(
            "SELECT ordinal,file_no,id::text AS case_id,revision,digest,slot
            FROM {} WHERE publication=$1::text::uuid {filter}
            AND ({key},id)>($2,$3::text::uuid) ORDER BY {key},id LIMIT $4",
            self.table
        ))?;
        let padding = "x".repeat(args.payload);
        let mut pages = Vec::new();
        let mut token: Option<String> = None;
        let mut offset = 0;
        loop {
            let started = Instant::now();
            let (last, id) = match &token {
                Some(value) => {
                    let c = scope.resume(value)?;
                    (c.key, c.id)
                }
                None => (-1, uuid::Uuid::nil()),
            };
            let publication = scope.publication.to_string();
            let last_id = id.to_string();
            let limit = PAGE as i64 + 1;
            let mut params: Vec<&(dyn postgres::types::ToSql + Sync)> =
                vec![&publication, &last, &last_id, &limit];
            if let Some(file) = &scope.file {
                params.push(file);
            }
            let page = self.reader.query(&statement, &params)?;
            let count = page.len().min(PAGE);
            let mut locations = Vec::with_capacity(count);
            let mut metadata = Vec::with_capacity(count);
            for r in page.iter().take(count) {
                metadata.push((
                    r.try_get::<_, i32>(0)?,
                    r.try_get::<_, i32>(1)?,
                    r.try_get::<_, &str>(2)?.parse::<uuid::Uuid>()?,
                    r.try_get::<_, i32>(3)?,
                    r.try_get::<_, &str>(4)?,
                    r.try_get::<_, i32>(5)?,
                ));
            }
            token = if page.len() > PAGE {
                let &(ordinal, _, id, revision, _, _) =
                    metadata.last().context("empty continuation")?;
                Some(scope.token(
                    match scope.order {
                        Order::Authored => ordinal,
                        Order::Revision => revision,
                    },
                    id,
                )?)
            } else {
                None
            };
            let index_ns = started.elapsed().as_nanos() as u64;
            let end = (offset + PAGE).min(wanted.len());
            ensure!(
                count == end - offset && token.is_some() == (end < wanted.len()),
                "incorrect page boundary"
            );
            let slice = &wanted[offset..end];
            for (&actual, row) in metadata.iter().zip(slice) {
                ensure!(
                    actual
                        == (
                            row.ordinal,
                            row.file,
                            row.id,
                            row.case.revision as i32,
                            row.segment.digest.as_str(),
                            row.slot
                        ),
                    "wrong publication, order or record"
                );
                locations.push((
                    *objects.get(actual.4).context("unknown object")?,
                    actual.5.try_into()?,
                ));
            }
            let traffic = alignment::project(&locations)?;
            let mut observation = json!({"count":count,"index_ns":index_ns,"traffic":traffic});
            if args.read_body(pages.len(), wanted.len().div_ceil(PAGE)) {
                let mut actual = alignment::Traffic::default();
                let (sources, cold, warm) = alignment::fetch(dir, &locations, &mut actual, true)?;
                ensure!(
                    actual == traffic,
                    "projected page traffic differs from fetched objects"
                );
                ensure!(
                    sources.len() == count
                        && sources
                            .iter()
                            .zip(slice)
                            .all(|(s, r)| s == &r.case.source(&padding)),
                    "incorrect case body"
                );
                observation["cold_ns"] = cold.into();
                observation["warm_ns"] = warm.into();
            }
            pages.push(observation);
            if token.is_none() {
                break;
            }
            if warmup && offset == 0 {
                self.reorder(scope, rows.len())?;
            }
            offset = end;
        }
        Ok(json!({"order":scope.order,"file":scope.file,"cases":wanted.len(),"pages":pages}))
    }
}

/// Keep compact metadata and links to immutable objects until the serial
/// database pass. Replay cleanup can then release its own names normally.
pub(super) struct Snapshot {
    pub(super) step: usize,
    rows: Vec<Entry>,
}

impl Snapshot {
    pub(super) fn locations(&self) -> Vec<(&Segment, usize)> {
        self.rows
            .iter()
            .map(|row| (row.segment.as_ref(), row.slot as usize))
            .collect()
    }
}

pub(super) struct History {
    layout: Layout,
    kind: Change,
    pub(super) dir: tempfile::TempDir,
    pub(super) snapshots: Vec<Snapshot>,
    storage: Vec<Value>,
}

pub(super) fn prepare(
    output: &Path,
    args: BrowsingArgs,
    layout: Layout,
    kind: Change,
) -> Result<History> {
    let dir = tempfile::tempdir_in(output)?;
    let mut snapshots = Vec::new();
    let mut linked = BTreeSet::new();
    let storage = history(
        output,
        &args.storage(layout),
        Shape::Balanced,
        kind,
        &mut |step, src, files, locations| {
            let rows = entries(files, locations)?;
            for row in &rows {
                let digest = &row.segment.digest;
                if linked.insert(digest.clone()) {
                    fs::hard_link(src.join(digest), dir.path().join(digest))?;
                }
            }
            snapshots.push(Snapshot { step, rows });
            Ok(())
        },
    )?;
    ensure!(
        snapshots.iter().map(|s| s.step).eq([1, 10, 50, 100]),
        "incomplete history"
    );
    Ok(History {
        layout,
        kind,
        dir,
        snapshots,
        storage,
    })
}

/// Finish each batch of independent local histories before starting any
/// service measurements. The checkpoint links live only during the visit.
pub(super) fn visit_histories(
    output: &Path,
    args: BrowsingArgs,
    mut visit: impl FnMut(Layout, Change, &Path, Vec<Snapshot>, Vec<Value>) -> Result<()>,
) -> Result<()> {
    let jobs: Vec<_> = [
        Layout::Sequential,
        Layout::PerFile,
        Layout::CopyOnWrite,
        Layout::AppendOnly,
    ]
    .into_iter()
    .flat_map(|layout| {
        [Change::Append, Change::MiddleInserts, Change::Edit].map(|kind| (layout, kind))
    })
    .collect();
    // Overlap independent fixture preparation only. No other fixture work
    // competes with the timed queries and page reads.
    for batch in jobs.chunks(6) {
        eprintln!("Preparing {} case histories", batch.len());
        let prepared = std::thread::scope(|scope| {
            let tasks: Vec<_> = batch
                .iter()
                .map(|&(layout, kind)| scope.spawn(move || prepare(output, args, layout, kind)))
                .collect();
            tasks
                .into_iter()
                .map(|task| {
                    task.join()
                        .map_err(|_| anyhow::anyhow!("case history panicked"))?
                })
                .collect::<Result<Vec<_>>>()
        })?;
        for History {
            layout,
            kind,
            dir,
            snapshots,
            storage: replay,
        } in prepared
        {
            visit(layout, kind, dir.path(), snapshots, replay)?;
            dir.close()?;
        }
    }
    Ok(())
}

fn campaign(
    output: &Path,
    index: &mut Index,
    args: BrowsingArgs,
) -> Result<(Vec<Value>, Vec<Value>)> {
    let mut samples = Vec::new();
    let mut storage = Vec::new();
    visit_histories(output, args, |layout, kind, dir, snapshots, replay| {
        storage.push(json!({"layout":layout,"history":kind,"samples":replay}));
        eprintln!("Checking {layout:?} {kind:?}");
        for Snapshot { step, rows } in snapshots {
            let publication = stable_uuid(&format!("{layout:?}/{kind:?}/{step}"));
            index.load(publication, &rows)?;
            let scopes = [
                (Order::Authored, None),
                (Order::Revision, None),
                (Order::Revision, Some(0)),
            ]
            .map(|(order, file)| Scope {
                actor: 1,
                publication,
                order,
                file,
            });
            for scope in scopes {
                index.traverse(dir, scope, &rows, true, args)?;
            }
            index
                .writer
                .batch_execute(&format!("ANALYZE {}", index.table))?;
            let mut traversals = Vec::new();
            for scope in scopes {
                traversals.push(index.traverse(dir, scope, &rows, false, args)?);
            }
            samples
                .push(json!({"layout":layout,"history":kind,"step":step,"traversals":traversals}));
            index
                .writer
                .batch_execute(&format!("TRUNCATE {}", index.table))?;
        }
        Ok(())
    })?;
    ensure!(samples.len() == 48, "incomplete browsing comparison");
    Ok((samples, storage))
}

pub(in crate::perf) fn browse(args: BrowsingArgs) -> Result<u8> {
    validate(&args.storage(Layout::Sequential))?;
    preflight()?;
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let run = format!(
        "target/perf/runs/case-browsing-{:032x}",
        rand::random::<u128>()
    );
    let output = artifact::create_run_dir(&root, Some(Path::new(&run)), "case-browsing")?;
    let mut index = Index::new()?;
    let result = campaign(&output, &mut index, args);
    index
        .writer
        .batch_execute(&format!("DROP TABLE {}", index.table))
        .context("remove owned browsing index")?;
    let (samples, storage) = result?;
    let report = output.join("case-browsing.json");
    let mut source = blake3::Hasher::new();
    source.update(include_bytes!("../case_storage.rs"));
    source.update(include_bytes!("append_only.rs"));
    source.update(include_bytes!("alignment.rs"));
    source.update(include_bytes!("browsing.rs"));
    artifact::atomic_json(
        &report,
        &json!({"schema":"case-browsing/v1","page_size":PAGE,
        "cases":args.cases,"files":10,"seed":SEED,"padding":args.payload,"publications":PUBLICATIONS,
        "body_samples_per_traversal":if args.cases==1000 {None}else{Some(BODY_SAMPLES)},"storage":storage,
        "benchmark_blake3":source.finalize().to_hex().to_string(),
        "debug_assertions":cfg!(debug_assertions),"samples":samples}),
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
    fn scale_sampling_covers_both_ends_and_retains_the_small_control() {
        let args = BrowsingArgs {
            cases: 50000,
            payload: 1024,
        };
        let sampled = |n| (0..n).filter(|&i| args.read_body(i, n)).collect::<Vec<_>>();
        assert_eq!(sampled(1), [0]);
        assert_eq!(sampled(4), [0, 1, 2, 3]);
        assert_eq!(sampled(1001), [0, 250, 500, 750, 1000]);
        assert_eq!(sampled(200), [0, 49, 99, 149, 199]);
        assert!(validate(&args.storage(Layout::Sequential)).is_ok());
        assert!(
            validate(
                &BrowsingArgs {
                    payload: 16384,
                    ..args
                }
                .storage(Layout::Sequential)
            )
            .is_err()
        );
        let small = BrowsingArgs {
            cases: 1000,
            ..args
        };
        assert!((0..20).all(|i| small.read_body(i, 20)));
    }

    #[test]
    fn projected_page_deduplicates_revisited_objects_and_rejects_bad_slots() -> Result<()> {
        let a = Segment {
            global: 0,
            local: 0,
            count: 100,
            digest: "first".into(),
            size: 101,
        };
        let b = Segment {
            digest: "second".into(),
            size: 83,
            ..a.clone()
        };
        let page = [(&a, 0), (&b, 25), (&a, 99)];
        let counts = serde_json::to_value(alignment::project(&page)?)?;
        assert_eq!(counts, json!({"reads":2,"bytes":184}));
        assert!(alignment::project(&[(&a, 100)]).is_err());
        Ok(())
    }

    fn scope() -> Scope {
        Scope {
            actor: 1,
            publication: stable_uuid("edition"),
            file: None,
            order: Order::Revision,
        }
    }

    #[test]
    fn cursor_is_bound_to_actor_publication_order_and_filter() -> Result<()> {
        let s = scope();
        let id = stable_uuid("case");
        let token = s.token(4, id)?;
        let position = s.resume(&token)?;
        assert_eq!((position.key, position.id), (4, id));
        for other in [
            Scope { actor: 2, ..s },
            Scope {
                publication: stable_uuid("later"),
                ..s
            },
            Scope {
                order: Order::Authored,
                ..s
            },
            Scope { file: Some(0), ..s },
        ] {
            assert!(other.resume(&token).is_err());
        }
        for invalid in [
            "!".to_owned(),
            "a".repeat(513),
            s.token(-1, id)?,
            s.token(0, uuid::Uuid::nil())?,
        ] {
            assert!(s.resume(&invalid).is_err());
        }
        Ok(())
    }

    #[test]
    fn sorted_ties_and_missing_locations_are_checked() -> Result<()> {
        let files = initial(Shape::Balanced, 1000);
        let segment = Segment {
            global: 0,
            local: 0,
            count: 100,
            digest: "test".into(),
            size: 10,
        };
        let mut locations: Vec<_> = (0..1000).map(|i| (&segment, i % 100)).collect();
        let rows = entries(&files, &locations)?;
        let sorted = expected(&rows, scope());
        assert_eq!(sorted.len(), 1000);
        assert!(sorted.windows(2).all(|w| w[0].id < w[1].id));
        assert_eq!(
            expected(
                &rows,
                Scope {
                    file: Some(0),
                    ..scope()
                }
            )
            .len(),
            100
        );
        assert!(
            expected(
                &rows,
                Scope {
                    file: Some(11),
                    ..scope()
                }
            )
            .is_empty()
        );
        locations[0].1 = 100;
        assert!(entries(&files, &locations).is_err());
        locations.pop();
        assert!(entries(&files, &locations).is_err());
        Ok(())
    }
}
