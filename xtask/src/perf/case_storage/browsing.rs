//! Measure keyset pages independently from the cost of loading their cases.
//! Each campaign owns one PostgreSQL table. A second session commits a
//! reordered publication between page requests. The source files, not the
//! database, determine the expected sequence and content of every page.

use std::time::Duration;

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

const PAGE: usize = 50;
const PADDING: usize = 1024;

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

struct Entry<'a> {
    ordinal: i32,
    file: i32,
    case: Case,
    id: uuid::Uuid,
    segment: &'a Segment,
    slot: i32,
}

fn entries<'a>(files: &Files, locations: &[(&'a Segment, usize)]) -> Result<Vec<Entry<'a>>> {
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
                segment,
                slot: slot.try_into()?,
            })
        })
        .collect()
}

fn expected<'a>(rows: &'a [Entry<'a>], scope: Scope) -> Vec<&'a Entry<'a>> {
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

    fn load(&mut self, publication: uuid::Uuid, rows: &[Entry<'_>]) -> Result<()> {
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
        rows: &[Entry<'_>],
        warmup: bool,
    ) -> Result<Value> {
        let wanted = expected(rows, scope);
        let objects: BTreeMap<_, _> = rows
            .iter()
            .map(|r| (r.segment.digest.as_str(), r.segment))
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
        let padding = "x".repeat(PADDING);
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
            let mut traffic = alignment::Traffic::default();
            let (sources, cold, warm) = alignment::fetch(dir, &locations, &mut traffic, true)?;
            ensure!(
                sources.len() == count
                    && sources
                        .iter()
                        .zip(slice)
                        .all(|(s, r)| s == &r.case.source(&padding)),
                "incorrect case body"
            );
            pages.push(json!({"count":count,"index_ns":index_ns,"cold_ns":cold,"warm_ns":warm,"traffic":traffic}));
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

fn campaign(output: &Path, index: &mut Index) -> Result<Vec<Value>> {
    let mut samples = Vec::new();
    for layout in [
        Layout::Sequential,
        Layout::PerFile,
        Layout::CopyOnWrite,
        Layout::AppendOnly,
    ] {
        let args = Args {
            layout,
            cases: 1000,
            payload: PADDING,
            publications: 100,
        };
        for kind in [Change::Append, Change::MiddleInserts, Change::Edit] {
            eprintln!("Checking {layout:?} {kind:?}");
            history(
                output,
                &args,
                Shape::Balanced,
                kind,
                &mut |step, dir, files, locations| {
                    let rows = entries(files, locations)?;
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
                        index.traverse(dir, scope, &rows, true)?;
                    }
                    // Time all orders against the same four visible publications.
                    index
                        .writer
                        .batch_execute(&format!("ANALYZE {}", index.table))?;
                    let mut traversals = Vec::new();
                    for scope in scopes {
                        traversals.push(index.traverse(dir, scope, &rows, false)?);
                    }
                    samples.push(
                        json!({"layout":layout,"history":kind,"step":step,"traversals":traversals}),
                    );
                    index
                        .writer
                        .batch_execute(&format!("TRUNCATE {}", index.table))?;
                    Ok(())
                },
            )?;
        }
    }
    ensure!(samples.len() == 48, "incomplete browsing comparison");
    Ok(samples)
}

pub(in crate::perf) fn browse() -> Result<u8> {
    preflight()?;
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let run = format!(
        "target/perf/runs/case-browsing-{:032x}",
        rand::random::<u128>()
    );
    let output = artifact::create_run_dir(&root, Some(Path::new(&run)), "case-browsing")?;
    let mut index = Index::new()?;
    let result = campaign(&output, &mut index);
    index
        .writer
        .batch_execute(&format!("DROP TABLE {}", index.table))
        .context("remove owned browsing index")?;
    let samples = result?;
    let report = output.join("case-browsing.json");
    let mut source = blake3::Hasher::new();
    source.update(include_bytes!("../case_storage.rs"));
    source.update(include_bytes!("append_only.rs"));
    source.update(include_bytes!("alignment.rs"));
    source.update(include_bytes!("browsing.rs"));
    artifact::atomic_json(
        &report,
        &json!({"schema":"case-browsing/v1","page_size":PAGE,
        "cases":1000,"files":10,"seed":SEED,"padding":PADDING,"publications":100,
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
