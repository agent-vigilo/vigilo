//! Isolate one client publication per process. The parent owns the table and
//! scratch directory even on timeout. The child streams canonical JSONL, writes
//! candidate segments and loads the browsing index. Replay, readback and setup
//! stay outside phase timers. Only verified samples reach the report.

use std::io::{
    BufRead,
    BufReader,
    BufWriter,
    Read,
    Write,
};

use clap::ValueEnum;

use super::*;
use crate::perf::process::{
    self,
    ProcessSpec,
};

const ROUNDS: usize = 4;
const LINE_LIMIT: u64 = 32 * 1024;

#[derive(Debug, clap::Args)]
pub(in crate::perf) struct Trial {
    #[command(flatten)]
    args: Args,
    /// Choose the source change applied to the initial publication.
    #[arg(long, value_enum)]
    change: Change,
    /// Identify the browsing table owned by the parent campaign.
    #[arg(long)]
    table_id: u128,
}

fn write_sources(dir: &Path, files: &Files, padding: &str) -> Result<u64> {
    let mut bytes = 0;
    for file in files {
        let mut out = BufWriter::new(fs::File::create(dir.join(format!("{}.jsonl", file.key)))?);
        for case in &file.cases {
            serde_json::to_writer(&mut out, &case.source(padding))?;
            out.write_all(b"\n")?;
        }
        out.flush()?;
        bytes += out.get_ref().metadata()?.len();
    }
    Ok(bytes)
}

/// Compact case IDs are fixture-local. Validate every UUID, field and byte of
/// padding before representing a record by its numeric ID and revision.
fn scan_sources(dir: &Path, expected: &Files, padding: &str) -> Result<Files> {
    let mut seen = BTreeSet::new();
    let mut line = Vec::new();
    let mut files = Vec::new();
    for file in expected {
        let mut reader = BufReader::new(fs::File::open(dir.join(format!("{}.jsonl", file.key)))?);
        let mut cases = Vec::with_capacity(file.cases.len());
        for case in &file.cases {
            line.clear();
            reader
                .by_ref()
                .take(LINE_LIMIT)
                .read_until(b'\n', &mut line)?;
            ensure!(
                line.last() == Some(&b'\n'),
                "missing, oversized or truncated source record"
            );
            let src: Value = serde_json::from_slice(&line)?;
            ensure!(
                src == case.source(padding) && seen.insert(case.id),
                "unexpected or duplicate case in file {}",
                file.key
            );
            cases.push(*case);
        }
        ensure!(
            reader.fill_buf()?.is_empty(),
            "extra case in file {}",
            file.key
        );
        files.push(SourceFile {
            key: file.key,
            cases,
        });
    }
    Ok(files)
}

#[cfg(unix)]
fn cpu() -> Result<Option<i128>> {
    let mut usage = std::mem::MaybeUninit::uninit();
    // SAFETY: getrusage initializes the supplied structure on success.
    let status = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    if status != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: the successful call above initialized both time values.
    let usage = unsafe { usage.assume_init() };
    Ok(Some(
        process::timeval_ns(usage.ru_utime) + process::timeval_ns(usage.ru_stime),
    ))
}

#[cfg(not(unix))]
fn cpu() -> Result<Option<i128>> {
    Ok(None)
}

#[derive(Serialize, Deserialize)]
struct Phase {
    wall_ns: u64,
    cpu_ns: Option<u64>,
}

fn timed<T>(f: impl FnOnce() -> Result<T>) -> Result<(T, Phase)> {
    let before = cpu()?;
    let start = Instant::now();
    let result = f()?;
    let wall_ns = start.elapsed().as_nanos().try_into()?;
    let cpu_ns = cpu()?
        .zip(before)
        .map(|(end, start)| u64::try_from(end - start))
        .transpose()?;
    Ok((result, Phase { wall_ns, cpu_ns }))
}

/// Read back every row in bounded ordinal pages. Verify each stored pointer
/// against the publication and count the SQL relation and its indexes separately.
fn check_index(index: &mut Index, id: uuid::Uuid, rows: &[Entry]) -> Result<(i64, i64)> {
    let table = &index.table;
    let sizes = index.reader.query_one(
        &format!(
            "SELECT count(*), pg_table_size('{table}'), pg_indexes_size('{table}') FROM {table}"
        ),
        &[],
    )?;
    ensure!(
        sizes.get::<_, i64>(0) == rows.len() as i64,
        "wrong index size"
    );
    let query = index.reader.prepare(&format!(
        "SELECT ordinal,file_no,id::text,revision,digest,slot FROM {table}
         WHERE publication=$1::text::uuid AND ordinal>$2 ORDER BY ordinal LIMIT 256"
    ))?;
    let mut last = -1i32;
    for batch in rows.chunks(256) {
        let actual = index.reader.query(&query, &[&id.to_string(), &last])?;
        ensure!(actual.len() == batch.len(), "missing index rows");
        for (row, entry) in actual.iter().zip(batch) {
            last = row.get(0);
            ensure!(
                last == entry.ordinal
                    && row.get::<_, i32>(1) == entry.file
                    && row.get::<_, &str>(2) == entry.id.to_string()
                    && row.get::<_, i32>(3) == entry.case.revision as i32
                    && row.get::<_, &str>(4) == entry.segment.digest
                    && row.get::<_, i32>(5) == entry.slot,
                "incorrect index row"
            );
        }
    }
    Ok((sizes.get(1), sizes.get(2)))
}

#[derive(Serialize, Deserialize, PartialEq, Debug)]
struct Counts {
    source_bytes: u64,
    cases: usize,
    writes: usize,
    written_bytes: usize,
}

#[derive(Serialize, Deserialize)]
struct Observation {
    counts: Counts,
    scan: Phase,
    segments: Phase,
    entries: Phase,
    load: Phase,
    table_bytes: i64,
    index_bytes: i64,
    peak_before_verification: Option<u64>,
}

pub(in crate::perf) fn trial(trial: Trial) -> Result<u8> {
    let args = trial.args;
    validate(&args)?;
    ensure!(
        matches!(
            trial.change,
            Change::Fresh
                | Change::Unchanged
                | Change::Append
                | Change::MiddleInserts
                | Change::Edit
        ),
        "invalid publication workload"
    );
    let scratch = tempfile::tempdir_in(".")?;
    let dir = scratch.path();
    let padding = "x".repeat(args.payload);
    let mut expected = initial(Shape::Balanced, args.cases);
    let mut pages = PageIndex::new();
    let mut logs = append_only::Snapshot::new();
    let log = matches!(args.layout, Layout::AppendOnly);
    if !matches!(trial.change, Change::Fresh) {
        if log {
            append_only::write_logs(dir, &mut logs, &expected, &padding)?;
        } else {
            publish(dir, &expected, &padding, args.layout, &mut pages)?;
        }
    }
    change(&mut expected, trial.change, args.cases, 1);
    let source_bytes = write_sources(dir, &expected, &padding)?;
    let mut index = Index {
        reader: connect()?,
        writer: connect()?,
        table: format!("public.vigilo_perf_{:032x}", trial.table_id),
    };
    let id = stable_uuid("case-publication");
    let (files, scan) = timed(|| scan_sources(dir, &expected, &padding))?;
    let ((objects, writes), segments) = timed(|| {
        if log {
            Ok((
                Vec::new(),
                append_only::write_logs(dir, &mut logs, &files, &padding)?,
            ))
        } else {
            publish(dir, &files, &padding, args.layout, &mut pages)
        }
    })?;
    let (rows, entries) = timed(|| {
        let slots = if log {
            logs.iter().flat_map(append_only::Log::locations).collect()
        } else {
            locations(&objects)
        };
        entries(&files, &slots)
    })?;
    let ((), load) = timed(|| index.load(id, &rows))?;
    #[cfg(target_os = "linux")]
    let peak_before_verification = Some(
        process::linux_peak_rss_bytes(std::process::id())
            .context("missing publication high-water mark")?,
    );
    #[cfg(not(target_os = "linux"))]
    let peak_before_verification = None;
    if log {
        append_only::verify_log(dir, &logs, &expected, &padding)?;
    } else {
        verify(dir, &objects, &expected, &padding, args.layout)?;
    }
    let (table_bytes, index_bytes) = check_index(&mut index, id, &rows)?;
    let counts = Counts {
        source_bytes,
        cases: rows.len(),
        writes: writes.written,
        written_bytes: writes.written_bytes,
    };
    scratch.close()?;
    println!(
        "{}",
        serde_json::to_string(&Observation {
            counts,
            scan,
            segments,
            entries,
            load,
            table_bytes,
            index_bytes,
            peak_before_verification
        })?
    );
    Ok(EXIT_PASS)
}

fn run_child(dir: &Path, table_id: u128, args: &Args, kind: Change) -> Result<Observation> {
    let cli = [
        "perf".into(),
        "case-publication-trial".into(),
        "--layout".into(),
        args.layout.to_possible_value().unwrap().get_name().into(),
        "--change".into(),
        kind.to_possible_value().unwrap().get_name().into(),
        "--cases".into(),
        args.cases.to_string(),
        "--payload".into(),
        args.payload.to_string(),
        "--table-id".into(),
        table_id.to_string(),
    ];
    let out = process::execute(&ProcessSpec {
        program: &std::env::current_exe()?,
        args: &cli,
        current_dir: Some(dir),
        env: &[],
        timeout: Duration::from_secs(180),
        stdout_limit: 8192,
        stderr_limit: 8192,
    })?;
    ensure!(
        !out.timed_out && out.exit_code == Some(0) && !out.stdout.truncated,
        "publication trial failed: {}",
        String::from_utf8_lossy(&out.stderr.data)
    );
    ensure!(
        fs::read_dir(dir)?.next().is_none(),
        "incomplete publication cleanup"
    );
    Ok(serde_json::from_slice(&out.stdout.data)?)
}

fn campaign(dir: &Path, index: &mut Index, input: BrowsingArgs) -> Result<Vec<Value>> {
    let table_id = u128::from_str_radix(
        index
            .table
            .strip_prefix("public.vigilo_perf_")
            .context("invalid fixture name")?,
        16,
    )?;
    let mut samples = Vec::new();
    for kind in [
        Change::Fresh,
        Change::Unchanged,
        Change::Append,
        Change::MiddleInserts,
        Change::Edit,
    ] {
        eprintln!("Checking {kind:?}");
        let mut layouts = [
            Layout::Sequential,
            Layout::PerFile,
            Layout::CopyOnWrite,
            Layout::AppendOnly,
        ];
        let mut oracle = BTreeMap::new();
        for round in 0..=ROUNDS {
            for layout in layouts {
                let args = input.storage(layout);
                let sample = run_child(dir, table_id, &args, kind)?;
                index
                    .writer
                    .batch_execute(&format!("TRUNCATE {}", index.table))?;
                let key = layout.to_possible_value().unwrap().get_name().to_owned();
                if round == 0 {
                    ensure!(
                        sample.counts.cases
                            == args.cases
                                + usize::from(matches!(
                                    kind,
                                    Change::Append | Change::MiddleInserts
                                )),
                        "incorrect case count"
                    );
                    ensure!(
                        !matches!(kind, Change::Unchanged) || sample.counts.writes == 0,
                        "unexpected rewrite"
                    );
                    oracle.insert(key, sample.counts);
                } else {
                    ensure!(
                        oracle[&key] == sample.counts,
                        "publication differed from verified warmup"
                    );
                    samples
                        .push(json!({"round":round,"layout":layout,"change":kind,"sample":sample}));
                }
            }
            layouts.rotate_left(1);
        }
    }
    ensure!(
        samples.len() == 20 * ROUNDS,
        "incomplete publication campaign"
    );
    Ok(samples)
}

pub(in crate::perf) fn execute(input: BrowsingArgs) -> Result<u8> {
    let args = input.storage(Layout::Sequential);
    validate(&args)?;
    preflight()?;
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let run = format!(
        "target/perf/runs/case-publication-{:032x}",
        rand::random::<u128>()
    );
    let output = artifact::create_run_dir(&root, Some(Path::new(&run)), "case-publication")?;
    let scratch = tempfile::tempdir_in(&output)?;
    let mut index = Index::new()?;
    let result = campaign(scratch.path(), &mut index, input);
    index
        .writer
        .batch_execute(&format!("DROP TABLE {}", index.table))?;
    scratch.close()?;
    let samples = result?;
    let mut hash = blake3::Hasher::new();
    for file in [
        include_bytes!("../../case_storage.rs").as_slice(),
        include_bytes!("../append_only.rs"),
        include_bytes!("../browsing.rs"),
        include_bytes!("publication.rs"),
        include_bytes!("../../process.rs"),
    ] {
        hash.update(file);
    }
    let path = output.join("case-publication.json");
    artifact::atomic_json(
        &path,
        &json!({"schema":"case-publication/v1","cases":args.cases,"padding":args.payload,"seed":SEED,"files":10,
        "rounds":ROUNDS,"benchmark_blake3":hash.finalize().to_hex().to_string(),"debug_assertions":cfg!(debug_assertions),"samples":samples}),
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
    fn scan_requires_exact_file_order_revisions_and_bounded_records() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let files = initial(Shape::Balanced, 1000);
        let padding = "x".repeat(16384);
        let bytes = write_sources(dir.path(), &files, &padding)?;
        assert!(bytes > 16384000);
        let actual = scan_sources(dir.path(), &files, &padding)?;
        for (a, b) in files.iter().zip(actual) {
            assert_eq!(a.cases, b.cases);
        }
        let mut changed = files.clone();
        changed[0].cases.swap(0, 1);
        assert!(scan_sources(dir.path(), &changed, &padding).is_err());
        changed[0].cases = files[0].cases.clone();
        changed[0].cases[0].revision += 1;
        assert!(scan_sources(dir.path(), &changed, &padding).is_err());
        let first = dir.path().join("0.jsonl");
        let mut extra = fs::read(&first)?;
        extra.push(b'\n');
        fs::write(&first, extra)?;
        assert!(scan_sources(dir.path(), &files, &padding).is_err());
        for bad in [
            vec![],
            b"{}\n".to_vec(),
            vec![b'x'; LINE_LIMIT as usize + 1],
        ] {
            fs::write(&first, bad)?;
            assert!(scan_sources(dir.path(), &files, &padding).is_err());
        }
        Ok(())
    }

    #[test]
    fn duplicate_ids_across_files_fail_even_if_the_fixture_repeats_them() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut files = initial(Shape::Balanced, 20);
        files[1].cases[0] = files[0].cases[0];
        write_sources(dir.path(), &files, "")?;
        assert!(scan_sources(dir.path(), &files, "").is_err());
        Ok(())
    }
}
