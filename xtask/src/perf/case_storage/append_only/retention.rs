//! Compare the lifetime of immutable objects across identical publication histories.
//! Each history owns a temporary digest directory. Retain complete metadata for
//! bounded replay, including superseded log records and tombstones. Only release
//! objects absent from every surviving publication and independent run pin.

use super::*;

type Objects = BTreeMap<String, usize>;

enum Published {
    Pages(Vec<Segment>),
    Logs(Snapshot),
}

impl Published {
    fn objects(&self) -> Objects {
        match self {
            Self::Pages(pages) => pages.iter().map(|s| (s.digest.clone(), s.size)).collect(),
            Self::Logs(logs) => inventory(logs)
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v))
                .collect(),
        }
    }

    fn check(&self, dir: &Path, files: &Files, padding: &str, layout: Layout) -> Result<()> {
        match self {
            Self::Pages(pages) => verify(dir, pages, files, padding, layout),
            Self::Logs(logs) => verify_log(dir, logs, files, padding),
        }
    }
}

fn bytes(objects: &Objects) -> u64 {
    objects.values().map(|&n| n as u64).sum()
}

/// Check the entire namespace before removing anything. An unknown file,
/// missing digest or damaged object invalidates the measurement.
fn audit(dir: &Path, expected: &Objects) -> Result<()> {
    let mut seen = 0;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let digest = name.to_str().context("invalid object name")?;
        let size = *expected.get(digest).context("unexpected object")?;
        ensure!(
            entry.file_type()?.is_file()
                && entry.metadata()?.len() == size as u64
                && size <= MAX_BYTES,
            "invalid object"
        );
        ensure!(
            blake3::hash(&fs::read(entry.path())?).to_hex().as_str() == digest,
            "corrupt retained object"
        );
        seen += 1;
    }
    ensure!(seen == expected.len(), "missing retained object");
    Ok(())
}

fn release(dir: &Path, current: &Objects, keep: &Objects) -> Result<Value> {
    ensure!(
        keep.iter().all(|(k, v)| current.get(k) == Some(v)),
        "unknown pin"
    );
    audit(dir, current)?;
    let start = Instant::now();
    for digest in current.keys().filter(|d| !keep.contains_key(*d)) {
        fs::remove_file(dir.join(digest))?;
    }
    let delete_us = start.elapsed().as_micros();
    audit(dir, keep)?;
    Ok(
        json!({"objects":keep.len(),"bytes":bytes(keep),"deleted":current.len()-keep.len(),
        "reclaimed_bytes":bytes(current)-bytes(keep),"delete_us":delete_us}),
    )
}

fn replay(root: &Path, args: &Args, kind: Change, compact_logs: bool) -> Result<Value> {
    let scratch = tempfile::tempdir_in(root)?;
    let dir = scratch.path();
    let padding = "x".repeat(args.payload);
    let mut files = initial(Shape::Balanced, args.cases);
    let mut index = PageIndex::new();
    let mut logs = Snapshot::new();
    let mut snapshots = Vec::new();
    let mut all = Objects::new();
    let mut peak = 0;
    let mut compactions = 0;
    let mut rewrite = Sample::default();
    let mut traffic = Traffic::default();
    let mut temporary_bytes = 0;
    let mut stored = 0;
    for step in 0..=args.publications {
        if step > 0 {
            change(&mut files, kind, args.cases, step);
        }
        let snapshot = if matches!(args.layout, Layout::AppendOnly) {
            let sample = publish_logs(dir, &mut logs, &files, &padding)?;
            stored += sample.written_bytes as u64;
            if compact_logs && logs.iter().any(|l| l.deltas >= DELTA_LIMIT) {
                let before = inventory(&logs)
                    .into_iter()
                    .map(|(d, n)| (d.to_owned(), n))
                    .collect::<Objects>();
                let written = rewrite.written_bytes;
                for log in &mut logs {
                    if log.deltas >= DELTA_LIMIT {
                        *log = compact(dir, log, &mut traffic, &mut rewrite)?;
                        compactions += 1;
                    }
                }
                stored += (rewrite.written_bytes - written) as u64;
                peak = peak.max(stored);
                verify_log(dir, &logs, &files, &padding)?;
                let live = inventory(&logs);
                // The incoming delta is staging data until cutover. Earlier
                // publications still own every object they ever referenced.
                for (digest, size) in before {
                    if !all.contains_key(&digest) && !live.contains_key(digest.as_str()) {
                        fs::remove_file(dir.join(digest))?;
                        temporary_bytes += size as u64;
                        stored -= size as u64;
                    }
                }
            }
            Published::Logs(logs.clone())
        } else {
            let (pages, sample) = publish(dir, &files, &padding, args.layout, &mut index)?;
            stored += sample.written_bytes as u64;
            verify(dir, &pages, &files, &padding, args.layout)?;
            Published::Pages(pages)
        };
        all.extend(snapshot.objects());
        ensure!(bytes(&all) == stored, "inconsistent retained bytes");
        peak = peak.max(stored);
        snapshots.push(snapshot);
    }
    let mut phases = BTreeMap::new();
    let last = args.publications;
    for (name, window, pins) in [
        ("all", last + 1, true),
        ("ten_with_pins", 10, true),
        ("latest_with_pins", 1, true),
        ("latest", 1, false),
        ("empty", 0, false),
    ] {
        let selected =
            |step: usize| step + window > last || (pins && (step == 0 || step == last / 2));
        let keep = snapshots
            .iter()
            .enumerate()
            .filter(|(i, _)| selected(*i))
            .flat_map(|(_, s)| s.objects())
            .collect();
        let result = release(dir, &all, &keep)?;
        // Reconstruct the source independently after pruning, so a stale
        // index or an invalid historical pin cannot pass on byte counts alone.
        let mut expected = initial(Shape::Balanced, args.cases);
        for (step, snapshot) in snapshots.iter().enumerate() {
            if step > 0 {
                change(&mut expected, kind, args.cases, step);
            }
            if selected(step) {
                snapshot.check(dir, &expected, &padding, args.layout)?;
            }
        }
        phases.insert(name, result);
        all = keep;
    }
    ensure!(all.is_empty(), "incomplete cleanup");
    scratch.close()?;
    Ok(
        json!({"layout":args.layout,"history":kind,"compact":compact_logs,"phases":phases,
        "peak_bytes":peak,"compactions":compactions,"compaction_reads":traffic,
        "compaction_written_bytes":rewrite.written_bytes,"staging_reclaimed_bytes":temporary_bytes}),
    )
}

pub(in crate::perf) fn case_retention(input: BrowsingArgs) -> Result<u8> {
    let mut args = input.storage(Layout::Sequential);
    validate(&args)?;
    ensure!(
        args.cases * args.payload <= 1000 * 16384,
        "retention fixture exceeds scratch budget"
    );
    preflight()?;
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let run = format!(
        "target/perf/runs/case-retention-{:032x}",
        rand::random::<u128>()
    );
    let output = artifact::create_run_dir(&root, Some(Path::new(&run)), "case-retention")?;
    let mut samples = Vec::new();
    for layout in [
        Layout::Sequential,
        Layout::PerFile,
        Layout::CopyOnWrite,
        Layout::AppendOnly,
    ] {
        args.layout = layout;
        for kind in [
            Change::Append,
            Change::Edit,
            Change::MiddleInserts,
            Change::Delete,
        ] {
            eprintln!("Checking {layout:?} {kind:?}");
            samples.push(replay(&output, &args, kind, false)?);
            if matches!(layout, Layout::AppendOnly) {
                samples.push(replay(&output, &args, kind, true)?);
            }
        }
    }
    let mut source = blake3::Hasher::new();
    for file in [
        include_bytes!("../../case_storage.rs").as_slice(),
        include_bytes!("../append_only.rs"),
        include_bytes!("../alignment.rs"),
        include_bytes!("retention.rs"),
    ] {
        source.update(file);
    }
    let path = output.join("case-retention.json");
    artifact::atomic_json(
        &path,
        &json!({"schema":"case-retention/v1","seed":SEED,"cases":args.cases,
        "padding":args.payload,"files":10,"publications":args.publications,"pins":[0,args.publications/2],
        "delta_limit":DELTA_LIMIT,"benchmark_blake3":source.finalize().to_hex().to_string(),
        "debug_assertions":cfg!(debug_assertions),"samples":samples}),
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
    fn prune_rejects_invalid_inventory_before_deleting_anything() -> Result<()> {
        let root = tempfile::tempdir()?;
        let dir = root.path();
        let key = blake3::hash(b"pin").to_hex().to_string();
        let object = dir.join(&key);
        let objects = Objects::from([(key, 3)]);
        let empty = Objects::new();
        assert!(release(dir, &objects, &empty).is_err());
        fs::write(&object, b"bad")?;
        assert!(release(dir, &objects, &empty).is_err());
        assert_eq!(fs::read(&object)?, b"bad");
        fs::write(&object, b"pin")?;
        let unknown = dir.join("unexpected");
        fs::write(&unknown, b"extra")?;
        assert!(release(dir, &objects, &empty).is_err());
        assert!(unknown.exists() && object.exists());
        fs::remove_file(unknown)?;
        let missing = Objects::from([("missing".into(), 3)]);
        assert!(release(dir, &objects, &missing).is_err());
        assert_eq!(release(dir, &objects, &objects)?["deleted"], 0);
        assert_eq!(release(dir, &objects, &empty)?["reclaimed_bytes"], 3);
        assert!(!object.exists());
        Ok(())
    }

    #[test]
    fn historical_pins_survive_compaction_and_release_shared_pages_once() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut args = Args {
            layout: Layout::AppendOnly,
            cases: 100,
            payload: 8,
            publications: 24,
        };
        let log = replay(root.path(), &args, Change::MiddleInserts, true)?;
        assert_eq!(log["compactions"], 3);
        let phases = &log["phases"];
        // The halfway pin owns the step-eight page and four later deltas.
        // The original pin adds one more page. Nine files never changed.
        assert_eq!(phases["latest_with_pins"]["objects"], 16);
        assert_eq!(phases["latest"]["objects"], 10);
        assert_eq!(phases["latest"]["deleted"], 6);
        assert_eq!(phases["empty"]["bytes"], 0);
        let raw = replay(root.path(), &args, Change::MiddleInserts, false)?;
        assert_eq!(raw["phases"]["latest"]["objects"], 34);
        assert_eq!(raw["phases"]["latest"]["deleted"], 0);
        args.layout = Layout::CopyOnWrite;
        let pages = replay(root.path(), &args, Change::MiddleInserts, false)?;
        assert_eq!(pages["phases"]["all"]["objects"], 34);
        assert_eq!(pages["phases"]["ten_with_pins"]["objects"], 21);
        assert_eq!(pages["phases"]["empty"]["objects"], 0);
        assert_eq!(fs::read_dir(root.path())?.count(), 0);
        Ok(())
    }
}
