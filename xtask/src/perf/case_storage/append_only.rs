//! Append immutable per-file revisions and deletion markers. The in-memory
//! publication order maps each live case to one record. Replay the stored
//! log independently before accepting a snapshot. Compact only the affected
//! files, keeping the original and pre-compaction objects until verified.

use super::{
    alignment::{
        Traffic,
        fetch,
    },
    *,
};

mod retention;
pub(in crate::perf) use retention::case_retention;

const DELTA_LIMIT: usize = 8;

#[derive(Clone, Copy)]
struct Slot {
    case: Case,
    object: usize,
    offset: usize,
}

#[derive(Clone, Default)]
pub(super) struct Log {
    key: usize,
    objects: Vec<Segment>,
    live: Vec<Slot>,
    deltas: usize,
}

pub(super) type Snapshot = Vec<Log>;

fn store(dir: &Path, bytes: &[u8], count: usize, sample: &mut Sample) -> Result<Segment> {
    ensure!(bytes.len() <= MAX_BYTES, "oversize log object");
    let digest = blake3::hash(bytes).to_hex().to_string();
    let path = dir.join(&digest);
    if !path.try_exists()? {
        fs::write(path, bytes)?;
        sample.written += 1;
        sample.written_bytes += bytes.len();
    }
    Ok(Segment {
        global: 0,
        local: 0,
        count,
        digest,
        size: bytes.len(),
    })
}

impl Log {
    /// Unchanged cases keep their original record, even after reordering.
    /// A move across files deletes in one log and appends in the other.
    fn publish(
        &mut self,
        dir: &Path,
        file: &SourceFile,
        padding: &str,
        sample: &mut Sample,
    ) -> Result<()> {
        let mut previous: BTreeMap<_, _> = self.live.iter().map(|s| (s.case.id, *s)).collect();
        let base = self.objects.is_empty();
        let start = self.objects.len();
        let mut changed = Vec::new();
        self.live.clear();
        for &case in &file.cases {
            let slot = match previous.remove(&case.id) {
                Some(old) if old.case == case => old,
                _ => {
                    let i = changed.len();
                    changed.push(case);
                    Slot {
                        case,
                        object: start + i / WIDTH,
                        offset: i % WIDTH,
                    }
                }
            };
            self.live.push(slot);
        }
        for group in changed.chunks(WIDTH) {
            self.objects.push(store(
                dir,
                &encode(0, group, padding)?,
                group.len(),
                sample,
            )?);
        }
        for removed in previous.values() {
            let id = stable_uuid(&format!("case-storage:{}", removed.case.id));
            let bytes = serde_json::to_vec(&json!({"delete":id,"revision":removed.case.revision}))?;
            self.objects.push(store(dir, &bytes, 0, sample)?);
        }
        if !base {
            self.deltas += self.objects.len() - start;
        }
        Ok(())
    }

    pub(super) fn locations(&self) -> impl Iterator<Item = (&Segment, usize)> {
        self.live
            .iter()
            .map(|s| (&self.objects[s.object], s.offset))
    }
}

/// Rebuild latest membership from disk without trusting the live record index.
pub(super) fn verify_log(dir: &Path, logs: &Snapshot, files: &Files, padding: &str) -> Result<()> {
    ensure!(logs.len() == files.len(), "file count mismatch");
    let mut seen = BTreeSet::new();
    for (log, file) in logs.iter().zip(files) {
        ensure!(
            log.key == file.key && log.live.len() == file.cases.len(),
            "incorrect file binding"
        );
        let mut latest = BTreeMap::new();
        for (object, segment) in log.objects.iter().enumerate() {
            let bytes = read(dir, segment)?;
            if segment.count == 0 {
                let marker: Value = serde_json::from_slice(&bytes)?;
                let id = marker["delete"].as_str().context("invalid deletion")?;
                let (_, _, revision, _) = latest.remove(id).context("unknown deletion")?;
                ensure!(
                    marker == json!({"delete":id,"revision":revision}),
                    "stale deletion"
                );
            } else {
                for (offset, record) in decode(segment, &bytes)?.into_iter().enumerate() {
                    let src = &record["source"];
                    let id = src["id"].as_str().context("missing identity")?;
                    let revision = src["input"]["revision"]
                        .as_u64()
                        .context("missing revision")?;
                    latest.insert(
                        id.to_owned(),
                        (
                            object,
                            offset,
                            revision,
                            blake3::hash(&serde_json::to_vec(src)?),
                        ),
                    );
                }
            }
        }
        for (slot, case) in log.live.iter().zip(&file.cases) {
            ensure!(seen.insert(case.id), "duplicate live case");
            let src = case.source(padding);
            let id = src["id"].as_str().context("missing case ID")?;
            let (object, offset, _, digest) = latest.remove(id).context("missing live case")?;
            ensure!(
                slot.case == *case
                    && (slot.object, slot.offset) == (object, offset)
                    && digest == blake3::hash(&serde_json::to_vec(&src)?),
                "incorrect revision or order"
            );
        }
        ensure!(latest.is_empty(), "unmarked deletion");
    }
    Ok(())
}

fn measure(
    dir: &Path,
    logs: &Snapshot,
    files: &Files,
    padding: &str,
    sample: &mut Sample,
    timed: bool,
) -> Result<Value> {
    sample.segments = logs.iter().map(|l| l.objects.len()).sum();
    sample.bytes = logs.iter().flat_map(|l| &l.objects).map(|s| s.size).sum();
    let locations: Vec<_> = logs.iter().flat_map(Log::locations).collect();
    let result = alignment::compare(dir, &locations, files, padding, timed)?;
    sample.cold_scan_reads = result["fixed"]["segment_reads"]
        .as_u64()
        .context("missing read count")?
        .try_into()?;
    sample.cold_scan_bytes = result["fixed"]["bytes"]
        .as_u64()
        .context("missing byte count")?
        .try_into()?;
    Ok(result)
}

/// Build replacement objects from verified storage reads, never from the
/// authored fixture. The old snapshot stays readable until cutover.
fn compact(dir: &Path, log: &Log, traffic: &mut Traffic, writes: &mut Sample) -> Result<Log> {
    let mut next = Log {
        key: log.key,
        ..Log::default()
    };
    let mut locations = log.locations();
    for slots in log.live.chunks(WIDTH) {
        let group: Vec<_> = locations.by_ref().take(WIDTH).collect();
        let (sources, _, _) = fetch(dir, &group, traffic, false)?;
        let bytes = encode_sources(0, sources.into_iter())?;
        let object = next.objects.len();
        next.objects.push(store(dir, &bytes, slots.len(), writes)?);
        next.live
            .extend(slots.iter().enumerate().map(|(offset, s)| Slot {
                case: s.case,
                object,
                offset,
            }));
    }
    Ok(next)
}

fn inventory(logs: &Snapshot) -> BTreeMap<&str, usize> {
    logs.iter()
        .flat_map(|l| &l.objects)
        .map(|s| (s.digest.as_str(), s.size))
        .collect()
}

fn maintenance(
    dir: &Path,
    logs: &mut Snapshot,
    pinned: &Snapshot,
    files: &Files,
    padding: &str,
) -> Result<Value> {
    let mut writes = Sample::default();
    let mut traffic = Traffic::default();
    let mut next = Vec::new();
    let started = Instant::now();
    for log in logs.iter() {
        next.push(if log.deltas >= DELTA_LIMIT {
            compact(dir, log, &mut traffic, &mut writes)?
        } else {
            log.clone()
        });
    }
    let build_us = started.elapsed().as_micros() as u64;
    verify_log(dir, &next, files, padding)?;
    verify_log(dir, logs, files, padding)?;
    let mut retained = inventory(pinned);
    retained.extend(inventory(&next));
    let cleanup = Instant::now();
    let mut reclaimed = 0;
    let mut removed = 0;
    for (digest, size) in inventory(logs) {
        if !retained.contains_key(digest) {
            fs::remove_file(dir.join(digest))?;
            reclaimed += size;
            removed += 1;
        }
    }
    let cleanup_us = cleanup.elapsed().as_micros() as u64;
    let retained_bytes = retained.values().sum::<usize>();
    *logs = next;
    Ok(
        json!({"build_us":build_us,"cleanup_us":cleanup_us,"read":traffic,
        "written":writes.written,"written_bytes":writes.written_bytes,
        "peak_bytes":retained_bytes+reclaimed,"retained_bytes":retained_bytes,
        "removed":removed,"reclaimed_bytes":reclaimed}),
    )
}

fn publish_logs(dir: &Path, logs: &mut Snapshot, files: &Files, padding: &str) -> Result<Sample> {
    let sample = write_logs(dir, logs, files, padding)?;
    verify_log(dir, logs, files, padding)?;
    Ok(sample)
}

/// The resource benchmark verifies the completed log outside its write timer.
pub(super) fn write_logs(
    dir: &Path,
    logs: &mut Snapshot,
    files: &Files,
    padding: &str,
) -> Result<Sample> {
    let started = Instant::now();
    let mut sample = Sample::default();
    let mut keys = BTreeSet::new();
    for file in files {
        ensure!(keys.insert(file.key), "duplicate file key");
        if !logs.iter().any(|l| l.key == file.key) {
            logs.push(Log {
                key: file.key,
                ..Log::default()
            });
        }
    }
    ensure!(keys.len() == logs.len(), "missing source file");
    logs.sort_by_key(|l| files.iter().position(|f| f.key == l.key));
    for (log, file) in logs.iter_mut().zip(files) {
        log.publish(dir, file, padding, &mut sample)?;
    }
    sample.publish_us = started.elapsed().as_micros().try_into()?;
    Ok(sample)
}

pub(super) fn history(
    root: &Path,
    args: &Args,
    shape: Shape,
    kind: Change,
    checkpoint: &mut Checkpoint<'_>,
) -> Result<Vec<Value>> {
    let scratch = tempfile::tempdir_in(root)?;
    let dir = scratch.path();
    let padding = "x".repeat(args.payload);
    let base = initial(shape, args.cases);
    let mut logs = Vec::new();
    let mut fresh = publish_logs(dir, &mut logs, &base, &padding)?;
    let comparison = measure(dir, &logs, &base, &padding, &mut fresh, false)?;
    let pinned = logs.clone();
    let mut rows = vec![
        json!({"shape":shape,"history":kind,"change":Change::Fresh,"step":0,"sample":fresh,
        "alignment":comparison,"delta_limit":DELTA_LIMIT}),
    ];
    let mut files = base.clone();
    let steps = kind.steps(args);
    for step in 1..=steps {
        change(&mut files, kind, args.cases, step);
        let mut sample = publish_logs(dir, &mut logs, &files, &padding)?;
        let mut row = json!({"shape":shape,"history":kind,"change":kind,"step":step});
        let trigger = logs.iter().any(|log| log.deltas >= DELTA_LIMIT);
        if trigger {
            let mut before = Sample::default();
            row["before_alignment"] = measure(dir, &logs, &files, &padding, &mut before, true)?;
            row["before"] = row["before_alignment"]["fixed"].clone();
            row["maintenance"] = maintenance(dir, &mut logs, &pinned, &files, &padding)?;
        }
        let reads = measure(
            dir,
            &logs,
            &files,
            &padding,
            &mut sample,
            trigger || kind.checkpoint(step, steps),
        )?;
        if kind.checkpoint(step, steps) {
            let locations: Vec<_> = logs.iter().flat_map(Log::locations).collect();
            checkpoint(step, dir, &files, &locations)?;
        }
        if trigger || kind.checkpoint(step, steps) {
            row["reads"] = reads["fixed"].clone();
        }
        row["alignment"] = reads;
        row["sample"] = serde_json::to_value(sample)?;
        rows.push(row);
    }
    verify_log(dir, &pinned, &base, &padding)?;
    verify_log(dir, &logs, &files, &padding)?;
    scratch.close()?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tombstones_exclude_deleted_cases_and_replay_rejects_stale_bindings() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut files = initial(Shape::Single, 101);
        let mut logs = Vec::new();
        publish_logs(dir.path(), &mut logs, &files, "")?;
        let base = files.clone();
        let pinned = logs.clone();
        change(&mut files, Change::Delete, 101, 1);
        let sample = publish_logs(dir.path(), &mut logs, &files, "")?;
        assert_eq!(sample.written, 1);
        let marker = logs[0].objects.pop().unwrap();
        assert!(verify_log(dir.path(), &logs, &files, "").is_err());
        logs[0].objects.push(marker);
        let mut traffic = Traffic::default();
        let compacted = compact(dir.path(), &logs[0], &mut traffic, &mut Sample::default())?;
        verify_log(dir.path(), &vec![compacted], &files, "")?;
        verify_log(dir.path(), &pinned, &base, "")?;
        change(&mut files, Change::Edit, 100, 1);
        publish_logs(dir.path(), &mut logs, &files, "")?;
        logs[0].live[(SEED + 7919) % 100].object = 0;
        assert!(verify_log(dir.path(), &logs, &files, "").is_err());
        Ok(())
    }

    #[test]
    fn compaction_reduces_fanout_and_keeps_pinned_records() -> Result<()> {
        let root = tempfile::tempdir()?;
        let args = Args {
            layout: Layout::AppendOnly,
            cases: 100,
            payload: 32,
            publications: DELTA_LIMIT + 1,
        };
        let rows = history(
            root.path(),
            &args,
            Shape::Single,
            Change::Edit,
            &mut |_, _, _, _| Ok(()),
        )?;
        assert!(rows[DELTA_LIMIT - 1].get("maintenance").is_none());
        let row = &rows[DELTA_LIMIT];
        assert_eq!(row["before"]["segment_reads"], DELTA_LIMIT + 1);
        assert_eq!(row["reads"]["segment_reads"], 1);
        let m = &row["maintenance"];
        assert_eq!(m["written"], 1);
        assert_eq!(m["removed"], DELTA_LIMIT);
        assert_eq!(
            m["peak_bytes"].as_u64().unwrap(),
            m["reclaimed_bytes"].as_u64().unwrap() + m["retained_bytes"].as_u64().unwrap()
        );
        assert_eq!(rows[DELTA_LIMIT + 1]["sample"]["cold_scan_reads"], 2);
        assert_eq!(fs::read_dir(root.path())?.count(), 0);
        Ok(())
    }

    #[test]
    fn unreadable_source_prevents_compaction_and_keeps_the_log() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let files = initial(Shape::Single, 100);
        let mut logs = Vec::new();
        publish_logs(dir.path(), &mut logs, &files, "")?;
        logs[0].deltas = DELTA_LIMIT;
        let pinned = logs.clone();
        let path = dir.path().join(&logs[0].objects[0].digest);
        fs::write(&path, b"bad")?;
        assert!(maintenance(dir.path(), &mut logs, &pinned, &files, "").is_err());
        assert!(path.exists());
        assert_eq!(logs[0].deltas, DELTA_LIMIT);
        Ok(())
    }
}
