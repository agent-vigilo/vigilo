//! Isolated worker reads against pinned publication bindings. The parent
//! prepares real Ceph packs, pins a root in a disposable control placement
//! and checks the ordered digest of every selected case and asset. Each
//! child processes bounded chunks without sharing payloads across chunks.

use std::{
    thread,
    time::Duration,
};

use super::*;
use crate::perf::{
    process,
    storage::PARALLEL,
};

const WIDTH: usize = 100;
const CHUNKS: usize = 8;
const COUNT: usize = WIDTH * CHUNKS;
const CASE_BYTES: usize = WIDTH * 1024;

#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
enum Selection {
    None,
    Dense,
    Sparse,
    Edited,
}

impl Selection {
    fn wants(self, id: usize) -> bool {
        match self {
            Self::None => false,
            Self::Sparse => id.is_multiple_of(16),
            Self::Dense | Self::Edited => true,
        }
    }
}

#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
enum Policy {
    Whole,
    Ranges,
}

#[derive(Clone, Serialize, Deserialize)]
struct Work {
    size: usize,
    lanes: usize,
    selection: Selection,
    policy: Policy,
    pointer: Vec<u8>,
}

#[derive(clap::Args, Debug)]
pub(in crate::perf) struct Trial {
    /// Loopback Ceph gateway of the active benchmark.
    #[arg(long)]
    endpoint: String,
    /// Object namespace owned by this campaign.
    #[arg(long)]
    prefix: String,
    /// Serialized binding reference, read strategy and worker count.
    #[arg(long)]
    work: String,
}

/// A range joins adjacent members only. No coalescing across unused bytes.
struct Span<'a> {
    object: &'a Object,
    start: usize,
    end: usize,
    members: Vec<(usize, &'a Location)>,
}

fn plan(rows: &[(usize, Location)], size: usize, policy: Policy) -> Result<Vec<Span<'_>>> {
    let mut ordered: Vec<_> = rows.iter().collect();
    ordered.sort_unstable_by_key(|(_, row)| (row.pack.version, row.pack.slot, row.offset));
    let mut spans: Vec<Span<'_>> = Vec::new();
    for (id, row) in ordered {
        let end = row.offset.checked_add(size).context("member overflow")?;
        ensure!(
            end <= row.pack.bytes && row.pack.bytes <= MAX_PACK,
            "invalid asset bounds"
        );
        if let Some(last) = spans.last_mut()
            && (last.object.version, last.object.slot) == (row.pack.version, row.pack.slot)
        {
            ensure!(last.object == &row.pack, "conflicting pack identity");
            if policy == Policy::Whole || row.offset == last.end {
                last.end = last.end.max(end);
                last.members.push((*id, row));
                continue;
            }
        }
        let (start, end) = if policy == Policy::Whole {
            (0, row.pack.bytes)
        } else {
            (row.offset, end)
        };
        spans.push(Span {
            object: &row.pack,
            start,
            end,
            members: vec![(*id, row)],
        });
    }
    Ok(spans)
}

fn member(body: &[u8], start: usize, row: &Location, size: usize) -> Result<Hash> {
    let offset = row
        .offset
        .checked_sub(start)
        .context("range starts after member")?;
    let bytes = body
        .get(offset..offset.checked_add(size).context("member overflow")?)
        .context("truncated member")?;
    let hash = *blake3::hash(bytes).as_bytes();
    ensure!(hash == row.digest, "changed member");
    Ok(hash)
}

#[derive(Default, Serialize, Deserialize)]
struct Counts {
    metadata_gets: u64,
    metadata_bytes: u64,
    gets: u64,
    bytes: u64,
    members: usize,
}

impl Work {
    /// Count requests by enumerating source positions in each generation,
    /// independent of the encoded offsets and the child's read plan.
    fn expected_transfers(&self) -> (u64, u64) {
        let mut requests = 0;
        let mut bytes = 0;
        let cap = 64.min(MAX_PACK / self.size);
        for chunk in 0..CHUNKS {
            for generation in 0..=if self.selection == Selection::Edited {
                15
            } else {
                0
            } {
                let count = if generation == 0 { COUNT } else { COUNT / 16 };
                for first in (0..count).step_by(cap) {
                    let mut any = false;
                    let mut previous = false;
                    let width = cap.min(count - first);
                    for slot in first..first + width {
                        let id = if generation == 0 {
                            slot
                        } else {
                            slot * 16 + generation - 1
                        };
                        let current =
                            self.selection != Selection::Edited || generation != 0 || id % 16 == 15;
                        let selected = current && id / WIDTH == chunk && self.selection.wants(id);
                        if selected && self.policy == Policy::Ranges {
                            requests += u64::from(!previous);
                            bytes += self.size as u64;
                        }
                        previous = selected;
                        any |= selected;
                    }
                    if any && self.policy == Policy::Whole {
                        requests += 1;
                        bytes += (width * self.size) as u64;
                    }
                }
            }
        }
        (requests, bytes)
    }

    fn chunk(
        &self,
        remote: &Remote<'_>,
        chunk: usize,
        pages: &[Object],
        io: &mut Counts,
    ) -> Result<Hash> {
        let cases = remote.reader.get_fixture(
            &format!("{}/cases/{chunk}", remote.scope),
            CASE_BYTES as u64,
        )?;
        let mut digest = blake3::Hasher::new();
        digest.update(&cases);
        if self.selection == Selection::None {
            return Ok(*digest.finalize().as_bytes());
        }
        let first = chunk * WIDTH;
        let end = first + WIDTH;
        let mut rows = Vec::new();
        for (page, object) in pages
            .iter()
            .enumerate()
            .take(end.div_ceil(BINDINGS))
            .skip(first / BINDINGS)
        {
            let start = page * BINDINGS;
            let body = remote.fetch("order", object)?;
            io.metadata_gets += 1;
            io.metadata_bytes += body.len() as u64;
            let locations = decode(&body, BINDINGS)?;
            ensure!(
                locations.len() == BINDINGS.min(COUNT - start),
                "incomplete binding page"
            );
            rows.extend(
                (start..)
                    .zip(locations)
                    .filter(|(id, _)| (first..end).contains(id) && self.selection.wants(*id)),
            );
        }
        let mut verified = BTreeMap::new();
        for span in plan(&rows, self.size, self.policy)? {
            let len = span.end - span.start;
            let object = span.object;
            ensure!(
                object.version > 0 && object.version <= remote.version,
                "unavailable generation"
            );
            let body = if len == object.bytes {
                remote.fetch("packs", object)?
            } else {
                remote.reader.get_range(
                    &remote.key("packs", object),
                    object.bytes as u64,
                    span.start as u64,
                    len as u64,
                )?
            };
            io.gets += 1;
            io.bytes += len as u64;
            for (id, row) in span.members {
                ensure!(
                    verified
                        .insert(id, member(&body, span.start, row, self.size)?)
                        .is_none(),
                    "duplicate case"
                );
            }
        }
        io.members += verified.len();
        for (id, hash) in verified {
            digest.update(&(id as u64).to_le_bytes()).update(&hash);
        }
        Ok(*digest.finalize().as_bytes())
    }

    fn scan(&self, reader: &Reader) -> Result<Value> {
        ensure!(
            matches!(self.size, 4096 | 65536) && matches!(self.lanes, 1 | PARALLEL),
            "invalid worker shape"
        );
        ensure!(
            self.pointer.is_empty() == (self.selection == Selection::None),
            "wrong asset pin"
        );
        let scope = format!("workers/{}", self.size);
        let remote = Remote {
            reader,
            scope: &scope,
            version: if self.selection == Selection::Edited {
                16
            } else {
                1
            },
        };
        let start = Instant::now();
        let mut metadata = Io::default();
        let pages: Vec<Object> = if self.pointer.is_empty() {
            Vec::new()
        } else {
            let pages: Vec<Object> =
                serde_json::from_slice(&remote.root("bindings", &self.pointer, &mut metadata)?)?;
            ensure!(
                pages.len() == COUNT.div_ceil(BINDINGS),
                "wrong number of binding pages"
            );
            pages
        };
        let mut counts = Counts {
            metadata_gets: metadata.gets,
            metadata_bytes: metadata.read,
            ..Default::default()
        };
        let mut output = BTreeMap::new();
        thread::scope(|s| -> Result<()> {
            let lane = |worker| -> Result<_> {
                let mut io = Counts::default();
                let mut chunks = Vec::new();
                for chunk in (worker..CHUNKS).step_by(self.lanes) {
                    chunks.push((chunk, self.chunk(&remote, chunk, &pages, &mut io)?));
                }
                Ok((chunks, io))
            };
            let workers: Vec<_> = (0..self.lanes).map(|i| s.spawn(move || lane(i))).collect();
            for handle in workers {
                let (chunks, io) = handle
                    .join()
                    .map_err(|_| anyhow::anyhow!("worker failed"))??;
                counts.metadata_gets += io.metadata_gets;
                counts.metadata_bytes += io.metadata_bytes;
                counts.gets += io.gets;
                counts.bytes += io.bytes;
                counts.members += io.members;
                output.extend(chunks);
            }
            Ok(())
        })?;
        ensure!(output.keys().copied().eq(0..CHUNKS), "missing chunk");
        let ns = start.elapsed().as_nanos() as u64;
        Ok(json!({"ns":ns,"io":counts,"chunks":output.into_values().collect::<Vec<_>>()}))
    }
}

pub(in crate::perf) fn trial(args: Trial) -> Result<u8> {
    let work: Work = serde_json::from_str(&args.work)?;
    let reader = Reader::new(&args.endpoint, &args.prefix)?;
    let result = work.scan(&reader)?;
    #[cfg(target_os = "linux")]
    let rss = process::linux_peak_rss_bytes(std::process::id());
    #[cfg(not(target_os = "linux"))]
    let rss: Option<u64> = None;
    println!("{}", serde_json::to_string(&(result, rss))?);
    Ok(crate::perf::EXIT_PASS)
}

struct Fixture {
    size: usize,
    fresh: Vec<u8>,
    edited: Vec<u8>,
}

impl Fixture {
    /// Replace one stride at a time, leaving one original per sixteen cases.
    /// An old publication is read only after all replacements have landed.
    fn prepare(db: &mut Control, reader: &Reader, size: usize) -> Result<Self> {
        db.reset()?;
        let scope = format!("workers/{size}");
        for chunk in 0..CHUNKS {
            let bytes = source(chunk, false, CASE_BYTES);
            let key = format!("{scope}/cases/{chunk}");
            reader.put_fixture(&key, bytes.clone())?;
            ensure!(
                reader.get_fixture(&key, CASE_BYTES as u64)? == bytes,
                "bad seed chunk"
            );
            db.totals.written += CASE_BYTES as u64;
            db.totals.read += CASE_BYTES as u64;
            db.totals.puts += 1;
            db.totals.gets += 1;
        }
        let mut rows = Vec::new();
        let mut binding = Vec::new();
        let mut fresh = Vec::new();
        let mut io = Io::default();
        for version in 1..=16 {
            let remote = Remote {
                reader,
                scope: &scope,
                version,
            };
            let ids: Vec<_> = if version == 1 {
                (0..COUNT).collect()
            } else {
                (version as usize - 2..COUNT).step_by(16).collect()
            };
            let content: Vec<_> = ids
                .iter()
                .map(|id| {
                    let data = source(*id, version != 1, size);
                    (*blake3::hash(&data).as_bytes(), data)
                })
                .collect();
            let added = upload(&remote, &content, size, &mut io)?;
            if version == 1 {
                rows = added;
            } else {
                for (id, row) in ids.into_iter().zip(added) {
                    rows[id] = row;
                }
            }
            binding = bind(&remote, &binding, &rows, &mut io)?;
            if version == 1 {
                fresh = binding.clone();
            }
        }
        io.add(&mut db.totals);
        for (i, pin) in [&[][..], &fresh, &binding].into_iter().enumerate() {
            db.commit(i as i64, &[], pin, &[], false)?;
        }
        Ok(Self {
            size,
            fresh,
            edited: binding,
        })
    }

    /// Reconstruct the oracle from ordinal and edit history without loading
    /// the stored binding pages or using the worker's span planner.
    fn expected(&self, selection: Selection) -> Vec<Hash> {
        (0..CHUNKS)
            .map(|chunk| {
                let mut digest = blake3::Hasher::new();
                digest.update(&source(chunk, false, CASE_BYTES));
                for id in chunk * WIDTH..(chunk + 1) * WIDTH {
                    if selection.wants(id) {
                        let bytes = source(
                            id,
                            selection == Selection::Edited && id % 16 != 15,
                            self.size,
                        );
                        digest
                            .update(&(id as u64).to_le_bytes())
                            .update(blake3::hash(&bytes).as_bytes());
                    }
                }
                *digest.finalize().as_bytes()
            })
            .collect()
    }

    fn sample(
        &self,
        db: &mut Control,
        services: &ServiceHarness,
        work: &Work,
        expected: &[Hash],
    ) -> Result<Value> {
        let version: i64 = match work.selection {
            Selection::None => 1,
            Selection::Edited => 3,
            _ => 2,
        };
        let baseline = db.before()?;
        let row = db.db.query_one(
            "INSERT INTO worker_runs SELECT version,membership FROM publications
             WHERE version=$1 RETURNING binding",
            &[&version],
        )?;
        let sql = db.measure(baseline, None, 1, [1, 0, 0])?;
        ensure!(
            row.get::<_, &[u8]>(0) == work.pointer,
            "wrong pinned binding"
        );
        let pinned = Work {
            pointer: row.get(0),
            ..work.clone()
        };
        let (endpoint, prefix) = services.storage_location();
        let args = vec![
            "perf".into(),
            "asset-worker-trial".into(),
            "--endpoint".into(),
            endpoint.into(),
            "--prefix".into(),
            prefix.into(),
            "--work".into(),
            serde_json::to_string(&pinned)?,
        ];
        let out = process::execute(&process::ProcessSpec {
            program: &std::env::current_exe()?,
            args: &args,
            current_dir: None,
            env: &[],
            timeout: Duration::from_secs(120),
            stdout_limit: 16384,
            stderr_limit: 4096,
        })?;
        ensure!(
            out.exit_code == Some(0)
                && !out.timed_out
                && !out.stdout.truncated
                && !out.stderr.truncated,
            "worker failed: {}",
            out.stderr.text()
        );
        let (mut sample, rss): (Value, Option<u64>) = serde_json::from_slice(&out.stdout.data)?;
        ensure!(
            sample["chunks"].take() == json!(expected),
            "worker ordered replay mismatch"
        );
        let io: Counts = serde_json::from_value(sample["io"].clone())?;
        let count = match work.selection {
            Selection::None => 0,
            Selection::Sparse => COUNT / 16,
            _ => COUNT,
        };
        ensure!(
            io.members == count && (io.gets, io.bytes) == work.expected_transfers(),
            "worker asset transfer mismatch"
        );
        ensure!(
            io.metadata_gets
                == if count == 0 {
                    0
                } else {
                    1 + (0..CHUNKS)
                        .map(|i| ((i + 1) * WIDTH).div_ceil(BINDINGS) - i * WIDTH / BINDINGS)
                        .sum::<usize>() as u64
                },
            "binding request mismatch"
        );
        db.totals.gets += CHUNKS as u64 + io.gets + io.metadata_gets;
        db.totals.read += (CHUNKS * CASE_BYTES) as u64 + io.bytes + io.metadata_bytes;
        Ok(
            json!({"size":self.size,"lanes":work.lanes,"selection":work.selection,"policy":work.policy,
            "sql":sql,"ns":sample["ns"],"io":sample["io"],"peak_rss_bytes":rss.or(out.peak_rss_bytes),"cpu_ns":out.cpu_time_ns}),
        )
    }
}

fn campaign(services: &mut ServiceHarness) -> Result<Value> {
    let reader = services.storage_reader()?;
    reader.probe()?;
    let mut db = Control::new(services)?;
    db.db.batch_execute(
        "CREATE TABLE worker_runs(version bigint NOT NULL,binding bytea NOT NULL)",
    )?;
    let calibration = calibrate(services, &reader)?;
    let gap = byte_gap(&calibration)?;
    let baseline = services.storage_counters()?;
    let mut samples = Vec::new();
    for size in [4096, 65536] {
        let fixture = Fixture::prepare(&mut db, &reader, size)?;
        let mut trials = Vec::new();
        for selection in [
            Selection::None,
            Selection::Dense,
            Selection::Edited,
            Selection::Sparse,
        ] {
            let expected = fixture.expected(selection);
            let pointer = match selection {
                Selection::None => Vec::new(),
                Selection::Edited => fixture.edited.clone(),
                _ => fixture.fresh.clone(),
            };
            for lanes in [1, PARALLEL] {
                for policy in [Policy::Whole, Policy::Ranges] {
                    if selection == Selection::None && policy == Policy::Ranges {
                        continue;
                    }
                    trials.push((
                        Work {
                            selection,
                            policy,
                            size,
                            lanes,
                            pointer: pointer.clone(),
                        },
                        expected.clone(),
                    ));
                }
            }
        }
        for round in 0..=ROUNDS {
            for (work, expected) in &trials {
                let mut sample = fixture.sample(&mut db, services, work, expected)?;
                if round > 0 {
                    sample["round"] = json!(round);
                    samples.push(sample);
                }
            }
            trials.reverse();
            trials.rotate_left(2);
            eprintln!("Verified {size}-byte worker round {round}");
        }
    }
    let delta = storage_counter_delta(&services.storage_counters()?, &baseline)?;
    db.totals.check(&delta, gap)?;
    Ok(
        json!({"schema":"asset-workers/v1","samples":samples,"calibration":calibration,"gateway":delta,
        "debug_assertions":cfg!(debug_assertions),"chunks":CHUNKS,"width":WIDTH,"case_bytes":CASE_BYTES}),
    )
}

pub(in crate::perf) fn execute() -> Result<u8> {
    crate::perf::storage::asset_campaign(
        "asset-workers",
        &[
            include_bytes!("workers.rs"),
            include_bytes!("../index.rs"),
            include_bytes!("../../publication.rs"),
            include_bytes!("../../database.rs"),
            include_bytes!("../../../asset_catalog.rs"),
            include_bytes!("../../../process.rs"),
        ],
        campaign,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn location(offset: usize) -> Location {
        let bytes = b"abcdefgh";
        Location {
            digest: *blake3::hash(&bytes[offset..offset + 2]).as_bytes(),
            pack: Object::new(1, 0, bytes),
            offset,
        }
    }

    #[test]
    fn ranges_join_neighbors_but_skip_unrequested_members() {
        let rows = [(0, location(6)), (1, location(2)), (2, location(0))];
        let spans = plan(&rows, 2, Policy::Ranges).unwrap();
        assert_eq!(
            spans.iter().map(|s| (s.start, s.end)).collect::<Vec<_>>(),
            [(0, 4), (6, 8)]
        );
        let whole = plan(&rows, 2, Policy::Whole).unwrap();
        assert_eq!(whole.len(), 1);
        assert_eq!((whole[0].start, whole[0].end), (0, 8));
        assert!(plan(&rows, 3, Policy::Ranges).is_err());
        let mut other = location(2);
        other.pack.hash[0] ^= 1;
        assert!(plan(&[(0, location(0)), (1, other)], 2, Policy::Whole).is_err());
    }

    #[test]
    fn range_members_require_complete_verified_bytes() {
        let row = location(2);
        assert_eq!(member(b"cd", 2, &row, 2).unwrap(), row.digest);
        assert!(member(b"ce", 2, &row, 2).is_err());
        assert!(member(b"c", 2, &row, 2).is_err());
        assert!(member(b"cd", 3, &row, 2).is_err());
    }
}
