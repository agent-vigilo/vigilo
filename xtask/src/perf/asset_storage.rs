//! Local asset preparation benchmarks. The parent generates deterministic files
//! and an independent one-shot digest oracle. Each child resolves repeated paths,
//! hashes bounded reads and verifies a second pass from source or local staging.
//! The parent owns cleanup on timeout and publishes only exact, complete trials.
//! No dataset catalog, database, object service or media decoder is involved.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    fs::{
        self,
        File,
    },
    io::{
        Read,
        Seek,
        Write,
    },
    path::Path,
    time::{
        Duration,
        Instant,
    },
};

use anyhow::{
    Result,
    ensure,
};
use clap::ValueEnum;
use serde::{
    Deserialize,
    Serialize,
};
use serde_json::json;

use super::{
    EXIT_PASS,
    artifact,
    process,
};

const MIB: usize = 1024 * 1024;
const BUFFER: usize = MIB / 4;
const STAGING_LIMIT: u64 = 256 * MIB as u64;
const ROUNDS: usize = 4;

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Fixture {
    Shared,
    Duplicates,
    Small,
    Large,
    Full,
}

#[derive(Clone, Copy, Debug, Serialize)]
struct Shape {
    references: usize,
    paths: usize,
    contents: usize,
    bytes: usize,
}

impl Fixture {
    fn shape(self) -> Shape {
        let (references, paths, contents, bytes) = match self {
            Self::Shared => (4096, 1, 1, 4 * MIB),
            Self::Duplicates => (4096, 4096, 1, 64 * 1024),
            Self::Small => (4096, 4096, 4096, 64 * 1024),
            Self::Large => (64, 64, 64, 4 * MIB),
            Self::Full => (1024, 1024, 1024, 4 * MIB),
        };
        Shape {
            references,
            paths,
            contents,
            bytes,
        }
    }
}

#[derive(Debug, clap::Args)]
pub(super) struct Trial {
    /// Select the source size, path count and duplicate distribution.
    #[arg(long, value_enum)]
    fixture: Fixture,
    /// Verify a temporary snapshot instead of reopening the source paths.
    #[arg(long)]
    stage: bool,
}

type Digest = [u8; 32];

/// Bind each occurrence in order, including repeated uses of the same path.
fn bind(hash: &mut blake3::Hasher, path: usize, digest: &Digest) {
    hash.update(&(path as u64).to_le_bytes());
    hash.update(digest);
}

fn generate(dir: &Path, shape: Shape) -> Result<String> {
    let mut bytes = vec![0; shape.bytes];
    let mut expected = blake3::Hasher::new();
    let mut digests = Vec::new();
    for path in 0..shape.paths {
        let mut seed = blake3::Hasher::new();
        seed.update(b"vigilo/asset-fixture/v1");
        seed.update(&((path % shape.contents) as u64).to_le_bytes());
        seed.finalize_xof().fill(&mut bytes);
        fs::write(dir.join(format!("{path}.asset")), &bytes)?;
        digests.push(*blake3::hash(&bytes).as_bytes());
    }
    for i in 0..shape.references {
        let path = i % shape.paths;
        bind(&mut expected, path, &digests[path]);
    }
    Ok(expected.finalize().to_hex().to_string())
}

#[derive(Default, Serialize, Deserialize)]
struct Phase {
    wall_ns: u64,
    hash_ns: u64,
    read_bytes: u64,
    storage_read_bytes: Option<u64>,
    written_bytes: u64,
    source_opens: usize,
}

/// Separate logical reads from Linux storage traffic. A cache hint alone
/// cannot establish whether a source read reached the storage layer.
fn storage_reads() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        fs::read_to_string("/proc/self/io")
            .ok()?
            .lines()
            .find_map(|line| line.strip_prefix("read_bytes: ")?.parse().ok())
    }
    #[cfg(not(target_os = "linux"))]
    None
}

/// Only the parent can request eviction, and only for its generated files.
#[cfg(target_os = "linux")]
fn evict_sources(dir: &Path, shape: Shape) -> Result<()> {
    use std::os::fd::AsRawFd;
    for path in 0..shape.paths {
        let file = File::open(dir.join(format!("{path}.asset")))?;
        file.sync_data()?;
        // SAFETY: the live file owns this descriptor for the duration of the call.
        let status =
            unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        if status != 0 {
            return Err(std::io::Error::from_raw_os_error(status).into());
        }
    }
    Ok(())
}

fn digest(
    reader: &mut File,
    size: usize,
    buffer: &mut [u8],
    mut out: Option<&mut File>,
    phase: &mut Phase,
) -> Result<Digest> {
    let mut remaining = size;
    let mut hash = blake3::Hasher::new();
    while remaining > 0 {
        let n = remaining.min(buffer.len());
        reader.read_exact(&mut buffer[..n])?;
        phase.read_bytes += n as u64;
        let start = Instant::now();
        hash.update(&buffer[..n]);
        phase.hash_ns += start.elapsed().as_nanos() as u64;
        if let Some(file) = out.as_mut() {
            file.write_all(&buffer[..n])?;
            phase.written_bytes += n as u64;
        }
        remaining -= n;
    }
    let start = Instant::now();
    let result = *hash.finalize().as_bytes();
    phase.hash_ns += start.elapsed().as_nanos() as u64;
    Ok(result)
}

fn source(dir: &Path, path: usize, size: usize, phase: &mut Phase) -> Result<File> {
    let file = File::open(dir.join(format!("{path}.asset")))?;
    phase.source_opens += 1;
    let meta = file.metadata()?;
    ensure!(
        meta.is_file() && meta.len() == size as u64,
        "asset size changed"
    );
    Ok(file)
}

#[derive(Serialize, Deserialize)]
struct Sample {
    bindings: String,
    distinct: usize,
    prepare: Phase,
    verify: Phase,
}

/// The staged variant snapshots each distinct path into a single private file.
/// Source revalidation instead reopens each path and rejects changed bytes.
fn measure(dir: &Path, shape: Shape, stage: bool) -> Result<Sample> {
    ensure!(
        !stage || shape.paths as u64 * shape.bytes as u64 <= STAGING_LIMIT,
        "staging budget exceeded"
    );
    let mut prepare = Phase::default();
    let mut verify = Phase::default();
    let before = storage_reads();
    let start = Instant::now();
    let mut scratch = stage.then(|| tempfile::tempfile_in(dir)).transpose()?;
    let mut buffer = vec![0; BUFFER];
    let mut paths = BTreeMap::new();
    let mut unique = BTreeSet::new();
    let mut bindings = blake3::Hasher::new();
    for i in 0..shape.references {
        let path = i % shape.paths;
        if let std::collections::btree_map::Entry::Vacant(entry) = paths.entry(path) {
            let mut file = source(dir, path, shape.bytes, &mut prepare)?;
            let hash = digest(
                &mut file,
                shape.bytes,
                &mut buffer,
                scratch.as_mut(),
                &mut prepare,
            )?;
            unique.insert(hash);
            entry.insert(hash);
        }
        bind(&mut bindings, path, &paths[&path]);
    }
    let bindings = bindings.finalize().to_hex().to_string();
    prepare.wall_ns = start.elapsed().as_nanos().try_into()?;
    let middle = storage_reads();
    prepare.storage_read_bytes = middle.zip(before).and_then(|(a, b)| a.checked_sub(b));
    let start = Instant::now();
    if let Some(file) = &mut scratch {
        ensure!(
            file.metadata()?.len() == prepare.written_bytes,
            "invalid snapshot length"
        );
        file.rewind()?;
    }
    for (path, expected) in paths {
        let actual = match &mut scratch {
            Some(file) => digest(file, shape.bytes, &mut buffer, None, &mut verify)?,
            None => digest(
                &mut source(dir, path, shape.bytes, &mut verify)?,
                shape.bytes,
                &mut buffer,
                None,
                &mut verify,
            )?,
        };
        ensure!(expected == actual, "asset changed on second pass");
    }
    verify.wall_ns = start.elapsed().as_nanos().try_into()?;
    verify.storage_read_bytes = storage_reads()
        .zip(middle)
        .and_then(|(a, b)| a.checked_sub(b));
    Ok(Sample {
        bindings,
        distinct: unique.len(),
        prepare,
        verify,
    })
}

impl Sample {
    fn check(&self, shape: Shape, stage: bool, expected: &str) -> Result<()> {
        let bytes = shape.paths as u64 * shape.bytes as u64;
        ensure!(
            self.bindings == expected && self.distinct == shape.contents,
            "asset identity mismatch"
        );
        ensure!(
            self.prepare.source_opens == shape.paths
                && self.verify.source_opens == if stage { 0 } else { shape.paths }
                && self.prepare.read_bytes == bytes
                && self.verify.read_bytes == bytes
                && self.prepare.written_bytes == if stage { bytes } else { 0 }
                && self.verify.written_bytes == 0,
            "invalid asset I/O totals"
        );
        Ok(())
    }
}

pub(super) fn trial(args: Trial) -> Result<u8> {
    let sample = measure(Path::new("."), args.fixture.shape(), args.stage)?;
    #[cfg(target_os = "linux")]
    let rss = process::linux_peak_rss_bytes(std::process::id());
    #[cfg(not(target_os = "linux"))]
    let rss: Option<u64> = None;
    println!("{}", serde_json::to_string(&(sample, rss))?);
    Ok(EXIT_PASS)
}

fn campaign(dir: &Path, fixture: Fixture, samples: &mut Vec<serde_json::Value>) -> Result<()> {
    let shape = fixture.shape();
    let expected = generate(dir, shape)?;
    let name = fixture.to_possible_value().unwrap().get_name().to_owned();
    // Discard an oracle run per strategy before accepting any measurements.
    for round in 0..=ROUNDS {
        for alternate in [round % 2 == 1, round % 2 == 0] {
            let evict = alternate && matches!(fixture, Fixture::Full);
            let stage = alternate && !evict;
            if evict {
                #[cfg(target_os = "linux")]
                evict_sources(dir, shape)?;
                #[cfg(not(target_os = "linux"))]
                continue;
            }
            let mut args = vec![
                "perf".into(),
                "asset-storage-trial".into(),
                "--fixture".into(),
                name.clone(),
            ];
            if stage {
                args.push("--stage".into());
            }
            let out = process::execute(&process::ProcessSpec {
                program: &std::env::current_exe()?,
                args: &args,
                current_dir: Some(dir),
                env: &[],
                timeout: Duration::from_secs(180),
                stdout_limit: 8192,
                stderr_limit: 8192,
            })?;
            ensure!(
                !out.timed_out && out.exit_code == Some(0) && !out.stdout.truncated,
                "asset trial failed: {}",
                String::from_utf8_lossy(&out.stderr.data)
            );
            let (sample, rss): (Sample, Option<u64>) = serde_json::from_slice(&out.stdout.data)?;
            sample.check(shape, stage, &expected)?;
            if round > 0 {
                samples.push(json!({"fixture":name,"shape":shape,"stage":stage,"round":round,
                    "evict":evict,"peak_rss_bytes":rss.or(out.peak_rss_bytes),"cpu_ns":out.cpu_time_ns,"collector":out.resource_source,"sample":sample}));
            }
        }
    }
    Ok(())
}

pub(super) fn execute() -> Result<u8> {
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let output = artifact::create_run_dir(&root, None, "asset-storage")?;
    let mut samples = Vec::new();
    for fixture in Fixture::value_variants() {
        let scratch = tempfile::tempdir_in(&output)?;
        let result = campaign(scratch.path(), *fixture, &mut samples);
        scratch.close()?;
        result?;
    }
    let path = output.join("asset-storage.json");
    let mut hash = blake3::Hasher::new();
    hash.update(include_bytes!("asset_storage.rs"));
    hash.update(include_bytes!("process.rs"));
    artifact::atomic_json(
        &path,
        &json!({"schema":"asset-storage/v1","rounds":ROUNDS,"buffer_bytes":BUFFER,
        "staging_limit":STAGING_LIMIT,"benchmark_blake3":hash.finalize().to_hex().to_string(),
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
    fn asset_storage_reuses_paths_and_checks_distinct_contents() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let shape = Shape {
            references: 12,
            paths: 4,
            contents: 2,
            bytes: BUFFER + 1,
        };
        let expected = generate(dir.path(), shape)?;
        for stage in [false, true] {
            let mut result = measure(dir.path(), shape, stage)?;
            result.check(shape, stage, &expected)?;
            assert!(result.check(shape, !stage, &expected).is_err());
            result.verify.read_bytes -= 1;
            assert!(result.check(shape, stage, &expected).is_err());
            assert_eq!(fs::read_dir(dir.path())?.count(), shape.paths);
        }
        Ok(())
    }

    #[test]
    fn asset_storage_rejects_changed_missing_and_truncated_files() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let shape = Shape {
            references: 1,
            paths: 1,
            contents: 1,
            bytes: 11,
        };
        let expected = generate(dir.path(), shape)?;
        let path = dir.path().join("0.asset");
        fs::write(&path, [1; 11])?;
        let changed = measure(dir.path(), shape, false)?;
        assert!(changed.check(shape, false, &expected).is_err());
        fs::write(&path, [1; 10])?;
        assert!(measure(dir.path(), shape, true).is_err());
        fs::remove_file(path)?;
        assert!(measure(dir.path(), shape, false).is_err());
        Ok(())
    }

    #[test]
    fn asset_storage_refuses_unbounded_staging_before_opening_sources() {
        let error = measure(Path::new("."), Fixture::Full.shape(), true)
            .err()
            .unwrap();
        assert!(error.to_string().contains("staging budget exceeded"));
    }
}
