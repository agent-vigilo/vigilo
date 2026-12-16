//! Compare fixed and packed tasks against the same immutable Ceph objects.
//! The fixture owns the entire gateway. Each history gets its own digest
//! namespace, retaining the first checkpoint through the second. Validate
//! client accounting against gateway counters before publishing any results.

use super::{
    super::{
        service::{
            ServiceHarness,
            storage_counter_delta,
        },
        storage::Reader,
    },
    alignment::Policy,
    *,
};

pub(in crate::perf) mod workers;

const ROUNDS: usize = 4;
const STEPS: [usize; 2] = [50, 100];

#[derive(Default)]
struct Transfers {
    bytes: u64,
    durations: Vec<u64>,
}

impl Transfers {
    fn record(&mut self, start: Instant, size: usize) {
        self.durations.push(start.elapsed().as_nanos() as u64);
        self.bytes += size as u64;
    }

    fn report(self) -> Value {
        let count = self.durations.len();
        let latency = if count == 0 {
            Value::Null
        } else {
            alignment::distribution(self.durations)
        };
        json!({"requests":count,"bytes":self.bytes,"latency":latency})
    }
}

#[derive(Default)]
pub(in crate::perf) struct Totals {
    pub(in crate::perf) puts: u64,
    pub(in crate::perf) written: u64,
    pub(in crate::perf) gets: u64,
    pub(in crate::perf) read: u64,
}

impl Totals {
    pub(in crate::perf) fn check(&self, delta: &BTreeMap<String, u64>, gap: u64) -> Result<()> {
        self.check_with_deletes(delta, gap, 0)
    }

    pub(in crate::perf) fn check_with_deletes(
        &self,
        delta: &BTreeMap<String, u64>,
        gap: u64,
        deletes: u64,
    ) -> Result<()> {
        ensure!(gap <= 1, "invalid GET counter calibration");
        let reported = self
            .read
            .checked_sub(self.gets * gap)
            .context("invalid GET payload total")?;
        for (key, expected) in [
            ("put_obj_ops", self.puts),
            ("put_obj_bytes", self.written),
            ("get_obj_ops", self.gets),
            ("get_obj_bytes", reported),
            ("del_obj_ops", deletes),
        ] {
            ensure!(
                delta.get(key) == Some(&expected),
                "gateway {key} differs: expected {expected}, observed {:?}",
                delta.get(key)
            );
        }
        Ok(())
    }
}

/// Some RGW builds report one less byte per full GET. Require a known
/// convention from independent probes before accepting workload counters.
pub(in crate::perf) fn byte_gap(probes: &[(u64, u64); 2]) -> Result<u64> {
    let [(size, reported), (other, second)] = *probes;
    let gap = size
        .checked_sub(reported)
        .context("gateway overreported GET bytes")?;
    ensure!(
        gap <= 1 && other.checked_sub(second) == Some(gap),
        "inconsistent GET calibration: {probes:?}"
    );
    Ok(gap)
}

pub(in crate::perf) fn calibrate(
    services: &ServiceHarness,
    reader: &Reader,
) -> Result<[(u64, u64); 2]> {
    let mut probes = [(8, 0), (131_073, 0)];
    let mut before = services.storage_counters()?;
    for (size, reported) in &mut probes {
        let key = format!("calibrate/{size}");
        let expected = vec![0x5a; *size as usize];
        reader.put_fixture(&key, expected.clone())?;
        ensure!(
            reader.get_fixture(&key, *size)? == expected,
            "incorrect calibration body"
        );
        let after = services.storage_counters()?;
        let delta = storage_counter_delta(&after, &before)?;
        *reported = *delta
            .get("get_obj_bytes")
            .context("missing gateway GET bytes")?;
        Totals {
            puts: 1,
            written: *size,
            gets: 1,
            read: *reported,
        }
        .check(&delta, 0)?;
        before = after;
    }
    Ok(probes)
}

fn verify_object(segment: &Segment, bytes: &[u8]) -> Result<()> {
    ensure!(
        bytes.len() == segment.size && blake3::hash(bytes).to_hex().as_str() == segment.digest,
        "Ceph segment integrity mismatch"
    );
    Ok(())
}

/// Only the signed PUT is timed. The first complete scan verifies every
/// live object before either policy contributes a measured GET.
fn upload(
    dir: &Path,
    reader: &Reader,
    prefix: &str,
    locations: &[(&Segment, usize)],
    present: &mut BTreeSet<String>,
    totals: &mut Totals,
) -> Result<Value> {
    let mut puts = Transfers::default();
    for &(segment, _) in locations {
        if present.contains(&segment.digest) {
            continue;
        }
        let bytes = read(dir, segment)?;
        let key = format!("{prefix}/{}", segment.digest);
        let start = Instant::now();
        reader.put_fixture(&key, bytes)?;
        puts.record(start, segment.size);
        present.insert(segment.digest.clone());
    }
    totals.puts += puts.durations.len() as u64;
    totals.written += puts.bytes;
    Ok(puts.report())
}

struct Scan<'a> {
    reader: &'a Reader,
    prefix: &'a str,
    locations: &'a [(&'a Segment, usize)],
    files: &'a Files,
    padding: &'a str,
}

impl Scan<'_> {
    fn run(&self, policy: Policy, totals: &mut Totals) -> Result<Value> {
        let lengths = alignment::plan(policy, self.locations, self.files)?;
        let mut cases = self.files.iter().flat_map(|file| &file.cases);
        let mut rest = self.locations;
        let mut transfers = Transfers::default();
        let mut tasks = Vec::with_capacity(lengths.len());
        for width in lengths {
            let (part, next) = rest.split_at(width);
            rest = next;
            let projected = alignment::project(part)?;
            let mut actual = alignment::Traffic::default();
            let (sources, elapsed, _) =
                alignment::fetch_with(part, &mut actual, false, |segment| {
                    let key = format!("{}/{}", self.prefix, segment.digest);
                    let start = Instant::now();
                    let bytes = self.reader.get_fixture(&key, segment.size as u64)?;
                    transfers.record(start, bytes.len());
                    verify_object(segment, &bytes)?;
                    Ok(bytes)
                })?;
            ensure!(
                actual == projected && sources.len() == width,
                "unexpected task traffic or width"
            );
            for source in sources {
                ensure!(
                    Some(source) == cases.next().map(|case| case.source(self.padding)),
                    "incorrect case order or revision"
                );
            }
            tasks.push(elapsed);
        }
        ensure!(
            rest.is_empty() && cases.next().is_none(),
            "incomplete Ceph scan"
        );
        totals.gets += transfers.durations.len() as u64;
        totals.read += transfers.bytes;
        Ok(
            json!({"tasks":tasks.len(),"task_latency":alignment::distribution(tasks),"get":transfers.report()}),
        )
    }
}

fn campaign(output: &Path, args: BrowsingArgs, services: &ServiceHarness) -> Result<Value> {
    let reader = services.storage_reader()?;
    reader.probe()?;
    let probes = calibrate(services, &reader)?;
    let gap = byte_gap(&probes)?;
    eprintln!("Verified Ceph GET byte counters {probes:?}");
    let baseline = services.storage_counters()?;
    let mut totals = Totals::default();
    let mut samples = Vec::new();
    browsing::visit_histories(output, args, |layout, kind, dir, snapshots, _| {
        eprintln!("Checking Ceph {layout:?} {kind:?}");
        let config = args.storage(layout);
        let padding = "x".repeat(config.payload);
        let mut files = initial(Shape::Balanced, config.cases);
        let prefix = format!("cases/{layout:?}/{kind:?}");
        let mut present = BTreeSet::new();
        let mut previous = 0;
        for snapshot in snapshots.into_iter().filter(|s| STEPS.contains(&s.step)) {
            let step = snapshot.step;
            for i in previous + 1..=step {
                change(&mut files, kind, config.cases, i);
            }
            previous = step;
            let locations = snapshot.locations();
            let put = upload(dir, &reader, &prefix, &locations, &mut present, &mut totals)?;
            let scan = Scan {
                reader: &reader,
                prefix: &prefix,
                locations: &locations,
                files: &files,
                padding: &padding,
            };
            let verification = scan.run(Policy::Fixed, &mut totals)?;
            let mut rounds = Vec::new();
            for round in 0..ROUNDS {
                let mut order = [("fixed", Policy::Fixed), ("packed", Policy::Packed)];
                if round % 2 == 1 {
                    order.reverse();
                }
                let mut pair = json!({"first":order[0].0});
                for (name, policy) in order {
                    pair[name] = scan.run(policy, &mut totals)?;
                }
                rounds.push(pair);
            }
            samples.push(
                json!({"layout":layout,"history":kind,"step":step,"cases":locations.len(),
                "put":put,"verification_gets":verification["get"]["requests"],
                "verification_bytes":verification["get"]["bytes"],"rounds":rounds}),
            );
        }
        Ok(())
    })?;
    ensure!(
        samples.len() == 12 * STEPS.len(),
        "incomplete Ceph comparison"
    );
    let delta = storage_counter_delta(&services.storage_counters()?, &baseline)?;
    totals.check(&delta, gap)?;
    Ok(
        json!({"samples":samples,"gateway":delta,"calibration":{"payload_and_counter":probes,"gap_per_get":gap},"received_bytes":totals.read}),
    )
}

pub(in crate::perf) fn execute(args: BrowsingArgs) -> Result<u8> {
    let config = args.storage(Layout::Sequential);
    validate(&config)?;
    preflight()?;
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let id = format!("case-ceph-{:032x}", rand::random::<u128>());
    let output = artifact::create_run_dir(
        &root,
        Some(Path::new(&format!("target/perf/runs/{id}"))),
        "case-ceph",
    )?;
    let scratch = tempfile::tempdir_in(&output)?;
    let mut services = ServiceHarness::start(&root, scratch.path(), &id, "good", 256, false)?;
    let result = campaign(&output, args, &services);
    services
        .stop()
        .context("remove owned Ceph benchmark topology")?;
    scratch.close()?;
    let mut report = result?;
    let mut source = blake3::Hasher::new();
    for file in [
        include_bytes!("../case_storage.rs").as_slice(),
        include_bytes!("append_only.rs"),
        include_bytes!("alignment.rs"),
        include_bytes!("browsing.rs"),
        include_bytes!("ceph.rs"),
        include_bytes!("../storage.rs"),
        include_bytes!("../service.rs"),
    ] {
        source.update(file);
    }
    report["benchmark_blake3"] = source.finalize().to_hex().to_string().into();
    report["schema"] = "case-ceph/v1".into();
    report["fixture"] = json!({"cases":config.cases,"padding":config.payload,"files":10,"seed":SEED,
        "checkpoints":STEPS,"rounds":ROUNDS,"debug_assertions":cfg!(debug_assertions)});
    let path = output.join("case-ceph.json");
    artifact::atomic_json(&path, &report)?;
    println!(
        "{} {}",
        artifact::digest_file(&path)?,
        path.strip_prefix(&root)?.display()
    );
    Ok(EXIT_PASS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gateway_requires_exact_transfer_counts_and_bytes() -> Result<()> {
        let totals = Totals {
            gets: 3,
            read: 99,
            puts: 2,
            written: 50,
        };
        let expected = BTreeMap::from([
            ("put_obj_ops".into(), 2),
            ("put_obj_bytes".into(), 50),
            ("get_obj_ops".into(), 3),
            ("get_obj_bytes".into(), 99),
            ("del_obj_ops".into(), 0),
        ]);
        totals.check(&expected, 0)?;
        for name in expected.keys() {
            let mut wrong = expected.clone();
            *wrong.get_mut(name).unwrap() += 1;
            assert!(totals.check(&wrong, 0).is_err());
            wrong.remove(name);
            assert!(totals.check(&wrong, 0).is_err());
        }
        Ok(())
    }

    #[test]
    fn gateway_byte_convention_must_be_consistent_with_every_get() -> Result<()> {
        let totals = Totals {
            gets: 3,
            read: 99,
            ..Totals::default()
        };
        let delta = BTreeMap::from([
            ("put_obj_ops".into(), 0),
            ("put_obj_bytes".into(), 0),
            ("get_obj_ops".into(), 3),
            ("get_obj_bytes".into(), 96),
            ("del_obj_ops".into(), 0),
        ]);
        totals.check(&delta, byte_gap(&[(8, 7), (131073, 131072)])?)?;
        assert!(
            totals
                .check(&delta, byte_gap(&[(8, 8), (131073, 131073)])?)
                .is_err()
        );
        for invalid in [
            [(8, 9), (131073, 131074)],
            [(8, 7), (131073, 131073)],
            [(8, 6), (131073, 131071)],
        ] {
            assert!(byte_gap(&invalid).is_err());
        }
        Ok(())
    }

    #[test]
    fn verified_fetch_rejects_truncation_and_same_length_corruption() -> Result<()> {
        let bytes = b"case";
        let segment = Segment {
            global: 0,
            local: 0,
            count: 1,
            digest: blake3::hash(bytes).to_hex().to_string(),
            size: bytes.len(),
        };
        verify_object(&segment, bytes)?;
        assert!(verify_object(&segment, b"cas").is_err());
        assert!(verify_object(&segment, b"casa").is_err());
        assert_eq!(
            Transfers::default().report(),
            json!({"requests":0,"bytes":0,"latency":null})
        );
        Ok(())
    }
}
