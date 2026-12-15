//! Pair the immutable Ceph workload with the SQLx lifecycle fixture.
//! Only widths and ordered segment references cross into the worker test.
//! Publish timings after independently reconciling every scan and RGW totals.

use std::time::Duration;

use super::*;
use crate::perf::process::{
    self,
    ProcessSpec,
};

#[derive(Debug, Default, PartialEq, Serialize)]
struct Work {
    cases: u64,
    chunks: u64,
    reads: u64,
    bytes: u64,
}

type Plans = BTreeMap<String, BTreeMap<String, Work>>;

fn publication(
    name: &str,
    prefix: &str,
    files: &Files,
    locations: &[(&Segment, usize)],
    plans: &mut Plans,
) -> Result<Value> {
    let ids: Vec<_> = files
        .iter()
        .flat_map(|f| &f.cases)
        .map(|c| stable_uuid(&format!("case-storage:{}", c.id)))
        .collect();
    ensure!(ids.len() == locations.len(), "wrong publication length");
    let mut segments = Vec::new();
    let mut start = 0;
    for page in locations.chunk_by(|a, b| a.0.digest == b.0.digest) {
        let s = page[0].0;
        ensure!(
            s.local == 0 && s.count == page.len() && page.iter().map(|p| p.1).eq(0..s.count),
            "incomplete copy-on-write page"
        );
        segments.push(json!({"start":start,"end":start+s.count,"object":{
            "key":format!("{prefix}/{}",s.digest),"storage_alias":"cases","schema":"vigilo/case-segment/v1",
            "hash_scheme":"blake3-256","digest":s.digest,"byte_count":s.size,"revision":null
        }}));
        start += s.count;
    }
    let mut input = json!({"name":name,"ids":ids,"dataset":DATASET,"segments":segments});
    for (label, policy) in [("fixed", Policy::Fixed), ("packed", Policy::Packed)] {
        let widths = alignment::plan(policy, locations, files)?;
        let mut expected = Work {
            cases: ids.len() as u64,
            chunks: widths.len() as u64,
            ..Default::default()
        };
        for &(s, index) in locations {
            if index == 0 {
                let reads = match policy {
                    Policy::Fixed => (s.global + s.count - 1) / WIDTH - s.global / WIDTH + 1,
                    _ => 1,
                } as u64;
                expected.reads += reads;
                expected.bytes += reads * s.size as u64;
            }
        }
        plans
            .entry(name.into())
            .or_default()
            .insert(label.into(), expected);
        input[label] = json!(widths);
    }
    Ok(input)
}

fn reconcile(samples: &[Value], plans: &Plans, totals: &mut Totals) -> Result<()> {
    let mut remaining = BTreeSet::new();
    for (name, policies) in plans {
        for label in policies.keys() {
            for (round, workers) in [(0, 4), (1, 1), (1, 2), (1, 4), (2, 4), (2, 2), (2, 1)] {
                remaining.insert((name.as_str(), label.as_str(), round, workers));
            }
        }
    }
    for row in samples {
        let name = row["name"].as_str().context("missing publication")?;
        let policy = row["policy"].as_str().context("missing policy")?;
        let round = row["round"].as_u64().context("missing round")?;
        let workers = row["workers"].as_u64().context("missing workers")?;
        ensure!(
            remaining.remove(&(name, policy, round, workers)),
            "unexpected or duplicate trial"
        );
        let sample = &row["sample"];
        let parts = sample["per_worker"].as_array().context("missing timings")?;
        ensure!(parts.len() as u64 == workers, "wrong worker count");
        let mut work = Work::default();
        for part in parts {
            let chunks = part["chunks"].as_u64().context("missing chunks")?;
            ensure!(chunks > 0, "idle worker");
            work.chunks += chunks;
            work.cases += part["cases"].as_u64().context("missing cases")?;
            work.reads += part["reads"].as_u64().context("missing GETs")?;
            work.bytes += part["bytes"].as_u64().context("missing bytes")?;
        }
        ensure!(
            work == plans[name][policy],
            "unexpected worker traffic {name} {policy}: {work:?}"
        );
        totals.gets += work.reads;
        totals.read += work.bytes;
    }
    ensure!(remaining.is_empty(), "incomplete trial matrix");
    Ok(())
}

fn run(root: &Path, fixture: &Path, services: &mut ServiceHarness) -> Result<Vec<Value>> {
    let mut env = services.runtime_env();
    env.push(("DATABASE_URL".into(), services.create_database("workers")?));
    env.push(("VIGILO_CHUNK_FIXTURE".into(), fixture.display().to_string()));
    let args = [
        "test",
        "--locked",
        "-p",
        "vigilo",
        "--lib",
        "--release",
        "--jobs",
        "8",
        "--config",
        "profile.release.lto=false",
        "--config",
        "profile.release.codegen-units=16",
        "concurrent_chunk_lifecycle",
        "--",
        "--ignored",
        "--nocapture",
        "--test-threads=1",
    ]
    .map(String::from);
    let out = process::execute(&ProcessSpec {
        program: Path::new("cargo"),
        args: &args,
        current_dir: Some(root),
        env: &env,
        timeout: Duration::from_secs(5400),
        stdout_limit: 1024 * 1024,
        stderr_limit: 64 * 1024,
    })?;
    ensure!(
        out.exit_code == Some(0) && !out.timed_out && !out.stdout.truncated,
        "worker fixture failed: {}",
        String::from_utf8_lossy(&out.stderr.data)
    );
    let mut reports = std::str::from_utf8(&out.stdout.data)?
        .lines()
        .filter_map(|line| line.strip_prefix("WORKER_COST "));
    let samples = serde_json::from_str(reports.next().context("worker fixture did not run")?)?;
    ensure!(reports.next().is_none(), "duplicate worker report");
    Ok(samples)
}

fn campaign(
    root: &Path,
    dir: &Path,
    args: BrowsingArgs,
    services: &mut ServiceHarness,
) -> Result<Value> {
    let reader = services.storage_reader()?;
    reader.probe()?;
    let probes = calibrate(services, &reader)?;
    let gap = byte_gap(&probes)?;
    let baseline = services.storage_counters()?;
    let mut totals = Totals::default();
    let mut inputs = Vec::new();
    let mut plans = Plans::new();
    for kind in [Change::Append, Change::MiddleInserts] {
        eprintln!("Preparing {kind:?}");
        let config = args.storage(Layout::CopyOnWrite);
        let history = browsing::prepare(dir, args, config.layout, kind)?;
        let prefix = format!("cases/{kind:?}");
        let mut present = BTreeSet::new();
        let mut files = initial(Shape::Balanced, config.cases);
        let mut previous = 0;
        for snap in history.snapshots {
            if snap.step != 100 && !(matches!(kind, Change::MiddleInserts) && snap.step == 50) {
                continue;
            }
            for step in previous + 1..=snap.step {
                change(&mut files, kind, config.cases, step);
            }
            previous = snap.step;
            let locations = snap.locations();
            upload(
                history.dir.path(),
                &reader,
                &prefix,
                &locations,
                &mut present,
                &mut totals,
            )?;
            inputs.push(publication(
                &format!("{kind:?}-{}", snap.step),
                &prefix,
                &files,
                &locations,
                &mut plans,
            )?);
        }
        history.dir.close()?;
    }
    let path = dir.join("workers.json");
    artifact::atomic_json(&path, &inputs)?;
    eprintln!("Running paired PostgreSQL and Ceph worker trials");
    let samples = run(root, &path, services)?;
    reconcile(&samples, &plans, &mut totals)?;
    let delta = storage_counter_delta(&services.storage_counters()?, &baseline)?;
    totals.check(&delta, gap)?;
    Ok(
        json!({"plans":plans,"samples":samples,"gateway":delta,"calibration":probes,"received_bytes":totals.read}),
    )
}
pub(in crate::perf) fn execute(args: BrowsingArgs) -> Result<u8> {
    let config = args.storage(Layout::Sequential);
    validate(&config)?;
    ensure!(
        config.cases <= 10000,
        "worker fixture requires at most one chunk per shard"
    );
    preflight()?;
    let root = artifact::workspace_root()?;
    let _lease = artifact::CampaignLease::acquire(&root)?;
    let id = format!("workers-{:032x}", rand::random::<u128>());
    let output = artifact::create_run_dir(
        &root,
        Some(Path::new(&format!("target/perf/runs/{id}"))),
        "workers",
    )?;
    let scratch = tempfile::tempdir_in(&output)?;
    let mut services = ServiceHarness::start(&root, scratch.path(), &id, "good", 256, false)?;
    let result = campaign(&root, scratch.path(), args, &mut services);
    services
        .stop()
        .context("remove owned Ceph benchmark topology")?;
    scratch.close()?;
    let mut report = result?;
    let mut source = blake3::Hasher::new();
    for file in [
        include_bytes!("../../case_storage.rs").as_slice(),
        include_bytes!("../append_only.rs"),
        include_bytes!("../alignment.rs"),
        include_bytes!("../browsing.rs"),
        include_bytes!("../ceph.rs"),
        include_bytes!("workers.rs"),
        include_bytes!(
            "../../../../../vigilo/src/db/workflows/execution_processing/postgres_tests/chunk_cost.rs"
        ),
        include_bytes!(
            "../../../../../vigilo/src/db/workflows/execution_processing/postgres_tests/chunk_cost/concurrent.rs"
        ),
        include_bytes!("../../storage.rs"),
        include_bytes!("../../service.rs"),
    ] {
        source.update(file);
    }
    report["benchmark_blake3"] = source.finalize().to_hex().to_string().into();
    report["schema"] = "case-workers/v1".into();
    report["fixture"] = json!({"cases":config.cases,"padding":config.payload,"files":10,"seed":SEED,
        "workers":[1,2,4],"rounds":2,"debug_assertions":cfg!(debug_assertions)});
    let path = output.join("case-workers.json");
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
    fn reconcile_requires_complete_trials_and_exact_traffic() -> Result<()> {
        let mut plans = Plans::new();
        let mut rows = Vec::new();
        for label in ["fixed", "packed"] {
            plans.entry("test".into()).or_default().insert(
                label.into(),
                Work {
                    chunks: 4,
                    cases: 40,
                    reads: 4,
                    bytes: 400,
                },
            );
            for (round, counts) in [(0, vec![4]), (1, vec![1, 2, 4]), (2, vec![1, 2, 4])] {
                for n in counts {
                    let part = json!({"chunks":4/n,"cases":40/n,"reads":4/n,"bytes":400/n});
                    rows.push(json!({"name":"test","policy":label,"round":round,"workers":n,"sample":{"per_worker":vec![part;n]}}));
                }
            }
        }
        let mut totals = Totals::default();
        reconcile(&rows, &plans, &mut totals)?;
        assert_eq!((totals.gets, totals.read), (56, 5600));
        assert!(reconcile(&rows[1..], &plans, &mut Totals::default()).is_err());
        rows.push(rows[0].clone());
        assert!(reconcile(&rows, &plans, &mut Totals::default()).is_err());
        rows.pop();
        rows[0]["sample"]["per_worker"][0]["bytes"] = json!(99);
        assert!(reconcile(&rows, &plans, &mut Totals::default()).is_err());
        Ok(())
    }
}
