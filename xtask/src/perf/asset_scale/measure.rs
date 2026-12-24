//! Collect isolated CLI samples. Queries used for audit run after the gateway
//! and SQL snapshots. A real process stop is outside the measured resume.
use std::{
    fs,
    path::{
        Path,
        PathBuf,
    },
    thread,
    time::{
        Duration,
        Instant,
    },
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use postgres::{
    Client,
    NoTls,
};
use serde_json::{
    Value,
    json,
};
use uuid::Uuid;

use super::{
    fixture::Fixture,
    oracle::History,
};
use crate::perf::{
    case_storage::ceph::{
        byte_gap,
        calibrate,
    },
    process::{
        ProcessSpec,
        RunningProcess,
    },
    service::{
        ServiceHarness,
        statement_epoch,
        storage_counter_delta,
    },
    storage::Reader,
};

pub(super) struct Lab<'a> {
    services: &'a ServiceHarness,
    binary: PathBuf,
    env: Vec<(String, String)>,
    db: Client,
    observer: Client,
    dbid: u32,
    reader: Reader,
    gap: u64,
}

fn spec<'a>(
    binary: &'a Path,
    env: &'a [(String, String)],
    args: &'a [String],
    root: &'a Path,
) -> ProcessSpec<'a> {
    ProcessSpec {
        program: binary,
        args,
        current_dir: Some(root),
        env,
        timeout: Duration::from_secs(7200),
        stdout_limit: 65536,
        stderr_limit: 65536,
    }
}
fn start(spec: &ProcessSpec<'_>) -> Result<RunningProcess> {
    RunningProcess::spawn_with_environment(spec, true)
}

impl<'a> Lab<'a> {
    pub fn new(services: &'a mut ServiceHarness, binary: PathBuf, root: &Path) -> Result<Self> {
        let url = services.create_database("scale")?;
        let mut observer = Client::connect(&services.create_database("observer")?, NoTls)?;
        observer
            .batch_execute("CREATE EXTENSION pg_stat_statements; SET statement_timeout='30s'")?;
        let mut db = Client::connect(&url, NoTls)?;
        db.batch_execute("SET statement_timeout='30s'")?;
        let dbid = db
            .query_one(
                "SELECT oid FROM pg_database WHERE datname=current_database()",
                &[],
            )?
            .get(0);
        let mut env = services.runtime_env();
        env.push(("DATABASE_URL".into(), url));
        let scratch = root.join("scratch");
        fs::create_dir(&scratch)?;
        env.push(("TMPDIR".into(), scratch.display().to_string()));
        let args = vec![
            "-q".into(),
            "setup".into(),
            "--skip-evaluators".into(),
            "--migrations-dir".into(),
            crate::perf::artifact::workspace_root()?
                .join("vigilo/migrations")
                .display()
                .to_string(),
        ];
        let setup = spec(&binary, &env, &args, root);
        let output = start(&setup)?.wait(Duration::from_secs(180))?;
        ensure!(
            output.exit_code == Some(0),
            "setup failed: {}",
            output.stderr.text()
        );
        let reader = services.storage_reader()?;
        reader.probe()?;
        let gap = byte_gap(&calibrate(services, &reader)?)?;
        Ok(Self {
            services,
            binary,
            env,
            db,
            observer,
            dbid,
            reader,
            gap,
        })
    }

    fn args(&self, resume: Option<String>) -> Result<Vec<String>> {
        let binding = &self
            .env
            .iter()
            .find(|(k, _)| k == "VIGILO_STORAGE_CONFIG")
            .context("missing storage configuration")?
            .1;
        let mut args = vec![
            "-q".into(),
            "-f".into(),
            "json".into(),
            "--config".into(),
            "System.toml".into(),
            "dataset".into(),
        ];
        match resume {
            Some(id) => args.extend([id, "resume".into()]),
            None => args.push("upload".into()),
        }
        args.extend([
            "--input-file".into(),
            "cases.jsonl".into(),
            "--input-format".into(),
            "jsonl".into(),
            "--storage-config".into(),
            binding.clone(),
        ]);
        Ok(args)
    }

    pub fn reject(&mut self, root: &Path, reason: &str) -> Result<()> {
        let mut args = self.args(None)?;
        let id = Uuid::now_v7().to_string();
        args.extend(["--upload-id".into(), id.clone()]);
        let before = self.services.storage_counters()?;
        let result =
            start(&spec(&self.binary, &self.env, &args, root))?.wait(Duration::from_secs(600))?;
        ensure!(
            result.exit_code == Some(1)
                && !result.timed_out
                && result.stderr.text().contains(reason),
            "expected rejection for {reason}, got {}",
            result.stderr.text()
        );
        ensure!(
            self.db
                .query_opt(
                    "SELECT 1 FROM dataset_uploads WHERE id=$1::text::uuid",
                    &[&id]
                )?
                .is_none(),
            "rejected input registered"
        );
        let traffic = storage_counter_delta(&self.services.storage_counters()?, &before)?;
        ensure!(
            traffic["get_obj_ops"] == 0 && traffic["put_obj_ops"] == 0,
            "rejection touched storage"
        );
        Ok(())
    }

    fn acknowledged_groups(&mut self, id: &str) -> Result<i64> {
        Ok(self
            .db
            .query_one(
                "SELECT count(*) FROM dataset_upload_objects
             WHERE upload_id=$1::text::uuid AND kind='assets' AND acknowledged",
                &[&id],
            )?
            .get(0))
    }

    fn interrupt(&mut self, root: &Path) -> Result<(String, i64)> {
        let mut args = self.args(None)?;
        let id = Uuid::now_v7().to_string();
        args.extend(["--upload-id".into(), id.clone()]);
        let mut child = start(&spec(&self.binary, &self.env, &args, root))?;
        let deadline = Instant::now() + Duration::from_secs(180);
        loop {
            ensure!(
                Instant::now() < deadline && child.snapshot()?.running,
                "interruption missed checkpoint"
            );
            if self.acknowledged_groups(&id)? > 0 {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let result = child.stop(Duration::ZERO)?;
        ensure!(
            result.exit_code != Some(0),
            "upload completed before interruption"
        );
        let expired = self.db.execute(
            "UPDATE dataset_uploads SET leased_until=clock_timestamp()-interval '1 second'
             WHERE id=$1::text::uuid AND status='finalizing'",
            &[&id],
        )?;
        ensure!(expired == 1, "unexpected interrupted state");
        let saved = self.acknowledged_groups(&id)?;
        Ok((id, saved))
    }

    pub fn sample(
        &mut self,
        root: &Path,
        f: &Fixture,
        history: &mut History,
        label: &str,
    ) -> Result<Value> {
        let (args, saved) = if label == "resume" {
            let (id, saved) = self.interrupt(root)?;
            (self.args(Some(id))?, saved)
        } else {
            let mut args = self.args(None)?;
            if label == "restore" {
                args.extend(["--upload-id".into(), Uuid::now_v7().to_string()]);
            }
            (args, 0)
        };
        let before = self.services.storage_counters()?;
        self.observer
            .batch_execute("SELECT pg_stat_statements_reset()")?;
        let epoch = statement_epoch(&mut self.observer)?;
        let request = spec(&self.binary, &self.env, &args, root);
        let mut child = start(&request)?;
        let deadline = Instant::now() + request.timeout;
        let mut scratch = 0;
        let dir = root
            .parent()
            .context("missing campaign directory")?
            .join("scratch");
        while child.snapshot()?.running {
            ensure!(Instant::now() < deadline, "publication timed out");
            let mut total = 0;
            for item in fs::read_dir(&dir)? {
                match item?.metadata() {
                    Ok(m) => total += m.len(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                    Err(e) => return Err(e.into()),
                }
            }
            scratch = scratch.max(total);
            thread::sleep(Duration::from_millis(10));
        }
        let output = child.stop(Duration::ZERO)?;
        ensure!(
            output.exit_code == Some(0) && !output.stdout.truncated,
            "{label} failed: {}",
            output.stderr.text()
        );
        let sql = self.observer.query_one(
            "SELECT sum(calls)::bigint, sum(wal_bytes)::bigint,
                    sum(calls) FILTER (WHERE query ~* '^(BEGIN|COMMIT|ROLLBACK)')::bigint,
                    sum(rows) FILTER (WHERE query ~* '^(INSERT|DELETE|UPDATE)')::bigint
             FROM pg_stat_statements
             WHERE dbid=$1 AND query NOT LIKE '%pg_stat_statements%'",
            &[&self.dbid],
        )?;
        ensure!(
            statement_epoch(&mut self.observer)? == epoch,
            "SQL metrics reset"
        );
        let gateway = storage_counter_delta(&self.services.storage_counters()?, &before)?;
        let result: Value = serde_json::from_slice(&output.stdout.data)?;
        let reused = label == "unchanged";
        let catalog = history.verify(&mut self.db, &self.reader, f, &result, label)?;
        if reused {
            ensure!(
                gateway["put_obj_ops"] == 0 && gateway["get_obj_ops"] == 0,
                "exact reuse repeated transfers"
            );
        }
        if label == "resume" {
            ensure!(
                saved > 0 && catalog["reservations"].as_i64().is_some_and(|n| n > saved),
                "resume did not span batches"
            );
        }
        let elapsed = output.wall_time.as_secs_f64();
        let calls = sql.get::<_, i64>(0);
        let peak = output.peak_rss_bytes.context("peak memory unavailable")?;
        eprintln!(
            "Verified {label}, {} paths in {elapsed:.3}s, {calls} statements, {} PUT, {} GET",
            f.digests.len(),
            gateway["put_obj_ops"],
            gateway["get_obj_ops"]
        );
        Ok(json!({
            "scenario": label, "cases": f.count(), "paths": f.digests.len(),
            "bytes_per_path": f.bytes, "seconds": elapsed,
            "cases_per_second": f.count() as f64 / elapsed, "cpu_ns": output.cpu_time_ns,
            "peak_rss": peak, "sampled_scratch": scratch,
            "catalog": catalog, "saved_groups": saved,
            "sql": calls, "wal_bytes": sql.get::<_,i64>(1),
            "transaction_commands": sql.get::<_,Option<i64>>(2).unwrap_or(0),
            "dml_rows": sql.get::<_,Option<i64>>(3).unwrap_or(0),
            "puts": gateway["put_obj_ops"], "gets": gateway["get_obj_ops"],
            "written": gateway["put_obj_bytes"],
            "read": gateway["get_obj_bytes"] + self.gap * gateway["get_obj_ops"]
        }))
    }
}
