//! Hold maximum-size replies one byte short on one resident worker. Prove that
//! text progresses, claim loss and cancellation discard partial spools, and a
//! subsequent run can fill all four response slots and settle every case.
use tokio::{
    io::{
        AsyncBufReadExt,
        AsyncReadExt,
        BufReader,
    },
    net::{
        TcpListener,
        TcpStream,
    },
};

use super::*;

const SIZE: usize = 16 << 20;
const SLOTS: usize = 4;
const POLICY: &str = "single-default";
const MEDIA: &str = "application/octet-stream";
const LIMITS: &str = r#"
[runtime.assets]
max_file_bytes=16777216
max_media_attempts=8
spool_bytes=134217728
[runtime.agent.http]
max_request_bytes=16777216
max_streamed_response_bytes=16777216
[runtime.worker.wasm]
fuel_per_evaluation=10000000000
timeout_ms=30000
"#;

/// Verify the raw request before holding the last byte of its response.
pub(super) async fn hold_reply(
    listener: &TcpListener,
    media: &str,
    data: &[u8],
) -> anyhow::Result<TcpStream> {
    let size = data.len();
    let (socket, _) = listener.accept().await?;
    let mut reader = BufReader::new(socket).take(16384);
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        ensure!(
            reader.read_line(&mut head).await? > 0,
            "incomplete HTTP headers"
        );
    }
    let head = head.to_ascii_lowercase();
    ensure!(
        head.starts_with("post /echo ")
            && head.contains(&format!("\r\ncontent-length: {size}\r\n"))
            && head.contains(&format!("\r\ncontent-type: {media}\r\n"))
    );
    let mut reader = reader.into_inner();
    let mut buffer = vec![0; 65536];
    for chunk in data.chunks(buffer.len()) {
        reader.read_exact(&mut buffer[..chunk.len()]).await?;
        ensure!(&buffer[..chunk.len()] == chunk, "unexpected input bytes");
    }
    let mut socket = reader.into_inner();
    socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: {media}\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n").as_bytes()).await?;
    socket.write_all(&data[..size - 1]).await?;
    Ok(socket)
}

struct Probe<'a> {
    cluster: &'a E2eFixture,
    dir: &'a Path,
    spool: &'a Path,
    pid: u32,
    data: Vec<u8>,
}

impl Probe<'_> {
    fn submit(&self, listener: Option<&TcpListener>) -> anyhow::Result<Uuid> {
        let (profile, dataset) = if let Some(listener) = listener {
            let url = format!("http://{}/echo", listener.local_addr()?);
            let mut profile: Value = serde_yaml::from_str(&profile_yaml(
                "pressure",
                &url,
                "fixture/response-resource:0.1.0",
            ))?;
            profile["defaults"]["request_timeout_secs"] = json!(120);
            let h = &mut profile["harness"];
            h["http"]["max_request_bytes"] = json!(SIZE);
            h["http"]["max_response_bytes"] = json!(SIZE);
            h["request"] = json!({"source":"assets.input.source","media_type":MEDIA});
            h["response"] = json!({"capture":"streamed","media_type":MEDIA});
            let binding = &mut profile["case_groups"][0]["evaluators"][0];
            binding["normalization"] =
                json!({"method":"binary","false_score":0.0,"true_score":1.0});
            binding["config"] = json!(format!(
                "{MEDIA}:{SIZE}:{}",
                blake3::hash(&self.data).to_hex()
            ));
            let mut dataset: Value = serde_yaml::from_str(&dataset_yaml(8, CaseMode::Passing))?;
            for case in dataset["cases"].as_array_mut().unwrap() {
                case["assets"] =
                    json!({"input":{"source":{"path":"source.bin","media_type":MEDIA}}});
            }
            (
                serde_yaml::to_string(&profile)?,
                serde_yaml::to_string(&dataset)?,
            )
        } else {
            (
                profile_yaml("text", &self.cluster.agent.url, SENTIMENT_EVALUATOR_REF),
                dataset_yaml(4, CaseMode::Passing),
            )
        };
        let p = self.dir.join("profile.yaml");
        let d = self.dir.join("dataset.yaml");
        fs::write(&p, profile)?;
        fs::write(&d, dataset)?;
        let cfg = &self.cluster.config;
        let out = run_vigilo_json(
            cfg,
            PRIMARY_ALIAS,
            POLICY,
            [
                "--config",
                path_arg(&self.dir.join("System.toml"))?,
                "run",
                "create",
                "--profile-file",
                path_arg(&p)?,
                "--dataset-file",
                path_arg(&d)?,
            ],
        )?;
        run_vigilo_ok(cfg, PRIMARY_ALIAS, POLICY, ["coordinator", "once"])?;
        Ok(serde_json::from_value(out["data"]["run_id"].clone())?)
    }

    async fn completed(&self, run: Uuid, count: i64) -> anyhow::Result<()> {
        let db = &self.cluster.primary;
        while run_chunk_status_count(db, run, "completed").await? != 1 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        ensure!(execution_status_count(db, run, "completed").await? == count);
        Ok(())
    }

    // Count the partial response descriptors by exact size, independently of
    // how many input files are still held by the HTTP request owner.
    fn partial(&self) -> anyhow::Result<usize> {
        Ok(spool_files(self.pid, self.spool)?
            .filter(|&len| len == (SIZE - 1) as u64)
            .count())
    }

    async fn wave(&self, mode: Mode, measure: bool) -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let db = &self.cluster.primary;
        let run = self.submit(Some(&listener))?;
        let mut held = Vec::new();
        timeout(Duration::from_secs(60), async {
            for _ in 0..SLOTS {
                held.push(hold_reply(&listener, MEDIA, &self.data).await?);
            }
            while self.partial()? != SLOTS {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("response slots did not fill")??;
        let occupied = spool_bytes(self.pid, self.spool)?;
        ensure!(occupied <= ((8 + SLOTS) * SIZE) as u64);
        let attempts: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM execution_attempts WHERE run_id=$1 AND attempt_no=1",
        )
        .bind(run)
        .fetch_one(db)
        .await?;
        ensure!(attempts == 8);
        if matches!(mode, Mode::Lost) {
            let text = self.submit(None)?;
            timeout(Duration::from_secs(45), self.completed(text, 4))
                .await
                .context("text stalled behind media")??;
            ensure!(self.partial()? == SLOTS);
        }
        let start = measure.then(Instant::now);
        match mode {
            Mode::Lost => {
                let result = sqlx::query(
                    "UPDATE run_chunks SET lease_token=gen_random_uuid()
                     WHERE run_id=$1 AND status='leased'",
                )
                .bind(run)
                .execute(db)
                .await?;
                ensure!(result.rows_affected() == 1);
            }
            Mode::Cancel => {
                run_vigilo_ok(
                    &self.cluster.config,
                    PRIMARY_ALIAS,
                    POLICY,
                    ["run", &run.to_string(), "cancel"],
                )?;
            }
            Mode::Finish => {
                for socket in &mut held {
                    socket.write_all(&self.data[SIZE - 1..]).await?;
                }
                for _ in 0..SLOTS {
                    hold_reply(&listener, MEDIA, &self.data)
                        .await?
                        .write_all(&self.data[SIZE - 1..])
                        .await?;
                }
                self.completed(run, 8).await?;
            }
        }
        timeout(Duration::from_secs(40), async {
            while spool_files(self.pid, self.spool)?.next().is_some()
                || fs::read_dir(self.spool)?.next().is_some()
            {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("worker did not release spools")??;
        let elapsed = start.map(|instant| instant.elapsed());
        ensure!(
            listener
                .into_std()?
                .accept()
                .is_err_and(|e| e.kind() == std::io::ErrorKind::WouldBlock),
            "unexpected queued call"
        );
        let pending: i64 =
            sqlx::query_scalar("SELECT count(*) FROM response_uploads WHERE run_id=$1")
                .bind(run)
                .fetch_one(db)
                .await?;
        ensure!(pending == 0);
        let rows = sqlx::query_as::<_, (Option<Value>, Option<bool>, i32)>(
            "SELECT a.response_evidence,r.raw_boolean,a.attempt_no
             FROM execution_attempts a LEFT JOIN evaluator_results r
             ON (r.run_id,r.run_shard,r.execution_id,r.attempt_id) =
                (a.run_id,a.run_shard,a.execution_id,a.id)
             WHERE a.run_id=$1",
        )
        .bind(run)
        .fetch_all(db)
        .await?;
        ensure!(rows.len() == 8);
        let digest = blake3::hash(&self.data).to_hex();
        for (packet, score, attempt) in rows {
            ensure!(attempt == 1);
            if matches!(mode, Mode::Finish) {
                let packet = packet.context("missing response")?;
                ensure!(
                    score == Some(true)
                        && packet["original_hash"] == digest.as_str()
                        && packet["original_length"] == SIZE
                        && packet["location"]["streamed"] == true,
                    "incorrect recovered result"
                );
            } else {
                ensure!(
                    score.is_none() && packet.as_ref().is_none_or(|p| p.get("location").is_none()),
                    "partial response published"
                );
            }
        }
        if let Some(elapsed) = elapsed {
            println!(
                "asset_saturation={}",
                json!({"mode":format!("{mode:?}"),"held_bytes":occupied,"release_ms":elapsed.as_millis(),"rss_hwm_kib":worker_storage::rss_high_water_kib(self.pid)})
            );
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
enum Mode {
    Lost,
    Cancel,
    Finish,
}

pub(in super::super) async fn qualify(cluster: &mut E2eFixture) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let spool = tempfile::tempdir_in(dir.path())?;
    let system = cluster.config.write_runtime_config(None)?;
    fs::OpenOptions::new()
        .append(true)
        .open(system.path())?
        .write_all(LIMITS.as_bytes())?;
    cluster.config.system_file = Some(Arc::new(system));
    fs::write(
        dir.path().join("System.toml"),
        format!("[stack]\ntls_minimum='classical12'\n{LIMITS}"),
    )?;
    let data = (0..SIZE).map(|n| n as u8).collect::<Vec<_>>();
    fs::write(dir.path().join("source.bin"), &data)?;
    let mut worker = tokio::process::Command::from(runtime_command(
        &cluster.config,
        PRIMARY_ALIAS,
        POLICY,
        &["worker", "start", "--max-inflight-chunks", "2"],
    ))
    .env("TMPDIR", spool.path())
    .stdout(std::process::Stdio::null())
    .kill_on_drop(true)
    .spawn()?;
    let probe = Probe {
        cluster,
        dir: dir.path(),
        spool: spool.path(),
        pid: worker.id().unwrap(),
        data,
    };
    let result = timeout(DEADLINE, async {
        for measure in [false, true] {
            for mode in [Mode::Lost, Mode::Cancel, Mode::Finish] {
                probe
                    .wave(mode, measure)
                    .await
                    .with_context(|| format!("saturation {mode:?}"))?;
            }
        }
        Ok::<_, anyhow::Error>(())
    })
    .await;
    let stopped = worker.kill().await;
    result??;
    stopped?;
    Ok(())
}
