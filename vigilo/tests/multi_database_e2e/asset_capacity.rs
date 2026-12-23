//! Compare a four-case text chunk alone and alongside four real media attempts.
//! Hold the final reply bytes until the first text call reaches the same worker.
//! Verify each workload before sampling, then check all scores and retained
//! bytes outside the timed region. The disposable runner owns both databases,
//! broker, object store and each worker's private spool.
use tokio::net::TcpListener;

use super::*;

#[path = "../../src/evaluator_abi/v1/media/fixtures.rs"]
mod fixtures;

const POLICY: &str = "single-default";
const FOUR: usize = 4;
const IMAGE: &str = "vigilo/image-exact:0.1.0";
const VIDEO: &str = "fixture/response-resource:0.1.0";
const WEBP: &str = "image/webp";
const RAISED: &str = r#"
[runtime.agent.http]
max_request_bytes=16777216
max_streamed_response_bytes=16777216
[runtime.worker.wasm]
max_memory_bytes=67108864
fuel_per_evaluation=5600000000
timeout_ms=5000
"#;

struct Worker<'a> {
    f: &'a E2eFixture,
    dir: &'a Path,
    spool: &'a Path,
    pid: u32,
    slots: usize,
    name: &'static str,
}

struct Payload {
    media: &'static str,
    bytes: Vec<u8>,
}

impl Worker<'_> {
    fn submit(&self, listener: &TcpListener, payload: Option<&Payload>) -> anyhow::Result<Uuid> {
        let url = format!("http://{}/echo", listener.local_addr()?);
        let mut dataset: Value = serde_yaml::from_str(&dataset_yaml(FOUR, CaseMode::Passing))?;
        let mut profile: Value =
            serde_yaml::from_str(&profile_yaml("capacity", &url, SENTIMENT_EVALUATOR_REF))?;
        profile["defaults"]["request_timeout_secs"] = json!(90);
        if let Some(Payload { media, bytes }) = payload {
            let video = *media == "video/mp4";
            let file = json!({"path":"source.bin","media_type":media});
            fs::write(self.dir.join("source.bin"), bytes)?;
            for case in dataset["cases"].as_array_mut().unwrap() {
                case["assets"] = json!({"input":{"source":file}});
                if !video {
                    case["assets"]["expected"] = json!({"reference":file});
                }
            }
            let h = &mut profile["harness"];
            h["request"] = json!({"source":"assets.input.source","media_type":media});
            h["response"] = json!({"media_type":media});
            if self.name != "default" {
                h["response"]["capture"] = json!("streamed");
            }
            let eval = &mut profile["case_groups"][0]["evaluators"][0];
            eval["ref"] = json!(if video { VIDEO } else { IMAGE });
            eval["normalization"] = json!({"method":"binary","false_score":0.0,"true_score":1.0});
            if video {
                eval["config"] = json!(format!(
                    "{media}:{}:{}",
                    bytes.len(),
                    blake3::hash(bytes).to_hex()
                ));
            }
        }
        let p = self.dir.join("profile.yaml");
        let d = self.dir.join("dataset.yaml");
        fs::write(&p, serde_yaml::to_string(&profile)?)?;
        fs::write(&d, serde_yaml::to_string(&dataset)?)?;
        let cfg = &self.f.config;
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

    async fn settled(&self, id: Uuid, start: Instant) -> anyhow::Result<u64> {
        while run_chunk_status_count(&self.f.primary, id, "completed").await? != 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(start.elapsed().as_micros() as u64)
    }

    async fn verify(&self, id: Uuid, payload: Option<&Payload>) -> anyhow::Result<()> {
        let db = &self.f.primary;
        type Score = (i32, Option<bool>, Option<String>, Value, String);
        let rows=sqlx::query_as::<_,Score>(
            "SELECT a.attempt_no,r.raw_boolean,r.raw_ordinal,a.response_evidence,g.overall_status::text
             FROM execution_attempts a JOIN evaluator_results r
             ON (r.run_id,r.run_shard,r.execution_id,r.attempt_id)=(a.run_id,a.run_shard,a.execution_id,a.id)
             JOIN execution_aggregates g ON (g.run_id,g.run_shard,g.execution_id,g.attempt_id)=(a.run_id,a.run_shard,a.execution_id,a.id)
             WHERE a.run_id=$1 AND a.status='completed' AND r.outcome='completed'"
        ).bind(id).fetch_all(db).await?;
        ensure!(
            rows.len() == FOUR && execution_status_count(db, id, "completed").await? == 4,
            "incomplete scores for {id}: {}",
            rows.len()
        );
        for (attempt, binary, ordinal, packet, status) in rows {
            ensure!(attempt == 1 && status == "passed");
            if let Some(body) = payload {
                ensure!(binary == Some(true) && packet["original_length"] == body.bytes.len());
                ensure!(packet["original_hash"] == blake3::hash(&body.bytes).to_hex().as_str());
                ensure!((packet["location"]["streamed"] == true) == (self.name != "default"));
                ensure!(retained_bytes(&packet).await? == body.bytes);
            } else {
                ensure!(ordinal.as_deref() == Some("positive"));
            }
        }
        let pending: i64 =
            sqlx::query_scalar("SELECT count(*) FROM response_uploads WHERE run_id=$1")
                .bind(id)
                .fetch_one(db)
                .await?;
        ensure!(pending == 0);
        Ok(())
    }

    async fn wave(&self, payload: Option<&Payload>, sample: usize) -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut held = Vec::new();
        let prepare = Instant::now();
        let media_run = if let Some(body) = payload {
            let id = self.submit(&listener, payload)?;
            for _ in 0..self.slots {
                held.push(saturation::hold_reply(&listener, body.media, &body.bytes).await?);
            }
            Some(id)
        } else {
            None
        };
        let prepare_us = media_run.map(|_| prepare.elapsed().as_micros() as u64);
        let text = TcpListener::bind("127.0.0.1:0").await?;
        let id = self.submit(&text, None)?;
        let held_bytes = spool_bytes(self.pid, self.spool)?;
        let first = text.accept().await?.0;
        let start = Instant::now();
        let serve_text = async {
            let mut next = Some(first);
            for _ in 0..FOUR {
                let socket = match next.take() {
                    Some(s) => s,
                    None => text.accept().await?.0,
                };
                let mut stream = socket.into_std()?;
                stream.set_nonblocking(false)?;
                stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                stream.set_write_timeout(Some(Duration::from_secs(5)))?;
                tokio::task::spawn_blocking(move || handle_agent_request(&mut stream)).await??;
            }
            self.settled(id, start).await
        };
        let serve_media = async {
            if let (Some(run), Some(body)) = (media_run, payload) {
                let last = &body.bytes[body.bytes.len() - 1..];
                for mut socket in held {
                    socket.write_all(last).await?;
                }
                for _ in self.slots..FOUR {
                    saturation::hold_reply(&listener, body.media, &body.bytes)
                        .await?
                        .write_all(last)
                        .await?;
                }
                return Ok::<_, anyhow::Error>(Some(self.settled(run, start).await?));
            }
            Ok(None)
        };
        let (text_us, media_us) = tokio::try_join!(serve_text, serve_media)?;
        self.verify(id, None).await?;
        if let Some(run) = media_run {
            self.verify(run, payload).await?;
        }
        ensure!(
            spool_files(self.pid, self.spool)?.next().is_none()
                && fs::read_dir(self.spool)?.next().is_none()
        );
        for endpoint in [text, listener] {
            ensure!(
                endpoint
                    .into_std()?
                    .accept()
                    .is_err_and(|e| e.kind() == std::io::ErrorKind::WouldBlock),
                "unexpected extra agent call"
            );
        }
        if sample > 0 {
            let rss = worker_storage::rss_high_water_kib(self.pid).context("missing worker RSS")?;
            println!(
                "asset_capacity={}",
                json!({
                    "budget":self.name, "sample":sample, "slots":self.slots,
                    "media":payload.map(|b|b.media), "prepare_us":prepare_us,
                    "text_us":text_us, "media_us":media_us,
                    "held_bytes":held_bytes, "rss_hwm_kib":rss
                })
            );
        }
        Ok(())
    }
}

/// Match the public reference and copyable examples to the actual CLI report.
/// HTTP and Wasm settings have separate owners and are exercised by the worker.
fn check_examples(root: &Path, assets: &Value) -> anyhow::Result<()> {
    let system = fs::read_to_string(root.join("System.toml"))?;
    let docs = root.join("web/docs/configuration");
    let table = fs::read_to_string(docs.join("system-toml.mdx"))?;
    let runtime = fs::read_to_string(docs.join("runtime-settings.mdx"))?;
    let example = system
        .split_once("# [runtime.assets]")
        .context("missing asset example")?
        .1
        .trim_start()
        .lines()
        .take_while(|line| line.starts_with("# "))
        .map(|line| &line[2..])
        .collect::<Vec<_>>()
        .join("\n");
    let defaults = toml::from_str::<toml::Table>(&example)?;
    ensure!(defaults.len() == assets.as_object().context("missing limits")?.len());
    for (key, value) in defaults {
        let row = &assets[&key];
        ensure!(
            row["default"] == value.as_integer().context("expected integer limit")?
                && row["effective"] == row["default"]
                && row["source"] == "default",
            "incorrect default for {key}"
        );
        let prefix = format!("| `{key}` | {} | {} |", row["default"], row["maximum"]);
        ensure!(
            table.lines().any(|line| line.starts_with(&prefix)),
            "incorrect reference for {key}"
        );
    }
    let raised = toml::from_str::<toml::Value>(RAISED)?;
    let media = fs::read_to_string(root.join("performance/benchmarks/asset-storage/media.md"))?;
    for (source, heading, section) in [
        (
            &media,
            "## Worker settings for the image benchmark",
            "worker",
        ),
        (&runtime, "## Streamed media", "agent"),
    ] {
        let code = source
            .split_once(heading)
            .and_then(|(_, s)| s.split_once("```toml\n"))
            .and_then(|(_, s)| s.split_once("```"))
            .context("missing tuning example")?
            .0;
        let parsed = toml::from_str::<toml::Value>(code)?;
        if section == "worker" {
            ensure!(parsed["runtime"]["worker"] == raised["runtime"]["worker"]);
        } else {
            ensure!(
                parsed["runtime"]["agent"]["http"]["max_streamed_response_bytes"]
                    == raised["runtime"]["agent"]["http"]["max_streamed_response_bytes"]
            );
        }
    }
    Ok(())
}

pub(in super::super) async fn qualify(f: &mut E2eFixture) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    Box::pin(image_edit::install(f, root, dir.path())).await?;
    for (name, slots, limits, types) in [
        ("default", 4, "", vec!["image/png"]),
        (
            "raised",
            4,
            "[runtime.assets]\nmax_file_bytes=16777216\nmax_case_bytes=33554432\n",
            vec![WEBP, "image/png", "image/bmp", "video/mp4"],
        ),
        (
            "constrained",
            1,
            "[runtime.assets]\nmax_media_attempts=1\nmemory_bytes=16777216\nspool_bytes=16777216\n",
            vec![WEBP],
        ),
    ] {
        let settings = format!("{limits}{}", if name == "default" { "" } else { RAISED });
        let system = f.config.write_runtime_config(None)?;
        fs::OpenOptions::new()
            .append(true)
            .open(system.path())?
            .write_all(settings.as_bytes())?;
        f.config.system_file = Some(Arc::new(system));
        let config = dir.path().join("System.toml");
        fs::write(
            &config,
            format!("[stack]\ntls_minimum='classical12'\n{settings}"),
        )?;
        let report = run_vigilo_json(
            &f.config,
            PRIMARY_ALIAS,
            POLICY,
            ["--config", path_arg(&config)?, "dataset", "limits"],
        )?;
        let assets = &report["data"]["assets"];
        if name == "default" {
            check_examples(root, assets)?;
        }
        ensure!(assets["max_media_attempts"]["effective"] == slots);
        if let Some(fields) = toml::from_str::<toml::Value>(limits)?.get("runtime") {
            for (key, value) in fields["assets"].as_table().unwrap() {
                ensure!(
                    assets[key]["effective"] == value.as_integer().unwrap()
                        && assets[key]["source"] == "System.toml"
                );
            }
        }
        let spool = tempfile::tempdir_in(dir.path())?;
        let mut child = tokio::process::Command::from(runtime_command(
            &f.config,
            PRIMARY_ALIAS,
            POLICY,
            &["worker", "start", "--max-inflight-chunks", "2"],
        ))
        .env("TMPDIR", spool.path())
        .stdout(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
        let worker = Worker {
            f,
            dir: dir.path(),
            spool: spool.path(),
            pid: child.id().unwrap(),
            name,
            slots,
        };
        let result = timeout(DEADLINE, async {
            let mut bodies = vec![];
            for media in types {
                let side = if name == "default" { 256 } else { 2048 };
                let mut bytes = if media == "video/mp4" {
                    fixtures::clip(16 << 20)
                } else {
                    fixtures::image(media, side, side, false, false)?
                };
                if media == "image/png" && name == "raised" {
                    fixtures::pad_png(&mut bytes, 16 << 20);
                }
                bodies.push(Payload { media, bytes });
            }
            for sample in 0..=3 {
                for body in std::iter::once(None).chain(bodies.iter().map(Some)) {
                    Box::pin(worker.wave(body, sample)).await.with_context(|| {
                        format!("{name} sample {sample} {:?}", body.map(|b| b.media))
                    })?;
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
        let stopped = child.kill().await;
        result??;
        stopped?;
    }
    Ok(())
}
