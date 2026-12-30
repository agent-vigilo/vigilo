//! Exercise signed and local assets through publication, the worker and real
//! Wasm grants. Both origins use the same paths. Distinct payloads make a
//! mistaken origin, role or publication visible on the wire and in scoring.
use std::{
    collections::BTreeMap,
    sync::Mutex,
};

use anyhow::{
    Context,
    Result,
    ensure,
};

use super::{
    recovery::storage_proxy,
    *,
};

const POLICY: &str = "single-default";
const GUEST: &str = "fixture/case-asset:0.1.0";
const MEDIA: &str = "application/octet-stream";
const ORIGINS: [&str; 2] = ["local", "bundled"];

fn case(id: Uuid, origin: &str) -> Value {
    let asset = |path: &str| json!({"path":path,"media_type":MEDIA});
    json!({"id":id,"task_type":"mixed_asset","input":{"prompt":origin},
        "context":{"hidden":"private-json-context"},"expected":{"secret":"private-json-answer"},
        "assets":{"input":{"sample":asset("private-input.bin")},
            "context":{"orientation":asset("private-guide.bin"),"excluded":asset("private-hidden.bin")},
            "expected":{"answer":asset("private-answer.bin")}}})
}

fn files(origin: &str, revision: &str) -> [(&'static str, String); 4] {
    [
        ("private-input.bin", "input"),
        ("private-guide.bin", "guide"),
        ("private-hidden.bin", "hidden"),
        ("private-answer.bin", "answer"),
    ]
    .map(|(path, role)| (path, format!("{origin}-{revision}-{role}")))
}

/// Compare the complete body, allowing only the generated boundary to vary.
/// Count requests before answering so the database commit is also a barrier
/// for the observation. A bad request must fail even if a later retry passes.
#[derive(Default)]
struct Wire {
    calls: BTreeMap<(String, String), usize>,
    invalid: bool,
}

impl Wire {
    fn handle(&mut self, stream: &mut std::net::TcpStream) -> Result<()> {
        let (head, body) = read_agent_bytes(stream)?;
        let mut lines = head.lines();
        let mode = lines
            .next()
            .and_then(|s| s.strip_prefix("POST /v1/agent/invoke/"))
            .and_then(|s| s.strip_suffix(" HTTP/1.1"))
            .context("unexpected agent endpoint")?;
        ensure!(matches!(mode, "plain" | "guided" | "retry" | "changed"));
        let mut boundary = None;
        for line in lines {
            let (name, value) = line.split_once(':').context("bad header")?;
            let value = value.trim();
            match name.to_ascii_lowercase().as_str() {
                "content-type" => {
                    ensure!(boundary.is_none());
                    boundary = value.strip_prefix("multipart/form-data; boundary=");
                    ensure!(boundary.is_some());
                }
                "host" => ensure!(value == stream.local_addr()?.to_string()),
                "content-length" => ensure!(value == body.len().to_string()),
                "accept" => ensure!(value == "*/*"),
                _ => anyhow::bail!("unexpected agent header {name}"),
            }
        }
        let b = boundary.context("missing boundary")?;
        ensure!(b.len() == 32 && b.bytes().all(|v| v.is_ascii_hexdigit()));
        let revision = if mode == "changed" { "v2" } else { "v1" };
        for origin in ORIGINS {
            let input = format!("{origin}-{revision}-input");
            let part = |name: &str, bytes: &str| {
                format!(
                    "--{b}\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"file\"\r\nContent-Type: {MEDIA}\r\n\r\n{bytes}\r\n"
                )
            };
            let mut expected = part("file", &input);
            if mode != "plain" {
                expected.push_str(&part("guide", &format!("{origin}-{revision}-guide")));
            }
            expected.push_str(&format!("--{b}\r\nContent-Disposition: form-data; name=\"prompt\"\r\nContent-Type: text/plain\r\n\r\n{origin}\r\n--{b}--\r\n"));
            if body != expected.as_bytes() {
                continue;
            }
            let count = self.calls.entry((mode.into(), origin.into())).or_default();
            *count += 1;
            if mode == "retry" && *count == 1 {
                stream.write_all(b"HTTP/1.1 503 Busy\r\nRetry-After: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")?;
            } else {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: {MEDIA}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{input}",
                    input.len()
                )?;
            }
            return Ok(());
        }
        anyhow::bail!("unexpected multipart content or private data")
    }
}

struct Mixed {
    f: E2eFixture,
    dir: tempfile::TempDir,
    signer: publisher_fixture::Signer,
    ids: [Uuid; 2],
    wire: Arc<Mutex<Wire>>,
}

impl Mixed {
    async fn setup(mut f: E2eFixture) -> Result<Self> {
        let wire = Arc::new(Mutex::new(Wire::default()));
        let capture = wire.clone();
        f.agent = MockAgent::with_http_handler(None, move |stream| {
            let mut state = capture.lock().unwrap();
            let result = state.handle(stream);
            state.invalid |= result.is_err();
            result
        })?;
        let guest = std::env::var_os("VIGILO_E2E_CASE_ASSET_WASM_PATH")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../target/wasm32-wasip2/release/case_asset_fixture.wasm")
            });
        seed_evaluator(&f.config.primary_url, "fixture", "case-asset", &guest).await?;
        let signer = publisher_fixture::Signer::register(&f.primary, "fixture").await?;
        Ok(Self {
            f,
            dir: tempfile::tempdir()?,
            signer,
            ids: [Uuid::now_v7(), Uuid::now_v7()],
            wire,
        })
    }

    async fn publish(&self, revision: &str) -> Result<String> {
        let version = if revision == "v1" { "1.0.0" } else { "1.1.0" };
        let release = bundled::publish(
            &self.f,
            &self.signer,
            version,
            &[case(self.ids[1], "bundled")],
            &files("bundled", revision),
        )
        .await?;
        self.upload(revision, &release)
    }

    fn upload(&self, revision: &str, release: &str) -> Result<String> {
        let root = self.dir.path();
        for (name, bytes) in files("local", revision) {
            fs::write(root.join(name), bytes)?;
        }
        fs::write(
            root.join("local.jsonl"),
            format!("{}\n", case(self.ids[0], "local")),
        )?;
        let path = root.join("dataset.yaml");
        fs::write(
            &path,
            format!(
                "cases:\n  files: [local.jsonl]\n  bundled:\n    - evaluator: {release}\n      collections: [baseline]\n"
            ),
        )?;
        upload_dataset(&self.f, &path)
    }

    fn profile(&self, mode: &str) -> Result<Value> {
        let mut profile: Value = serde_yaml::from_str(&profile_yaml(
            "mixed_assets",
            &format!("{}/{mode}", self.f.agent.url),
            GUEST,
        ))?;
        profile["defaults"]["max_attempts"] = json!(2);
        let group = &mut profile["case_groups"][0];
        group["applies_to"]["task_type"] = json!("mixed_asset");
        let scorer = &mut group["evaluators"][0];
        scorer["normalization"] = json!({"method":"binary","false_score":0.0,"true_score":1.0});
        scorer["config"] = if mode == "changed" {
            json!("v2")
        } else {
            json!("v1")
        };
        let h = &mut profile["harness"];
        h["response"] = json!({"media_type":MEDIA});
        h["request"] = json!({"media_type":"multipart/form-data","mapping":{"file":"assets.input.sample","prompt":"input.prompt"}});
        if mode != "plain" {
            h["forward_context_assets"] = json!(true);
            h["request"]["mapping"]["guide"] = json!("assets.context.orientation");
        }
        Ok(profile)
    }

    fn submit(&self, upload: &str, profile: &Value) -> Result<Output> {
        let path = self.dir.path().join("profile.yaml");
        fs::write(&path, serde_yaml::to_string(profile)?)?;
        run_vigilo_output(
            &self.f.config,
            SHARD_ALIAS,
            POLICY,
            [
                "run",
                "create",
                "--profile-file",
                path_arg(&path)?,
                "--dataset-upload-id",
                upload,
            ],
        )
    }

    fn create(&self, upload: &str, mode: &str) -> Result<Uuid> {
        let output = self.submit(upload, &self.profile(mode)?)?;
        ensure!(output.status.success(), "{output:?}");
        let value: Value = serde_json::from_slice(&output.stdout)?;
        Ok(serde_json::from_value(value["data"]["run_id"].clone())?)
    }

    fn check_wire(&self, wanted: &[(&str, usize)]) {
        let wire = self.wire.lock().unwrap();
        assert!(!wire.invalid);
        let expected = wanted
            .iter()
            .flat_map(|&(mode, n)| ORIGINS.map(|origin| ((mode.to_owned(), origin.to_owned()), n)))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(wire.calls, expected);
    }

    async fn complete(
        &self,
        run: Uuid,
        upload: &str,
        revision: &str,
        attempt: i32,
    ) -> Result<Vec<Value>> {
        let status = drive_run_to_status(
            &self.f,
            "mixed assets",
            SHARD_ALIAS,
            POLICY,
            run,
            "completed",
        )
        .await?;
        assert_eq!(status["data"]["gate_status"], "pass", "{status}");
        assert_eq!(status["data"]["terminal_execution_count"], 2);
        let pinned: Uuid =
            sqlx::query_scalar("SELECT dataset_upload_id FROM run_plans WHERE run_id=$1")
                .bind(run)
                .fetch_one(&self.f.primary)
                .await?;
        assert_eq!(pinned.to_string(), upload);
        let rows = self.history(run).await?;
        assert_eq!(rows.len(), 2 * attempt as usize);
        for (id, origin) in self.ids.iter().zip(ORIGINS) {
            let matching: Vec<_> = rows
                .iter()
                .filter(|r| r["case"] == id.to_string())
                .collect();
            assert_eq!(matching.len(), attempt as usize);
            let last = matching.last().unwrap();
            assert_eq!(last["number"], attempt);
            assert_eq!(last["status"], "completed");
            assert_eq!(last["scorer"], GUEST);
            assert_eq!(last["result"], true);
            assert_eq!(
                retained_bytes(&last["evidence"]).await?,
                format!("{origin}-{revision}-input").as_bytes()
            );
        }
        Ok(rows)
    }

    /// Include failed attempts even when no evaluator was invoked. A duplicate
    /// result creates an extra row and fails the per-case cardinality check.
    async fn history(&self, run: Uuid) -> Result<Vec<Value>> {
        Ok(sqlx::query_scalar(
            "SELECT jsonb_build_object(
                'case', e.case_id, 'attempt', a.id, 'number', a.attempt_no,
                'status', a.status, 'failure', a.outcome_summary->'agent_failure',
                'evidence', a.response_evidence, 'result', r.raw_boolean, 'scorer', r.evaluator_ref)
             FROM executions e JOIN execution_attempts a
               ON (a.run_id,a.run_shard,a.execution_id)=(e.run_id,e.run_shard,e.id)
             LEFT JOIN evaluator_results r
               ON (r.run_id,r.run_shard,r.execution_id,r.attempt_id)=(a.run_id,a.run_shard,e.id,a.id)
             WHERE e.run_id=$1 ORDER BY e.case_id,a.attempt_no",
        )
        .bind(run)
        .fetch_all(&self.f.shard)
        .await?)
    }

    /// Drive exactly one delivery before changing any sources or removing the fault.
    fn first_delivery(&self, proxy: Option<&storage_proxy::Proxy>) -> Result<()> {
        run_vigilo_ok(&self.f.config, SHARD_ALIAS, POLICY, ["coordinator", "once"])?;
        let mut worker = runtime_command(&self.f.config, SHARD_ALIAS, POLICY, &["worker", "once"]);
        if let Some(proxy) = proxy {
            let mut owner: toml::Value = toml::from_str(&fs::read_to_string(std::env::var(
                "VIGILO_STORAGE_CONFIG",
            )?)?)?;
            owner
                .as_table_mut()
                .context("missing storage table")?
                .insert(
                    "read_endpoint_variable".into(),
                    "VIGILO_MIXED_READ_ENDPOINT".into(),
                );
            let path = self.dir.path().join("storage.toml");
            fs::write(&path, toml::to_string(&owner)?)?;
            worker
                .env("VIGILO_STORAGE_CONFIG", path)
                .env("VIGILO_MIXED_READ_ENDPOINT", &proxy.endpoint);
        }
        let output = worker.output()?;
        ensure!(output.status.success(), "{output:?}");
        Ok(())
    }

    async fn failed(&self, run: Uuid, kind: &str) -> Result<Vec<Value>> {
        let first = self.history(run).await?;
        assert_eq!(first.len(), 2, "{first:?}");
        for row in &first {
            assert_eq!(row["number"], 1);
            assert_eq!(row["status"], "failed_agent_call");
            assert_eq!(row["failure"]["kind"], kind, "{row}");
            assert_eq!(row["failure"]["retryable"], true);
            if kind == "http_status" {
                assert_eq!(row["failure"]["http_status"], 503);
            }
            assert!(row["scorer"].is_null());
        }
        Ok(first)
    }

    async fn recover(&self, run: Uuid, upload: &str, first: &[Value]) -> Result<Vec<Value>> {
        // Leave both the database retry deadline and the broker delay intact.
        // The first worker has exited, so neither can race our source changes.
        let scheduled: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM executions WHERE run_id=$1 AND status='retry_scheduled'
             AND current_attempt_no=1 AND retry_after IS NOT NULL AND retry_count=1",
        )
        .bind(run)
        .fetch_one(&self.f.shard)
        .await?;
        assert_eq!(scheduled, 2);
        let history = self.complete(run, upload, "v1", 2).await?;
        for failed in first {
            assert!(
                history.contains(failed),
                "first attempt changed after recovery"
            );
        }
        Ok(history)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn roles_and_privacy() -> Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let m = Mixed::setup(f).await?;
    let upload = m.publish("v1").await?;
    for (selector, message) in [
        ("assets.expected.answer", "named input or context asset"),
        ("assets.context.orientation", "forward_context_assets"),
        ("assets.input.missing", "asset missing from this case"),
        ("assets.input.sample.path", "named input or context asset"),
    ] {
        let mut p = m.profile("plain")?;
        p["harness"]["request"]["mapping"]["extra"] = json!(selector);
        if selector == "assets.context.orientation" {
            // JSON context authorization never grants file access.
            p["harness"]["forward_case_context"] = json!(true);
            p["harness"]["request"]["mapping"]["json"] = json!("context.hidden");
        }
        let rejected = m.submit(&upload, &p)?;
        assert!(
            !rejected.status.success()
                && String::from_utf8_lossy(&rejected.stderr).contains(message),
            "{rejected:?}"
        );
    }
    m.check_wire(&[]);
    for mode in ["plain", "guided"] {
        m.complete(m.create(&upload, mode)?, &upload, "v1", 1)
            .await?;
    }
    m.check_wire(&[("plain", 1), ("guided", 1)]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_and_replay_pinned_publications() -> Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let m = Mixed::setup(f).await?;
    let original = m.publish("v1").await?;
    retry_and_replay(&m, original).await
}

async fn retry_and_replay(m: &Mixed, original: String) -> Result<()> {
    let run = m.create(&original, "retry")?;
    m.first_delivery(None)?;
    m.check_wire(&[("retry", 1)]);
    let first = m.failed(run, "http_status").await?;

    // Overwrite local bytes and publish a second signed collection with the
    // same paths and case IDs. Keep the independent scoring guest enabled.
    let changed = m.publish("v2").await?;
    assert_ne!(original, changed);
    let disabled = sqlx::query(
        "UPDATE evaluators SET state='disabled'
         WHERE namespace='fixture' AND name='sentiment-basic-en'",
    )
    .execute(&m.f.primary)
    .await?;
    assert_eq!(disabled.rows_affected(), 2);
    let history = m.recover(run, &original, &first).await?;
    m.check_wire(&[("retry", 2)]);
    for (path, _) in files("local", "v2") {
        fs::remove_file(m.dir.path().join(path))?;
    }
    m.complete(m.create(&changed, "changed")?, &changed, "v2", 1)
        .await?;
    let replay = m.create(&original, "guided")?;
    assert_ne!(run, replay);
    m.complete(replay, &original, "v1", 1).await?;
    m.check_wire(&[("retry", 2), ("changed", 1), ("guided", 1)]);
    assert_eq!(m.history(run).await?, history);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupt_pack_fails_closed_then_recovers() -> Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let m = Mixed::setup(f).await?;
    let upload = m.publish("v1").await?;
    let run = m.create(&upload, "guided")?;
    let owner: toml::Value = toml::from_str(&fs::read_to_string(std::env::var(
        "VIGILO_STORAGE_CONFIG",
    )?)?)?;
    let proxy = storage_proxy::Proxy::start(owner["endpoint"].as_str().unwrap().into()).await?;
    proxy.set(storage_proxy::CORRUPT_ASSET_PACK);
    m.first_delivery(Some(&proxy))?;
    assert!(*proxy.faults.borrow() > 0);
    m.check_wire(&[]);
    let first = m.failed(run, "transport").await?;
    drop(proxy);
    m.recover(run, &upload, &first).await?;
    m.check_wire(&[("guided", 1)]);
    Ok(())
}

/// Start with an independently signed transfer. Remove both the package
/// workspace and the transfer before the CLI resolves the dataset sources.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn imported_suite_survives_retry_download_and_replay() -> Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let m = Mixed::setup(f).await?;
    let bundled = case(m.ids[1], "bundled");
    let selector = import_suite(&m, &bundled).await?;
    let upload = m.upload("v1", &selector)?;
    let download = |name: &str| -> Result<Vec<u8>> {
        let dest = m.dir.path().join(name);
        run_vigilo_ok(
            &m.f.config,
            PRIMARY_ALIAS,
            POLICY,
            [
                "dataset",
                &upload,
                "download",
                "--storage-config",
                &std::env::var("VIGILO_STORAGE_CONFIG")?,
                "--output-file",
                path_arg(&dest)?,
            ],
        )?;
        Ok(fs::read(dest)?)
    };
    let before = download("before.jsonl")?;
    assert_eq!(
        &parse_jsonl(&before)?[1..],
        &[case(m.ids[0], "local"), bundled]
    );
    retry_and_replay(&m, upload.clone()).await?;
    assert_eq!(before, download("replayed.jsonl")?);
    Ok(())
}

async fn import_suite(m: &Mixed, row: &Value) -> Result<String> {
    use vigilo::operations::evaluators::{
        EvaluatorId,
        VerifiedPublication,
    };
    let source = tempfile::tempdir()?;
    let archive = bundled::package_in(
        &m.f,
        "1.0.0",
        &[std::slice::from_ref(row)],
        &files("bundled", "v1"),
        source.path(),
    )?;
    let client = fixture_publisher(&m.f.config.primary_url, "fixture")?;
    let cancel = tokio_util::sync::CancellationToken::new();
    let pin = client
        .prepare_local_package(&archive, &cancel)
        .await?
        .publication_id();
    let reference = "fixture/sentiment-basic-en:1.0.0";
    let bytes = fs::read(&archive)?;
    let hash = blake3::hash(&bytes);
    let signature = m
        .signer
        .detached(&EvaluatorId::parse(reference)?, hash.as_bytes())?;
    let proof = VerifiedPublication::verify_publisher(
        reference,
        hash.as_bytes(),
        m.signer.public_pem(),
        &signature,
    )?;
    let transfer = source.path().join("transfer");
    let dir = transfer.join("000");
    fs::create_dir_all(&dir)?;
    fs::rename(archive, dir.join("package.tar.gz"))?;
    let cases = dir.join("package.tar.gz.cases");
    fs::rename(source.path().join("fixture.tar.gz.cases"), &cases)?;
    let inventory = fs::read(cases.join("inventory.jsonl"))?;
    let root = inventory.split_inclusive(|b| *b == b'\n').next().unwrap();
    let body = serde_json::to_vec(
        &json!({"format":"vigilo/evaluator-transfer/v1","publications":[{
            "evaluator_ref":reference,"publication_id":pin,"archive_bytes":bytes.len(),
            "archive_blake3":hash.to_string(),"publication_evidence":proof.evidence(),
            "cases":{"inventory_bytes":inventory.len(),"inventory_blake3":blake3::hash(&inventory).to_string(),
                "root_bytes":root.len(),"root_blake3":blake3::hash(root).to_string()}
        }]}),
    )?;
    fs::write(transfer.join("inventory.json"), &body)?;
    let digest = blake3::hash(&body).to_string();
    for expected in [(1, 0), (0, 1)] {
        let report = client
            .import_evaluators(&transfer, &digest, &["fixture"], &cancel)
            .await?;
        assert_eq!((report.installed, report.reused), expected);
    }
    source.close()?;
    Ok(format!("{reference}@{pin}"))
}
