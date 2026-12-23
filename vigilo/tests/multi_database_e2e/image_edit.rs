//! Exercise the shipped image profile and Python editor with a real signed
//! package on the disposable registry. Verify outcomes at all three layers.
use tokio::io::{
    AsyncBufReadExt,
    BufReader,
};
use vigilo::operations::{
    Client,
    Config,
    evaluators::{
        Options,
        RegistryBinding,
    },
};

use super::*;

const POLICY: &str = "single-default";
const ID: &str = "vigilo/image-exact:0.1.0";

async fn install(f: &E2eFixture, root: &Path, dir: &Path) -> anyhow::Result<()> {
    let src = root.join("evaluators/image-exact");
    let archive = dir.join("image.tar.gz");
    let mut command = vigilo_command(&f.config, PRIMARY_ALIAS, POLICY);
    if let Some(target) = std::env::var_os("VIGILO_E2E_IMAGE_TARGET_DIR") {
        command.env("CARGO_TARGET_DIR", target);
    }
    let result = command
        .current_dir(root)
        .env("CARGO_NET_OFFLINE", "true")
        .args([
            "evaluator",
            "package",
            path_arg(&src)?,
            "--release",
            "--output",
            path_arg(&archive)?,
        ])
        .output()?;
    anyhow::ensure!(result.status.success(), "{result:?}");
    let owner = fs::read_to_string(std::env::var("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG")?)?;
    let client = Client::new(Config::new(f.config.primary_url.clone()))?
        .with_evaluator_registry(RegistryBinding::new(&owner)?);
    let publisher = client.evaluators("vigilo", Options::default())?;
    let package = publisher
        .prepare_local_package(&archive, &tokio_util::sync::CancellationToken::new())
        .await?;
    let signer = publisher_fixture::Signer::register(&f.primary, "vigilo").await?;
    publisher.publish(signer.attach(package)?).await?;
    for (name, value) in [
        ("example-input.json", true),
        ("example-mismatch.json", false),
    ] {
        let result = run_vigilo_json(
            &f.config,
            PRIMARY_ALIAS,
            POLICY,
            [
                "evaluator",
                "test",
                ID,
                "--input-file",
                path_arg(&src.join(name))?,
            ],
        )?;
        assert_eq!(
            result["data"]["output"]["outcome"],
            json!({"kind":"completed","value":{"kind":"binary","value":value}})
        );
    }
    Ok(())
}

fn upload(f: &E2eFixture, path: &Path) -> anyhow::Result<String> {
    let id = Uuid::now_v7().to_string();
    run_vigilo_ok(
        &f.config,
        PRIMARY_ALIAS,
        POLICY,
        [
            "dataset",
            "upload",
            "--upload-id",
            &id,
            "--input-file",
            path_arg(path)?,
            "--input-format",
            "yaml",
            "--storage-config",
            &std::env::var("VIGILO_STORAGE_CONFIG")?,
        ],
    )?;
    Ok(id)
}

struct Editor<'a> {
    fixture: &'a E2eFixture,
    profile: Value,
    path: PathBuf,
    port: u16,
}
impl Editor<'_> {
    async fn check(
        &self,
        upload_id: &str,
        mode: &str,
        count: usize,
        expected: Option<bool>,
    ) -> anyhow::Result<()> {
        let mut profile = self.profile.clone();
        let h = &mut profile["harness"];
        h["http"]["url"] = json!(format!("http://127.0.0.1:{}/{mode}", self.port));
        if mode == "large" {
            h["response"]["capture"] = json!("streamed");
            h["http"]["max_response_bytes"] = json!(5_242_880);
        }
        if mode == "guided" {
            h["forward_context_assets"] = json!(true);
            h["request"]["mapping"]["guide"] = json!("assets.context.guide");
        }
        fs::write(&self.path, serde_yaml::to_string(&profile)?)?;
        let created = run_vigilo_json(
            &self.fixture.config,
            PRIMARY_ALIAS,
            POLICY,
            [
                "--config",
                path_arg(&self.path.with_file_name("System.toml"))?,
                "run",
                "create",
                "--profile-file",
                path_arg(&self.path)?,
                "--dataset-upload-id",
                upload_id,
            ],
        )?;
        let run: Uuid = serde_json::from_value(created["data"]["run_id"].clone())?;
        let status =
            drive_run_to_status(self.fixture, mode, PRIMARY_ALIAS, POLICY, run, "completed")
                .await?;
        let rows:Vec<(Option<bool>,Option<String>,String,String)>=sqlx::query_as(
            "SELECT r.raw_boolean,r.error_code,g.overall_status::text,r.outcome::text
             FROM evaluator_results r JOIN execution_aggregates g USING (run_id,run_shard,execution_id,attempt_id)
             WHERE r.run_id=$1 AND r.evaluator_ref=$2"
        ).bind(run).bind(ID).fetch_all(&self.fixture.primary).await?;
        assert_eq!(rows.len(), count, "{mode}: {status}");
        for (measurement, error, overall, outcome) in rows {
            assert_eq!(measurement, expected, "{mode}: {error:?}");
            if let Some(matches) = expected {
                assert_eq!(outcome, "completed");
                assert!(error.is_none());
                assert_eq!(overall, if matches { "passed" } else { "failed" });
            } else {
                assert_eq!(outcome, "error");
                assert_eq!(error.as_deref(), Some("invalid_response_image"));
                assert_eq!(overall, "error");
            }
        }
        if mode == "large" {
            let evidence: Value = sqlx::query_scalar(
                "SELECT response_evidence FROM execution_attempts WHERE run_id=$1",
            )
            .bind(run)
            .fetch_one(&self.fixture.primary)
            .await?;
            assert_eq!(evidence["location"]["streamed"], true);
            assert!(retained_bytes(&evidence).await?.len() > 4 * 1024 * 1024);
        }
        assert_eq!(
            status["data"]["gate_status"],
            if expected == Some(true) {
                "pass"
            } else {
                "fail"
            },
            "{mode}"
        );
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signed_image_edits_preserve_references_and_distinguish_errors() -> anyhow::Result<()> {
    let Some(mut f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let example = root.join("example/image-edit");
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    Box::pin(install(&f, root, dir)).await?;
    let mut server = tokio::process::Command::new("python3")
        .current_dir(&example)
        .args(["-B", "edit.py", "--port", "0"])
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut port = String::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        BufReader::new(server.stdout.take().unwrap()).read_line(&mut port),
    )
    .await??;
    let profile: Value = serde_yaml::from_slice(&fs::read(example.join("profile.yaml"))?)?;
    assert_eq!(profile["harness"]["http"]["url"], "http://agent:8080/edit");
    let system = f.config.write_runtime_config(None)?;
    let mut append = fs::OpenOptions::new().append(true).open(system.path())?;
    writeln!(
        append,
        "\n[runtime.agent.http]\nmax_streamed_response_bytes=5242880\n[runtime.worker.wasm]\nfuel_per_evaluation=10000000000\ntimeout_ms=30000"
    )?;
    f.config.system_file = Some(Arc::new(system));
    fs::write(
        dir.join("System.toml"),
        "[stack]\ntls_minimum='classical12'\n[runtime.agent.http]\nmax_streamed_response_bytes=5242880\n",
    )?;
    let editor = Editor {
        fixture: &f,
        profile,
        path: dir.join("profile.yaml"),
        port: port.trim().parse()?,
    };
    let local = upload(&f, &example.join("dataset.yaml"))?;
    for (mode, expected) in [
        ("edit", Some(true)),
        ("unchanged", Some(false)),
        ("wrong", Some(false)),
        ("malformed", None),
        ("missing", None),
        ("large", Some(true)),
    ] {
        Box::pin(editor.check(&local, mode, 1, expected)).await?;
    }

    let selected = upload(&f, &example.join("bundled.yaml"))?;
    Box::pin(editor.check(&selected, "edit", 3, Some(true))).await?;
    let path = dir.join("dataset.yaml");
    fs::write(
        &path,
        format!("cases:\n  bundled:\n    - evaluator: {ID}\n"),
    )?;
    let all = upload(&f, &path)?;
    Box::pin(editor.check(&all, "edit", 8, Some(true))).await?;

    // A local case and a different collection must coexist. Neither the
    // optional guide nor the expected file may leak into the default request.
    let local: Value = serde_yaml::from_slice(&fs::read(example.join("dataset.yaml"))?)?;
    let mut case = local["cases"][0].clone();
    case["assets"]["context"] = json!({"guide":{"path":"guide.txt","media_type":"text/plain"}});
    fs::write(dir.join("guide.txt"), "clockwise")?;
    fs::copy(example.join("source.png"), dir.join("source.png"))?;
    fs::copy(example.join("clockwise.png"), dir.join("clockwise.png"))?;
    fs::write(dir.join("local.jsonl"), format!("{case}\n"))?;
    fs::write(
        &path,
        format!(
            "cases:\n  files: [local.jsonl]\n  bundled:\n    - evaluator: {ID}\n      collections: [identity]\n"
        ),
    )?;
    let mixed = upload(&f, &path)?;
    Box::pin(editor.check(&mixed, "edit", 2, Some(true))).await?;

    fs::write(&path, serde_yaml::to_string(&json!({"cases":[case]}))?)?;
    let first = upload(&f, &path)?;
    Box::pin(editor.check(&first, "edit", 1, Some(true))).await?;
    fs::copy(example.join("source.png"), dir.join("clockwise.png"))?;
    let changed = upload(&f, &path)?;
    Box::pin(editor.check(&changed, "edit", 1, Some(false))).await?;
    Box::pin(editor.check(&first, "guided", 1, Some(true))).await?;
    server.kill().await?;
    Ok(())
}
