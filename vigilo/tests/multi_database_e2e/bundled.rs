//! Publish signed case sources separately from the scorer. Only the finalized
//! dataset and run snapshot should be necessary to retry or replay a chunk.
use super::*;

const POLICY: &str = "single-default";

fn case(prompt: &str, task: &str) -> Value {
    // The mock agent rejects any leaked private field and returns a distinct
    // response when the profile explicitly selects the public context field.
    json!({"id":Uuid::now_v7(), "task_type":task,
        "input":{"user_message":prompt},
        "expected":{"label":"positive","private":"force-agent-error"},
        "context":{"private":"force-agent-error","hint":"force-resource-response"}})
}

/// Reuse the built scorer component. Packaging embeds the fixture release
/// identity, so the test needs neither a compiler invocation nor a network.
pub(super) async fn publish(
    f: &E2eFixture,
    signer: &publisher_fixture::Signer,
    version: &str,
    rows: &[Value],
    files: &[(&str, String)],
) -> anyhow::Result<String> {
    let dir = tempfile::tempdir()?;
    publish_in(f, signer, version, &[rows], files, dir.path()).await
}

/// Let transfer tests retain the original package as an independent byte oracle.
pub(super) async fn publish_in(
    f: &E2eFixture,
    signer: &publisher_fixture::Signer,
    version: &str,
    collections: &[&[Value]],
    files: &[(&str, String)],
    root: &Path,
) -> anyhow::Result<String> {
    let archive = package_in(f, version, collections, files, root)?;
    let publisher = fixture_publisher(&f.config.primary_url, "fixture")?;
    let prepared = publisher
        .prepare_local_package(&archive, &tokio_util::sync::CancellationToken::new())
        .await?;
    publisher.publish(signer.attach(prepared)?).await?;
    Ok(format!("fixture/sentiment-basic-en:{version}"))
}

/// Package independently of publication so a destination can import into
/// a registry that has never seen this archive or its cases.
pub(super) fn package_in(
    f: &E2eFixture,
    version: &str,
    collections: &[&[Value]],
    files: &[(&str, String)],
    root: &Path,
) -> anyhow::Result<PathBuf> {
    let src = root.join("evaluators/sentiment-basic-en");
    fs::create_dir_all(src.join("src"))?;
    fs::write(src.join("src/lib.rs"), "")?;
    fs::write(
        src.join("Cargo.toml"),
        format!(
            r#"[package]
name = "sentiment-basic-en"
version = "{version}"
edition = "2024"
"#
        ),
    )?;
    let wit = "vigilo/wit/evaluator/v1.0.0/evaluator.wit";
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    fs::create_dir_all(root.join(wit).parent().unwrap())?;
    fs::copy(repo.join(wit), root.join(wit))?;
    let mut manifest = fs::read_to_string(repo.join("evaluators/sentiment-basic-en/Vigilo.toml"))?;
    for (path, contents) in files {
        fs::write(src.join(path), contents)?;
    }
    for (i, rows) in collections.iter().enumerate() {
        let name = if i == 0 {
            "baseline".to_string()
        } else {
            format!("group{i}")
        };
        let path = if i == 0 {
            "suite.jsonl".to_string()
        } else {
            format!("suite{i}.jsonl")
        };
        manifest.push_str(&format!(
            "\n[[cases.collections]]\nname='{name}'\nfiles=['{path}']\n"
        ));
        let mut file = fs::File::create(src.join(path))?;
        for row in *rows {
            writeln!(file, "{row}")?;
        }
    }
    fs::write(src.join("Vigilo.toml"), manifest)?;
    let wasm = root.join("target").join(SENTIMENT_WASM_TARGET_PATH);
    fs::create_dir_all(wasm.parent().unwrap())?;
    fs::copy(sentiment_wasm_path()?, wasm)?;
    let archive = root.join("fixture.tar.gz");
    let result = vigilo_command(&f.config, SHARD_ALIAS, POLICY)
        .env("CARGO_TARGET_DIR", root.join("target"))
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
    Ok(archive)
}

fn upload(f: &E2eFixture, release: &str, local: &Value) -> anyhow::Result<String> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("dataset.json");
    fs::write(dir.path().join("local.jsonl"), format!("{local}\n"))?;
    let dataset = json!({"cases":{
        "files":["local.jsonl"],
        "bundled":[{"evaluator":release,"collections":["baseline"]}]
    }});
    fs::write(&path, dataset.to_string())?;
    let id = Uuid::now_v7().to_string();
    run_vigilo_ok(
        &f.config,
        SHARD_ALIAS,
        POLICY,
        [
            "dataset",
            "upload",
            "--upload-id",
            &id,
            "--input-file",
            path_arg(&path)?,
            "--input-format",
            "json",
            "--storage-config",
            &std::env::var("VIGILO_STORAGE_CONFIG")?,
        ],
    )?;
    Ok(id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_sources_route_retry_and_replay() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let signer = publisher_fixture::Signer::register(&f.primary, "fixture").await?;
    let local = case("local", "classification");
    let original = case("original", "review");
    let first = publish(&f, &signer, "1.0.0", std::slice::from_ref(&original), &[]).await?;
    let source_pin: String = sqlx::query_scalar(
        "SELECT publication_id FROM evaluator_package_releases WHERE registry_ref=$1",
    )
    .bind(&first)
    .fetch_one(&f.primary)
    .await?;
    let pinned_source = format!("hint/sentiment-basic-en:1.0.0@{source_pin}");
    let upload_id = upload(&f, &pinned_source, &local)?;
    let dir = tempfile::tempdir()?;
    let profile = dir.path().join("profile.yaml");
    let mut config: Value = serde_yaml::from_str(&profile_yaml(
        "mixed",
        &f.agent.url,
        SENTIMENT_EVALUATOR_REF,
    ))?;
    fs::write(&profile, serde_yaml::to_string(&config)?)?;
    let args = [
        "run",
        "create",
        "--profile-file",
        path_arg(&profile)?,
        "--dataset-upload-id",
        &upload_id,
    ];
    let rejected = run_vigilo_output(&f.config, SHARD_ALIAS, POLICY, args)?;
    assert!(!rejected.status.success(), "{rejected:?}");
    let diagnostic = format!(
        "{}{}",
        String::from_utf8_lossy(&rejected.stderr),
        String::from_utf8_lossy(&rejected.stdout)
    );
    assert!(
        diagnostic.contains(&format!("{first} [baseline] suite.jsonl:1")),
        "{diagnostic}"
    );
    assert!(diagnostic.contains("did not match any case_group"));
    let mut group = config["case_groups"][0].clone();
    group["id"] = json!("reviews");
    group["applies_to"] = json!({"task_type":"review"});
    group["evaluators"][0]["id"] = json!("review_score");
    config["case_groups"].as_array_mut().unwrap().push(group);
    fs::write(&profile, serde_yaml::to_string(&config)?)?;
    let create = |id: &str| -> anyhow::Result<Uuid> {
        let result = run_vigilo_json(
            &f.config,
            SHARD_ALIAS,
            POLICY,
            [
                "run",
                "create",
                "--profile-file",
                path_arg(&profile)?,
                "--dataset-upload-id",
                id,
            ],
        )?;
        Ok(serde_json::from_value(result["data"]["run_id"].clone())?)
    };
    let download = |name: &str| -> anyhow::Result<Vec<u8>> {
        let path = dir.path().join(name);
        run_vigilo_ok(
            &f.config,
            SHARD_ALIAS,
            POLICY,
            [
                "dataset",
                &upload_id,
                "download",
                "--storage-config",
                &std::env::var("VIGILO_STORAGE_CONFIG")?,
                "--output-file",
                path_arg(&path)?,
            ],
        )?;
        Ok(fs::read(path)?)
    };
    let run = create(&upload_id)?;
    let before = download("before.jsonl")?;
    let mut edited = original.clone();
    edited["input"]["user_message"] = json!("edited");
    let mut added = case("additional", "classification");
    added["case_group"] = json!("reviews");
    let changed = [edited, added];
    let second = publish(&f, &signer, "1.1.0", &changed, &[]).await?;
    let newer = upload(&f, &second, &local)?;
    // A disabled source cannot be newly imported. The scorer is independent.
    let disabled = sqlx::query("UPDATE evaluators SET state='disabled' WHERE namespace='fixture'")
        .execute(&f.primary)
        .await?;
    assert_eq!(disabled.rows_affected(), 2);
    run_vigilo_ok(&f.config, SHARD_ALIAS, POLICY, ["coordinator", "once"])?;
    let mut owner: toml::Value = toml::from_str(&fs::read_to_string(std::env::var(
        "VIGILO_STORAGE_CONFIG",
    )?)?)?;
    let proxy =
        recovery::storage_proxy::Proxy::start(owner["endpoint"].as_str().unwrap().into()).await?;
    proxy.set(recovery::storage_proxy::CORRUPT_SECOND_SEGMENT);
    owner.as_table_mut().unwrap().insert(
        "read_endpoint_variable".into(),
        "VIGILO_TEST_CORRUPT_ENDPOINT".into(),
    );
    let storage = dir.path().join("storage.toml");
    fs::write(&storage, toml::to_string(&owner)?)?;
    let worker = runtime_command(&f.config, SHARD_ALIAS, POLICY, &["worker", "once"])
        .env("VIGILO_STORAGE_CONFIG", storage)
        .env("VIGILO_TEST_CORRUPT_ENDPOINT", &proxy.endpoint)
        .output()?;
    assert!(worker.status.success(), "{worker:?}");
    assert!(*proxy.faults.borrow() > 0, "{worker:?}");
    assert_eq!(execution_count(&f.shard, run).await?, 0);
    assert_eq!(run_chunk_status_count(&f.shard, run, "pending").await?, 1);
    let pinned = [local.clone(), original];
    settle(&f, run, &pinned).await?;
    settle(
        &f,
        create(&newer)?,
        &[local, changed[0].clone(), changed[1].clone()],
    )
    .await?;
    config["harness"]["request"] = json!({"mapping":{
        "message":"input.user_message", "hint":"context.hint"
    }});
    fs::write(&profile, serde_yaml::to_string(&config)?)?;
    let denied = run_vigilo_output(&f.config, SHARD_ALIAS, POLICY, args)?;
    assert!(!denied.status.success(), "{denied:?}");
    assert!(
        String::from_utf8_lossy(&denied.stderr).contains("context"),
        "{denied:?}"
    );
    config["harness"]["forward_case_context"] = json!(true);
    fs::write(&profile, serde_yaml::to_string(&config)?)?;
    let replay = create(&upload_id)?;
    settle(&f, replay, &pinned).await?;
    assert_eq!(before, download("after.jsonl")?);
    assert_eq!(&parse_jsonl(&before)?[1..], &pinned);
    for (id, forwarded) in [(run, false), (replay, true)] {
        let responses: Vec<Value> = sqlx::query_scalar(
            "SELECT response_evidence FROM execution_attempts WHERE run_id=$1 AND status='completed'"
        ).bind(id).fetch_all(&f.shard).await?;
        assert_eq!(responses.len(), pinned.len());
        for response in responses {
            let bytes = retained_bytes(&response).await?;
            let raw = bytes
                .strip_suffix(b"good reliable response")
                .expect("mapped message");
            let body: Value = serde_json::from_slice(raw)?;
            assert_eq!(body.get("data").is_some(), forwarded);
        }
    }
    Ok(())
}

async fn settle(f: &E2eFixture, run: Uuid, expected: &[Value]) -> anyhow::Result<()> {
    let status =
        drive_run_to_status(f, "mixed sources", SHARD_ALIAS, POLICY, run, "completed").await?;
    assert_eq!(status["data"]["gate_status"], "pass");
    assert_eq!(status["data"]["terminal_execution_count"], expected.len());
    let chunks: Vec<(i32, i32)> = sqlx::query_as(
        "SELECT ordinal_start,ordinal_end FROM run_chunks WHERE run_id=$1 AND status='completed'",
    )
    .bind(run)
    .fetch_all(&f.shard)
    .await?;
    assert_eq!(chunks, vec![(0, i32::try_from(expected.len())?)]);
    let rows: Vec<Value> = sqlx::query_scalar(
        "SELECT jsonb_build_object('id',case_id, 'input',input_payload, 'expected',expected_output,
                'group',profile_group_id, 'status',status, 'attempt',current_attempt_no)
         FROM executions WHERE run_id=$1",
    )
    .bind(run)
    .fetch_all(&f.shard)
    .await?;
    assert_eq!(rows.len(), expected.len());
    for (index, case) in expected.iter().enumerate() {
        let group = if index == 0 { "sentiment" } else { "reviews" };
        let wanted = json!({
            "id":case["id"], "input":case["input"], "expected":case["expected"],
            "group":group, "status":"completed", "attempt":1
        });
        assert!(rows.contains(&wanted), "{wanted} missing from {rows:?}");
    }
    Ok(())
}
