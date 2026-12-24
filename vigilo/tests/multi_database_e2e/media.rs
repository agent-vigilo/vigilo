//! Exercise raw media over the actual agent, Wasm, settlement and signed
//! object read paths. Only the small video seed is checked in. Each test
//! constructs the larger payload locally without requiring media tooling.

use super::*;

/// Use stored DEFLATE blocks for predictable size and optional ancillary padding.
fn png(side: u32, target: Option<usize>) -> anyhow::Result<Vec<u8>> {
    use anyhow::Context;
    use flate2::{
        Compression,
        Crc,
        write::ZlibEncoder,
    };
    fn chunk(out: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
        let mut crc = Crc::new();
        crc.update(kind);
        crc.update(data);
        out.extend_from_slice(&(data.len() as u32).to_be_bytes());
        out.extend_from_slice(kind);
        out.extend_from_slice(data);
        out.extend_from_slice(&crc.sum().to_be_bytes());
    }
    let mut image = b"\x89PNG\r\n\x1a\n".to_vec();
    let mut header = side.to_be_bytes().repeat(2);
    header.extend_from_slice(&[8, 2, 0, 0, 0]);
    chunk(&mut image, b"IHDR", &header);
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::none());
    let mut row = vec![0; 3 * side as usize];
    for y in 0..side {
        encoder.write_all(&[0])?;
        row.fill(y as u8);
        encoder.write_all(&row)?;
    }
    chunk(&mut image, b"IDAT", &encoder.finish()?);
    if let Some(bytes) = target {
        // Two 12-byte chunk envelopes remain, including IEND.
        let padding = bytes
            .checked_sub(image.len() + 24)
            .context("PNG target too small")?;
        chunk(&mut image, b"vpAg", &vec![0; padding]);
    }
    chunk(&mut image, b"IEND", &[]);
    Ok(image)
}

pub(super) fn fixture(media: &str) -> anyhow::Result<Vec<u8>> {
    match media {
        "application/octet-stream" => Ok(vec![0, 255, 42, 10]),
        "image/png" => png(1200, None),
        "video/mp4" => Ok(video::clip(4_194_304)),
        _ => anyhow::bail!("unknown media fixture"),
    }
}

#[path = "video.rs"]
mod video;

async fn seed_response_evaluator(cluster: &E2eFixture) -> anyhow::Result<()> {
    let wasm = std::env::var_os("VIGILO_E2E_RESPONSE_WASM_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../target/wasm32-wasip2/release/response_resource_fixture.wasm")
        });
    seed_evaluator(
        &cluster.config.primary_url,
        "fixture",
        "response-resource",
        &wasm,
    )
    .await
}

#[tokio::test]
async fn raw_media_scores_and_retains_verified_objects() -> anyhow::Result<()> {
    let Some(mut cluster) = E2eFixture::setup().await? else {
        return Ok(());
    };
    seed_response_evaluator(&cluster).await?;
    if std::env::var_os("VIGILO_E2E_ASSET_CAPACITY").is_some() {
        return Box::pin(soak::capacity::qualify(&mut cluster)).await;
    }
    if std::env::var_os("VIGILO_E2E_ASSET_SATURATION").is_some() {
        return Box::pin(soak::saturation::qualify(&mut cluster)).await;
    }
    let guest = std::env::var_os("VIGILO_E2E_CASE_ASSET_WASM_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../target/wasm32-wasip2/release/case_asset_fixture.wasm")
        });
    seed_evaluator(&cluster.config.primary_url, "fixture", "case-asset", &guest).await?;
    let input=json!({
        "run_id":"test","execution_id":"test","attempt_id":"test",
        "case":{"id":"one","task_type":"binary","input":{}},"actual":{},
        "assets":[
            {"role":"input","name":"sample","media_type":"application/octet-stream","base64":"Bw=="},
            {"role":"context","name":"orientation","media_type":"application/octet-stream","base64":"Bw=="},
            {"role":"expected","name":"answer","media_type":"application/octet-stream","base64":"Bw=="}
        ]
    }).to_string();
    let result = run_vigilo_json(
        &cluster.config,
        PRIMARY_ALIAS,
        "single-default",
        [
            "evaluator",
            "fixture/case-asset:0.1.0",
            "test",
            "--input",
            &input,
        ],
    )?;
    assert_eq!(
        result["data"]["output"]["outcome"],
        json!({"kind":"completed","value":{"kind":"binary","value":true}})
    );
    let system = cluster.config.write_runtime_config(None)?;
    let mut append = fs::OpenOptions::new().append(true).open(system.path())?;
    writeln!(
        append,
        "\n[runtime.agent.http]\nmax_request_bytes = 5242880\nmax_streamed_response_bytes = 5242880\n[runtime.worker.wasm]\nfuel_per_evaluation = 10000000000\ntimeout_ms = 30000"
    )?;
    cluster.config.system_file = Some(Arc::new(system));
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("System.toml");
    fs::write(
        &config,
        "[stack]\ntls_minimum='classical12'\n[runtime.agent.http]\nmax_request_bytes=5242880\nmax_streamed_response_bytes=5242880\n",
    )?;
    if std::env::var_os("VIGILO_E2E_ASSET_DELIVERY").is_some() {
        let gateway = std::env::var("VIGILO_E2E_MEDIA_GATEWAY")?;
        return Box::pin(soak::delivery::qualify(
            &cluster,
            &config,
            dir.path(),
            &gateway,
        ))
        .await;
    }
    for (name, media, streamed) in [
        ("small", "application/octet-stream", false),
        ("buffered", "application/octet-stream", false),
        ("opaque", "application/octet-stream", true),
        ("png", "image/png", true),
        ("mp4", "video/mp4", true),
    ] {
        let data = fixture(media)?;
        assert_eq!(
            data.len() > 4_194_304,
            matches!(media, "image/png" | "video/mp4")
        );
        assert!(data.len() <= 5_242_880);
        let digest = blake3::hash(&data).to_hex().to_string();
        // The fifth response needs a permit released by an earlier case.
        let count = 5;
        let run = submit(
            &cluster,
            &config,
            dir.path(),
            name,
            &cluster.agent.url,
            media,
            streamed,
            &data,
            count,
        )?;
        if name == "small" {
            use vigilo::operations::{
                Client,
                Config,
                placement::PlacementClient,
            };
            let operator = PlacementClient::new(
                Client::new(Config::new(cluster.config.primary_url.clone()))?,
                Default::default(),
            )?;
            let tenant: Uuid = sqlx::query_scalar("SELECT tenant_id FROM runs WHERE id=$1")
                .bind(run)
                .fetch_one(&cluster.primary)
                .await?;
            assert!(operator.run_storage_location(tenant, run).await.is_err());
        }
        let started = std::time::Instant::now();
        let status = drive_run_to_status(
            &cluster,
            name,
            PRIMARY_ALIAS,
            "single-default",
            run,
            "completed",
        )
        .await?;
        let duration = started.elapsed();
        let attempts = sqlx::query_as::<_, (Value, Option<f64>)>(
            "SELECT a.response_evidence,g.aggregate_score FROM execution_attempts a
             JOIN execution_aggregates g ON a.run_id=g.run_id AND a.run_shard=g.run_shard AND a.id=g.attempt_id
             WHERE a.run_id=$1"
        )
        .bind(run)
        .fetch_all(&cluster.primary)
        .await?;
        assert_eq!(attempts.len(), count);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM response_uploads WHERE run_id=$1")
                .bind(run)
                .fetch_one(&cluster.primary)
                .await?,
            0
        );
        if name == "small" {
            verify_operator_cleanup(&cluster, run, &attempts[0].0, &data.repeat(count)).await?;
            // Keep the nested storage SDK futures off the test thread stack.
            Box::pin(verify_hidden_release_recovery(
                &cluster,
                run,
                &attempts[0].0,
            ))
            .await?;
        }
        let mut keys = std::collections::BTreeSet::new();
        for (metadata, score) in attempts {
            assert_eq!(metadata["original_hash"], digest);
            assert_eq!(metadata["location"]["streamed"], streamed);
            keys.insert(
                metadata["location"]["object"]["key"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
            assert!(retained_bytes(&metadata).await? == data);
            assert_eq!(score, Some(1.0));
        }
        assert_eq!(keys.len(), if streamed { count } else { 1 });
        assert_eq!(status["data"]["gate_status"], "pass");
        println!(
            "response run {name}: cases={count} bytes_each={} objects={} drive_ms={}",
            data.len(),
            keys.len(),
            duration.as_millis()
        );
    }
    if let Ok(gateway) = std::env::var("VIGILO_E2E_MEDIA_GATEWAY") {
        Box::pin(soak::qualify(&cluster, &config, dir.path(), &gateway)).await?;
    }
    Ok(())
}

#[path = "media_soak.rs"]
mod soak;

#[allow(clippy::too_many_arguments)]
fn submit(
    cluster: &E2eFixture,
    config: &Path,
    directory: &Path,
    name: &str,
    url: &str,
    media: &str,
    streamed: bool,
    data: &[u8],
    count: usize,
) -> anyhow::Result<Uuid> {
    let digest = blake3::hash(data).to_hex().to_string();
    let profile_path = directory.join("profile.yaml");
    let dataset_path = directory.join("dataset.yaml");
    let mut profile: Value =
        serde_yaml::from_str(&profile_yaml(name, url, "fixture/response-resource:0.1.0"))?;
    profile["defaults"]["request_timeout_secs"] = json!(60);
    profile["harness"]["response"] = json!({"media_type":media});
    if streamed {
        profile["harness"]["response"]["capture"] = json!("streamed");
        profile["harness"]["http"]["max_response_bytes"] = json!(5_242_880);
    }
    let binding = &mut profile["case_groups"][0]["evaluators"][0];
    binding["normalization"] = json!({"method":"binary","false_score":0.0,"true_score":1.0});
    binding["config"] = json!(format!("{media}:{}:{digest}", data.len()));
    if matches!(name, "buffered" | "opaque") {
        let mut guest = binding.clone();
        guest["id"] = json!("case-asset");
        guest["ref"] = json!("fixture/case-asset:0.1.0");
        guest["config"] = json!({});
        profile["case_groups"][0]["evaluators"]
            .as_array_mut()
            .unwrap()
            .push(guest);
    }
    let mut dataset: Value = serde_yaml::from_str(
        &dataset_yaml(count, CaseMode::Passing)
            .replace("this is good and reliable", &format!("return {media}")),
    )?;
    // Keep the response-only soak campaign independent of request delivery.
    if matches!(name, "buffered" | "opaque" | "png" | "mp4") {
        fs::write(directory.join("private-source.bin"), data)?;
        fs::write(directory.join("private-reference.bin"), b"hidden answer")?;
        fs::write(directory.join("private-context.bin"), b"allowed guide")?;
        for case in dataset["cases"].as_array_mut().unwrap() {
            case["input"] = json!({"prompt":"copy exactly"});
            case["assets"] = json!({
                "input":{"sample":{"path":"private-source.bin","media_type":media}},
                "expected":{"answer":{"path":"private-reference.bin","media_type":"application/octet-stream"}},
                "context":{"orientation":{"path":"private-context.bin","media_type":"application/octet-stream"}}
            });
        }
        let h = &mut profile["harness"];
        h["request"] = if media == "application/octet-stream" {
            json!({"source":"assets.input.sample","media_type":media})
        } else {
            json!({"media_type":"multipart/form-data","mapping":{"file":"assets.input.sample","prompt":"input.prompt"}})
        };
        if name == "mp4" {
            h["forward_context_assets"] = json!(true);
            h["request"]["mapping"]["guide"] = json!("assets.context.orientation");
        } else if name == "png" {
            h["forward_context_assets"] = json!(false);
        }
    }
    fs::write(&profile_path, serde_yaml::to_string(&profile)?)?;
    fs::write(&dataset_path, serde_yaml::to_string(&dataset)?)?;
    let created = run_vigilo_json(
        &cluster.config,
        PRIMARY_ALIAS,
        "single-default",
        [
            "--config",
            path_arg(config)?,
            "run",
            "create",
            "--profile-file",
            path_arg(&profile_path)?,
            "--dataset-file",
            path_arg(&dataset_path)?,
        ],
    )?;
    let run = Uuid::parse_str(created["data"]["run_id"].as_str().unwrap())?;
    Ok(run)
}

/// Model a failed upload of the same pack. The caller verifies each committed
/// member again after the maintenance operation has removed the abandoned copy.
async fn verify_operator_cleanup(
    cluster: &E2eFixture,
    run: Uuid,
    metadata: &Value,
    bytes: &[u8],
) -> anyhow::Result<()> {
    use vigilo::operations::{
        Client,
        Config,
        placement::PlacementClient,
    };
    let config = fs::read_to_string(std::env::var("VIGILO_STORAGE_CONFIG")?)?;
    let storage: toml::Value = toml::from_str(&config)?;
    let bucket = storage["bucket"].as_str().unwrap();
    let prefix = storage["prefix"].as_str().unwrap();
    let loc = &metadata["location"];
    let binding = loc["binding"].as_str().unwrap();
    let digest = blake3::hash(bytes).to_hex().to_string();
    assert_eq!(loc["object"]["digest"], digest);
    let (tenant,shard,id)=sqlx::query_as::<_,(Uuid,i16,Uuid)>(
        "INSERT INTO response_uploads
           (tenant_id,run_id,run_shard,chunk_id,lease_token,write_epoch,binding,digest,byte_count,eligible_at)
         SELECT tenant_id,run_id,run_shard,id,gen_random_uuid(),1,$2,$3,$4,now()-interval '1 second'
         FROM run_chunks WHERE run_id=$1 LIMIT 1 RETURNING tenant_id,run_shard,upload_id"
    ).bind(run).bind(binding).bind(&digest).bind(bytes.len() as i64).fetch_one(&cluster.primary).await?;
    let key = format!(
        "{prefix}/tenants/{tenant}/runs/{run}/shards/{shard}/responses/{binding}/{id}/{digest}"
    );
    let client = hosted::storage_client().await?;
    client
        .put_object()
        .bucket(bucket)
        .key(&key)
        .if_none_match("*")
        .body(bytes.to_vec().into())
        .send()
        .await?;
    let operator = PlacementClient::new(
        Client::new(Config::new(cluster.config.primary_url.clone()))?,
        Default::default(),
    )?;
    let cancel = tokio_util::sync::CancellationToken::new();
    let cleanup = || operator.cleanup_response_uploads(PRIMARY_ALIAS, tenant, &config, 10, &cancel);
    assert_eq!(cleanup().await?, 1);
    let error = client
        .head_object()
        .bucket(bucket)
        .key(&key)
        .send()
        .await
        .unwrap_err();
    assert_eq!(error.raw_response().unwrap().status().as_u16(), 404);
    assert_eq!(cleanup().await?, 0);
    Ok(())
}

/// Archive and restore must operate on the run's pins even when the scorer
/// is unavailable for new work. A registry restore cannot rewrite the outcome.
async fn verify_hidden_release_recovery(
    cluster: &E2eFixture,
    run: Uuid,
    metadata: &Value,
) -> anyhow::Result<()> {
    use vigilo::operations::{
        Client,
        Config,
        Error,
        evaluators::{
            EvaluatorId,
            Options,
            State,
        },
    };
    let client = Client::new(Config::new(cluster.config.primary_url.clone()))?;
    let registry = client.evaluators("fixture", Options::default())?;
    let id = EvaluatorId::parse("fixture/response-resource:0.1.0")?;
    let release = registry.inspect(&id).await?;
    // The archive drill moves the run to another shard. Use the fixture's
    // child process so both database URLs stay isolated from parallel tests.
    let read = || {
        run_vigilo_json(
            &cluster.config,
            PRIMARY_ALIAS,
            "single-default",
            ["run", &run.to_string(), "results"],
        )
    };
    let results = read()?;
    assert_eq!(results["data"]["results"]["evaluator_result_count"], 5);
    assert!(results["data"]["results"]["scorecard"].is_object());
    registry
        .set_state(&id, State::Removed, Some("pause new evaluations".into()))
        .await?;
    assert!(matches!(
        registry.inspect(&id).await,
        Err(Error::EvaluatorNotFound(_))
    ));
    assert_eq!(read()?, results);
    Box::pin(verify_storage_transfer(cluster, run, metadata)).await?;
    assert_eq!(read()?, results);
    registry.restore(&id, "review complete").await?;
    assert_eq!(registry.inspect(&id).await?.id, release.id);
    assert_eq!(read()?, results);
    Ok(())
}

/// Exercise both database routing and physical storage changes using the same
/// immutable pack. A two-member page splits the five-member pack twice.
async fn verify_storage_transfer(
    cluster: &E2eFixture,
    run: Uuid,
    metadata: &Value,
) -> anyhow::Result<()> {
    use tokio_util::sync::CancellationToken;
    use vigilo::operations::{
        Client,
        Config,
        placement::{
            PlacementClient,
            RunStorageAction::{
                CopyFrom,
                Restore,
                Verify,
            },
            RunStorageObject,
            RunStorageTransfer,
        },
    };
    let open = || -> anyhow::Result<PlacementClient> {
        Ok(PlacementClient::new(
            Client::new(Config::new(cluster.config.primary_url.clone()))?,
            [(
                SHARD_DATABASE_URL_ENV.into(),
                cluster.config.shard_url.clone(),
            )]
            .into(),
        )?)
    };
    let operator = open()?;
    let (tenant, shard) = sqlx::query_as::<_, (Uuid, i16)>(
        "SELECT tenant_id,run_shard FROM execution_attempts WHERE run_id=$1 LIMIT 1",
    )
    .bind(run)
    .fetch_one(&cluster.primary)
    .await?;
    let original = operator.run_storage_location(tenant, run).await?;
    assert_eq!(original.version, 1);
    assert_eq!(original.original_binding, original.active_binding);
    assert!(
        operator
            .run_storage_location(Uuid::new_v4(), run)
            .await
            .is_err()
    );
    let source = fs::read_to_string(std::env::var("VIGILO_STORAGE_CONFIG")?)?;
    let mut target: toml::Value = toml::from_str(&source)?;
    let client = hosted::storage_client().await?;
    let bucket = target["bucket"].as_str().unwrap().to_owned();
    let prefix = format!("recovery-{run}");
    let key = metadata["location"]["object"]["key"].as_str().unwrap();
    let other_tenant = Uuid::new_v4();
    let unrelated = key.replacen(&tenant.to_string(), &other_tenant.to_string(), 1);
    assert_ne!(key, unrelated);
    let original_pack = client
        .get_object()
        .bucket(&bucket)
        .key(format!("{}/{}", target["prefix"].as_str().unwrap(), key))
        .send()
        .await?
        .body
        .collect()
        .await?
        .into_bytes();
    client
        .put_object()
        .bucket(&bucket)
        .key(format!(
            "{}/{}",
            target["prefix"].as_str().unwrap(),
            unrelated
        ))
        .if_none_match("*")
        .body(original_pack.to_vec().into())
        .send()
        .await?;
    target["prefix"] = toml::Value::String(prefix.clone());
    let archive = toml::to_string(&target)?;
    let cancel = CancellationToken::new();
    let request = |version, action, destination| RunStorageTransfer {
        tenant_id: tenant,
        run_id: run,
        operation_id: Uuid::new_v4(),
        expected_version: version,
        action,
        target_toml: destination,
        page_size: 2,
    };
    let finish = async |req: &RunStorageTransfer<'_>| -> anyhow::Result<Vec<RunStorageObject>> {
        let operator = open()?;
        let mut objects = vec![];
        for _ in 0..32 {
            let page = Box::pin(operator.transfer_run_storage(req, &cancel)).await?;
            objects.extend(page.objects);
            if page.complete {
                return Ok(objects);
            }
        }
        anyhow::bail!("storage transfer failed to finish")
    };
    assert!(finish(&request(1, Verify, &archive)).await.is_err());
    assert!(finish(&request(1, Restore, &source)).await.is_err());
    let inventory = finish(&request(1, Verify, &source)).await?;
    assert_eq!(inventory.iter().filter(|o| o.key == key).count(), 1);
    let expected = sqlx::query_scalar::<_, String>(
        "SELECT object_key FROM run_plan_objects WHERE run_id=$1 AND kind<>'probe'
        UNION ALL SELECT object_key FROM dataset_upload_objects WHERE upload_id=(SELECT dataset_upload_id FROM run_plans WHERE run_id=$1) AND kind<>'probe'
        UNION ALL SELECT DISTINCT response_evidence #>> '{location,object,key}' FROM execution_attempts WHERE run_id=$1",
    )
    .bind(run).fetch_all(&cluster.primary).await?;
    assert_eq!(inventory.len(), expected.len());
    assert!(
        expected
            .iter()
            .all(|key| inventory.iter().any(|o| o.key == *key))
    );
    let stale = request(1, CopyFrom(&source), &archive);
    assert!(
        !operator
            .transfer_run_storage(&stale, &cancel)
            .await?
            .complete
    );
    run_vigilo_ok(
        &cluster.config,
        PRIMARY_ALIAS,
        "single-default",
        [
            "run",
            &run.to_string(),
            "shard",
            &shard.to_string(),
            "move",
            "--to",
            SHARD_ALIAS,
        ],
    )?;
    assert!(
        operator
            .transfer_run_storage(&stale, &cancel)
            .await
            .is_err()
    );
    assert_eq!(finish(&request(1, Verify, &source)).await?, inventory);
    let bucket = bucket.as_str();
    let archive_key = format!("{prefix}/{key}");
    client
        .put_object()
        .bucket(bucket)
        .key(&archive_key)
        .if_none_match("*")
        .body(
            vec![
                42;
                metadata["location"]["object"]["byte_count"]
                    .as_u64()
                    .unwrap() as usize
            ]
            .into(),
        )
        .send()
        .await?;
    let movement = request(1, CopyFrom(&source), &archive);
    let first = operator.transfer_run_storage(&movement, &cancel).await?;
    assert!(!first.complete && !first.objects.is_empty());
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(matches!(
        operator.transfer_run_storage(&movement, &cancelled).await,
        Err(vigilo::operations::Error::Cancelled)
    ));
    let mut changed = request(1, Verify, &source);
    changed.operation_id = movement.operation_id;
    assert!(
        operator
            .transfer_run_storage(&changed, &cancel)
            .await
            .is_err()
    );
    let failure = finish(&movement).await.unwrap_err();
    assert!(
        format!("{failure:#}").contains("MissingGovernanceRetention"),
        "unexpected transfer failure {failure:#}"
    );
    assert_eq!(operator.run_storage_location(tenant, run).await?, original);
    // Remove only the deliberately corrupt fixture so a fresh client can resume.
    client
        .delete_object()
        .bucket(bucket)
        .key(&archive_key)
        .send()
        .await?;
    // A successful last PUT alone cannot activate an archive. After the
    // copy pass, force a new client to prove it can restore without source
    // credentials. An unavailable destination must leave the old route live.
    let mut remaining = Vec::new();
    for _ in 0..8 {
        let page = Box::pin(operator.transfer_run_storage(&movement, &cancel)).await?;
        assert!(!page.complete, "cutover preceded the restore drill");
        remaining.extend(page.objects);
        if !remaining.is_empty() {
            break;
        }
    }
    assert_eq!(remaining, inventory[inventory.len() - 1..]);
    assert_eq!(operator.run_storage_location(tenant, run).await?, original);
    let denied = |config: &str| -> anyhow::Result<String> {
        let mut owner: toml::Value = toml::from_str(config)?;
        owner["credential_variables"]["secret_key"] =
            toml::Value::String("VIGILO_UNSET_DRILL_SECRET".into());
        Ok(toml::to_string(&owner)?)
    };
    let inaccessible = denied(&archive)?;
    let unavailable = RunStorageTransfer {
        target_toml: &inaccessible,
        ..movement
    };
    assert!(finish(&unavailable).await.is_err());
    assert_eq!(operator.run_storage_location(tenant, run).await?, original);
    let offline = denied(&source)?;
    let drill = RunStorageTransfer {
        action: CopyFrom(&offline),
        ..movement
    };
    assert!(finish(&drill).await?.is_empty());
    let active = operator.run_storage_location(tenant, run).await?;
    assert_eq!(active.original_binding, original.original_binding);
    assert_ne!(active.active_binding, original.active_binding);
    assert_eq!(active.version, 2);
    let archived = client
        .get_object()
        .bucket(bucket)
        .key(&archive_key)
        .send()
        .await?
        .body
        .collect()
        .await?
        .into_bytes();
    assert_eq!(archived, original_pack);
    let absent = client
        .head_object()
        .bucket(bucket)
        .key(format!("{prefix}/{unrelated}"))
        .send()
        .await
        .unwrap_err();
    assert_eq!(absent.raw_response().unwrap().status().as_u16(), 404);
    let mut foreign = request(2, Verify, &archive);
    foreign.tenant_id = other_tenant;
    assert!(finish(&foreign).await.is_err());
    assert!(finish(&request(1, Verify, &source)).await.is_err());
    assert!(
        finish(&request(2, CopyFrom(&source), &source))
            .await
            .is_err()
    );
    assert_eq!(finish(&request(2, Verify, &archive)).await?, inventory);
    // Recover into an empty third namespace using only the archived copy.
    target["prefix"] = toml::Value::String(format!("restore-{run}"));
    let restored_config = toml::to_string(&target)?;
    assert!(
        finish(&request(2, Restore, &restored_config))
            .await
            .is_err()
    );
    assert_eq!(operator.run_storage_location(tenant, run).await?, active);
    assert_eq!(
        finish(&request(2, CopyFrom(&archive), &restored_config)).await?,
        inventory
    );
    assert_eq!(
        finish(&request(3, Verify, &restored_config)).await?,
        inventory
    );
    assert_eq!(finish(&request(3, Restore, &source)).await?, inventory);
    assert!(
        finish(&request(1, CopyFrom(&source), &archive))
            .await
            .is_err()
    );
    let restored = operator.run_storage_location(tenant, run).await?;
    assert_eq!(restored.active_binding, original.original_binding);
    assert_eq!(restored.version, 4);
    let unchanged: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM execution_attempts WHERE run_id=$1 AND response_evidence=$2)",
    )
    .bind(run)
    .bind(metadata)
    .fetch_one(&cluster.shard)
    .await?;
    assert!(unchanged);
    Ok(())
}

/// Compare the entire request with the permitted representation, including
/// all framing. Returning only the matched file makes the Wasm digest check
/// depend on the actual upload.
pub(super) fn echo(head: &str, body: &[u8], stream: &mut impl Write) -> anyhow::Result<bool> {
    let Some(content) = head
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.eq_ignore_ascii_case("content-type"))
        .map(|(_, v)| v.trim())
    else {
        return Ok(false);
    };
    let boundary = content.strip_prefix("multipart/form-data; boundary=");
    if content != "application/octet-stream" && boundary.is_none() {
        return Ok(false);
    }
    anyhow::ensure!(head.starts_with("POST ") && !head.to_ascii_lowercase().contains("x-vigilo-"));
    let (media, bytes) = if let Some(boundary) = boundary {
        let media=if body.starts_with(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"file\"\r\nContent-Type: image/png").as_bytes()){"image/png"}else{"video/mp4"};
        let prefix = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"file\"\r\nContent-Type: {media}\r\n\r\n"
        );
        let video_mode = head
            .split_whitespace()
            .nth(1)
            .and_then(|path| path.strip_prefix("/v1/agent/invoke/video/"));
        let mut suffix = String::new();
        if media == "video/mp4" && video_mode.is_none() {
            suffix.push_str(&format!("\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"guide\"; filename=\"file\"\r\nContent-Type: application/octet-stream\r\n\r\nallowed guide"));
        }
        suffix.push_str(&format!("\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"prompt\"\r\nContent-Type: text/plain\r\n\r\ncopy exactly\r\n--{boundary}--\r\n"));
        let file = body
            .strip_prefix(prefix.as_bytes())
            .and_then(|b| b.strip_suffix(suffix.as_bytes()))
            .ok_or_else(|| anyhow::anyhow!("unexpected multipart framing or content"))?;
        if let Some(mode) = video_mode {
            anyhow::ensure!(media == "video/mp4");
            video::respond(mode, file, stream)?;
            return Ok(true);
        }
        anyhow::ensure!(file == fixture(media)?);
        (media, file)
    } else {
        anyhow::ensure!(body == fixture(content)?);
        (content, body)
    };
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: {media}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        bytes.len()
    )?;
    stream.write_all(bytes)?;
    Ok(true)
}
