//! Exercise raw media over the actual agent, Wasm, settlement and signed
//! object read paths. Only the small video seed is checked in. Each test
//! constructs the larger payload locally without requiring media tooling.

use super::*;

/// A stored DEFLATE stream keeps the generated PNG above the buffered limit.
fn png() -> anyhow::Result<Vec<u8>> {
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
    let side = 1200u32;
    let mut header = side.to_be_bytes().repeat(2);
    header.extend_from_slice(&[8, 2, 0, 0, 0]);
    chunk(&mut image, b"IHDR", &header);
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::none());
    for y in 0..side {
        encoder.write_all(&[0])?;
        encoder.write_all(&[y as u8; 3600])?;
    }
    chunk(&mut image, b"IDAT", &encoder.finish()?);
    chunk(&mut image, b"IEND", &[]);
    Ok(image)
}

pub(super) fn fixture(media: &str) -> anyhow::Result<Vec<u8>> {
    match media {
        "application/octet-stream" => Ok(vec![0, 255, 42, 10]),
        "image/png" => png(),
        "video/mp4" => {
            // One second of a 32x32 MPEG-4 test pattern at four frames per
            // second. A standards-defined free space box preserves playback.
            let mut clip = include_bytes!("../fixtures/media/pattern.mp4").to_vec();
            let size = 4_194_304u32;
            clip.extend_from_slice(&size.to_be_bytes());
            clip.extend_from_slice(b"free");
            clip.resize(clip.len() + size as usize - 8, 0);
            Ok(clip)
        }
        _ => anyhow::bail!("unknown media fixture"),
    }
}

#[tokio::test]
async fn raw_media_scores_and_retains_verified_objects() -> anyhow::Result<()> {
    let Some(mut cluster) = E2eFixture::setup().await? else {
        return Ok(());
    };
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
    .await?;
    let system = cluster.config.write_runtime_config(None)?;
    let mut append = fs::OpenOptions::new().append(true).open(system.path())?;
    writeln!(
        append,
        "\n[runtime.agent.http]\nmax_streamed_response_bytes = 5242880\n[runtime.worker.wasm]\nfuel_per_evaluation = 10000000000\ntimeout_ms = 30000"
    )?;
    cluster.config.system_file = Some(Arc::new(system));
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("System.toml");
    fs::write(
        &config,
        "[stack]\ntls_minimum='classical12'\n[runtime.agent.http]\nmax_streamed_response_bytes=5242880\n",
    )?;
    for (name, media) in [
        ("small", "application/octet-stream"),
        ("png", "image/png"),
        ("mp4", "video/mp4"),
    ] {
        let streamed = name != "small";
        let data = fixture(media)?;
        assert_eq!(data.len() > 4_194_304, streamed);
        assert!(data.len() <= 5_242_880);
        let digest = blake3::hash(&data).to_hex().to_string();
        // The fifth response needs a permit released by an earlier case.
        let count = 5;
        let profile_path = dir.path().join("profile.yaml");
        let dataset_path = dir.path().join("dataset.yaml");
        let mut profile: Value = serde_yaml::from_str(&profile_yaml(
            name,
            &cluster.agent.url,
            "fixture/response-resource:0.1.0",
        ))?;
        profile["defaults"]["request_timeout_secs"] = json!(60);
        profile["agent"].as_object_mut().unwrap().remove("response");
        profile["agent"]["config"] = json!({"request_format":"vigilo_case"});
        if streamed {
            profile["agent"]["config"]["response_media_type"] = json!(media);
            profile["harness"]["http"]["max_response_bytes"] = json!(5_242_880);
        }
        let binding = &mut profile["case_groups"][0]["evaluators"][0];
        binding["normalization"] = json!({"method":"binary","false_score":0.0,"true_score":1.0});
        binding["config"] = json!(format!("{media}:{}:{digest}", data.len()));
        fs::write(&profile_path, serde_yaml::to_string(&profile)?)?;
        let dataset = dataset_yaml(count, CaseMode::Passing)
            .replace("this is good and reliable", &format!("return {media}"));
        fs::write(&dataset_path, dataset)?;
        let created = run_vigilo_json(
            &cluster.config,
            PRIMARY_ALIAS,
            "single-default",
            [
                "--config",
                path_arg(&config)?,
                "run",
                "create",
                "--profile-file",
                path_arg(&profile_path)?,
                "--dataset-file",
                path_arg(&dataset_path)?,
            ],
        )?;
        let run = Uuid::parse_str(created["data"]["run_id"].as_str().unwrap())?;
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
        if !streamed {
            verify_operator_cleanup(&cluster, run, &attempts[0].0, &data.repeat(count)).await?;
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
    Ok(())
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
