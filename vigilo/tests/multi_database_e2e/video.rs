//! Test video integrity across dataset publication, multipart delivery, Wasm
//! range reads and retained evidence. A complete but wrong response is scored.
//! A failed transfer must never reach the evaluator or publish a response.
use anyhow::Context;

use super::*;

const SHORT: usize = 133_197;
const DIGEST: &str = "7fe441464259388041ea6cdeaa0cbc95f21319456531cdd0c11fdaa095cddcaf";
const MAX: usize = 16 * 1024 * 1024;
const MAX_DIGEST: &str = "c62a72f43af109b3ec02f98c4d8bd72d9fa5630e150bcd38abdbfbc17d3c3526";
const SEED: &[u8] = include_bytes!("../fixtures/media/pattern.mp4");
const POLICY: &str = "single-default";

/// One second of a 32×32 test pattern at four frames per second. A standard
/// MP4 free space box changes transfer size without changing decoded frames.
pub(super) fn clip(free: u32) -> Vec<u8> {
    let mut bytes = SEED.to_vec();
    bytes.extend_from_slice(&free.to_be_bytes());
    bytes.extend_from_slice(b"free");
    bytes.resize(SEED.len() + free as usize, 0);
    bytes
}

pub(super) fn respond(mode: &str, file: &[u8], stream: &mut impl Write) -> anyhow::Result<()> {
    anyhow::ensure!(file.len() == SHORT && blake3::hash(file).to_hex().as_str() == DIGEST);
    let mut body = file.to_vec();
    let mut media = "video/mp4";
    match mode {
        "buffered" | "streamed" | "interrupted" => (),
        "maximum" => body = clip((MAX - SEED.len()) as u32),
        "truncated" => body.truncate(SHORT - 1),
        "corrupt" => body[SHORT - 2] ^= 1,
        "overflow" => body.push(0),
        "wrongtype" => media = "application/octet-stream",
        _ => anyhow::bail!("unknown video mode"),
    }
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: {media}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    if mode == "interrupted" {
        body.truncate(SHORT / 2);
    }
    stream.write_all(&body)?;
    Ok(())
}

#[tokio::test]
async fn video_integrity_tracks_publication_and_attempt() -> anyhow::Result<()> {
    let Some(mut f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    seed_response_evaluator(&f).await?;
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    let dataset = dir.join("dataset.yaml");
    let source = dir.join("clip.mp4");
    fs::write(
        &dataset,
        "cases:\n  - task_type: classification\n    input: {prompt: copy exactly}\n    assets:\n      input:\n        sample: {path: clip.mp4, media_type: video/mp4}\n",
    )?;
    let bytes = clip(128 * 1024);
    assert_eq!(bytes.len(), SHORT);
    assert_eq!(blake3::hash(&bytes).to_hex().as_str(), DIGEST);
    fs::write(&source, &bytes)?;
    let upload = upload_dataset(&f, &dataset)?;
    // The run must use its publication, even after the source changes.
    fs::OpenOptions::new()
        .write(true)
        .open(&source)?
        .set_len(8 * 1024 * 1024 + 1)?;
    let rejected = Uuid::now_v7();
    let error = upload_dataset_as(&f, &dataset, rejected).unwrap_err();
    assert!(
        error.to_string().contains("asset exceeds byte limit"),
        "{error}"
    );
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM dataset_catalog WHERE id=$1)")
            .bind(rejected)
            .fetch_one(&f.primary)
            .await?
    );

    let system = f.config.write_runtime_config(None)?;
    let mut append = fs::OpenOptions::new().append(true).open(system.path())?;
    let http = format!("\n[runtime.agent.http]\nmax_streamed_response_bytes={MAX}\n");
    writeln!(
        append,
        "{http}[runtime.worker.wasm]\nfuel_per_evaluation=10000000000\ntimeout_ms=30000"
    )?;
    f.config.system_file = Some(Arc::new(system));
    fs::write(
        dir.join("System.toml"),
        format!("[stack]\ntls_minimum='classical12'\n{http}"),
    )?;
    for mode in [
        "buffered",
        "streamed",
        "corrupt",
        "truncated",
        "interrupted",
        "overflow",
        "wrongtype",
        "maximum",
    ] {
        Box::pin(check(&f, dir, &upload, mode))
            .await
            .with_context(|| format!("video {mode}"))?;
    }
    Ok(())
}

async fn check(f: &E2eFixture, dir: &Path, upload: &str, mode: &str) -> anyhow::Result<()> {
    let (length, digest) = if mode == "maximum" {
        (MAX, MAX_DIGEST)
    } else {
        (SHORT, DIGEST)
    };
    let url = format!("{}/video/{mode}", f.agent.url);
    let mut profile: Value = serde_yaml::from_str(&profile_yaml(
        "video",
        &url,
        "fixture/response-resource:0.1.0",
    ))?;
    profile["defaults"]["request_timeout_secs"] = json!(60);
    let h = &mut profile["harness"];
    h["request"] = json!({"media_type":"multipart/form-data","mapping":{"file":"assets.input.sample","prompt":"input.prompt"}});
    h["response"] = json!({"media_type":"video/mp4"});
    if mode != "buffered" {
        h["response"]["capture"] = json!("streamed");
    }
    h["http"]["max_response_bytes"] = json!(length);
    let evaluator = &mut profile["case_groups"][0]["evaluators"][0];
    evaluator["normalization"] = json!({"method":"binary","false_score":0.0,"true_score":1.0});
    evaluator["config"] = json!(format!("video/mp4:{length}:{digest}"));
    let path = dir.join("profile.yaml");
    fs::write(&path, serde_yaml::to_string(&profile)?)?;
    let created = run_vigilo_json(
        &f.config,
        PRIMARY_ALIAS,
        POLICY,
        [
            "--config",
            path_arg(&dir.join("System.toml"))?,
            "run",
            "create",
            "--profile-file",
            path_arg(&path)?,
            "--dataset-upload-id",
            upload,
        ],
    )?;
    let run: Uuid = serde_json::from_value(created["data"]["run_id"].clone())?;
    let status = drive_run_to_status(f, mode, PRIMARY_ALIAS, POLICY, run, "completed").await?;
    type Attempt = (
        Uuid,
        Uuid,
        String,
        Uuid,
        Value,
        Option<bool>,
        Option<String>,
    );
    let rows = sqlx::query_as::<_, Attempt>(
        "SELECT p.dataset_upload_id,e.id,e.case_hash,a.id,a.response_evidence,
                r.raw_boolean,a.outcome_summary #>> '{agent_failure,kind}'
         FROM run_plans p JOIN executions e USING (run_id)
         JOIN execution_attempts a ON (a.run_id,a.run_shard,a.execution_id)=(e.run_id,e.run_shard,e.id)
         LEFT JOIN evaluator_results r ON (r.run_id,r.run_shard,r.execution_id,r.attempt_id)=(a.run_id,a.run_shard,e.id,a.id)
         WHERE p.run_id=$1"
    ).bind(run).fetch_all(&f.primary).await?;
    assert_eq!(rows.len(), 1, "{mode}");
    let (publication, execution, case_hash, attempt, packet, measurement, failure) =
        rows.into_iter().next().unwrap();
    assert_eq!(publication.to_string(), upload);
    let expected_failure = match mode {
        "interrupted" => Some("transport"),
        "overflow" => Some("body_limit"),
        "wrongtype" => Some("invalid_response"),
        _ => None,
    };
    assert_eq!(failure.as_deref(), expected_failure, "{mode}");
    let expected = expected_failure
        .is_none()
        .then_some(!matches!(mode, "corrupt" | "truncated"));
    assert_eq!(measurement, expected, "{mode} {status}");
    assert_eq!(
        status["data"]["gate_status"],
        if expected == Some(true) {
            "pass"
        } else {
            "fail"
        },
        "{mode}"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM response_uploads WHERE run_id=$1")
            .bind(run)
            .fetch_one(&f.primary)
            .await?,
        0
    );
    let provenance = &packet["provenance"];
    assert_eq!(provenance["run_id"], json!(run));
    assert_eq!(provenance["execution_id"], json!(execution));
    assert_eq!(provenance["attempt_id"], json!(attempt));
    assert_eq!(provenance["case_hash"], case_hash);
    assert_eq!(packet["retention"], "full");
    if expected.is_none() {
        assert_eq!(status["data"]["errored_execution_count"], 1, "{mode}");
        // Keep the audit record, but never commit partial bytes or a locator.
        assert!(packet.get("location").is_none());
        assert!(packet["original_hash"].is_null());
        assert!(packet["original_length"].is_null());
        assert_eq!(packet["payload_hash"], blake3::hash(&[]).to_hex().as_str());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM evaluator_results WHERE run_id=$1")
                .bind(run)
                .fetch_one(&f.primary)
                .await?,
            0
        );
        return Ok(());
    }
    assert_eq!(packet["content_type"], "video/mp4");
    assert_eq!(packet["location"]["streamed"], mode != "buffered");
    let retained = retained_bytes(&packet).await?;
    assert_eq!(packet["original_length"], retained.len());
    let actual = blake3::hash(&retained).to_hex();
    assert_eq!(packet["original_hash"], actual.as_str());
    assert_eq!(retained.len(), length - usize::from(mode == "truncated"));
    assert_eq!(actual.as_str() == digest, expected.unwrap());
    Ok(())
}
