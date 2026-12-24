//! Named PostgreSQL + Ceph CLI acceptance. Real child-process termination tests
//! durable recovery; every storage deletion is restricted to recorded exact keys.
//! Tests require explicit disposable service configuration and never silently skip.
#[path = "support/evaluator_package.rs"]
mod evaluator_package;
#[path = "dataset_ingestion_services/hosted.rs"]
mod hosted;
mod run_plans;

use std::{
    path::Path,
    process::Stdio,
    time::Duration,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde_json::{
    Value,
    json,
};
use tokio::{
    io::AsyncWriteExt,
    process::{
        Child,
        Command,
    },
};
use uuid::Uuid;
fn env(name: &str) -> Result<String> {
    std::env::var(name).with_context(|| format!("missing service-test variable {name}"))
}
// Scope every child to its SQLx-owned database without changing process
// environment shared with concurrent tests. Drop the database as a unit.
tokio::task_local! {
    static FIXTURE_DATABASE: String;
}

fn fixture_url(db: &sqlx::PgPool) -> Result<String> {
    let mut url = url::Url::parse(&env("DATABASE_URL")?)?;
    let database: String = db
        .connect_options()
        .get_database()
        .context("missing fixture database")?
        .into();
    url.set_path(&database);
    Ok(url.into())
}

fn command() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_vigilo"));
    FIXTURE_DATABASE.with(|url| {
        c.env("DATABASE_URL", url);
    });
    c.arg("-q")
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    c
}
async fn output(args: &[String]) -> Result<std::process::Output> {
    Ok(tokio::time::timeout(Duration::from_secs(180), command().args(args).output()).await??)
}
async fn success(args: &[String]) -> Result<Value> {
    let out = output(args).await?;
    ensure!(
        out.status.success(),
        "dataset command failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(serde_json::from_slice(&out.stdout)?)
}
fn args(op: &str, id: Option<Uuid>, source: &Path, owner: &Path) -> Vec<String> {
    let mut a = vec!["dataset".into()];
    if op == "upload" {
        a.push(op.into());
        if let Some(id) = id {
            a.extend(["--upload-id".into(), id.to_string()]);
        }
        a.extend(["--segment-cases".into(), "10".into()]);
    } else {
        a.push(id.unwrap().to_string());
        a.push(op.into());
    }
    a.extend([
        "--input-file".into(),
        source.display().to_string(),
        "--input-format".into(),
        "jsonl".into(),
        "--storage-config".into(),
        owner.display().to_string(),
    ]);
    a
}
async fn kill_after_progress(db: &sqlx::PgPool, id: Uuid, child: &mut Child) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if let Some((status, cursor)) = sqlx::query_as::<_, (String, i32)>(
                "SELECT status,case_cursor FROM dataset_uploads WHERE id=$1",
            )
            .bind(id)
            .fetch_optional(db)
            .await?
            {
                ensure!(
                    status != "finalized",
                    "fixture completed before the intended crash"
                );
                if cursor > 0 {
                    child.kill().await?;
                    return Ok::<_, anyhow::Error>(());
                }
            }
            if let Some(status) = child.try_wait()? {
                anyhow::bail!("upload exited before progress: {status}");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}
#[sqlx::test(migrations = "./migrations")]
async fn cli_upload_recovers_reuses_segments_and_preserves_held_cleanup_claims(
    db: sqlx::PgPool,
) -> Result<()> {
    FIXTURE_DATABASE
        .scope(fixture_url(&db)?, upload_scenario(db))
        .await
}

async fn upload_scenario(db: sqlx::PgPool) -> Result<()> {
    let endpoint = env("VIGILO_BLOB_TEST_ENDPOINT")?;
    ensure!(
        endpoint.starts_with("http://127.0.0.1:"),
        "requires disposable local Ceph"
    );
    let root = tempfile::tempdir()?;
    let source = root.path().join("dataset.jsonl");
    let config = root.path().join("storage.toml");
    let prefix = format!("ingestion-acceptance/{}", Uuid::now_v7());
    // Model Compose: the host endpoint identifies the binding but cannot
    // be reached from the publisher. Both routes must be explicitly granted.
    let owner = format!(
        "adapter='s3'\nalias='cases'\nbucket='{}'\nprefix='{prefix}'\nregion='us-east-1'\nendpoint='http://127.0.0.1:1'\nowner_endpoint_variable='VIGILO_BLOB_TEST_ENDPOINT'\nread_endpoint_variable='VIGILO_BLOB_TEST_ENDPOINT'\nallow_http=true\npath_style=true\n[credential_variables]\naccess_key='VIGILO_BLOB_TEST_ACCESS_KEY_ID'\nsecret_key='VIGILO_BLOB_TEST_SECRET_ACCESS_KEY'\n",
        env("VIGILO_BLOB_TEST_BUCKET")?
    );
    tokio::fs::write(&config, owner).await?;
    let dataset_id = Uuid::now_v7();
    let count = 1200;
    let mut file = tokio::fs::File::create(&source).await?;
    file.write_all(format!("{}\n",json!({"schema":"vigilo/dataset-upload/v1","fields":{"dataset_id":dataset_id,"dataset_version":"acceptance","unknown":{"preserved":true}}})).as_bytes()).await?;
    for _ in 0..count {
        file.write_all(format!("{}\n",json!({"id":Uuid::now_v7(),"task_type":"generation","input":{"prompt":"x".repeat(1024)}})).as_bytes()).await?;
    }
    file.flush().await?;
    drop(file);
    let id = Uuid::now_v7();
    let abandoned = Uuid::now_v7();
    let revision = Uuid::now_v7();
    let inserted = Uuid::now_v7();
    let asset_ids = std::array::from_fn(|_| Uuid::now_v7());
    let files = std::array::from_fn(|_| Uuid::now_v7());
    let client = aws_sdk_s3::Client::from_conf(
        aws_sdk_s3::config::Builder::new()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                env("VIGILO_BLOB_TEST_ACCESS_KEY_ID")?,
                env("VIGILO_BLOB_TEST_SECRET_ACCESS_KEY")?,
                None,
                None,
                "acceptance",
            ))
            .endpoint_url(endpoint)
            .force_path_style(true)
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .timeout_config(
                aws_sdk_s3::config::timeout::TimeoutConfig::builder()
                    .operation_timeout(Duration::from_secs(10))
                    .build(),
            )
            .build(),
    );
    let result:Result<()> = async {
        asset_publications(root.path(),&config,asset_ids,&db,&client,&prefix).await?;
        editable_files(root.path(),&config,files).await?;
        // Hide the latest key with a delete marker. The download must
        // still read the exact published version.
        let missing:String=sqlx::query_scalar("SELECT object_key FROM dataset_upload_objects WHERE upload_id=$1 AND kind='segment' ORDER BY range_start DESC LIMIT 1").bind(files[1]).fetch_one(&db).await?;
        client.delete_object().bucket(env("VIGILO_BLOB_TEST_BUCKET")?).key(format!("{prefix}/{missing}")).send().await?;
        let partial=root.path().join("partial.jsonl");
        let download=output(&["dataset".into(),files[1].to_string(),"download".into(),"--storage-config".into(),config.display().to_string(),"--output-file".into(),partial.display().to_string()]).await?;
        ensure!(download.status.success() && partial.exists(),"delete marker masked a published segment");
        check_source_downloads(root.path(), &config, files[1]).await?;
        let mut child=command().args(args("upload",Some(id),&source,&config)).spawn()?;kill_after_progress(&db,id,&mut child).await?;
        // The process is confirmed dead. Advance only its test lease rather than
        // waiting five minutes or weakening production lease/cancellation rules.
        sqlx::query("UPDATE dataset_uploads SET leased_until=clock_timestamp()-interval '1 second' WHERE id=$1").bind(id).execute(&db).await?;
        let saved:i64=sqlx::query_scalar("SELECT count(*) FROM dataset_upload_objects WHERE upload_id=$1 AND kind='segment' AND acknowledged").bind(id).fetch_one(&db).await?;ensure!(saved>0,"no acknowledged segments before crash");
        let resumed_at=std::time::Instant::now();
        let resumed=success(&args("resume",Some(id),&source,&config)).await?;
        let resume_elapsed_ms=resumed_at.elapsed().as_millis();
        ensure!(resumed["data"]["id"]==id.to_string(),"resume changed catalog identity");
        let cursor:i32=sqlx::query_scalar("SELECT case_cursor FROM dataset_uploads WHERE id=$1 AND status='finalized'").bind(id).fetch_one(&db).await?;ensure!(cursor==count,"resume lost cases");
        let reused_at=std::time::Instant::now();
        let reused=success(&args("upload",None,&source,&config)).await?;
        let reuse_elapsed_ms=reused_at.elapsed().as_millis();
        eprintln!("recovery_observation={}",json!({"cases":count,"input_bytes":tokio::fs::metadata(&source).await?.len(),"acknowledged_segments_before_crash":saved,"resume_elapsed_ms":resume_elapsed_ms,"reuse_elapsed_ms":reuse_elapsed_ms,"timing":"local diagnostic; includes process startup and input validation; no pre-change resume baseline"}));
        ensure!(reused["data"]["id"]==id.to_string() && reused["meta"]["reused"]==true,"unchanged dataset was uploaded again");
        let abort = output(&["dataset".into(), id.to_string(), "abort".into()]).await?;
        ensure!(abort.status.code() == Some(1), "expected runtime refusal to abort a published upload");
        let wrong=root.path().join("wrong.toml");tokio::fs::write(&wrong,tokio::fs::read_to_string(&config).await?.replace(&prefix,"redirected")).await?;
        let redirect = output(&args("resume", Some(id), &source, &wrong)).await?;
        ensure!(redirect.status.code() == Some(1), "expected runtime rejection of changed storage ownership");
        check_finalized_status(id).await?;
        let mut child=command().args(args("upload",Some(abandoned),&source,&config)).spawn()?;kill_after_progress(&db,abandoned,&mut child).await?;
        success(&["dataset".into(),abandoned.to_string(),"abort".into()]).await?;
        let cleanup=vec!["dataset".into(),abandoned.to_string(),"cleanup".into(),"--storage-config".into(),config.display().to_string(),"--limit".into(),"7".into()];
        ensure!(output(&cleanup).await?.status.code() == Some(1),"cleanup skipped the stale-write quarantine");
        sqlx::query("UPDATE dataset_uploads SET cleanup_after=clock_timestamp()-interval '1 second' WHERE id=$1").bind(abandoned).execute(&db).await?;
        let appended=root.path().join("appended.jsonl");
        let mut revised=tokio::fs::read_to_string(&source).await?.replacen("acceptance","acceptance-append",1);
        revised.push_str(&format!("{}\n",json!({"id":Uuid::now_v7(),"task_type":"generation","input":{"prompt":"appended"}})));
        tokio::fs::write(&appended,revised).await?;
        let append_args=args("upload",Some(revision),&appended,&config);
        let (published,())=tokio::try_join!(success(&append_args),async {
            for _ in 0..32 {
                let page=output(&cleanup).await?;
                if !page.status.success() {
                    let error=String::from_utf8_lossy(&page.stderr);
                    ensure!(error.contains("403") && error.contains("remove owned object"),"unexpected cleanup error {error}");
                    return Ok(());
                }
                ensure!(serde_json::from_slice::<Value>(&page.stdout)?["data"]["cleanup_complete"]==false,"held cleanup reported success");
            }
            anyhow::bail!("bounded cleanup never reached a protected version")
        })?;
        ensure!(published["data"]["id"]==revision.to_string(),"appended revision did not publish");
        let (reused, fresh):(i64,i64)=sqlx::query_as(
            "SELECT count(*) FILTER (WHERE base.object_key IS NOT NULL),count(*) FILTER (WHERE base.object_key IS NULL)
             FROM dataset_upload_objects appended LEFT JOIN dataset_upload_objects base
               ON base.upload_id=$1 AND base.object_key=appended.object_key
             WHERE appended.upload_id=$2 AND appended.kind='segment' AND appended.acknowledged"
        ).bind(id).bind(revision).fetch_one(&db).await?;
        ensure!((reused,fresh)==(i64::from(count/10),1),"append did not reuse every complete segment");
        let held:String=sqlx::query_scalar("SELECT object_key FROM dataset_upload_objects WHERE upload_id=$1 AND kind='source' AND NOT cleaned AND reference #>> '{revision,mode}'='governance'").bind(abandoned).fetch_one(&db).await?;
        client.head_object().bucket(env("VIGILO_BLOB_TEST_BUCKET")?).key(format!("{prefix}/{held}")).send().await?;
        let remaining:i64=sqlx::query_scalar("SELECT count(*) FROM dataset_upload_objects WHERE upload_id=$1 AND kind='segment' AND NOT cleaned").bind(abandoned).fetch_one(&db).await?;
        ensure!(remaining==0,"shared segments retained abandoned claims");
        let manifest_key=resumed["data"]["manifest"]["key"].as_str().context("missing manifest reference")?;
        client.head_object().bucket(env("VIGILO_BLOB_TEST_BUCKET")?).key(format!("{prefix}/{manifest_key}")).send().await.map_err(|_|anyhow::anyhow!("abandoned cleanup removed published content"))?;
        let shared: Value=sqlx::query_scalar(
            "SELECT published.reference FROM dataset_upload_objects published
             JOIN dataset_upload_objects abandoned ON abandoned.upload_id=$2 AND abandoned.object_key=published.object_key
             WHERE published.upload_id=$1 AND published.kind='segment' AND abandoned.cleaned
             ORDER BY published.range_start LIMIT 1"
        ).bind(id).bind(abandoned).fetch_one(&db).await?;
        let key=shared["key"].as_str().context("missing shared segment key")?;
        let body=client.get_object().bucket(env("VIGILO_BLOB_TEST_BUCKET")?).key(format!("{prefix}/{key}"))
            .send().await?.body.collect().await?.into_bytes();
        ensure!(shared["byte_count"]==body.len() && shared["digest"]==blake3::hash(&body).to_hex().as_str(),
            "abandoned cleanup changed a shared published segment");
        shifted_pages(&db,&config,&appended,revision,inserted).await?;
        // Changed source is rejected even for a finalized upload ID.
        let original=tokio::fs::read(&source).await?;let changed=String::from_utf8(original)?.replacen("acceptance","changed",1);tokio::fs::write(&source,changed).await?;ensure!(!output(&args("resume",Some(id),&source,&config)).await?.status.success(),"changed resume source accepted");Ok(())
    }.await;
    // Fixture authority is separate from application cleanup. Remove only these
    // invocation IDs' recorded keys, including deliberately published versions.
    for upload in [id, abandoned, revision, inserted]
        .into_iter()
        .chain(files)
        .chain(asset_ids)
    {
        let mut after = String::new();
        loop {
            let keys:Vec<String>=sqlx::query_scalar("SELECT k FROM dataset_upload_objects CROSS JOIN LATERAL (SELECT object_key AS k UNION ALL SELECT m->>'key' FROM jsonb_array_elements(asset_members) m) keys WHERE upload_id=$1 AND k>$2 ORDER BY k LIMIT 128").bind(upload).bind(&after).fetch_all(&db).await?;
            if keys.is_empty() {
                break;
            }
            for key in &keys {
                client
                    .delete_object()
                    .bucket(env("VIGILO_BLOB_TEST_BUCKET")?)
                    .key(format!("{prefix}/{key}"))
                    .send()
                    .await
                    .map_err(|_| anyhow::anyhow!("exact fixture deletion failed: {key}"))?;
                after.clone_from(key);
            }
        }
    }
    result
}

async fn check_finalized_status(id: Uuid) -> Result<()> {
    let mut args = vec!["dataset".into(), id.to_string(), "status".into()];
    let status = success(&args).await?;
    assert_eq!(status["data"]["id"], id.to_string());
    assert_eq!(status["data"]["status"], "finalized");
    args.extend(["-f".into(), "toon".into()]);
    let compact = output(&args).await?;
    ensure!(
        compact.status.success() && compact.stderr.is_empty(),
        "{compact:?}"
    );
    let text = std::str::from_utf8(&compact.stdout)?;
    assert!(text.lines().any(|line| line.trim() == "status: finalized"));
    assert!(text.contains(&id.to_string()));
    Ok(())
}

// A delete marker hides the latest segment. Metadata and the other
// source must remain readable without consulting the original filesystem.
async fn check_source_downloads(root: &Path, config: &Path, id: Uuid) -> Result<()> {
    let page = success(&[
        "dataset".into(),
        id.to_string(),
        "source".into(),
        "list".into(),
        "--storage-config".into(),
        config.display().to_string(),
    ])
    .await?;
    ensure!(
        page["data"]["items"]
            .as_array()
            .is_some_and(|v| v.len() == 2),
        "source listing required case data"
    );
    let dest = root.join("selected.jsonl");
    let download = |name: &str, dest: &Path| {
        [
            "dataset".into(),
            id.to_string(),
            "download".into(),
            "--storage-config".into(),
            config.display().to_string(),
            "--output-file".into(),
            dest.display().to_string(),
            "--source".into(),
            name.to_string(),
        ]
    };
    for name in ["missing", "renamed", "../last"] {
        ensure!(
            !output(&download(name, &dest)).await?.status.success() && !dest.exists(),
            "invalid source published output"
        );
    }
    let first_path = root.join("first-export.jsonl");
    success(&download("first", &first_path)).await?;
    ensure!(first_path.exists(), "delete marker hid an existing source");
    success(&download("last", &dest)).await?;
    let case: Value = serde_json::from_slice(&tokio::fs::read(&dest).await?)?;
    ensure!(
        case["input"] == "last"
            && case["custom"] == true
            && Uuid::parse_str(case["id"].as_str().context("missing resolved ID")?)?
                .get_version_num()
                == 8,
        "source export changed row"
    );
    ensure!(
        !output(&download("last", &dest)).await?.status.success(),
        "source overwritten"
    );
    Ok(())
}

async fn editable_files(
    root: &Path,
    config: &Path,
    [first, second, copy, edit]: [Uuid; 4],
) -> Result<()> {
    let path = root.join("manifest.json");
    let manifest = json!({"cases":{"files":["last","first"]},"description":"round trip"});
    tokio::fs::write(&path, manifest.to_string()).await?;
    for name in ["first", "last"] {
        tokio::fs::write(
            root.join(name),
            format!(
                "{}\n",
                json!({"task_type":"test","input":name,"custom":true})
            ),
        )
        .await?;
    }
    let request = |op: &str, id| {
        let mut values = args(op, Some(id), &path, config);
        *values.iter_mut().find(|s| s.as_str() == "jsonl").unwrap() = "json".into();
        values
    };
    let original = success(&request("upload", first)).await?;
    let id = &original["data"]["dataset_id"];
    ensure!(
        Uuid::parse_str(id.as_str().context("missing dataset UUID")?)?.get_version_num() == 7,
        "expected UUIDv7"
    );
    ensure!(
        success(&request("resume", first)).await?["data"] == original["data"],
        "resume changed publication"
    );
    ensure!(
        success(&request("upload", second)).await?["data"]["dataset_id"] != *id,
        "fresh implicit upload reused dataset"
    );
    tokio::fs::rename(root.join("last"), root.join("renamed")).await?;
    tokio::fs::write(&path, manifest.to_string().replace("last", "renamed")).await?;
    ensure!(
        !output(&request("resume", first)).await?.status.success(),
        "renamed source accepted"
    );
    let list = |id: Uuid| {
        vec![
            "dataset".into(),
            id.to_string(),
            "source".into(),
            "list".into(),
            "--storage-config".into(),
            config.display().to_string(),
            "--page-size".into(),
            "1".into(),
        ]
    };
    let page = success(&list(first)).await?;
    ensure!(
        page["data"]["items"]
            == json!([{"path":"last","range_start":0,"range_end":1,"case_count":1}]),
        "first source summary changed"
    );
    let cursor = page["data"]["next"]
        .as_str()
        .context("missing continuation")?;
    let next_page = |id| {
        let mut args = list(id);
        args.extend(["--cursor".into(), cursor.into()]);
        args
    };
    let page = success(&next_page(first)).await?;
    ensure!(
        page["data"]
            == json!({"items":[{"path":"first","range_start":1,"range_end":2,"case_count":1}],"next":null}),
        "second source summary changed"
    );
    ensure!(
        output(&next_page(second)).await?.status.code() == Some(1),
        "cursor crossed publications"
    );
    let dest = root.join("download.jsonl");
    let download = vec![
        "dataset".into(),
        first.to_string(),
        "download".into(),
        "--storage-config".into(),
        config.display().to_string(),
        "--output-file".into(),
        dest.display().to_string(),
    ];
    success(&download).await?;
    ensure!(
        !output(&download).await?.status.success(),
        "existing download overwritten"
    );
    let text = tokio::fs::read_to_string(&dest).await?;
    let rows = text
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(
        rows.len() == 3
            && rows[0]["fields"]["dataset_id"] == *id
            && rows[1]["input"] == "last"
            && rows[2]["input"] == "first"
            && rows[2]["custom"] == true,
        "download order or fields changed"
    );
    for row in &rows[1..] {
        ensure!(
            Uuid::parse_str(row["id"].as_str().context("missing case UUID")?)?.get_version_num()
                == 8,
            "expected UUIDv8"
        );
    }
    let uploaded = success(&args("upload", Some(copy), &dest, config)).await?;
    ensure!(
        uploaded["data"]["dataset_version_id"] == original["data"]["dataset_version_id"],
        "round trip changed membership"
    );
    let updated = text.replace("\"input\":\"last\"", "\"input\":\"edited\"");
    tokio::fs::write(&dest, updated).await?;
    let changed = success(&args("upload", Some(edit), &dest, config)).await?;
    ensure!(
        changed["data"]["dataset_id"] == *id
            && changed["data"]["dataset_version_id"] != original["data"]["dataset_version_id"],
        "edit lost dataset lineage"
    );
    let mut again = download;
    again[1] = edit.to_string();
    let edited = root.join("edited.jsonl");
    *again.last_mut().unwrap() = edited.display().to_string();
    success(&again).await?;
    let result = tokio::fs::read_to_string(edited).await?;
    let case: Value = serde_json::from_str(result.lines().nth(1).context("missing edited row")?)?;
    ensure!(
        case["id"] == rows[1]["id"] && case["input"] == "edited",
        "edited case ID changed"
    );
    Ok(())
}

/// Check exact page reuse and both immutable snapshots against the local
/// gateway. The original input has 120 full pages and a one-case tail.
async fn shifted_pages(
    db: &sqlx::PgPool,
    config: &Path,
    source: &Path,
    base: Uuid,
    inserted: Uuid,
) -> Result<()> {
    let root = tempfile::tempdir()?;
    let original = tokio::fs::read_to_string(source).await?;
    let mut lines = original.lines();
    let header: Value = serde_json::from_str(lines.next().context("missing upload header")?)?;
    let mut cases: Vec<_> = lines.collect();
    ensure!(cases.len() == 1201, "unexpected page fixture size");
    let new_case =
        json!({"id":Uuid::now_v7(),"task_type":"generation","input":{"prompt":"new case"}})
            .to_string();
    cases.insert(605, &new_case);
    let mut manifest = header["fields"].clone();
    manifest["cases"] = json!({"files":["first.jsonl","second.jsonl"]});
    for (name, rows) in [
        ("first.jsonl", &cases[..600]),
        ("second.jsonl", &cases[600..]),
    ] {
        tokio::fs::write(root.path().join(name), rows.join("\n") + "\n").await?;
    }
    let path = root.path().join("dataset.json");
    tokio::fs::write(&path, manifest.to_string()).await?;
    let mut upload = args("upload", Some(inserted), &path, config);
    *upload
        .iter_mut()
        .find(|arg| arg.as_str() == "jsonl")
        .context("missing format")? = "json".into();
    success(&upload).await?;
    let selected = root.path().join("shifted.jsonl");
    success(&[
        "dataset".into(),
        inserted.to_string(),
        "download".into(),
        "--storage-config".into(),
        config.display().to_string(),
        "--output-file".into(),
        selected.display().to_string(),
        "--source".into(),
        "second.jsonl".into(),
    ])
    .await?;
    ensure!(
        tokio::fs::read_to_string(selected).await? == cases[600..].join("\n") + "\n",
        "export changed shifted rows"
    );
    let counts:(i64,i64,i64)=sqlx::query_as(
        "SELECT count(*) FILTER(WHERE prior.object_key IS NULL),
                count(*) FILTER(WHERE prior.range_start=current_page.range_start),
                count(*) FILTER(WHERE prior.range_start+1=current_page.range_start)
           FROM dataset_upload_objects current_page
           LEFT JOIN dataset_upload_objects prior ON prior.upload_id=$1
             AND prior.object_key=current_page.object_key AND prior.reference=current_page.reference
          WHERE current_page.upload_id=$2 AND current_page.kind='segment' AND current_page.acknowledged"
    ).bind(base).bind(inserted).fetch_one(db).await?;
    ensure!(
        counts == (2, 60, 60),
        "unexpected new, unchanged or shifted pages: {counts:?}"
    );
    for id in [base, inserted] {
        let dest = root.path().join(format!("{id}.jsonl"));
        success(&[
            "dataset".into(),
            id.to_string(),
            "download".into(),
            "--storage-config".into(),
            config.display().to_string(),
            "--output-file".into(),
            dest.display().to_string(),
        ])
        .await?;
        let data = tokio::fs::read_to_string(dest).await?;
        let expected = if id == base {
            original.clone()
        } else {
            header.to_string() + "\n" + &cases.join("\n") + "\n"
        };
        ensure!(data == expected, "download changed pinned membership");
    }
    Ok(())
}

async fn asset_publications(
    root: &Path,
    config: &Path,
    [first, second, other, retry, stale, winner]: [Uuid; 6],
    db: &sqlx::PgPool,
    client: &aws_sdk_s3::Client,
    prefix: &str,
) -> Result<()> {
    let source = root.join("assets.jsonl");
    let file = root.join("document.pdf");
    let dataset = Uuid::now_v7();
    let write = |dataset_id: Uuid, path: &str| {
        let header =
            json!({"schema":"vigilo/dataset-upload/v1","fields":{"dataset_id":dataset_id}});
        let asset = json!({"path":path,"media_type":"application/pdf"});
        let case = json!({"task_type":"generation","input":{"prompt":"describe"},"assets":{"input":{"doc":asset},"expected":{"copy":asset}}});
        std::fs::write(&source, format!("{header}\n{case}\n"))
    };
    let lookup = |id| {
        sqlx::query_scalar::<_, Value>("SELECT asset_root FROM dataset_catalog WHERE id=$1")
            .bind(id)
            .fetch_one(db)
    };
    write(dataset, "document.pdf")?;
    std::fs::write(&file, b"original")?;
    success(&args("upload", Some(first), &source, config)).await?;
    let index = lookup(first).await?;
    let pack: String = sqlx::query_scalar(
        "SELECT object_key FROM dataset_upload_objects WHERE upload_id=$1 AND kind='assets'",
    )
    .bind(first)
    .fetch_one(db)
    .await?;
    let bucket = env("VIGILO_BLOB_TEST_BUCKET")?;
    let key = format!("{prefix}/{pack}");
    let version: String = sqlx::query_scalar("SELECT reference #>> '{revision,id}' FROM dataset_upload_objects WHERE upload_id=$1 AND object_key=$2").bind(first).bind(&pack).fetch_one(db).await?;
    let get = || {
        client
            .get_object()
            .bucket(&bucket)
            .key(&key)
            .version_id(&version)
            .send()
    };
    ensure!(
        get().await?.body.collect().await?.into_bytes() == b"original"[..],
        "duplicate asset stored twice"
    );
    std::fs::rename(&file, root.join("rename.pdf"))?;
    write(dataset, "rename.pdf")?;
    success(&args("upload", Some(second), &source, config)).await?;
    ensure!(index == lookup(second).await?, "renamed asset lost reuse");
    write(Uuid::now_v7(), "rename.pdf")?;
    success(&args("upload", Some(other), &source, config)).await?;
    ensure!(
        index != lookup(other).await?,
        "asset shared across dataset scopes"
    );
    write(dataset, "rename.pdf")?;
    client
        .put_object()
        .bucket(&bucket)
        .key(&key)
        .body(b"tampered".to_vec().into())
        .send()
        .await?;
    // Stop both candidates at the publication fence in this isolated
    // fixture. A later version can no longer induce an integrity failure.
    sqlx::raw_sql(
        "CREATE FUNCTION pause_publication() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture publication paused'; END $$;
        CREATE TRIGGER pause_publication BEFORE INSERT ON dataset_catalog
        FOR EACH ROW EXECUTE FUNCTION pause_publication()",
    )
    .execute(db)
    .await?;
    ensure!(
        !output(&args("upload", Some(retry), &source, config))
            .await?
            .status
            .success(),
        "first publication missed the fence"
    );
    ensure!(
        matches!(lookup(retry).await, Err(sqlx::Error::RowNotFound)),
        "failed upload published"
    );
    // Pin a second candidate against the same protected base. Its own new
    // private objects stay tracked if the first candidate wins.
    let original = std::fs::read_to_string(&source)?;
    let additional = json!({"task_type":"generation","input":{"prompt":"second"},"assets":{"context":{"new":{"path":"large","media_type":"application/octet-stream"}}}});
    std::fs::write(root.join("large"), vec![1; 262145])?;
    let changed = format!("{original}{additional}\n");
    std::fs::write(&source, &changed)?;
    ensure!(
        !output(&args("upload", Some(stale), &source, config))
            .await?
            .status
            .success(),
        "second publication missed the fence"
    );
    std::fs::write(&source, &original)?;
    sqlx::raw_sql(
        "DROP TRIGGER pause_publication ON dataset_catalog; DROP FUNCTION pause_publication()",
    )
    .execute(db)
    .await?;
    std::fs::write(root.join("rename.pdf"), b"modified")?;
    ensure!(
        !output(&args("resume", Some(retry), &source, config))
            .await?
            .status
            .success(),
        "changed assets accepted"
    );
    std::fs::write(root.join("rename.pdf"), b"original")?;
    success(&args("resume", Some(retry), &source, config)).await?;
    ensure!(index == lookup(retry).await?, "retry changed index");
    std::fs::write(&source, &changed)?;
    ensure!(
        !output(&args("resume", Some(stale), &source, config))
            .await?
            .status
            .success(),
        "stale catalog won"
    );
    let status: String = sqlx::query_scalar("SELECT status FROM dataset_uploads WHERE id=$1")
        .bind(stale)
        .fetch_one(db)
        .await?;
    ensure!(status == "aborted", "stale candidate was not abandoned");
    let private: String = sqlx::query_scalar(
        "SELECT object_key FROM dataset_upload_objects WHERE upload_id=$1 AND kind='assets'",
    )
    .bind(stale)
    .fetch_one(db)
    .await?;
    sqlx::query("UPDATE dataset_uploads SET cleanup_after=clock_timestamp()-interval '1 second' WHERE id=$1").bind(stale).execute(db).await?;
    let cleanup = output(&[
        "dataset".into(),
        stale.to_string(),
        "cleanup".into(),
        "--storage-config".into(),
        config.display().to_string(),
        "--limit".into(),
        "100".into(),
    ])
    .await?;
    ensure!(
        !cleanup.status.success(),
        "cleanup ignored governance protection"
    );
    let owned: bool = sqlx::query_scalar(
        "SELECT NOT cleaned FROM dataset_upload_objects WHERE upload_id=$1 AND object_key=$2",
    )
    .bind(stale)
    .bind(&private)
    .fetch_one(db)
    .await?;
    ensure!(owned, "cleanup lost a protected pack");
    client
        .head_object()
        .bucket(&bucket)
        .key(format!("{prefix}/{private}"))
        .send()
        .await?;
    ensure!(
        get().await?.body.collect().await?.into_bytes() == b"original"[..],
        "cleanup deleted inherited bytes"
    );
    success(&args("upload", Some(winner), &source, config)).await?;
    ensure!(
        index != lookup(winner).await?,
        "new member did not advance catalog"
    );
    let dest = root.join("asset-export.jsonl");
    success(&[
        "dataset".into(),
        winner.to_string(),
        "download".into(),
        "--storage-config".into(),
        config.display().to_string(),
        "--output-file".into(),
        dest.display().to_string(),
    ])
    .await?;
    let export = std::fs::read_to_string(dest)?;
    let case: Value =
        serde_json::from_str(export.lines().nth(1).context("missing exported case")?)?;
    ensure!(
        case["assets"]["input"]["doc"]["path"] == "rename.pdf"
            && case["id"].is_string()
            && case.get("bindings").is_none(),
        "export lost authored declaration"
    );
    Ok(())
}
