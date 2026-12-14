//! Signed PostgreSQL/Ceph plan preparation and cell Wasm retention through
//! the actual CLI. Distributed worker execution is covered separately.
use vigilo::operations::{
    Client,
    Config,
    evaluators::{
        CleanupLimits,
        EvaluatorId,
        Options,
        RegistryBinding,
        State,
    },
};

#[path = "../support/publisher.rs"]
mod publisher_fixture;

use super::*;
#[tokio::test]
async fn cli_plan_recovers_process_death_freezes_inputs_and_never_dispatches() -> Result<()> {
    let db = sqlx::PgPool::connect(&env("DATABASE_URL")?).await?;
    let root = tempfile::tempdir()?;
    let source = root.path().join("dataset.json");
    let config = root.path().join("storage.toml");
    let profile_file = root.path().join("profile.json");
    let prefix = format!("plan-acceptance/{}", Uuid::now_v7());
    let owner = format!(
        "adapter='s3'\nalias='cases'\nbucket='{}'\nprefix='{prefix}'\nregion='us-east-1'\nendpoint='{}'\nread_endpoint_variable='VIGILO_PLAN_READ_ENDPOINT'\nallow_http=true\npath_style=true\n[credential_variables]\naccess_key='VIGILO_BLOB_TEST_ACCESS_KEY_ID'\nsecret_key='VIGILO_BLOB_TEST_SECRET_ACCESS_KEY'\n",
        env("VIGILO_BLOB_TEST_BUCKET")?,
        env("VIGILO_BLOB_TEST_ENDPOINT")?
    );
    tokio::fs::write(&config, &owner).await?;
    let namespace = format!("plan-fixture-{}", Uuid::now_v7());
    let registry_owner =
        tokio::fs::read_to_string(env("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG")?).await?;
    let registry_toml: toml::Value = toml::from_str(&registry_owner)?;
    ensure!(
        registry_toml["bucket"].as_str() == Some(env("VIGILO_BLOB_TEST_BUCKET")?.as_str())
            && registry_toml["endpoint"].as_str()
                == Some(env("VIGILO_BLOB_TEST_ENDPOINT")?.as_str()),
        "registry fixture must use the disposable Ceph service"
    );
    let registry_prefix = registry_toml["prefix"]
        .as_str()
        .context("registry prefix")?;
    let root_client = Client::new(Config::new(env("DATABASE_URL")?))?
        .with_evaluator_registry(RegistryBinding::new(&registry_owner)?);
    let publisher = root_client.evaluators(&namespace, Options::default())?;
    let archive = evaluator_package::fixture("sentiment-basic-en", "sentiment_basic_en.wasm")?;
    let cancel = tokio_util::sync::CancellationToken::new();
    let prepared = publisher
        .prepare_package(archive.as_slice(), &cancel)
        .await?;
    let signer = publisher_fixture::Signer::register(&db, &namespace).await?;
    let published = publisher.publish(signer.attach(prepared)?).await?;
    let evaluator = published.evaluator.id;
    let descriptor: Value =
        sqlx::query_scalar("SELECT descriptor FROM evaluator_package_releases WHERE attempt_id=$1")
            .bind(evaluator)
            .fetch_one(&db)
            .await?;
    let mut profile: Value = serde_yaml::from_str(include_str!("../fixtures/run-profile.yaml"))?;
    profile["case_groups"][0]["evaluators"][0]["ref"] =
        json!(format!("{namespace}/sentiment-basic-en:0.1.0"));
    profile["harness"]["http"]["url"] = json!("http://127.0.0.1:1");
    tokio::fs::write(&profile_file, serde_json::to_vec(&profile)?).await?;
    let upload = Uuid::now_v7();
    let run = Uuid::now_v7();
    let rejected = Uuid::now_v7();
    let committed = Uuid::now_v7();
    let commit_failed = Uuid::now_v7();
    let restaged = Uuid::now_v7();
    let dataset = Uuid::now_v7();
    // Split inside a worker chunk. Replaying the files must preserve the
    // global positions and the original plan after process termination.
    tokio::fs::write(&source,json!({"dataset_id":dataset,"dataset_version":"plan-fixture","cases":{"files":["a.jsonl","b.jsonl"]}}).to_string()).await?;
    for (name, range) in [("a.jsonl", 0..503), ("b.jsonl", 503..1200)] {
        let mut file =
            tokio::io::BufWriter::new(tokio::fs::File::create(root.path().join(name)).await?);
        for i in range {
            file.write_all(
                format!(
                    "{}\n",
                    json!({"task_type":"classification","input":{"text":"hello","item":i}})
                )
                .as_bytes(),
            )
            .await?;
        }
        file.flush().await?;
    }
    let plan_args = |id: Uuid| {
        vec![
            "run".into(),
            "create".into(),
            "--profile-file".into(),
            profile_file.display().to_string(),
            "--dataset-upload-id".into(),
            upload.to_string(),
            "--storage-config".into(),
            config.display().to_string(),
            "--run-id".into(),
            id.to_string(),
            "--prepare-only".into(),
        ]
    };
    let source_args = vec![
        "run".into(),
        "create".into(),
        "--profile-file".into(),
        profile_file.display().to_string(),
        "--dataset-file".into(),
        source.display().to_string(),
        "--storage-config".into(),
        config.display().to_string(),
        "--run-id".into(),
        run.to_string(),
        "--prepare-only".into(),
    ];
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
            .endpoint_url(env("VIGILO_BLOB_TEST_ENDPOINT")?)
            .force_path_style(true)
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .timeout_config(
                aws_sdk_s3::config::timeout::TimeoutConfig::builder()
                    .operation_timeout(Duration::from_secs(10))
                    .build(),
            )
            .build(),
    );
    let result:Result<()>=async{
        ensure!(!output(&plan_args(rejected)).await?.status.success(),"unfinished dataset accepted");
        let mut upload_args=args("upload",Some(upload),&source,&config);
        *upload_args.iter_mut().find(|s|s.as_str()=="jsonl").unwrap()="json".into();
        success(&upload_args).await?;
        publication_success_survives_later_write_failure(&db, &plan_args(committed), committed).await?;
        let mut execute_args=plan_args(committed);
        ensure!(execute_args.pop().as_deref()==Some("--prepare-only"), "fixture must remove only the hold flag");
        let admitted=success(&execute_args).await?;
        ensure!(admitted["data"]["status"]=="pending" && admitted["meta"]["dispatchable"]==true, "held plan did not admit after requesting execution");
        let held_replay=success(&plan_args(committed)).await?;
        ensure!(held_replay["data"]["status"]=="pending", "preparation-only replay revoked execution");
        publication_commit_failure_releases_owner(&db, &plan_args(commit_failed), commit_failed).await?;
        let mut child=command().args(plan_args(run)).spawn()?;
        tokio::time::timeout(Duration::from_secs(60),async{loop{
            let cursor:Option<i32>=sqlx::query_scalar("SELECT chunk_cursor FROM run_plans WHERE run_id=$1").bind(run).fetch_optional(&db).await?;
            if cursor.is_some_and(|v|v>0){child.kill().await?;break;}
            if let Some(status)=child.try_wait()?{anyhow::bail!("planning exited before crash point: {status}");}
            tokio::time::sleep(Duration::from_millis(5)).await;
        }Ok::<_,anyhow::Error>(())}).await??;
        // The process is confirmed dead; expire only its test lease.
        sqlx::query("UPDATE runs SET coordinator_leased_until=clock_timestamp()-interval '1 second' WHERE id=$1").bind(run).execute(&db).await?;
        sqlx::query("UPDATE evaluators SET state='disabled' WHERE id=$1").bind(evaluator).execute(&db).await?;
        let ready=success(&plan_args(run)).await?;ensure!(ready["data"]["plan_status"]=="ready"&&ready["data"]["status"]=="creating"&&ready["meta"]["dispatchable"]==false,"plan crossed dispatch boundary");
        // File creation hands its loaded dataset and frozen plan to preparation.
        // Registry disablement cannot replace the already frozen evaluator plan.
        let source_replay=success(&source_args).await?;
        ensure!(source_replay["data"]["run_plan"]==ready["data"]["run_plan"]
            && source_replay["data"]["execution_plan_hash"]==ready["data"]["execution_plan_hash"],
            "source handoff changed frozen preparation inputs");
        let wrong_read=command().args(plan_args(run)).env("VIGILO_PLAN_READ_ENDPOINT","http://127.0.0.1:1").output().await?;
        ensure!(!wrong_read.status.success(),"an unavailable read route was accepted");
        let same=success(&plan_args(run)).await?;ensure!(same["data"]["run_plan"]==ready["data"]["run_plan"],"replay replaced immutable plan");
        let status=success(&["run".into(),"status".into(),run.to_string()]).await?;ensure!(status["data"]["creation_progress"]["plan_status"]=="ready"&&status["data"]["creation_progress"]["plan_chunk_cursor"]==12,"status lost planning progress");
        let no_work:bool=sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM run_shard_dispatch_cursors WHERE run_id=$1) AND NOT EXISTS(SELECT 1 FROM shard_placements WHERE run_id=$1)").bind(run).fetch_one(&db).await?;ensure!(no_work,"preparation copied case rows or enabled dispatch");
        let original_profile=profile.clone();
        profile["description"]=json!("changed");tokio::fs::write(&profile_file,serde_json::to_vec(&profile)?).await?;ensure!(!output(&plan_args(run)).await?.status.success(),"changed profile resumed");
        let cancelled=success(&["run".into(),"cancel".into(),run.to_string()]).await?;ensure!(cancelled["data"]["status"]=="cancelled","prepared run cancellation failed");
        tokio::fs::write(&profile_file,serde_json::to_vec(&original_profile)?).await?;
        ensure!(!output(&source_args).await?.status.success(),"source handoff revived cancelled run");
        let (old, binding, tenant, digest): (Uuid, String, Uuid, String) = sqlx::query_as(
            "SELECT a.id,a.binding_hash,a.tenant_id,a.digest FROM cell_evaluator_artifacts a
             JOIN cell_evaluator_pins p ON p.artifact_id=a.id WHERE p.run_id=$1"
        ).bind(committed).fetch_one(&db).await?;
        assert_eq!(digest, published.evaluator.content_hash);
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM cell_evaluator_artifacts WHERE binding_hash=$1")
            .bind(&binding).fetch_one(&db).await?;
        assert_eq!(count, 1, "runs with the same digest should share a staged copy");
        sqlx::query("UPDATE runs SET status='cancelled' WHERE id=ANY($1)")
            .bind([committed, commit_failed]).execute(&db).await?;
        let idle_secs: f64 = sqlx::query_scalar("SELECT EXTRACT(epoch FROM idle_after - clock_timestamp())::float8 FROM cell_evaluator_artifacts WHERE id=$1")
            .bind(old).fetch_one(&db).await?;
        assert!((86_350.0..=86_400.0).contains(&idle_secs), "last pin must start a full day of idle time");
        assert_eq!(root_client.evict_cell_evaluators(&owner, 1, &cancel).await?.deleted, 0);
        sqlx::query("UPDATE cell_evaluator_artifacts SET state='evicting', idle_after=clock_timestamp()-interval '1 second', write_until=clock_timestamp()-interval '1 second' WHERE id=$1")
            .bind(old).execute(&db).await?;
        sqlx::query("UPDATE evaluators SET state='active' WHERE id=$1").bind(evaluator).execute(&db).await?;
        let key = format!("{registry_prefix}/{}", descriptor["wasm"]["key"].as_str().context("registry Wasm key")?);
        let bucket = env("VIGILO_BLOB_TEST_BUCKET")?;
        let original = client.get_object().bucket(&bucket).key(&key).send().await?.body.collect().await?.into_bytes();
        let mut corrupted = original.to_vec();
        corrupted[0] ^= 1;
        client.put_object().bucket(&bucket).key(&key).body(corrupted.into()).send().await?;
        let rejected_result = output(&plan_args(restaged)).await;
        client.put_object().bucket(&bucket).key(&key).body(original.clone().into()).send().await?;
        ensure!(!rejected_result?.status.success(), "corrupt registry Wasm was admitted");
        let id = EvaluatorId::parse(&format!("{namespace}/sentiment-basic-en:0.1.0"))?;
        publisher.set_state(&id, State::Removed, None).await?;
        let cleanup = root_client.evaluator_registry_cleanup(&registry_owner).await?;
        assert_eq!(cleanup.sweep_removed(CleanupLimits::default(), &cancel).await?.examined, 0);
        let due = "UPDATE evaluator_package_retirements SET next_at=clock_timestamp() WHERE attempt_id=$1";
        sqlx::query(due).bind(evaluator).execute(&db).await?;
        let pending = cleanup.sweep_removed(CleanupLimits::default(), &cancel).await?;
        assert_eq!((pending.live_preparations, pending.deleted_keys), (1, 0));
        assert!(!output(&plan_args(Uuid::now_v7())).await?.status.success(), "removed evaluator started new preparation");
        let replacement = success(&plan_args(restaged)).await?;
        ensure!(replacement["data"]["plan_status"]=="ready", "restaging did not resume");
        sqlx::query(due).bind(evaluator).execute(&db).await?;
        let retired = cleanup.sweep_removed(CleanupLimits::default(), &cancel).await?;
        assert_eq!((retired.retired_releases, retired.deleted_keys), (1, 1));
        assert!(client.get_object().bucket(&bucket).key(&key).send().await.is_err());
        let fresh: Uuid = sqlx::query_scalar("SELECT artifact_id FROM cell_evaluator_pins WHERE run_id=$1")
            .bind(restaged).fetch_one(&db).await?;
        assert_ne!(fresh, old);
        assert_eq!(root_client.evict_cell_evaluators(&owner, 1, &cancel).await?.deleted, 1);
        assert!(client.get_object().bucket(&bucket).key(format!("{prefix}/evaluators/{tenant}/{digest}/{old}.wasm")).send().await.is_err());
        let staged = client.get_object().bucket(&bucket).key(format!("{prefix}/evaluators/{tenant}/{digest}/{fresh}.wasm"))
            .send().await?.body.collect().await?.into_bytes();
        assert_eq!(staged, original, "stale eviction touched the replacement");
        Ok(())
    }.await;
    if let Err(error) = &result {
        eprintln!("plan acceptance failed: {error:#}");
    }
    // Exact fixture cleanup is separate from production retention. These run and
    // upload IDs and prefix belong exclusively to this invocation.
    let runs = [run, rejected, committed, commit_failed, restaged];
    let bindings: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT storage_binding_hash FROM run_plans WHERE run_id=ANY($1)",
    )
    .bind(runs)
    .fetch_all(&db)
    .await?;
    for id in runs {
        let mut after = String::new();
        loop {
            let keys:Vec<String>=sqlx::query_scalar("SELECT object_key FROM run_plan_objects WHERE run_id=$1 AND object_key>$2 ORDER BY object_key LIMIT 128").bind(id).bind(&after).fetch_all(&db).await?;
            if keys.is_empty() {
                break;
            }
            for key in keys {
                client
                    .delete_object()
                    .bucket(env("VIGILO_BLOB_TEST_BUCKET")?)
                    .key(format!("{prefix}/{key}"))
                    .send()
                    .await
                    .map_err(|_| anyhow::anyhow!("exact plan fixture deletion failed"))?;
                after = key;
            }
        }
        sqlx::query("DELETE FROM runs WHERE id=$1")
            .bind(id)
            .execute(&db)
            .await?;
    }
    for binding in bindings {
        sqlx::query("UPDATE cell_evaluator_artifacts SET idle_after=clock_timestamp()-interval '1 second', write_until=clock_timestamp()-interval '1 second' WHERE binding_hash=$1")
            .bind(binding).execute(&db).await?;
        let outcome = root_client
            .evict_cell_evaluators(&owner, 16, &cancel)
            .await?;
        ensure!(
            outcome.pending_retry == 0,
            "fixture cell cleanup needs retry"
        );
    }
    let mut after = String::new();
    loop {
        let keys:Vec<String>=sqlx::query_scalar("SELECT object_key FROM dataset_upload_objects WHERE upload_id=$1 AND object_key>$2 ORDER BY object_key LIMIT 128").bind(upload).bind(&after).fetch_all(&db).await?;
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
                .map_err(|_| anyhow::anyhow!("exact dataset fixture deletion failed"))?;
            after.clone_from(key);
        }
        sqlx::query("DELETE FROM dataset_segments s USING dataset_uploads u WHERE u.id=$1 AND s.tenant_id=u.tenant_id AND s.object_key=ANY($2)")
            .bind(upload).bind(&keys).execute(&db).await?;
    }
    sqlx::query("DELETE FROM dataset_catalog WHERE id=$1")
        .bind(upload)
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM dataset_upload_objects WHERE upload_id=$1")
        .bind(upload)
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM dataset_uploads WHERE id=$1")
        .bind(upload)
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM dataset_versions WHERE dataset_id=$1")
        .bind(dataset)
        .execute(&db)
        .await?;
    for reference in [&descriptor["archive"], &descriptor["wasm"]] {
        let key = reference["key"]
            .as_str()
            .context("registry fixture object")?;
        client
            .delete_object()
            .bucket(env("VIGILO_BLOB_TEST_BUCKET")?)
            .key(format!("{registry_prefix}/{key}"))
            .send()
            .await?;
    }
    sqlx::query("DELETE FROM evaluator_package_retirements WHERE attempt_id=$1")
        .bind(evaluator)
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM evaluator_package_releases WHERE attempt_id=$1")
        .bind(evaluator)
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM evaluator_package_claims WHERE attempt_id=$1")
        .bind(evaluator)
        .execute(&db)
        .await?;
    sqlx::query("DELETE FROM evaluators WHERE id=$1")
        .bind(evaluator)
        .execute(&db)
        .await?;
    result
}

/// A failure after committed publication cannot turn the CLI's success into an
/// error merely because an unnecessary cleanup write would fail.
async fn publication_success_survives_later_write_failure(
    db: &sqlx::PgPool,
    arguments: &[String],
    id: Uuid,
) -> Result<()> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE FUNCTION reject_post_publication_write() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF EXISTS(SELECT 1 FROM runs r JOIN run_plans p ON p.run_id=r.id WHERE r.id='{id}' AND p.status='ready' AND r.coordinator_id IS NULL) THEN RAISE EXCEPTION 'post-publication write unavailable'; END IF; RETURN NULL; END $$; CREATE TRIGGER reject_post_publication_write BEFORE UPDATE ON runs FOR EACH STATEMENT EXECUTE FUNCTION reject_post_publication_write();")))
        .execute(db).await?;
    let result = success(arguments).await;
    sqlx::raw_sql("DROP TRIGGER reject_post_publication_write ON runs; DROP FUNCTION reject_post_publication_write();").execute(db).await?;
    let value = result?;
    ensure!(
        value["data"]["plan_status"] == "ready" && value["data"]["status"] == "creating",
        "confirmed publication did not return its held state"
    );
    let released: bool = sqlx::query_scalar(
        "SELECT coordinator_id IS NULL AND coordinator_leased_until IS NULL FROM runs WHERE id=$1",
    )
    .bind(id)
    .fetch_one(db)
    .await?;
    ensure!(released, "publication retained ownership");
    Ok(())
}

/// A deferred failure rejects COMMIT itself, after all publication statements
/// ran. Error handling must still yield its lease and allow exact replay.
async fn publication_commit_failure_releases_owner(
    db: &sqlx::PgPool,
    arguments: &[String],
    id: Uuid,
) -> Result<()> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE FUNCTION reject_publication_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.run_id='{id}' AND NEW.status='ready' THEN RAISE EXCEPTION 'publication commit interrupted'; END IF; RETURN NULL; END $$; CREATE CONSTRAINT TRIGGER reject_publication_commit AFTER UPDATE ON run_plans DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_publication_commit();")))
        .execute(db).await?;
    let result = output(arguments).await;
    sqlx::raw_sql("DROP TRIGGER reject_publication_commit ON run_plans; DROP FUNCTION reject_publication_commit();").execute(db).await?;
    let out = result?;
    ensure!(
        !out.status.success()
            && String::from_utf8_lossy(&out.stderr).contains("publication commit interrupted"),
        "publication commit failure was not reported"
    );
    let state: (String, String, bool) = sqlx::query_as("SELECT r.status::text,p.status,r.coordinator_id IS NULL AND r.coordinator_leased_until IS NULL FROM runs r JOIN run_plans p ON p.run_id=r.id WHERE r.id=$1")
        .bind(id).fetch_one(db).await?;
    ensure!(
        state == ("creating".into(), "preparing".into(), true),
        "failed publication retained authority or advanced state"
    );
    let retried = success(arguments).await?;
    ensure!(
        retried["data"]["plan_status"] == "ready",
        "failed publication did not recover"
    );
    Ok(())
}
