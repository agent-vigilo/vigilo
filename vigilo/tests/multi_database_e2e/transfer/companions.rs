//! Export without importing. Compare the original signed package and all
//! companion bytes, including the private expected asset, with the output.
use super::*;

struct Suite {
    trusted_pem: Vec<u8>,
    source: tempfile::TempDir,
    reference: String,
    pin: String,
    row: Value,
}

impl Suite {
    async fn publish(f: &E2eFixture) -> anyhow::Result<Self> {
        Self::with_collections(f, 1).await
    }

    async fn with_collections(f: &E2eFixture, count: usize) -> anyhow::Result<Self> {
        let signer = publisher_fixture::Signer::register(&f.primary, "fixture").await?;
        let source = tempfile::tempdir()?;
        let case = json!({
            "id": Uuid::now_v7(), "task_type":"classification",
            "input":{"user_message":"hello"}, "expected":{"label":"positive"},
            "assets":{"expected":{"answer":{"path":"private.bin","media_type":"application/octet-stream"}}}
        });
        let rows = (0..count)
            .map(|i| {
                let mut row = case.clone();
                row["id"] = Uuid::now_v7().to_string().into();
                row["input"]["user_message"] = format!("hello {i}").into();
                row
            })
            .collect::<Vec<_>>();
        let collections = rows.chunks(1).collect::<Vec<_>>();
        let reference = bundled::publish_in(
            f,
            &signer,
            "1.0.0",
            &collections,
            &[("private.bin", "private expected bytes".into())],
            source.path(),
        )
        .await?;
        let row = release(f, &reference).await?;
        let pin = row["publication_id"].as_str().unwrap().to_owned();
        Ok(Self {
            trusted_pem: signer.public_pem().to_vec(),
            source,
            reference,
            pin,
            row,
        })
    }

    fn selector(&self) -> String {
        format!("{}@{}", self.reference, self.pin)
    }

    fn check(&self, bundle: &Path, report: &Value, count: usize) -> anyhow::Result<Vec<u8>> {
        let body = fs::read(bundle.join("inventory.json"))?;
        assert_eq!(report, &json!({"digest":blake3::hash(&body).to_string()}));
        if count == 1 {
            use vigilo::operations::evaluators::{
                TransferVerification,
                verify_transfer,
            };
            let facts = verify_transfer(
                bundle,
                report["digest"].as_str().unwrap(),
                &TransferVerification {
                    publisher_keys: &[("fixture", &self.trusted_pem)],
                    ..Default::default()
                },
                &Default::default(),
            )?;
            assert_eq!(facts.len(), 1);
            assert_eq!(facts[0].publication_id.to_string(), self.pin);
        }
        let manifest: Value = serde_json::from_slice(&body)?;
        let entries = manifest["publications"].as_array().unwrap();
        assert_eq!(entries.len(), count);
        assert_eq!(bundle.read_dir()?.count(), count + 1);
        let archive = fs::read(self.source.path().join("fixture.tar.gz"))?;
        let original = self.source.path().join("fixture.tar.gz.cases");
        let inventory = fs::read(original.join("inventory.jsonl"))?;
        let root = inventory.split_inclusive(|&b| b == b'\n').next().unwrap();
        assert_eq!(
            entries[0],
            json!({
                "evaluator_ref":self.reference, "publication_id":self.pin,
                "archive_bytes":archive.len(), "archive_blake3":blake3::hash(&archive).to_string(),
                "publication_evidence":self.row["descriptor"]["publication_evidence"],
                "cases":{"inventory_bytes":inventory.len(),"inventory_blake3":blake3::hash(&inventory).to_string(),
                         "root_bytes":root.len(),"root_blake3":blake3::hash(root).to_string()}
            })
        );
        let first = bundle.join("000");
        assert_eq!(first.read_dir()?.count(), 2);
        assert_eq!(fs::read(first.join("package.tar.gz"))?, archive);
        let cases = first.join("package.tar.gz.cases");
        assert_eq!(cases.read_dir()?.count(), 2);
        assert_eq!(fs::read(cases.join("inventory.jsonl"))?, inventory);
        let volumes = original.join("volumes");
        assert!(volumes.read_dir()?.count() >= 2);
        assert_eq!(
            volumes.read_dir()?.count(),
            cases.join("volumes").read_dir()?.count()
        );
        for volume in volumes.read_dir()? {
            let volume = volume?;
            let copy = cases.join("volumes").join(volume.file_name());
            assert!(copy.symlink_metadata()?.is_file());
            assert_eq!(fs::read(copy)?, fs::read(volume.path())?);
        }
        Ok(body)
    }
}

#[tokio::test]
async fn profile_consent_and_explicit_sources_preserve_the_same_complete_suite()
-> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let suite = Suite::publish(&f).await?;
    let pin = suite.selector();
    let hint = format!("renamed/sentiment-basic-en:1.0.0@{}", suite.pin);
    let profile = profile_yaml("cases", &f.agent.url, &pin);
    let output = tempfile::tempdir()?;
    let first = output.path().join("profile");
    let mut args = vec![
        "evaluator",
        "export",
        "--profile",
        &profile,
        "--to-dir",
        path_arg(&first)?,
    ];
    rejected(&f, &args)?;
    assert_eq!(output.path().read_dir()?.count(), 0);
    args.push("--include-cases");
    let expected = suite.check(&first, &run(&f, &args)?, 1)?;
    for (name, selectors) in [
        ("standalone", vec!["--case-source", hint.as_str()]),
        (
            "combined",
            vec![
                "--profile",
                &profile,
                "--case-source",
                &hint,
                "--case-source",
                &pin,
            ],
        ),
    ] {
        let path = output.path().join(name);
        let mut args = vec![
            "evaluator",
            "export",
            "--include-cases",
            "--to-dir",
            path_arg(&path)?,
        ];
        args.extend(selectors);
        assert_eq!(suite.check(&path, &run(&f, &args)?, 1)?, expected);
    }
    assert_eq!(release(&f, &suite.reference).await?, suite.row);
    Ok(())
}

#[tokio::test]
async fn independent_source_never_substitutes_for_a_scorer_or_masks_invalid_hints()
-> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let suite = Suite::publish(&f).await?;
    let scorer = release(&f, SENTIMENT_EVALUATOR_REF).await?;
    let scorer_pin = format!(
        "{SENTIMENT_EVALUATOR_REF}@{}",
        scorer["publication_id"].as_str().unwrap()
    );
    let profile = profile_yaml("mixed", &f.agent.url, &scorer_pin);
    let output = tempfile::tempdir()?;
    let path = output.path().join("mixed");
    let pin = suite.selector();
    let args = [
        "evaluator",
        "export",
        "--profile",
        &profile,
        "--include-cases",
        "--case-source",
        &pin,
        "--to-dir",
        path_arg(&path)?,
    ];
    for invalid in [
        scorer_pin,
        format!("fixture/other:1.0.0@{}", suite.pin),
        format!("fixture/sentiment-basic-en:2.0.0@{}", suite.pin),
        format!("{}@v1:{}", suite.reference, "0".repeat(64)),
    ] {
        let mut bad = args.to_vec();
        bad.extend(["--case-source", &invalid]);
        rejected(&f, &bad)?;
        assert_eq!(output.path().read_dir()?.count(), 0);
    }
    let body = suite.check(&path, &run(&f, &args)?, 2)?;
    let manifest: Value = serde_json::from_slice(&body)?;
    let second = &manifest["publications"][1];
    assert_eq!(second["publication_id"], scorer["publication_id"]);
    assert_eq!(second["cases"], Value::Null);
    assert_eq!(path.join("001").read_dir()?.count(), 1);
    assert_eq!(
        fs::read(path.join("001/package.tar.gz"))?,
        evaluator_package::archive("sentiment-basic-en", &sentiment_wasm_path()?, &[])?
    );
    Ok(())
}

#[tokio::test]
async fn standalone_source_needs_visible_receipts_and_can_retry_after_access_is_restored()
-> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    // Hide only the final page. A prefix is insufficient even though
    // the archive, inventory and first volumes are all readable.
    let suite = Suite::with_collections(&f, 17).await?;
    assert!(
        suite
            .source
            .path()
            .join("fixture.tar.gz.cases/volumes")
            .read_dir()?
            .count()
            >= 16
    );
    let role = format!("transfer_{}", Uuid::now_v7().simple());
    let mut url = url::Url::parse(&f.config.primary_url)?;
    url.set_username(&role).unwrap();
    url.set_password(Some("fixture")).unwrap();
    let config = IntegrationConfig {
        primary_url: url.to_string(),
        ..f.config.clone()
    };
    let output = tempfile::tempdir()?;
    let path = output.path().join("standalone");
    let pin = suite.selector();
    let args = [
        "evaluator",
        "export",
        "--case-source",
        &pin,
        "--include-cases",
        "--to-dir",
        path_arg(&path)?,
    ];
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'fixture';
         GRANT USAGE ON SCHEMA public TO {role};
         ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;
         GRANT SELECT ON evaluators,evaluator_package_registry,evaluator_package_releases,
             evaluator_suite_pages,evaluator_http_policies TO {role};
         GRANT EXECUTE ON FUNCTION vigilo_evaluator_signer_der(text) TO {role};
         CREATE POLICY transfer_read ON evaluators FOR SELECT TO {role} USING(true);
         CREATE POLICY transfer_release ON evaluator_package_releases FOR SELECT TO {role} USING(true);
         CREATE POLICY transfer_suite ON evaluator_suite_pages FOR SELECT TO {role} USING(kind='cases' OR page=0);"
    ))).execute(&f.primary).await?;
    // Always remove the cluster-level test role before asserting the command outcomes.
    let result = async {
        let show = run_vigilo_output(&config, PRIMARY_ALIAS, POLICY, ["evaluator", &pin, "show"])?;
        let denied = run_vigilo_output(&config, PRIMARY_ALIAS, POLICY, args)?;
        let remaining = output.path().read_dir()?.count();
        sqlx::raw_sql("ALTER POLICY transfer_suite ON evaluator_suite_pages USING(true)")
            .execute(&f.primary)
            .await?;
        let allowed = run_vigilo_output(&config, PRIMARY_ALIAS, POLICY, args)?;
        Ok::<_, anyhow::Error>((show, denied, remaining, allowed))
    }
    .await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role}; DROP ROLE {role};"
    )))
    .execute(&f.primary)
    .await?;
    let (show, denied, remaining, allowed) = result?;
    anyhow::ensure!(
        show.status.success(),
        "{}",
        String::from_utf8_lossy(&show.stderr)
    );
    assert_eq!(denied.status.code(), Some(1));
    assert!(denied.stdout.is_empty());
    assert_eq!(remaining, 0);
    anyhow::ensure!(
        allowed.status.success(),
        "{}",
        String::from_utf8_lossy(&allowed.stderr)
    );
    suite.check(
        &path,
        &serde_json::from_slice::<Value>(&allowed.stdout)?["data"],
        1,
    )?;
    Ok(())
}

#[tokio::test]
async fn combined_selector_budget_precedes_deduplication_by_publication() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let suite = Suite::publish(&f).await?;
    let source = suite.selector();
    let mut profile: Value = serde_yaml::from_str(&profile_yaml("budget", &f.agent.url, &source))?;
    let bindings = profile["case_groups"][0]["evaluators"]
        .as_array_mut()
        .unwrap();
    let template = bindings.pop().unwrap();
    // Distinct valid hints all resolve to one publication. Repeating the exact
    // same source does not consume a second slot, but a new hint must.
    for i in 0..255 {
        let mut binding = template.clone();
        binding["id"] = format!("score{i}").into();
        binding["ref"] = format!("alias{i}/sentiment-basic-en:1.0.0@{}", suite.pin).into();
        bindings.push(binding);
    }
    let dir = tempfile::tempdir()?;
    let input = dir.path().join("profile.json");
    let locked = dir.path().join("locked.json");
    let path = dir.path().join("bundle");
    fs::write(&input, serde_json::to_vec(&profile)?)?;
    run(
        &f,
        &[
            "run",
            "lock",
            "--profile-file",
            path_arg(&input)?,
            "--output",
            path_arg(&locked)?,
        ],
    )?;
    let extra = format!("extra/sentiment-basic-en:1.0.0@{}", suite.pin);
    let mut args = [
        "evaluator",
        "export",
        "--profile-file",
        path_arg(&locked)?,
        "--to-dir",
        path_arg(&path)?,
        "--include-cases",
        "--case-source",
        &source,
        "--case-source",
        &extra,
    ];
    rejected(&f, &args)?;
    assert_eq!(dir.path().read_dir()?.count(), 2);
    *args.last_mut().unwrap() = &source;
    suite.check(&path, &run(&f, &args)?, 1)?;
    Ok(())
}

#[tokio::test]
async fn cancelled_receipt_read_discards_private_staging_and_allows_retry() -> anyhow::Result<()> {
    use tokio_util::sync::CancellationToken;
    use vigilo::operations::{
        Error,
        evaluators::{
            EvaluatorSelector,
            ExportRequest,
        },
    };
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let suite = Suite::publish(&f).await?;
    let operator = fixture_publisher(&f.config.primary_url, "fixture")?;
    let sources = [EvaluatorSelector::parse(&suite.selector())?];
    let request = || ExportRequest {
        profile: None,
        case_sources: &sources,
        include_cases: true,
    };
    let output = tempfile::tempdir()?;
    let dst = output.path().join("retry");
    let mut lock = f.primary.begin().await?;
    sqlx::query("LOCK TABLE evaluator_suite_pages IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await?;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *lock)
        .await?;
    let cancel = CancellationToken::new();
    let mut export = Box::pin(operator.export_evaluators(request(), &dst, &cancel));
    let blocked = async {
        loop {
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)))")
                .bind(pid).fetch_one(&f.primary).await?;
            if waiting {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        result=&mut export=>anyhow::bail!("export ended before receipt barrier: {result:?}"),
        ready=tokio::time::timeout(std::time::Duration::from_secs(20),blocked)=>ready??,
    }
    assert!(!dst.exists());
    assert_eq!(output.path().read_dir()?.count(), 1);
    cancel.cancel();
    assert!(matches!(export.await, Err(Error::Cancelled)));
    assert_eq!(output.path().read_dir()?.count(), 0);
    lock.rollback().await?;
    let report = operator
        .export_evaluators(request(), &dst, &CancellationToken::new())
        .await?;
    suite.check(&dst, &serde_json::to_value(report)?, 1)?;
    Ok(())
}
