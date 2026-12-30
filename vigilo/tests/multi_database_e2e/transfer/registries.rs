//! Transfer between independent registries. The source lives on the second
//! PostgreSQL server, with its own object prefix and publisher grants. Only
//! the locked profile, exported files and out-of-band trust cross the boundary.
use anyhow::Result;
use publisher_fixture::Signer;
use vigilo::operations::{
    Client,
    Config,
    Error,
    evaluators::{
        EvaluatorClient,
        Options,
        RegistryBinding,
        RegistrySigningKeys,
    },
};

use super::*;

const CASES: &str = "fixture/sentiment-basic-en:1.0.0";
const OTHER: &str = "other/sentiment-basic-en:0.2.0";

struct Source {
    name: String,
    config: IntegrationConfig,
    pool: PgPool,
    binding: tempfile::NamedTempFile,
}

impl Source {
    async fn new(destination: &E2eFixture) -> Result<Self> {
        // A second clone of the primary template would copy its registry UUID.
        let mut config = IntegrationConfig::from_env()?.unwrap();
        let name = format!("vigilo_transfer_{}", Uuid::now_v7().simple());
        config.primary_url = if uses_migrated_template() {
            let admin = connect(&config.shard_url).await?;
            create_fixture_database(&admin, &name).await?;
            admin.close().await;
            let mut url = url::Url::parse(&config.shard_url)?;
            url.set_path(&name);
            url.into()
        } else {
            support::create_schema_url(&config.shard_url, &name).await?
        };
        let pool = connect(&config.primary_url).await?;
        if !uses_migrated_template() {
            migrate(&pool).await?;
        }
        let identity = "SELECT id FROM evaluator_package_registry WHERE singleton";
        let id: Uuid = sqlx::query_scalar(identity).fetch_one(&pool).await?;
        assert_ne!(
            id,
            sqlx::query_scalar::<_, Uuid>(identity)
                .fetch_one(&destination.primary)
                .await?
        );
        for db in [&pool, &destination.primary] {
            assert_eq!(release_count(db).await?, 0);
        }
        let mut owner: toml::Table = toml::from_str(&fs::read_to_string(std::env::var(
            "VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG",
        )?)?)?;
        let prefix = owner["prefix"].as_str().unwrap();
        owner.insert(
            "prefix".into(),
            format!("{prefix}/source-{}", Uuid::now_v7()).into(),
        );
        let binding = tempfile::NamedTempFile::new()?;
        fs::write(binding.path(), toml::to_string(&owner)?)?;
        Ok(Self {
            name,
            config,
            pool,
            binding,
        })
    }

    fn client(&self, namespace: &str) -> Result<EvaluatorClient> {
        Ok(Client::new(Config::new(self.config.primary_url.clone()))?
            .with_evaluator_registry(RegistryBinding::new(&fs::read_to_string(
                self.binding.path(),
            )?)?)
            .evaluators(namespace, Options::default())?)
    }

    fn cli(&self, args: &[&str]) -> Result<Output> {
        let out = runtime_command(&self.config, PRIMARY_ALIAS, POLICY, args)
            .env(
                "VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG",
                self.binding.path(),
            )
            .output()?;
        anyhow::ensure!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(out)
    }

    fn lock(&self, profile: &str, path: &Path) -> Result<String> {
        self.cli(&[
            "run",
            "lock",
            "--profile",
            profile,
            "--output",
            path_arg(path)?,
        ])?;
        Ok(fs::read_to_string(path)?)
    }

    fn export(&self, args: &[&str]) -> Result<String> {
        let output = self.cli(args)?;
        let report: Value = serde_json::from_slice(&output.stdout)?;
        Ok(report["data"]["digest"].as_str().unwrap().to_owned())
    }

    async fn close(self) -> Result<()> {
        self.pool.close().await;
        self.binding.close()?;
        // Only remove the fixture we created, using its generated identifier.
        // No source database, client or binding survives into admission.
        let admin = connect(&self.config.shard_url).await?;
        let statement = if uses_migrated_template() {
            format!("DROP DATABASE {}", self.name)
        } else {
            format!("DROP SCHEMA {} CASCADE", self.name)
        };
        sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
            .execute(&admin)
            .await?;
        admin.close().await;
        Ok(())
    }
}

async fn release_count(pool: &PgPool) -> Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM evaluator_package_releases")
            .fetch_one(pool)
            .await?,
    )
}

async fn publish(client: EvaluatorClient, signer: &Signer, bytes: &[u8]) -> Result<String> {
    let prepared = client.prepare_package(bytes, &Default::default()).await?;
    let release = client.publish(signer.attach(prepared)?).await?;
    assert!(!release.reused);
    Ok(release.publication_id.to_string())
}

/// Hold a real preflight dependency until the operation's own staging deadline.
/// The lock cannot be released by a slow scheduler or a faster machine.
async fn expire_import(f: &E2eFixture, root: &Path, digest: &str) -> Result<()> {
    let mut options = Options::default();
    let transfer = &mut options.companions.transfer;
    transfer.idle_seconds = 1;
    transfer.request_seconds = 1;
    transfer.staging_seconds = 1;
    let binding = fs::read_to_string(std::env::var("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG")?)?;
    let client = Client::new(Config::new(f.config.primary_url.clone()))?
        .with_evaluator_registry(RegistryBinding::new(&binding)?)
        .evaluators("vigilo", options)?;
    let mut lock = f.primary.begin().await?;
    sqlx::query("LOCK TABLE evaluator_package_releases IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await?;
    let failure = client
        .import_evaluators(root, digest, &["vigilo", "fixture"], &Default::default())
        .await
        .unwrap_err();
    lock.rollback().await?;
    assert_eq!(failure.progress, Default::default());
    assert!(
        matches!(&failure.source,Error::Dependency(e) if e.is::<tokio::time::error::Elapsed>()),
        "{failure:?}"
    );
    assert_eq!(release_count(&f.primary).await?, 0);
    Ok(())
}

#[tokio::test]
async fn signed_scorer_and_private_cases_survive_interruption_and_source_removal() -> Result<()> {
    let Some(f) = E2eFixture::unseeded(false).await? else {
        return Ok(());
    };
    let source = Source::new(&f).await?;
    let signer = Signer::register(&source.pool, "vigilo").await?;
    let bytes = evaluator_package::archive("sentiment-basic-en", &sentiment_wasm_path()?, &[])?;
    let pin = publish(source.client("vigilo")?, &signer, &bytes).await?;
    let cases = Signer::register(&source.pool, "fixture").await?;
    let case_id = Uuid::now_v7();
    let case = json!({"id":case_id,"task_type":"classification","input":{"user_message":"hello"},
        "expected":{"label":"positive"},"assets":{"expected":{"answer":{"path":"private.bin","media_type":"application/octet-stream"}}}});
    let package = tempfile::tempdir()?;
    let archive = bundled::package_in(
        &f,
        "1.0.0",
        &[&[case]],
        &[("private.bin", "private answer".into())],
        package.path(),
    )?;
    let publisher = source.client("fixture")?;
    let prepared = publisher
        .prepare_local_package(&archive, &Default::default())
        .await?;
    let suite = publisher.publish(cases.attach(prepared)?).await?;
    drop(publisher);
    package.close()?;
    let selector = format!("{CASES}@{}", suite.publication_id);
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("transfer");
    let profile = source.lock(
        &profile_yaml("transfer", &f.agent.url, SENTIMENT_EVALUATOR_REF),
        &dir.path().join("locked.json"),
    )?;
    assert_eq!(
        serde_json::from_str::<Value>(&profile)?["case_groups"][0]["evaluators"][0]["ref"],
        format!("{SENTIMENT_EVALUATOR_REF}@{pin}")
    );
    let mut export = [
        "evaluator",
        "export",
        "--profile",
        &profile,
        "--case-source",
        &selector,
        "--include-cases",
        "--to-dir",
        path_arg(&root)?,
    ];
    let digest = source.export(&export)?;
    let inventory = fs::read(root.join("inventory.json"))?;
    assert_eq!(digest, blake3::hash(&inventory).to_string());
    source.close().await?;
    let public_key = dir.path().join("scorer.pem");
    let suite_key = dir.path().join("cases.pem");
    fs::write(&public_key, signer.public_pem())?;
    fs::write(&suite_key, cases.public_pem())?;
    let verified = Command::new(env!("CARGO_BIN_EXE_vigilo"))
        .env_clear()
        // Keep child coverage in the runner's directory without inheriting deployment settings.
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|path| ("LLVM_PROFILE_FILE", path)))
        .args([
            "evaluator",
            "verify-transfer",
            "--from-dir",
            path_arg(&root)?,
            "--expected-digest",
            &digest,
            "--publisher-key",
            &format!("vigilo={}", path_arg(&public_key)?),
            "--publisher-key",
            &format!("fixture={}", path_arg(&suite_key)?),
        ])
        .output()?;
    assert!(verified.status.success(), "{verified:?}");
    let facts: Value = serde_json::from_slice(&verified.stdout)?;
    assert_eq!(facts["data"]["verified"], 2);
    assert_eq!(facts["data"]["publications"][0]["collection_count"], 1);
    assert_eq!(facts["data"]["publications"][1]["publication_id"], pin);
    let apply = [
        "evaluator",
        "import",
        "--from-dir",
        path_arg(&root)?,
        "--expected-digest",
        &digest,
    ];
    PublisherTrust::new(f.primary.clone(), "fixture")?
        .register(cases.public_pem())
        .await?;
    rejected(&f, &apply)?;
    assert_eq!(release_count(&f.primary).await?, 0);
    let authority = PublisherTrust::new(f.primary.clone(), "vigilo")?;
    authority.register(signer.public_pem()).await?;
    let last = root.join("001/package.tar.gz");
    assert_eq!(fs::read(&last)?, bytes);
    fs::remove_file(&last)?;
    rejected(&f, &apply)?;
    fs::write(&last, b"changed")?;
    rejected(&f, &apply)?;
    assert_eq!(release_count(&f.primary).await?, 0);
    fs::write(&last, &bytes)?;
    expire_import(&f, &root, &digest).await?;
    sqlx::raw_sql("CREATE FUNCTION interrupt_second() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture interruption'; END $$;
        CREATE TRIGGER interrupt_second BEFORE INSERT ON evaluators FOR EACH ROW WHEN (NEW.namespace='vigilo') EXECUTE FUNCTION interrupt_second()").execute(&f.primary).await?;
    let partial = run_vigilo_output(&f.config, PRIMARY_ALIAS, POLICY, apply)?;
    assert_eq!(partial.status.code(), Some(1));
    let diagnostic = String::from_utf8(partial.stderr)?;
    assert!(
        diagnostic.contains("ordinal 1")
            && diagnostic.contains("1 installed and 0 reused")
            && diagnostic.contains("fixture interruption"),
        "{diagnostic}"
    );
    let first = release(&f, CASES).await?;
    assert!(first["attempt_id"].is_string());
    assert_ne!(first["attempt_id"], suite.evaluator.id.to_string());
    assert_eq!(release_count(&f.primary).await?, 1);
    sqlx::query("DROP TRIGGER interrupt_second ON evaluators")
        .execute(&f.primary)
        .await?;
    assert_eq!(run(&f, &apply)?, json!({"installed":1,"reused":1}));
    authority.revoke(signer.key_id()).await?;
    assert_eq!(run(&f, &apply)?, json!({"installed":0,"reused":2}));
    assert_eq!(release(&f, CASES).await?, first);
    fs::remove_dir_all(&root)?;
    let copy = dir.path().join("again");
    export[8] = path_arg(&copy)?;
    assert_eq!(run(&f, &export)?, json!({"digest":digest}));
    assert_eq!(fs::read(copy.join("inventory.json"))?, inventory);
    let dataset = dir.path().join("dataset.json");
    fs::write(
        &dataset,
        json!({"cases":{"bundled":[{"evaluator":selector,"collections":["baseline"]}]}})
            .to_string(),
    )?;
    let upload = Uuid::now_v7().to_string();
    run(
        &f,
        &[
            "dataset",
            "upload",
            "--upload-id",
            &upload,
            "--input-file",
            path_arg(&dataset)?,
            "--input-format",
            "json",
            "--storage-config",
            &std::env::var("VIGILO_STORAGE_CONFIG")?,
        ],
    )?;
    let id = Uuid::now_v7();
    let run_id = id.to_string();
    let create = [
        "run",
        "create",
        "--profile",
        &profile,
        "--dataset-upload-id",
        &upload,
        "--run-id",
        &run_id,
    ];
    run(&f, &create)?;
    run(&f, &create)?;
    let rows = selectors::score(&f, id).await?;
    assert_eq!(rows.len(), 1);
    assert!(rows[0]["error_code"].is_null(), "{rows:?}");
    assert_eq!(rows[0]["publication_id"], pin);
    let result = run(&f, &["run", &run_id, "export", "--format", "json"])?;
    let execution = &result["executions"][0];
    assert_eq!(execution["execution"]["case_id"], case_id.to_string());
    assert_eq!(
        execution["attempts"][0]["evaluator_results"][0]["publication_id"],
        pin
    );
    let mut retry = apply;
    retry[3] = path_arg(&copy)?;
    assert_eq!(run(&f, &retry)?, json!({"installed":0,"reused":2}));
    RegistrySigningKeys::new(f.primary.clone())
        .contain_compromise(signer.key_id(), "fixture compromise")
        .await?;
    rejected(&f, &retry)?;
    run(&f, &create)?;
    let fresh = Uuid::now_v7().to_string();
    let mut new_run = create;
    new_run[7] = &fresh;
    let refusal = run_vigilo_output(&f.config, PRIMARY_ALIAS, POLICY, new_run)?;
    assert_eq!(refusal.status.code(), Some(1));
    let reason = String::from_utf8(refusal.stderr)?;
    assert!(reason.contains("compromis"), "{reason}");
    assert_eq!(release_count(&f.primary).await?, 2);
    // A plan can be prepared before first-use authorization. Only an
    // accepted manifest permits dispatch, including on subsequent retries.
    let accepted: Vec<Uuid> =
        sqlx::query_scalar("SELECT run_id FROM run_plans WHERE accepted_manifest IS NOT NULL")
            .fetch_all(&f.primary)
            .await?;
    assert_eq!(accepted, [id]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM executions WHERE run_id=$1")
            .bind(Uuid::parse_str(&fresh)?)
            .fetch_one(&f.primary)
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn one_authored_handle_preserves_two_signed_origins_across_registries() -> Result<()> {
    let Some(f) = E2eFixture::unseeded(false).await? else {
        return Ok(());
    };
    let source = Source::new(&f).await?;
    let signer = Signer::register(&source.pool, "vigilo").await?;
    let other = Signer::register(&source.pool, "other").await?;
    let path = sentiment_wasm_path()?;
    let original = publish(
        source.client("vigilo")?,
        &signer,
        &evaluator_package::archive("sentiment-basic-en", &path, &[])?,
    )
    .await?;
    let current = publish(
        source.client("other")?,
        &other,
        &evaluator_package::archive(
            "sentiment-basic-en",
            &path,
            &[("README.md", b"other package")],
        )?,
    )
    .await?;
    assert_ne!(original, current);
    // The old hint is now occupied. The first binding stays pinned while
    // the bare sibling must resolve to the current occupant during locking.
    let hinted = format!("{OTHER}@{original}");
    let mut profile: Value = serde_yaml::from_str(&profile_yaml("hints", &f.agent.url, &hinted))?;
    let bindings = profile["case_groups"][0]["evaluators"]
        .as_array_mut()
        .unwrap();
    let mut sibling = bindings[0].clone();
    sibling["id"] = "sibling".into();
    sibling["ref"] = OTHER.into();
    bindings.push(sibling);
    let dir = tempfile::tempdir()?;
    let locked = source.lock(&profile.to_string(), &dir.path().join("locked.json"))?;
    let parsed: Value = serde_json::from_str(&locked)?;
    let refs = &parsed["case_groups"][0]["evaluators"];
    assert_eq!(refs[0]["ref"], hinted);
    assert_eq!(refs[1]["ref"], format!("{OTHER}@{current}"));
    let root = dir.path().join("transfer");
    let digest = source.export(&[
        "evaluator",
        "export",
        "--profile",
        &locked,
        "--to-dir",
        path_arg(&root)?,
    ])?;
    source.close().await?;
    for (name, key) in [("vigilo", signer), ("other", other)] {
        PublisherTrust::new(f.primary.clone(), name)?
            .register(key.public_pem())
            .await?;
    }
    let apply = [
        "evaluator",
        "import",
        "--from-dir",
        path_arg(&root)?,
        "--expected-digest",
        &digest,
    ];
    assert_eq!(run(&f, &apply)?, json!({"installed":2,"reused":0}));
    assert_eq!(
        run(&f, &["evaluator", OTHER, "show"])?["namespace"],
        "other"
    );
    let selection = runtime_command(
        &f.config,
        PRIMARY_ALIAS,
        POLICY,
        &["evaluator", &hinted, "show"],
    )
    .env("RUST_LOG", "vigilo=warn")
    .output()?;
    assert!(selection.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&selection.stdout)?["data"]["namespace"],
        "vigilo"
    );
    let warning = String::from_utf8(selection.stderr)?.to_ascii_lowercase();
    assert!(
        warning.contains("warn") && warning.contains("other") && warning.contains("vigilo"),
        "{warning}"
    );
    rejected(
        &f,
        &[
            "evaluator",
            &format!("other/sentiment-basic-en:0.2.1@{original}"),
            "show",
        ],
    )?;
    let (id, plan) = selectors::replay(&f, &locked).await?;
    let rows = selectors::score(&f, id).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(plan["evaluators"].as_array().unwrap().len(), 2);
    for (row, reference, pin) in [
        (&rows[0], SENTIMENT_EVALUATOR_REF, original),
        (&rows[1], OTHER, current),
    ] {
        assert_eq!(row["publication_id"], pin);
        assert_eq!(row["evaluator_ref"], reference);
        let slot = plan["bindings"]["sentiment"][row["binding_id"].as_str().unwrap()]
            .as_u64()
            .unwrap() as usize;
        assert_eq!(plan["evaluators"][slot]["publication_id"], pin);
    }
    // Both packages use the same Wasm, which reports the vigilo identity.
    assert!(rows[0]["error_code"].is_null());
    assert_eq!(rows[1]["error_code"], "identity_mismatch");
    Ok(())
}

#[tokio::test]
async fn retired_grant_and_identical_bytes_under_another_origin_never_authorize_import()
-> Result<()> {
    let Some(f) = E2eFixture::unseeded(false).await? else {
        return Ok(());
    };
    let source = Source::new(&f).await?;
    let signer = Signer::register(&source.pool, "vigilo").await?;
    let other = Signer::register(&source.pool, "other").await?;
    let path = sentiment_wasm_path()?;
    let bytes = evaluator_package::archive("sentiment-basic-en", &path, &[])?;
    let pin = publish(source.client("vigilo")?, &signer, &bytes).await?;
    let distinct =
        evaluator_package::archive("sentiment-basic-en", &path, &[("README.md", b"distinct")])?;
    let other_pin = publish(source.client("other")?, &other, &distinct).await?;
    let dir = tempfile::tempdir()?;
    let mut transfers = Vec::new();
    for (name, reference, id) in [
        ("first", SENTIMENT_EVALUATOR_REF, &pin),
        ("second", OTHER, &other_pin),
    ] {
        let root = dir.path().join(name);
        let profile = profile_yaml(name, &f.agent.url, &format!("{reference}@{id}"));
        let digest = source.export(&[
            "evaluator",
            "export",
            "--profile",
            &profile,
            "--to-dir",
            path_arg(&root)?,
        ])?;
        transfers.push((root, digest));
    }
    source.close().await?;
    let import = |index: usize| -> Result<()> {
        let (root, digest) = &transfers[index];
        rejected(
            &f,
            &[
                "evaluator",
                "import",
                "--from-dir",
                path_arg(root)?,
                "--expected-digest",
                digest,
            ],
        )
    };
    let retired = PublisherTrust::new(f.primary.clone(), "other")?;
    retired.register(other.public_pem()).await?;
    retired.revoke(other.key_id()).await?;
    import(1)?;
    assert_eq!(release_count(&f.primary).await?, 0);
    let local = Signer::register(&f.primary, "other").await?;
    let local_pin = publish(
        fixture_publisher(&f.config.primary_url, "other")?,
        &local,
        &bytes,
    )
    .await?;
    assert_eq!(pin, local_pin);
    let before = release(&f, OTHER).await?;
    PublisherTrust::new(f.primary.clone(), "vigilo")?
        .register(signer.public_pem())
        .await?;
    import(0)?;
    assert_eq!(release_count(&f.primary).await?, 1);
    assert_eq!(release(&f, OTHER).await?, before);
    rejected(&f, &["evaluator", SENTIMENT_EVALUATOR_REF, "show"])?;
    Ok(())
}
