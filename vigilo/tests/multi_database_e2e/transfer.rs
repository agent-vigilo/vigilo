//! Independent transfer boundaries against a real local registry. Build the import
//! fixture without exporting so that a symmetric codec error cannot pass unnoticed.
use vigilo::operations::evaluators::{
    EvaluatorId,
    PublisherTrust,
    VerifiedPublication,
};

use super::*;

#[path = "transfer/companions.rs"]
mod companions;
#[path = "transfer/registries.rs"]
mod registries;

const POLICY: &str = "single-default";
const FORMAT: &str = "vigilo/evaluator-transfer/v1";

async fn release(f: &E2eFixture, reference: &str) -> anyhow::Result<Value> {
    Ok(sqlx::query_scalar(
        "SELECT to_jsonb(r) FROM evaluator_package_releases r WHERE registry_ref=$1",
    )
    .bind(reference)
    .fetch_one(&f.primary)
    .await?)
}

fn run(f: &E2eFixture, args: &[&str]) -> anyhow::Result<Value> {
    let out = run_vigilo_ok(&f.config, PRIMARY_ALIAS, POLICY, args.iter().copied())?;
    Ok(serde_json::from_slice::<Value>(&out.stdout)?["data"].take())
}

fn rejected(f: &E2eFixture, args: &[&str]) -> anyhow::Result<()> {
    let out = run_vigilo_output(&f.config, PRIMARY_ALIAS, POLICY, args.iter().copied())?;
    anyhow::ensure!(
        out.status.code() == Some(1) && !out.stderr.is_empty(),
        "expected runtime rejection, got {}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}

#[tokio::test]
async fn lock_rejects_positional_profiles_groups_and_bindings() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let client = fixture_publisher(&f.config.primary_url, "vigilo")?;
    let dir = tempfile::tempdir()?;
    let output = dir.path().join("locked.json");
    let row = release(&f, SENTIMENT_EVALUATOR_REF).await?;
    let pin = row["publication_id"].as_str().unwrap();
    let pinned = format!("{SENTIMENT_EVALUATOR_REF}@{pin}");
    for reference in [SENTIMENT_EVALUATOR_REF, &pinned] {
        let mut source: Value =
            serde_yaml::from_str(&profile_yaml("lock", &f.agent.url, reference))?;
        source["case_groups"][0]["evaluators"][0]["config"] = json!([{"ref":"opaque"}, [1,2]]);
        let mut expected = source.clone();
        expected["case_groups"][0]["evaluators"][0]["ref"] = pinned.clone().into();
        assert_eq!(
            client.lock_profile(&serde_json::to_vec(&source)?).await?,
            expected
        );

        // Positional sequences can decode as structs but have no named paths to lock.
        for (path, fields) in [
            (
                "",
                "profile_id profile_version description defaults persistence scorecard agent harness case_groups",
            ),
            (
                "/case_groups/0",
                "id description applies_to evaluators aggregation",
            ),
            (
                "/case_groups/0/evaluators/0",
                "id ref required dimension blocking weight normalization pass_threshold config",
            ),
        ] {
            let mut malformed = source.clone();
            let node = malformed.pointer_mut(path).unwrap();
            *node = Value::Array(
                fields
                    .split_ascii_whitespace()
                    .map(|key| node[key].clone())
                    .collect(),
            );
            for text in [
                serde_json::to_string(&malformed)?,
                serde_yaml::to_string(&malformed)?,
            ] {
                let input = dir.path().join("profile.yaml");
                fs::write(&input, &text)?;
                rejected(
                    &f,
                    &[
                        "run",
                        "lock",
                        "--profile-file",
                        input.to_str().unwrap(),
                        "--output",
                        output.to_str().unwrap(),
                    ],
                )?;
                assert!(!output.exists());
                assert_eq!(fs::read_to_string(&input)?, text);
                assert!(matches!(
                    client.lock_profile(text.as_bytes()).await,
                    Err(vigilo::operations::Error::InvalidInput(_))
                ));
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn lock_pins_only_typed_bindings_and_never_replaces_files() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let dir = tempfile::tempdir()?;
    let input = dir.path().join("profile.json");
    let output = dir.path().join("locked.json");
    let row = release(&f, SENTIMENT_EVALUATOR_REF).await?;
    let pin = row["publication_id"].as_str().unwrap();
    let mut profile: Value =
        serde_yaml::from_str(&profile_yaml("lock", &f.agent.url, SENTIMENT_EVALUATOR_REF))?;
    let binding = &mut profile["case_groups"][0]["evaluators"][0];
    binding["config"] = json!({"ref":SENTIMENT_EVALUATOR_REF,"nested":[false,42]});
    let before = serde_json::to_vec(&profile)?;
    fs::write(&input, &before)?;
    let args = [
        "run",
        "lock",
        "--profile-file",
        input.to_str().unwrap(),
        "--output",
        output.to_str().unwrap(),
    ];
    assert_eq!(run(&f, &args)?, json!({"output":output}));
    assert_eq!(fs::read(&input)?, before);
    profile["case_groups"][0]["evaluators"][0]["ref"] =
        format!("{SENTIMENT_EVALUATOR_REF}@{pin}").into();
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(&output)?)?,
        profile
    );
    fs::write(&output, b"keep")?;
    rejected(&f, &args)?;
    assert_eq!(fs::read(&output)?, b"keep");
    Ok(())
}

#[tokio::test]
async fn lock_rechecks_hints_and_rejects_invalid_profiles_without_output() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let dir = tempfile::tempdir()?;
    let output = dir.path().join("locked.yaml");
    let row = release(&f, SENTIMENT_EVALUATOR_REF).await?;
    let pin = row["publication_id"].as_str().unwrap();
    let hint = format!("hint/sentiment-basic-en:0.2.0@{pin}");
    let mut source: Value = serde_yaml::from_str(&profile_yaml(
        "portable",
        &f.agent.url,
        SENTIMENT_EVALUATOR_REF,
    ))?;
    let bindings = source["case_groups"][0]["evaluators"]
        .as_array_mut()
        .unwrap();
    let mut sibling = bindings[0].clone();
    sibling["id"] = "second".into();
    sibling["ref"] = hint.clone().into();
    bindings.push(sibling);
    let profile = serde_json::to_string(&source)?;
    let target = output.to_str().unwrap();
    for invalid in [
        profile.replace(
            &hint,
            &format!("vigilo/sentiment-basic-en:0.2.0@v1:{}", "0".repeat(64)),
        ),
        profile.replace(&hint, &format!("hint/wrong:0.2.0@{pin}")),
        profile.replace(&hint, &format!("hint/sentiment-basic-en:0.2.1@{pin}")),
        profile.replacen(r#""ref":"#, r#""ref":"hidden","ref":"#, 1),
        profile.replacen(r#""ref":"#, r#""publication_id":null,"ref":"#, 1),
    ] {
        rejected(
            &f,
            &["run", "lock", "--profile", &invalid, "--output", target],
        )?;
        assert_eq!(fs::read_dir(dir.path())?.count(), 0);
    }
    // The shared runtime command is quiet by default.
    let report = runtime_command(
        &f.config,
        PRIMARY_ALIAS,
        POLICY,
        &["run", "lock", "--profile", &profile, "--output", target],
    )
    .env("RUST_LOG", "vigilo=warn")
    .output()?;
    let warning = String::from_utf8_lossy(&report.stderr);
    assert!(report.status.success(), "{warning}");
    assert!(
        warning.contains("different namespace")
            && warning.contains("hint/")
            && warning.contains(SENTIMENT_EVALUATOR_REF),
        "{warning}"
    );
    let locked = fs::read(&output)?;
    source["case_groups"][0]["evaluators"][0]["ref"] =
        format!("{SENTIMENT_EVALUATOR_REF}@{pin}").into();
    assert_eq!(serde_yaml::from_slice::<Value>(&locked)?, source);
    rejected(
        &f,
        &["run", "lock", "--profile-file", target, "--output", target],
    )?;
    assert_eq!(fs::read(&output)?, locked);
    let second = dir.path().join("again.yaml");
    run(
        &f,
        &[
            "run",
            "lock",
            "--profile-file",
            target,
            "--output",
            second.to_str().unwrap(),
        ],
    )?;
    assert_eq!(fs::read(&second)?, locked);
    assert_eq!(fs::read_dir(dir.path())?.count(), 2);
    assert_eq!(release(&f, SENTIMENT_EVALUATOR_REF).await?, row);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM run_plans")
            .fetch_one(&f.primary)
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn export_requires_pins_and_preserves_one_exact_signed_origin() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let dir = tempfile::tempdir()?;
    let row = release(&f, SENTIMENT_EVALUATOR_REF).await?;
    let pin = row["publication_id"].as_str().unwrap();
    let bare = profile_yaml("transfer", &f.agent.url, SENTIMENT_EVALUATOR_REF);
    let mut profile: Value = serde_yaml::from_str(&bare)?;
    let bindings = profile["case_groups"][0]["evaluators"]
        .as_array_mut()
        .unwrap();
    bindings[0]["ref"] = format!("{SENTIMENT_EVALUATOR_REF}@{pin}").into();
    let mut sibling = bindings[0].clone();
    sibling["id"] = "other".into();
    sibling["ref"] = format!("hint/sentiment-basic-en:0.2.0@{pin}").into();
    bindings.push(sibling);
    let locked = serde_json::to_string(&profile)?;
    let mut inventories = vec![];
    for name in ["first", "second"] {
        let path = dir.path().join(name);
        let dst = path.to_str().unwrap();
        let args = ["evaluator", "export", "--profile", &locked, "--to-dir", dst];
        let report = run(&f, &args)?;
        let bytes = fs::read(path.join("inventory.json"))?;
        assert_eq!(report["digest"], blake3::hash(&bytes).to_string());
        let archive = fs::read(path.join("000/package.tar.gz"))?;
        let descriptor = &row["descriptor"];
        assert_eq!(
            archive,
            evaluator_package::archive("sentiment-basic-en", &sentiment_wasm_path()?, &[])?
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes)?,
            json!({"format":FORMAT,"publications":[{
                "evaluator_ref":SENTIMENT_EVALUATOR_REF,"publication_id":pin,
                "archive_bytes":archive.len(),"archive_blake3":blake3::hash(&archive).to_string(),
                "publication_evidence":descriptor["publication_evidence"],"cases":null
            }]})
        );
        rejected(&f, &args)?;
        assert_eq!(fs::read(path.join("inventory.json"))?, bytes);
        inventories.push(bytes);
    }
    assert_eq!(inventories[0], inventories[1]);
    let dst = dir.path().join("unlocked");
    rejected(
        &f,
        &[
            "evaluator",
            "export",
            "--profile",
            &bare,
            "--to-dir",
            dst.to_str().unwrap(),
        ],
    )?;
    assert!(!dst.exists());
    Ok(())
}

#[tokio::test]
async fn import_requires_independent_trust_and_validates_even_on_retry() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let reference = "other/sentiment-basic-en:0.2.0";
    let signer = publisher_fixture::Signer::generate("other")?;
    let bytes = evaluator_package::archive(
        "sentiment-basic-en",
        &sentiment_wasm_path()?,
        &[("README.md", b"offline")],
    )?;
    let hash = blake3::hash(&bytes);
    let signature = signer.detached(&EvaluatorId::parse(reference)?, hash.as_bytes())?;
    let proof = VerifiedPublication::verify_publisher(
        reference,
        hash.as_bytes(),
        signer.public_pem(),
        &signature,
    )?;
    let publisher = fixture_publisher(&f.config.primary_url, "other")?;
    let pin = publisher
        .prepare_package(
            bytes.as_slice(),
            &tokio_util::sync::CancellationToken::new(),
        )
        .await?
        .publication_id()
        .to_string();
    let manifest = json!({"format":FORMAT,"publications":[{
        "evaluator_ref":reference,"publication_id":pin,"archive_bytes":bytes.len(),
        "archive_blake3":hash.to_string(),"publication_evidence":proof.evidence(),"cases":null
    }]});
    fs::create_dir(root.join("000"))?;
    let archive = root.join("000/package.tar.gz");
    fs::write(&archive, &bytes)?;
    let inventory = root.join("inventory.json");
    let write = |v: &Value| -> anyhow::Result<String> {
        let body = serde_json::to_vec(v)?;
        fs::write(&inventory, &body)?;
        Ok(blake3::hash(&body).to_string())
    };
    let digest = write(&manifest)?;
    let args = |expected: &str| -> anyhow::Result<()> {
        rejected(
            &f,
            &[
                "evaluator",
                "import",
                "--from-dir",
                root.to_str().unwrap(),
                "--expected-digest",
                expected,
            ],
        )
    };
    args(&digest)?;
    let authority = PublisherTrust::new(f.primary.clone(), "other")?;
    assert!(authority.list(None).await?.keys.is_empty());
    authority.register(signer.public_pem()).await?;
    args(&"0".repeat(64))?;
    let mut wrong = manifest.clone();
    wrong["publications"][0]["publication_id"] = format!("v1:{}", "0".repeat(64)).into();
    args(&write(&wrong)?)?;
    let mut forged = manifest.clone();
    forged["publications"][0]["publication_evidence"]["signature"] =
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [0u8; 4627]).into();
    args(&write(&forged)?)?;
    let mut duplicate = manifest.clone();
    duplicate["publications"]
        .as_array_mut()
        .unwrap()
        .push(manifest["publications"][0].clone());
    args(&write(&duplicate)?)?;
    assert_eq!(write(&manifest)?, digest);
    fs::remove_file(&archive)?;
    args(&digest)?;
    fs::write(&archive, &bytes)?;
    fs::write(root.join("unexpected"), b"extra")?;
    args(&digest)?;
    fs::remove_file(root.join("unexpected"))?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM evaluator_package_releases WHERE registry_ref=$1"
        )
        .bind(reference)
        .fetch_one(&f.primary)
        .await?,
        0
    );
    let apply = [
        "evaluator",
        "import",
        "--from-dir",
        root.to_str().unwrap(),
        "--expected-digest",
        &digest,
    ];
    let report = run(&f, &apply)?;
    assert_eq!(report["installed"], 1);
    let original = release(&f, reference).await?;
    assert_eq!(original["publication_id"], pin);
    assert_eq!(
        original["descriptor"]["publication_evidence"],
        manifest["publications"][0]["publication_evidence"]
    );
    assert_eq!(run(&f, &apply)?["reused"], 1);
    fs::write(&archive, b"changed")?;
    args(&digest)?;
    assert_eq!(release(&f, reference).await?, original);
    Ok(())
}

#[tokio::test]
async fn companion_export_requires_consent_and_import_requires_all_members() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let signer = publisher_fixture::Signer::register(&f.primary, "fixture").await?;
    let case = json!({"id":Uuid::now_v7(),"task_type":"classification",
        "input":{"user_message":"hello"},"expected":{"label":"positive"}});
    let reference = bundled::publish(&f, &signer, "1.0.0", &[case], &[]).await?;
    let row = release(&f, &reference).await?;
    let pin = row["publication_id"].as_str().unwrap();
    let profile = profile_yaml("cases", &f.agent.url, &format!("{reference}@{pin}"));
    let dir = tempfile::tempdir()?;
    let root = dir.path().join("bundle");
    let dst = root.to_str().unwrap();
    let mut args = vec![
        "evaluator",
        "export",
        "--profile",
        &profile,
        "--to-dir",
        dst,
    ];
    rejected(&f, &args)?;
    assert!(!root.exists());
    args.push("--include-cases");
    let report = run(&f, &args)?;
    let digest = report["digest"].as_str().unwrap();
    let body = fs::read(root.join("inventory.json"))?;
    assert_eq!(blake3::hash(&body).to_string(), digest);
    let inventory = serde_json::from_slice::<Value>(&body)?;
    let cases = &inventory["publications"][0]["cases"];
    let index = root.join("000/package.tar.gz.cases/inventory.jsonl");
    assert_eq!(
        cases["inventory_blake3"],
        blake3::hash(&fs::read(&index)?).to_string()
    );
    let apply = [
        "evaluator",
        "import",
        "--from-dir",
        dst,
        "--expected-digest",
        digest,
    ];
    assert_eq!(run(&f, &apply)?["reused"], 1);
    fs::remove_file(index)?;
    rejected(&f, &apply)?;
    assert_eq!(release(&f, &reference).await?, row);
    Ok(())
}
