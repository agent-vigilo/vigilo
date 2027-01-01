use super::*;
use crate::evaluator_package::PackageLimits;

const MAX_ARCHIVE: u64 = PackageLimits::DEFAULT.archive_bytes;

fn catalog() -> Catalog {
    let abi = crate::evaluator_abi::current_identity();
    serde_json::from_value(serde_json::json!({
        "format": FORMAT, "collection": "2026.10.28.1",
        "source_commit": "a".repeat(40),
        "evaluators": [{"name":"sentiment-basic-en", "version":"0.2.0",
            "asset":"sentiment-basic-en-0.2.0.tar.gz", "size_bytes":123,
            "archive_blake3":"a".repeat(64), "artifact_blake3":"b".repeat(64),
            "wit": {"package":abi.package,"world":abi.world,"interface":abi.interface,
                "version":abi.version,"contract_hash":abi.contract_hash}}]
    }))
    .unwrap()
}

#[test]
fn collection_names_are_canonical_dates_with_positive_sequence() {
    for value in ["2026.10.28.1", "2026.10.28.10", "2028.02.29.1"] {
        assert_eq!(
            collection_key(value).unwrap().1.to_string(),
            value.rsplit_once('.').unwrap().1
        );
    }
    for value in [
        "latest",
        "0000.01.01.1",
        "-001.01.01.1",
        "ééé.01.1",
        "2026.2.01.1",
        "2026.02.29.1",
        "2026.10.28.0",
        "2026.10.28.01",
        "../2026.10.28.1",
        "2026.10.28.4294967296",
    ] {
        assert!(collection_key(value).is_err(), "{value}");
    }
}

#[test]
fn catalog_binds_assets_versions_and_unique_names_with_bounded_sizes() {
    catalog().validate("2026.10.28.1", MAX_ARCHIVE).unwrap();
    assert!(catalog().validate("2026.10.28.2", MAX_ARCHIVE).is_err());
    for mutate in [
        (|c: &mut Catalog| c.format = "other".into()) as fn(&mut Catalog),
        |c| c.evaluators.clear(),
        |c| c.evaluators.push(catalog().evaluators.remove(0)),
        |c| c.evaluators[0].name = "../bad".into(),
        |c| c.evaluators[0].version = "latest".into(),
        |c| c.evaluators[0].asset = "https://evil.test/package".into(),
        |c| c.evaluators[0].size_bytes = 0,
        |c| c.evaluators[0].size_bytes = MAX_ARCHIVE + 1,
        |c| c.evaluators[0].archive_blake3 = "A".repeat(64),
        |c| c.evaluators[0].archive_blake3 = "a".repeat(96),
        |c| c.evaluators[0].artifact_blake3 = "bad".into(),
        |c| c.evaluators[0].wit.contract_hash.clear(),
    ] {
        let mut value = catalog();
        mutate(&mut value);
        assert!(value.validate("2026.10.28.1", MAX_ARCHIVE).is_err());
    }
    let mut value = catalog();
    value.evaluators[0].size_bytes = MAX_ARCHIVE;
    value.validate("2026.10.28.1", MAX_ARCHIVE).unwrap();
}

#[test]
fn unsupported_abi_can_be_skipped_but_changed_known_contract_fails_closed() {
    let mut wit = catalog().evaluators.remove(0).wit;
    assert!(supported_wit(&wit).unwrap());
    wit.contract_hash = "0".repeat(64);
    assert!(supported_wit(&wit).is_err());
    wit.version = "999.0.0".into();
    assert!(!supported_wit(&wit).unwrap());
}

#[test]
fn asset_urls_have_fixed_origin_and_encode_tag_as_one_segment() {
    let url = asset_url("2026.10.28.1", "sentiment-basic-en-0.2.0.tar.gz").unwrap();
    assert_eq!(
        url.as_str(),
        "https://github.com/agent-vigilo/vigilo/releases/download/evaluators%2F2026.10.28.1/sentiment-basic-en-0.2.0.tar.gz"
    );
}

#[cfg(feature = "evaluator-abi-fixtures")]
/// Validates downloaded package identity against its catalog before registry writes.
async fn publish_archive(
    publisher: &crate::operations::evaluators::EvaluatorClient,
    path: impl AsRef<std::path::Path> + Send + 'static,
    entry: &Entry,
    signed: Arc<VerifiedOfficialManifest>,
) -> anyhow::Result<bool> {
    let file = tokio::fs::File::open(path).await?;
    let package = publisher
        .prepare_input(
            file,
            None,
            true,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await?;
    ensure!(
        package.archive_bytes == entry.size_bytes
            && blake3::Hash::from_bytes(*package.archive_blake3())
                .to_hex()
                .as_str()
                == entry.archive_blake3,
        "prepared evaluator archive differs from signed manifest"
    );
    match (&package.external, &entry.cases) {
        (None, None) => {}
        (Some(s), Some(c)) => c.check_summary(s)?,
        _ => anyhow::bail!("signed companion assets and archive disagree"),
    }
    verify_component(&package.component, entry)?;
    let publication = publisher
        .publish(package.with_official_manifest(signed))
        .await?;
    Ok(!publication.reused)
}

#[cfg(feature = "evaluator-abi-fixtures")]
fn verify_component(
    component: &crate::context::wasm::Component,
    entry: &Entry,
) -> anyhow::Result<()> {
    ensure!(
        component.name == entry.name && component.version == entry.version,
        "package name or version differs from catalog"
    );
    verify_artifact(&component.wasm_hash, &component.abi, entry)
}

#[cfg(feature = "evaluator-abi-fixtures")]
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn pinned_collection_resumes_partial_install_and_preserves_registry_state(
    pool: sqlx::PgPool,
) {
    exercise_collection_recovery(pool, InstallationCheck::Resume).await;
}

#[cfg(feature = "evaluator-abi-fixtures")]
enum InstallationCheck {
    Resume,
    Progress,
    Exact,
}

#[cfg(feature = "evaluator-abi-fixtures")]
async fn exercise_collection_recovery(pool: sqlx::PgPool, check: InstallationCheck) {
    use std::time::Duration;

    use sqlx::ConnectOptions;

    use crate::context::{
        database,
        output::OutputFormat,
        wasm,
    };
    let invalid_digest = sqlx::query(
        "INSERT INTO evaluator_official_manifests(digest,manifest)
         VALUES (repeat('0',96),decode('01','hex'))",
    )
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(
        invalid_digest
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("23514")
    );
    let storage = crate::operations::evaluators::test_storage::Storage::start()
        .await
        .unwrap();
    let context = crate::context::Context::new(
        database::Config::new(
            pool.connect_options().to_url_lossy().to_string(),
            5,
            Duration::from_secs(10),
            database::CircuitBreakerConfig::default(),
            database::PlacementConfig::default_single_database(),
        ),
        None,
        wasm::Config::default(),
        OutputFormat::Json,
    )
    .with_evaluator_registry(storage.binding.clone());
    let source = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../evaluators/sentiment-basic-en");
    let prepared = context
        .wasm()
        .await
        .unwrap()
        .prepare_evaluator(source, "release".into(), Default::default())
        .unwrap()
        .0;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("package.tar.gz");
    let mut entry = catalog().evaluators.remove(0);
    entry.name = prepared.name.clone();
    entry.version = prepared.version.clone();
    entry.artifact_blake3 = prepared.wasm_hash.clone();
    // Create a second valid portable version from the real Wasm fixture. Change
    // only its root package identity, preserving section sizes and executable ABI.
    let mut newer_bytes = prepared.wasm_bytes.clone();
    let (offset, length, mut identity) = wasmtime::wasmparser::Parser::new(0)
        .parse_all(&newer_bytes)
        .find_map(|payload| match payload.unwrap() {
            wasmtime::wasmparser::Payload::CustomSection(section)
                if section.name() == "vigilo.package" =>
            {
                Some((
                    usize::try_from(section.data_offset()).unwrap(),
                    section.data().len(),
                    serde_json::from_slice::<serde_json::Value>(section.data()).unwrap(),
                ))
            }
            _ => None,
        })
        .unwrap();
    let newer_version = "9.9.9";
    assert!(
        cargo_metadata::semver::Version::parse(newer_version).unwrap()
            > cargo_metadata::semver::Version::parse(&entry.version).unwrap()
    );
    identity["version"] = newer_version.into();
    let encoded = serde_json::to_vec(&identity).unwrap();
    assert_eq!(
        encoded.len(),
        length,
        "fixture package versions must have equal encoded width"
    );
    newer_bytes[offset..offset + length].copy_from_slice(&encoded);
    let other_name = "sentiment-other-en";
    identity["name"] = other_name.into();
    identity["version"] = entry.version.clone().into();
    let encoded = serde_json::to_vec(&identity).unwrap();
    assert_eq!(encoded.len(), length);
    let mut other_bytes = newer_bytes.clone();
    other_bytes[offset..offset + length].copy_from_slice(&encoded);
    let other_path = directory.path().join("other.tar.gz");
    let mut other = catalog().evaluators.remove(0);
    other.name = other_name.into();
    other.asset = format!("{}-{}.tar.gz", other.name, other.version);
    other.artifact_blake3 = blake3::hash(&other_bytes).to_hex().to_string();
    let case_dir = directory.path().join("offline");
    std::fs::create_dir(&case_dir).unwrap();
    let context = context.with_case_directory(Some(case_dir.clone()));
    let source = directory.path().join("sentiment.jsonl");
    std::fs::write(
        &source,
        b"{\"task_type\":\"sentiment\",\"input\":\"great\"}\n",
    )
    .unwrap();
    let decl = toml::from_str("[[collections]]\nname='sample'\nfiles=['sentiment.jsonl']").unwrap();
    let staged = crate::evaluator_companions::stage(
        directory.path(),
        &other_path,
        decl,
        &Default::default(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    crate::evaluator_package::write_package(
        &other_path,
        crate::evaluator_package::PackageInput {
            name: other.name.clone(),
            version: other.version.clone(),
            description: prepared.description.clone(),
            tags: prepared.tags.clone(),
            metadata: prepared.metadata.clone(),
            abi: prepared.abi.clone(),
            wasm: other_bytes,
        },
        Default::default(),
        Default::default(),
        Some(staged),
    )
    .unwrap();
    let index = directory.path().join("index");
    let facts = crate::evaluator_companions::verify_with_index(
        &other_path,
        Default::default(),
        Default::default(),
        Default::default(),
        None,
        Some(&index),
    )
    .unwrap();
    let mut pins = vec![];
    let sidecar = crate::evaluator_companions::sidecar(&other_path).unwrap();
    for obj in facts["objects"].as_array().unwrap() {
        let digest = obj["blake3"].as_str().unwrap();
        std::fs::copy(
            sidecar.join(obj["name"].as_str().unwrap()),
            case_dir.join(format!("cases-{digest}")),
        )
        .unwrap();
        pins.push(serde_json::json!({"bytes":obj["bytes"],"blake3":digest}));
    }
    let index_bytes = std::fs::read(index).unwrap();
    let digest = blake3::hash(&index_bytes).to_hex().to_string();
    std::fs::write(case_dir.join(format!("cases-{digest}")), &index_bytes).unwrap();
    other.cases=Some(serde_json::from_value(serde_json::json!({"objects":pins,"index":[{"bytes":index_bytes.len(),"blake3":digest}]})).unwrap());
    let newer_path = directory.path().join("newer.tar.gz");
    let mut newer_entry = catalog().evaluators.remove(0);
    newer_entry.name = entry.name.clone();
    newer_entry.version = newer_version.into();
    newer_entry.asset = format!("{}-{}.tar.gz", newer_entry.name, newer_entry.version);
    newer_entry.artifact_blake3 = blake3::hash(&newer_bytes).to_hex().to_string();
    let newer_package = crate::evaluator_package::write(
        &newer_path,
        crate::evaluator_package::PackageInput {
            name: prepared.name.clone(),
            version: newer_version.into(),
            description: prepared.description.clone(),
            tags: prepared.tags.clone(),
            metadata: prepared.metadata.clone(),
            abi: prepared.abi.clone(),
            wasm: newer_bytes,
        },
        Default::default(),
        Default::default(),
    )
    .unwrap();
    crate::evaluator_package::write(
        &path,
        crate::evaluator_package::PackageInput {
            name: prepared.name,
            version: prepared.version,
            description: prepared.description,
            tags: prepared.tags,
            metadata: prepared.metadata,
            abi: prepared.abi,
            wasm: prepared.wasm_bytes,
        },
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let publisher =
        crate::operations::evaluators::EvaluatorClient::operator(context.clone(), "vigilo")
            .await
            .unwrap();
    let first_archive = std::fs::read(&path).unwrap();
    entry.size_bytes = first_archive.len() as u64;
    entry.archive_blake3 = blake3::hash(&first_archive).to_hex().to_string();
    let newer_archive = std::fs::read(&newer_path).unwrap();
    newer_entry.size_bytes = newer_archive.len() as u64;
    newer_entry.archive_blake3 = blake3::hash(&newer_archive).to_hex().to_string();
    let (trust, sign) = signing::fixture();
    let manifest = serde_json::to_vec(&serde_json::json!({
        "format": FORMAT,
        "collection": "2026.10.29.1",
        "source_commit": "a".repeat(40),
        "evaluators": [&newer_entry],
    }))
    .unwrap();
    let signature = sign(&manifest);
    let signed = Catalog::authenticate(&trust, manifest, signature, "2026.10.29.1", MAX_ARCHIVE)
        .unwrap()
        .signed
        .unwrap();
    let original_hash = entry.artifact_blake3.clone();
    entry.artifact_blake3 = "0".repeat(64);
    let failure = publish_archive(&publisher, path, &entry, signed.clone())
        .await
        .unwrap_err();
    assert!(
        failure
            .to_string()
            .contains("package does not match catalog")
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluators")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    entry.artifact_blake3 = original_hash;
    publish_archive(&publisher, newer_path, &newer_entry, signed)
        .await
        .unwrap();
    let newer_id = crate::operations::evaluators::EvaluatorId::parse(&format!(
        "vigilo/{}:{}",
        newer_entry.name, newer_entry.version
    ))
    .unwrap();
    let stored_pin = async |id: &crate::operations::evaluators::EvaluatorId| {
        sqlx::query_scalar::<_,String>("SELECT publication_id FROM evaluator_package_releases WHERE namespace=$1 AND name=$2 AND version=$3")
            .bind(id.namespace()).bind(id.name()).bind(id.version()).fetch_one(&pool).await.unwrap()
    };
    assert_eq!(
        stored_pin(&newer_id).await,
        newer_package.publication_id.to_string()
    );
    let evidence = publisher
        .official_publication_manifest(&newer_id)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        publisher.publication_evidence(&newer_id).await.unwrap(),
        Some(crate::operations::evaluators::PublicationEvidence::Official { archive_blake3, manifest_digest, signer_id })
            if signer_id == trust.verify(&evidence.manifest,&evidence.signature).unwrap().to_string()
                && archive_blake3 == newer_entry.archive_blake3
                && manifest_digest == blake3::hash(&evidence.manifest).to_hex().as_str()
    ));
    trust
        .verify(&evidence.manifest, &evidence.signature)
        .unwrap();
    let newer_before: serde_json::Value =
        sqlx::query_scalar("SELECT to_jsonb(e) FROM evaluators e WHERE version = $1")
            .bind(newer_version)
            .fetch_one(&pool)
            .await
            .unwrap();
    let other_archive = std::fs::read(other_path).unwrap();
    other.size_bytes = other_archive.len() as u64;
    other.archive_blake3 = blake3::hash(&other_archive).to_hex().to_string();
    let mut pinned = catalog();
    pinned.evaluators = vec![entry, other];
    let [_, second] = pinned.evaluators.as_slice() else {
        unreachable!()
    };

    let catalog_trust = Box::pin(signing::distribution::catalog_install(
        &context,
        &pool,
        &pinned,
        first_archive,
        other_archive,
        !matches!(check, InstallationCheck::Exact),
    ))
    .await
    .unwrap();
    if !matches!(check, InstallationCheck::Resume) {
        return;
    }
    let original_bytes = serde_json::to_vec(&pinned).unwrap();
    let (rotated, resign) = signing::fixture();
    // The fixture offered no companion responses during installation. The signed
    // index remains independently readable with a missing payload volume.
    let official = crate::operations::evaluators::EvaluatorId::parse(&format!(
        "vigilo/{}:{}",
        second.name, second.version
    ))
    .unwrap();
    let proof = publisher
        .official_publication_manifest(&official)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(proof.manifest, original_bytes);
    assert_eq!(stored_pin(&official).await, facts["publication_id"]);
    let original_signer = catalog_trust
        .verify(&proof.manifest, &proof.signature)
        .unwrap();
    assert!(
        matches!(publisher.publication_evidence(&official).await.unwrap(),
        Some(crate::operations::evaluators::PublicationEvidence::Official{signer_id,archive_blake3,..}) if signer_id==original_signer.to_string() && archive_blake3==second.archive_blake3)
    );
    let mut publisher = publisher;
    let trusted = rotated.with_rotation(&catalog_trust);
    publisher.test_proof = Some(std::sync::Arc::new(move |proof, hash, key| {
        OriginalProof::from_trust(&trusted, proof, hash, key)
    }));
    let volume = case_dir.join(format!("cases-{}", pins[1]["blake3"].as_str().unwrap()));
    let saved = std::fs::read(&volume).unwrap();
    std::fs::remove_file(&volume).unwrap();
    let page = publisher
        .list_collection_cases(
            &official,
            "sample",
            crate::operations::evaluators::PageLimits::new(1, 4096).unwrap(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(page.items[0].task_type, "sentiment");
    let doc =
        serde_json::json!({"cases":{"bundled":[{"evaluator":official.to_string()}]}}).to_string();
    let cancel = tokio_util::sync::CancellationToken::new();
    let prepare = || {
        crate::operations::datasets::PreparedDataset::prepare_with_sources(
            doc.as_bytes(),
            crate::operations::datasets::InputFormat::Json,
            Default::default(),
            None,
            Some(&publisher),
            &cancel,
        )
    };
    assert!(prepare().await.is_err());
    std::fs::write(&volume, vec![0; saved.len()]).unwrap();
    assert!(prepare().await.is_err());
    std::fs::write(&volume, saved).unwrap();
    assert_eq!(prepare().await.unwrap().identity().case_count, 1);
    let stored: (i64, i64) = sqlx::query_as(
        "SELECT count(*),count(DISTINCT official_manifest_digest)
           FROM evaluator_package_releases WHERE official_manifest_digest IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        stored,
        (3, 2),
        "the two entries in the pinned collection share a manifest"
    );
    let mut failures = Vec::new();
    let counter_signature = resign(&evidence.manifest);
    let counter_signer = rotated
        .verify(&evidence.manifest, &counter_signature)
        .unwrap()
        .to_string();
    let manifest_digest = blake3::hash(&evidence.manifest).to_string();
    // Another verified proof over the same immutable bytes must not change
    // the exact signer or signature returned for an existing release.
    sqlx::query("INSERT INTO evaluator_official_proofs(manifest_digest,signer_id,signature) VALUES($1,$2,$3)")
        .bind(&manifest_digest).bind(&counter_signer).bind(&counter_signature).execute(&pool).await.unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM evaluator_official_proofs WHERE manifest_digest=$1",
    )
    .bind(&manifest_digest)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 2);
    for statement in [
        "UPDATE evaluator_official_proofs SET signature='x'",
        "DELETE FROM evaluator_official_proofs",
        "UPDATE evaluator_package_releases SET official_signer_id=repeat('0',64) WHERE official_manifest_digest IS NOT NULL",
    ] {
        let error = sqlx::query(statement).execute(&pool).await.unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("42501")
        );
    }
    let rotated_receipt = Catalog::authenticate(
        &rotated,
        evidence.manifest.clone(),
        resign(&evidence.manifest),
        "2026.10.29.1",
        MAX_ARCHIVE,
    )
    .unwrap()
    .signed
    .unwrap();
    let package = publisher
        .prepare_package(newer_archive.as_slice(), &cancel)
        .await
        .unwrap();
    if publisher
        .publish(package.with_official_manifest(rotated_receipt))
        .await
        .is_ok()
    {
        failures.push("registry accepted a different signer for identical manifest bytes");
    }
    assert!(failures.is_empty(), "{failures:?}");
    let newer_after: serde_json::Value =
        sqlx::query_scalar("SELECT to_jsonb(e) FROM evaluators e WHERE version = $1")
            .bind(newer_version)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        newer_after, newer_before,
        "installing an older collection must preserve the newer row exactly"
    );
    let states: Vec<String> =
        sqlx::query_scalar("SELECT state::text FROM evaluators ORDER BY name, version")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(states, ["disabled", "active", "active"]);

    // The same bytes and namespace cannot turn official proof into publisher proof.
    let ordinary = crate::publisher_fixture::Signer::register(&pool, "vigilo")
        .await
        .unwrap();
    let package = publisher
        .prepare_package(newer_archive.as_slice(), &cancel)
        .await
        .unwrap();
    let replay = publisher.publish(ordinary.attach(package).unwrap()).await;
    let rival = crate::operations::evaluators::EvaluatorClient::operator(context.clone(), "other")
        .await
        .unwrap();
    let key = crate::publisher_fixture::Signer::register(&pool, "other")
        .await
        .unwrap();
    let candidate = rival
        .prepare_package(newer_archive.as_slice(), &cancel)
        .await
        .unwrap();
    assert_eq!(candidate.publication_id(), newer_package.publication_id);
    assert!(matches!(
        rival.publish(key.attach(candidate).unwrap()).await,
        Err(crate::operations::Error::Conflict(_))
    ));
    let retained = publisher
        .official_publication_manifest(&newer_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retained.manifest, evidence.manifest);
    assert_eq!(retained.signature, evidence.signature);

    // A later directory signature never becomes the release's authority.
    let keys = crate::operations::evaluators::RegistrySigningKeys::new(pool.clone());
    let id: uuid::Uuid = sqlx::query_scalar(
        "SELECT attempt_id FROM evaluator_package_releases WHERE name=$1 AND version=$2",
    )
    .bind(official.name())
    .bind(official.version())
    .fetch_one(&pool)
    .await
    .unwrap();
    keys.contain_compromise(&counter_signer, "directory")
        .await
        .unwrap();
    sqlx::query("SELECT vigilo_lock_case_sources($1)")
        .bind([id])
        .execute(&pool)
        .await
        .unwrap();
    keys.contain_compromise(&original_signer.to_string(), "original")
        .await
        .unwrap();
    let denied = sqlx::query("SELECT vigilo_lock_case_sources($1)")
        .bind([id])
        .execute(&pool)
        .await
        .unwrap_err();
    assert!(denied.to_string().contains("signing key compromised"));
    let denied=sqlx::query("INSERT INTO evaluator_official_proofs SELECT * FROM evaluator_official_proofs WHERE signer_id=$1 ON CONFLICT DO NOTHING")
       .bind(original_signer.to_string()).execute(&pool).await.unwrap_err();
    assert_eq!(
        denied.as_database_error().unwrap().code().as_deref(),
        Some("VGP02")
    );
    assert_eq!(
        publisher
            .official_publication_manifest(&official)
            .await
            .unwrap()
            .unwrap()
            .signature,
        proof.signature
    );
    context
        .dbr()
        .await
        .unwrap()
        .control()
        .await
        .unwrap()
        .close()
        .await;
    assert!(
        matches!(replay, Err(crate::operations::Error::Conflict(_))),
        "ordinary signer claimed an official release: {:?}",
        replay.map(|p| p.reused)
    );
}
#[test]
fn official_proof_binds_verified_signer_reference_and_compressed_archive() -> anyhow::Result<()> {
    let (trust, sign) = signing::fixture();
    let bytes = serde_json::to_vec(&catalog())?;
    let signature = sign(&bytes);
    let signer = trust.verify(&bytes, &signature)?;
    let signed = Catalog::authenticate(&trust, bytes, signature, "2026.10.28.1", MAX_ARCHIVE)?
        .signed
        .unwrap();
    let reference = "vigilo/sentiment-basic-en:0.2.0";
    let digest = blake3::Hash::from_hex("a".repeat(64))?;
    assert_eq!(signed.signer_id(), signer.to_hex().as_str());
    for wrong in [
        "alias/sentiment-basic-en:0.2.0",
        "vigilo/sentiment-basic-en:0.2.1",
        "vigilo/other:0.2.0",
    ] {
        assert!(signed.verify_archive(wrong, digest).is_err());
    }
    assert!(
        signed
            .verify_archive(reference, blake3::hash(b"changed"))
            .is_err()
    );
    signed.verify_archive(reference, digest)?;
    Ok(())
}

#[test]
fn official_catalog_requires_stable_bounded_publication_references() {
    for (name, version) in [
        ("sample".to_owned(), "1.0.0-beta"),
        ("sample".to_owned(), "1.0.0+build"),
        ("x".repeat(4084), "1.0.0"),
    ] {
        let mut value = catalog();
        let entry = &mut value.evaluators[0];
        entry.asset = format!("{name}-{version}.tar.gz");
        entry.name = name;
        entry.version = version.into();
        assert!(
            value.validate("2026.10.28.1", MAX_ARCHIVE).is_err(),
            "accepted {version}"
        );
    }
}

#[test]
fn transfer_authenticates_the_retained_catalog_and_exact_entry() -> anyhow::Result<()> {
    let (trust, sign) = signing::fixture();
    let manifest = serde_json::to_vec(&catalog())?;
    let signature = sign(&manifest);
    let signer = trust.verify(&manifest, &signature)?.to_string();
    let digest = blake3::hash(&manifest).to_string();
    let proof = || SignedOfficialManifest {
        manifest: manifest.clone(),
        signature: signature.clone(),
    };
    assert!(OriginalCatalog::from_trust(&trust, proof(), &digest, "bad").is_err());
    assert!(OriginalCatalog::from_trust(&trust, proof(), "bad", &signer).is_err());
    let mut changed = proof();
    changed.signature[0] ^= 1;
    assert!(OriginalCatalog::from_trust(&trust, changed, &digest, &signer).is_err());
    let original = OriginalCatalog::from_trust(&trust, proof(), &digest, &signer)?;
    let abi = crate::evaluator_abi::current_identity();
    let reference = "vigilo/sentiment-basic-en:0.2.0";
    let archive = "a".repeat(64);
    let wasm = "b".repeat(64);
    let (signed, cases) = original.verify_member(reference, 123, &archive, &wasm, &abi)?;
    assert!(cases.is_none());
    assert_eq!(signed.manifest, manifest);
    assert_eq!(signed.signature, signature);
    assert!(
        original
            .verify_member(reference, 124, &archive, &wasm, &abi)
            .is_err()
    );
    assert!(
        original
            .verify_member(reference, 123, &wasm, &wasm, &abi)
            .is_err()
    );
    assert!(
        original
            .verify_member(reference, 123, &archive, &archive, &abi)
            .is_err()
    );
    assert!(
        original
            .verify_member("other/sentiment-basic-en:0.2.0", 123, &archive, &wasm, &abi)
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn offline_export_rechecks_signed_objects_and_rebuilt_discovery_index() -> anyhow::Result<()>
{
    use crate::evaluator_companions::{
        self,
        VerifiedSuite,
    };
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    std::fs::write(
        root.join("sample.jsonl"),
        b"{\"task_type\":\"sentiment\",\"input\":\"great\"}\n",
    )?;
    let path = root.join("package.tar.gz");
    let (stage, summary) = evaluator_companions::stage(
        root,
        &path,
        toml::from_str("[[collections]]\nname='sample'\nfiles=['sample.jsonl']")?,
        &Default::default(),
        Default::default(),
        Default::default(),
    )?;
    let prepare = || {
        VerifiedSuite::prepare(
            stage.path(),
            &summary,
            &Default::default(),
            Default::default(),
            Default::default(),
        )
    };
    let original = prepare()?;
    let mut index = Vec::new();
    evaluator_companions::encode_index(original.index, &summary, |row| {
        index.extend_from_slice(row);
        Ok(())
    })?;
    let objects = original
        .members
        .iter()
        .map(|m| serde_json::json!({"bytes":m.bytes,"blake3":m.digest.to_string()}))
        .collect::<Vec<_>>();
    let (trust, sign) = signing::fixture();
    let signed = |digest: blake3::Hash| -> anyhow::Result<OfficialAssets> {
        let mut catalog = catalog();
        catalog.evaluators[0].cases = Some(serde_json::from_value(serde_json::json!({
            "objects":objects,"index":[{"bytes":index.len(),"blake3":digest.to_string()}]
        }))?);
        let manifest = serde_json::to_vec(&catalog)?;
        let signature = sign(&manifest);
        let signer = trust.verify(&manifest, &signature)?.to_string();
        let digest = blake3::hash(&manifest).to_string();
        let verified = OriginalCatalog::from_trust(
            &trust,
            SignedOfficialManifest {
                manifest,
                signature,
            },
            &digest,
            &signer,
        )?;
        let (_, pins) = verified.verify_member(
            "vigilo/sentiment-basic-en:0.2.0",
            123,
            &"a".repeat(64),
            &"b".repeat(64),
            &crate::evaluator_abi::current_identity(),
        )?;
        Ok(pins.unwrap())
    };
    let pins = signed(blake3::hash(&index))?;
    assert!(
        signed(blake3::hash(b"another index"))?
            .verify_index(prepare()?)
            .is_err()
    );
    pins.verify_index(prepare()?)?;
    for (i, member) in original.members.iter().enumerate() {
        let source = root.join(format!("cases-{}", member.digest));
        let expected = std::fs::read(stage.path().join(&member.name))?;
        for bad in [
            None,
            Some(vec![0; expected.len()]),
            Some(expected[..expected.len() - 1].to_vec()),
        ] {
            if let Some(bytes) = bad {
                std::fs::write(&source, bytes)?;
            }
            let mut out = tokio::fs::File::from_std(tempfile::tempfile()?);
            assert!(
                pins.export_member(root, i, member, &mut out, Default::default())
                    .await
                    .is_err()
            );
        }
        std::fs::write(&source, &expected)?;
        let mut out = tokio::fs::File::from_std(tempfile::tempfile()?);
        pins.export_member(root, i, member, &mut out, Default::default())
            .await?;
        use std::io::{
            Read,
            Seek,
        };
        let mut file = out.into_std().await;
        file.rewind()?;
        let mut actual = Vec::new();
        file.read_to_end(&mut actual)?;
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[cfg(feature = "evaluator-abi-fixtures")]
mod destination;

/// The service-free verifier uses a minimal component. Registry tests pass
/// the real portable evaluator through the same signed suite fixture.
pub(super) fn official_suite(
    scratch: &std::path::Path,
    root: &std::path::Path,
    wasm: Vec<u8>,
) -> anyhow::Result<(Catalog, crate::evaluator_package::PackageSummary)> {
    use std::fs;

    use serde_json::json;

    use crate::{
        evaluator_companions,
        evaluator_package::{
            PackageInput,
            write_package,
        },
    };
    let dir = root.join("000");
    fs::create_dir_all(&dir)?;
    let path = dir.join("package.tar.gz");
    fs::write(scratch.join("answer.bin"), b"private expected bytes")?;
    let case = json!({
        "task_type":"sentiment","input":"great",
        "assets":{"expected":{"answer":{"path":"answer.bin","media_type":"application/octet-stream"}}}
    });
    fs::write(scratch.join("sample.jsonl"), format!("{case}\n"))?;
    let stage = evaluator_companions::stage(
        scratch,
        &path,
        toml::from_str("[[collections]]\nname='sample'\nfiles=['sample.jsonl']")?,
        &Default::default(),
        Default::default(),
        Default::default(),
    )?;
    let mut catalog = catalog();
    let item = &mut catalog.evaluators[0];
    let package = write_package(
        &path,
        PackageInput {
            name: item.name.clone(),
            version: item.version.clone(),
            description: None,
            tags: json!([]),
            metadata: json!({}),
            abi: crate::evaluator_abi::current_identity(),
            wasm,
        },
        [("README.md".into(), b"# Sample".to_vec())].into(),
        Default::default(),
        Some(stage),
    )?;
    let index = scratch.join("index");
    let facts = evaluator_companions::verify_with_index(
        &path,
        Default::default(),
        Default::default(),
        Default::default(),
        None,
        Some(&index),
    )?;
    let index = fs::read(index)?;
    let objects = facts["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| json!({"bytes":m["bytes"],"blake3":m["blake3"]}))
        .collect::<Vec<_>>();
    item.size_bytes = fs::metadata(&path)?.len();
    item.artifact_blake3 = package.artifact_blake3.clone();
    item.archive_blake3 = blake3::hash(&fs::read(&path)?).to_string();
    item.cases = Some(serde_json::from_value(
        json!({"objects":objects,"index":[{"bytes":index.len(),"blake3":blake3::hash(&index).to_string()}]}),
    )?);
    Ok((catalog, package))
}

pub(super) fn write_official_transfer(
    root: &std::path::Path,
    catalog: &Catalog,
    package: &crate::evaluator_package::PackageSummary,
    manifest: &[u8],
    signature: &[u8],
    signer: &str,
) -> anyhow::Result<String> {
    use std::fs;

    use serde_json::json;
    let dir = root.join("000");
    let cases = package.cases.as_ref().unwrap();
    let inventory = serde_json::to_vec(
        &json!({"format":"vigilo/evaluator-transfer/v1","publications":[{
            "evaluator_ref":"vigilo/sentiment-basic-en:0.2.0","publication_id":package.publication_id,
            "archive_bytes":catalog.evaluators[0].size_bytes, "archive_blake3":catalog.evaluators[0].archive_blake3,
            "publication_evidence":{"kind":"official","signer_id":signer,"manifest_digest":blake3::hash(manifest).to_string(),"archive_blake3":catalog.evaluators[0].archive_blake3},
            "cases":{"inventory_bytes":cases.inventory_bytes,"inventory_blake3":cases.inventory_blake3,"root_bytes":cases.root_bytes,"root_blake3":cases.root_blake3}
        }]}),
    )?;
    let digest = blake3::hash(&inventory).to_string();
    fs::write(root.join("inventory.json"), inventory)?;
    fs::write(dir.join("manifest.json"), manifest)?;
    let jws = dir.join("manifest.jws");
    fs::write(&jws, signature)?;
    Ok(digest)
}

#[test]
fn offline_transfer_pins_the_original_authority_and_replays_the_signed_suite() -> anyhow::Result<()>
{
    use std::fs;

    use tokio_util::sync::CancellationToken;

    use crate::operations::evaluators::{
        verify_transfer,
        verify_with,
    };
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("bundle");
    let dir = root.join("000");
    let (catalog, package) = official_suite(temp.path(), &root, b"\0asm\x0d\0\x01\0".to_vec())?;
    let (old, sign) = signing::fixture();
    let (new, replacement) = signing::fixture();
    let trust = new.with_rotation(&old);
    let manifest = serde_json::to_vec(&catalog)?;
    let signature = sign(&manifest);
    let signer = trust.verify(&manifest, &signature)?.to_string();
    let digest =
        write_official_transfer(&root, &catalog, &package, &manifest, &signature, &signer)?;
    let jws = dir.join("manifest.jws");
    let token = CancellationToken::new();
    let options = Default::default();
    assert!(verify_transfer(&root, &digest, &options, &token).is_err());
    let check = |cancel: bool| {
        let child = token.child_token();
        verify_with(&root, &digest, &options, &child, |proof, hash, key| {
            let original = OriginalProof::from_trust(&trust, proof, hash, key)?;
            if cancel {
                child.cancel();
            }
            Ok(original)
        })
    };
    fs::write(&jws, replacement(&manifest))?;
    assert!(check(false).is_err());
    fs::write(&jws, &signature)?;
    assert!(format!("{:#}", check(true).unwrap_err()).contains("cancelled"));
    let result = check(false)?;
    assert_eq!(result[0].publication_id, package.publication_id);
    assert_eq!(result[0].collection_count, 1);
    Ok(())
}
