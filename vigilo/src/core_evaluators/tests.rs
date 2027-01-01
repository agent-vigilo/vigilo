use super::*;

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
        assert_eq!(parse_collection(value).unwrap(), value);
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
        assert!(parse_collection(value).is_err(), "{value}");
    }
}

#[test]
fn discovery_orders_collection_sequences_numerically_and_excludes_other_releases() {
    let release = |tag: &str, draft, prerelease| Release {
        tag_name: tag.into(),
        draft,
        prerelease,
        assets: vec![],
    };
    let selected = collection_releases(vec![
        release("v9.0.0", false, false),
        release("evaluators/2026.10.28.2", false, false),
        release("evaluators/2026.10.29.1", true, false),
        release("evaluators/2026.10.28.10", false, false),
        release("evaluators/2026.10.30.1", false, true),
    ])
    .unwrap();
    assert_eq!(
        selected
            .iter()
            .map(|r| r.tag_name.as_str())
            .collect::<Vec<_>>(),
        ["evaluators/2026.10.28.10", "evaluators/2026.10.28.2"]
    );
    assert!(collection_releases(vec![release("evaluators/bad", false, false)]).is_err());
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
    assert!(catalog().compatible().unwrap());
    let mut value = catalog();
    value.evaluators[0].wit.version = "999.0.0".into();
    assert!(!value.compatible().unwrap());
    value.evaluators.push(catalog().evaluators.remove(0));
    value.evaluators[1].wit.contract_hash = "0".repeat(64);
    assert!(value.compatible().is_err());
}

#[test]
fn asset_urls_have_fixed_origin_and_encode_tag_as_one_segment() {
    let url = asset_url("2026.10.28.1", "sentiment-basic-en-0.2.0.tar.gz").unwrap();
    assert_eq!(
        url.as_str(),
        "https://github.com/agent-vigilo/vigilo/releases/download/evaluators%2F2026.10.28.1/sentiment-basic-en-0.2.0.tar.gz"
    );
}

fn response_body(bytes: Vec<u8>) -> reqwest::Response {
    ::http::Response::builder()
        .status(200)
        .body(reqwest::Body::from(bytes))
        .unwrap()
        .into()
}

#[tokio::test]
async fn metadata_and_archive_limits_and_checksums_fail_closed() {
    let parsed: serde_json::Value = bounded_json(response_body(b"{}".to_vec()), 2)
        .await
        .unwrap();
    assert_eq!(parsed, serde_json::json!({}));
    assert!(
        bounded_json::<serde_json::Value>(response_body(b"{}".to_vec()), 1)
            .await
            .is_err()
    );
    assert!(
        bounded_json::<serde_json::Value>(response_body(b"{".to_vec()), 2)
            .await
            .is_err()
    );
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("archive");
    let mut entry = catalog().evaluators.remove(0);
    entry.size_bytes = 3;
    entry.archive_blake3 = blake3::hash(b"abc").to_hex().to_string();
    download(response_body(b"abc".to_vec()), &path, &entry)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"abc");
    for bytes in [b"ab".to_vec(), b"abcd".to_vec(), b"abd".to_vec()] {
        assert!(download(response_body(bytes), &path, &entry).await.is_err());
    }
    let owned_path = directory.path().to_owned();
    drop(directory);
    assert!(!owned_path.exists());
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
    let context = Context::new(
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
    let [first, second] = pinned.evaluators.as_slice() else {
        unreachable!()
    };
    if matches!(check, InstallationCheck::Exact) {
        Box::pin(signing::distribution::exact_install(
            &context,
            &pool,
            &pinned,
            first_archive,
            other_archive,
        ))
        .await
        .unwrap();
        return;
    }
    let (catalog_trust, catalog_sign) = signing::fixture();
    let install = async |catalog: &Catalog, archives: Vec<(&str, Option<Vec<u8>>)>| {
        install_fixture(
            &context,
            catalog,
            archives,
            &catalog_trust,
            &catalog_sign,
            None,
        )
        .await
    };
    let failure = install(
        &pinned,
        vec![(&first.asset, Some(first_archive)), (&second.asset, None)],
    )
    .await
    .unwrap_err();
    assert!(format!("{failure:#}").contains("fixture archive transfer interrupted"));
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluators")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        rows, 2,
        "the newer version and first collection entry survive the failure"
    );
    if matches!(check, InstallationCheck::Progress) {
        // The service returned a failure, but the first publication is durable.
        // The caller must be able to identify both outcomes without querying SQL.
        let committed: Vec<String> = sqlx::query_scalar(
            "SELECT 'vigilo/' || name || ':' || version FROM evaluator_package_releases
             WHERE namespace='vigilo' AND version=$1",
        )
        .bind(&first.version)
        .fetch_all(&pool)
        .await
        .unwrap();
        let confirmed = format!("vigilo/{}:{}", first.name, first.version);
        let interrupted = format!("vigilo/{}:{}", second.name, second.version);
        assert_eq!(committed, std::slice::from_ref(&confirmed));
        let report = format!("{failure:#}");
        assert!(
            report.contains(&interrupted),
            "missing failed release {interrupted}: {report}"
        );
        assert!(
            report.contains(&confirmed),
            "missing committed release {confirmed}: {report}"
        );
        return;
    }
    sqlx::query("UPDATE evaluators SET state = 'disabled' WHERE version = $1")
        .bind(&first.version)
        .execute(&pool)
        .await
        .unwrap();
    // Resume with another directory key. Both versions first appeared in the
    // original catalog, including the one this registry has not installed.
    let (rotated, resign) = signing::fixture();
    let overlap = rotated.with_rotation(&catalog_trust);
    let mut later: Catalog =
        serde_json::from_value(serde_json::to_value(&pinned).unwrap()).unwrap();
    later.collection = "2026.10.30.1".into();
    later.source_commit = "f".repeat(40);
    let original_bytes = serde_json::to_vec(&pinned).unwrap();
    let original_signature = catalog_sign(&original_bytes);
    let original_signer = catalog_trust
        .verify(&original_bytes, &original_signature)
        .unwrap();
    let replay = install_fixture(
        &context,
        &later,
        vec![(&second.asset, Some(other_archive))],
        &overlap,
        &resign,
        Some((&pinned, original_signature)),
    )
    .await
    .unwrap();
    assert_eq!((replay.installed, replay.already_present), (1, 1));
    let complete = install(&pinned, vec![]).await.unwrap();
    assert_eq!((complete.installed, complete.already_present), (0, 2));
    // The fixture offered no companion responses during setup. The signed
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
    assert_eq!(
        overlap.verify(&proof.manifest, &proof.signature).unwrap(),
        original_signer
    );
    assert!(
        matches!(publisher.publication_evidence(&official).await.unwrap(),
        Some(crate::operations::evaluators::PublicationEvidence::Official{signer_id,archive_blake3,..}) if signer_id==original_signer.to_string() && archive_blake3==second.archive_blake3)
    );
    let replayed = install_fixture(&context, &later, vec![], &overlap, &resign, None)
        .await
        .unwrap();
    assert_eq!((replayed.installed, replayed.already_present), (0, 2));
    assert!(
        install_fixture(&context, &later, vec![], &rotated, &resign, None)
            .await
            .is_err()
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
    if install_fixture(&context, &pinned, vec![], &overlap, &resign, None)
        .await
        .is_ok()
    {
        failures.push("installer accepted a different signer for the original manifest");
    }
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
    let mut altered = serde_json::to_value(&later).unwrap();
    altered["evaluators"][1]["cases"]["index"][0]["blake3"] = "0".repeat(64).into();
    let altered: Catalog = serde_json::from_value(altered).unwrap();
    if install_fixture(&context, &altered, vec![], &overlap, &resign, None)
        .await
        .is_ok()
    {
        failures.push("installer accepted changed companion commitments");
    }
    assert!(failures.is_empty(), "{failures:?}");
    pinned.evaluators[0].archive_blake3 = "0".repeat(64);
    let conflict = install(&pinned, vec![]).await.unwrap_err();
    assert!(format!("{conflict:#}").contains("lacks matching official publication evidence"));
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
    pinned.evaluators[0].artifact_blake3 = "0".repeat(64);
    let error = install(&pinned, vec![]).await.unwrap_err();
    assert!(format!("{error:#}").contains("conflicts with catalog"));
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

#[cfg(feature = "evaluator-abi-fixtures")]
pub(super) async fn install_fixture(
    context: &Context,
    catalog: &Catalog,
    archives: Vec<(&str, Option<Vec<u8>>)>,
    trust: &Trust,
    sign: &impl Fn(&[u8]) -> Vec<u8>,
    earlier: Option<(&Catalog, Vec<u8>)>,
) -> anyhow::Result<EvaluatorInstallation> {
    let bytes = serde_json::to_vec(catalog).unwrap();
    let digest = blake3::hash(&bytes).to_hex().to_string();
    let signature = sign(&bytes);
    let mut assets = [
        serde_json::json!({"name":MANIFEST_NAME,"size":bytes.len()}),
        serde_json::json!({"name":SIGNATURE_NAME,"size":signature.len()}),
    ]
    .into_iter()
    .chain(
        catalog
            .evaluators
            .iter()
            .map(|entry| serde_json::json!({"name":entry.asset,"size":entry.size_bytes})),
    )
    .collect::<Vec<_>>();
    for entry in &catalog.evaluators {
        if let Some(cases) = &entry.cases {
            let values = serde_json::to_value(cases).unwrap();
            for pin in values["objects"]
                .as_array()
                .unwrap()
                .iter()
                .chain(values["index"].as_array().unwrap())
            {
                assets.push(serde_json::json!({"name":format!("cases-{}",pin["blake3"].as_str().unwrap()),"size":pin["bytes"]}));
            }
        }
    }
    let release = serde_json::json!({"tag_name":format!("evaluators/{}",catalog.collection),"draft":false,"prerelease":false,"assets":assets});
    let mut responses = std::collections::VecDeque::from([
        (true, "", Some(serde_json::to_vec(&release).unwrap())),
        (false, MANIFEST_NAME, Some(bytes)),
        (false, SIGNATURE_NAME, Some(signature)),
    ]);
    let mut listing = vec![release.clone()];
    if let Some((prior, signature)) = earlier {
        let bytes = serde_json::to_vec(prior).unwrap();
        let mut metadata = release.clone();
        metadata["tag_name"] = format!("evaluators/{}", prior.collection).into();
        metadata["assets"][0]["size"] = bytes.len().into();
        metadata["assets"][1]["size"] = signature.len().into();
        listing.push(metadata);
        responses.push_back((false, MANIFEST_NAME, Some(bytes)));
        responses.push_back((false, SIGNATURE_NAME, Some(signature)));
    }
    let mut listed = false;
    responses.extend(archives.into_iter().map(|(name, data)| (false, name, data)));
    let result = install_from_source(
        context,
        Some(&catalog.collection),
        Some(&digest),
        Default::default(),
        trust,
        |url, api| {
            if api && url.path().ends_with("/releases") {
                assert!(!listed && listing.len() <= 2);
                listed = true;
                return std::future::ready(Ok(response_body(
                    serde_json::to_vec(&listing).unwrap(),
                )));
            }
            let (expected_api, expected_name, data) =
                responses.pop_front().expect("unexpected archive request");
            assert_eq!(api, expected_api);
            if !api {
                assert_eq!(
                    url.path_segments().unwrap().next_back(),
                    Some(expected_name)
                );
            }
            std::future::ready(
                data.map(response_body)
                    .context("fixture archive transfer interrupted"),
            )
        },
    )
    .await;
    assert!(responses.is_empty());
    result
}

fn release_json(collection: &str) -> serde_json::Value {
    serde_json::json!({"tag_name":format!("evaluators/{collection}"), "draft":false,
        "prerelease":false, "assets":[{"name":MANIFEST_NAME,"size":2000},
            {"name":"sentiment-basic-en-0.2.0.tar.gz","size":123},
            {"name":SIGNATURE_NAME,"size":MAX_SIGNATURE_BYTES}]})
}

async fn discover_fixture(
    pin: Option<&str>,
    replies: Vec<serde_json::Value>,
) -> anyhow::Result<Catalog> {
    let mut replies = std::collections::VecDeque::from(replies);
    let (trust, sign) = signing::fixture();
    let mut signature = None;
    discover(pin, None, MAX_ARCHIVE, &trust, |url, api| {
        assert_eq!(url.scheme(), "https");
        assert_eq!(
            url.host_str().unwrap(),
            if api { "api.github.com" } else { "github.com" }
        );
        if !api && url.path().ends_with(SIGNATURE_NAME) {
            return std::future::ready(Ok(response_body(signature.take().unwrap())));
        }
        let reply = replies.pop_front().expect("unexpected request");
        let bytes = serde_json::to_vec(&reply).unwrap();
        if !api {
            signature = Some(sign(&bytes));
        }
        std::future::ready(Ok(response_body(bytes)))
    })
    .await
}

#[tokio::test]
async fn latest_compatible_selection_and_explicit_pin_use_collection_catalogs() {
    let supported = serde_json::to_value(catalog()).unwrap();
    let mut unsupported = supported.clone();
    unsupported["collection"] = "2026.10.29.1".into();
    unsupported["evaluators"][0]["wit"]["version"] = "999.0.0".into();
    let selected = discover_fixture(
        None,
        vec![
            serde_json::json!([release_json("2026.10.28.1"), release_json("2026.10.29.1")]),
            unsupported.clone(),
            supported.clone(),
        ],
    )
    .await
    .unwrap();
    assert_eq!(selected.collection, "2026.10.28.1");
    let selected = discover_fixture(
        Some("2026.10.28.1"),
        vec![release_json("2026.10.28.1"), supported],
    )
    .await
    .unwrap();
    assert_eq!(selected.collection, "2026.10.28.1");
    assert!(
        discover_fixture(
            Some("2026.10.29.1"),
            vec![release_json("2026.10.29.1"), unsupported]
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn discovery_skips_recognized_older_catalogs_only_during_automatic_selection() {
    let mut older = release_json("2026.10.29.1");
    for names in [
        &["catalog.json"][..],
        &["catalog.v2.json", "catalog.v2.jws"],
    ] {
        older["assets"] = serde_json::json!(
            names
                .iter()
                .map(|name| serde_json::json!({"name":name,"size":123}))
                .collect::<Vec<_>>()
        );
        let selected = discover_fixture(
            None,
            vec![
                serde_json::json!([older, release_json("2026.10.28.1")]),
                serde_json::to_value(catalog()).unwrap(),
            ],
        )
        .await
        .unwrap();
        assert_eq!(selected.collection, "2026.10.28.1");
        let error = discover_fixture(Some("2026.10.29.1"), vec![older.clone()])
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("older catalog format"));
    }

    older["assets"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({"name": MANIFEST_NAME, "size": 2000}));
    let error = discover_fixture(
        None,
        vec![serde_json::json!([older, release_json("2026.10.28.1")])],
    )
    .await
    .err()
    .unwrap();
    assert!(error.to_string().contains(SIGNATURE_NAME));
}

#[tokio::test]
async fn discovery_rejects_missing_assets_forged_catalogs_and_hidden_releases() {
    for mutate in [
        (|r: &mut serde_json::Value| r["assets"] = serde_json::json!([]))
            as fn(&mut serde_json::Value),
        |r| r["assets"][1]["size"] = 999.into(),
        |r| r["draft"] = true.into(),
        |r| r["prerelease"] = true.into(),
        |r| r["tag_name"] = "evaluators/2026.10.27.1".into(),
    ] {
        let mut release = release_json("2026.10.28.1");
        mutate(&mut release);
        assert!(
            discover_fixture(
                Some("2026.10.28.1"),
                vec![release, serde_json::to_value(catalog()).unwrap()]
            )
            .await
            .is_err()
        );
    }
    let mut forged = serde_json::to_value(catalog()).unwrap();
    forged["collection"] = "2026.10.27.1".into();
    assert!(
        discover_fixture(
            None,
            vec![serde_json::json!([release_json("2026.10.28.1")]), forged]
        )
        .await
        .is_err()
    );
    assert!(
        discover_fixture(None, vec![serde_json::json!([])])
            .await
            .is_err()
    );
    let trust = signing::fixture().0;
    let error = discover(None, None, MAX_ARCHIVE, &trust, |_, _| {
        std::future::ready(Err(anyhow::anyhow!("transport failure")))
    })
    .await;
    assert!(error.is_err());
}

#[tokio::test]
async fn pinned_catalog_checks_the_original_bytes() {
    let mut bytes = serde_json::to_vec(&catalog()).unwrap();
    let compact_digest = blake3::hash(&bytes).to_hex().to_string();
    bytes.push(b'\n');
    let actual_digest = blake3::hash(&bytes).to_hex().to_string();
    let (trust, sign) = signing::fixture();
    let signature = sign(&bytes);
    for (digest, expected) in [(compact_digest, false), (actual_digest, true)] {
        let result = discover(
            Some("2026.10.28.1"),
            Some(&digest),
            MAX_ARCHIVE,
            &trust,
            |url, api| {
                let data = if api {
                    serde_json::to_vec(&release_json("2026.10.28.1")).unwrap()
                } else if url.path().ends_with(SIGNATURE_NAME) {
                    signature.clone()
                } else {
                    bytes.clone()
                };
                std::future::ready(Ok(response_body(data)))
            },
        )
        .await;
        if expected {
            assert_eq!(result.unwrap().collection, "2026.10.28.1");
        } else {
            assert!(
                result
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("catalog BLAKE3-256 does not match pin")
            );
        }
    }
}

#[tokio::test]
async fn discovery_rejects_tampering_before_trying_an_older_release() {
    let (trust, sign) = signing::fixture();
    let releases = serde_json::json!([release_json("2026.10.28.1"), release_json("2026.10.29.1")]);
    let mut manifest = catalog();
    manifest.collection = "2026.10.29.1".into();
    let bytes = serde_json::to_vec(&manifest).unwrap();
    let signature = sign(&bytes);
    manifest.evaluators[0].archive_blake3 = "c".repeat(64);
    let mut bodies = std::collections::VecDeque::from([
        serde_json::to_vec(&releases).unwrap(),
        serde_json::to_vec(&manifest).unwrap(),
        signature,
    ]);
    let error = discover(None, None, MAX_ARCHIVE, &trust, |_, _| {
        std::future::ready(Ok(response_body(
            bodies.pop_front().expect("unexpected fallback"),
        )))
    })
    .await
    .err()
    .unwrap();
    assert!(error.to_string().contains("signature does not match"));
    assert!(bodies.is_empty());
}

#[tokio::test]
async fn discovery_paginates_and_stops_at_an_explicit_limit() {
    let mut unrelated = release_json("2026.10.28.1");
    unrelated["tag_name"] = "v0.1.0".into();
    let full_page = serde_json::json!(vec![unrelated; 100]);
    let selected = discover_fixture(
        None,
        vec![
            full_page.clone(),
            serde_json::json!([release_json("2026.10.28.1")]),
            serde_json::to_value(catalog()).unwrap(),
        ],
    )
    .await
    .unwrap();
    assert_eq!(selected.collection, "2026.10.28.1");
    let error = discover_fixture(None, vec![full_page; MAX_RELEASES as usize])
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("discovery limit reached"));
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

#[tokio::test]
async fn official_history_requires_one_trusted_consistent_origin() -> anyhow::Result<()> {
    let (old, sign) = signing::fixture();
    let (current, resign) = signing::fixture();
    let overlap = current.with_rotation(&old);
    let mut selected = catalog();
    selected.collection = "2026.10.30.1".into();
    let bytes = serde_json::to_vec(&selected)?;
    let signature = resign(&bytes);
    let resolve = async |trust: &Trust, prior: Catalog, duplicate: bool| {
        let mut choice = Catalog::authenticate(
            trust,
            bytes.clone(),
            signature.clone(),
            &selected.collection,
            MAX_ARCHIVE,
        )?;
        let prior_bytes = serde_json::to_vec(&prior)?;
        let prior_signature = sign(&prior_bytes);
        let first = release_json(&prior.collection);
        let mut releases = vec![release_json(&selected.collection), first.clone()];
        if duplicate {
            releases.push(first);
        }
        let listing = serde_json::to_vec(&releases)?;
        let mut replies = std::collections::VecDeque::from([listing, prior_bytes, prior_signature]);
        let mut fetch = |_: reqwest::Url, _: bool| {
            std::future::ready(Ok(response_body(
                replies.pop_front().expect("unexpected history request"),
            )))
        };
        history::plan(&mut choice, &HashMap::new(), trust, &mut fetch).await
    };
    let mut groups = resolve(&overlap, catalog(), false).await?;
    assert_eq!(groups.len(), 1);
    let proof = groups.pop().unwrap().proof.load(&overlap).await?;
    assert_eq!(proof.signed.manifest, serde_json::to_vec(&catalog())?);
    assert_eq!(
        proof.signer,
        old.verify(&proof.signed.manifest, &proof.signed.signature)?
    );
    assert!(resolve(&current, catalog(), false).await.is_err());
    assert!(resolve(&overlap, catalog(), true).await.is_err());
    let mut changed = catalog();
    changed.evaluators[0].artifact_blake3 = "d".repeat(64);
    assert!(resolve(&overlap, changed, false).await.is_err());
    let mut missing = Catalog::authenticate(
        &overlap,
        bytes,
        signature,
        &selected.collection,
        MAX_ARCHIVE,
    )?;
    assert!(
        history::plan(&mut missing, &HashMap::new(), &overlap, &mut |_, _| {
            std::future::ready(Ok(response_body(b"[]".to_vec())))
        })
        .await
        .is_err()
    );
    Ok(())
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
