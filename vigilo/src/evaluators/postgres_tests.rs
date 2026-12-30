//! Source and portable publication must converge on the same immutable registry row.
use sqlx::{
    ConnectOptions,
    PgPool,
};

use super::*;
use crate::{
    context::{
        database,
        output::OutputFormat,
        wasm,
    },
    evaluator_package::{
        self,
        PackageInput,
    },
    publisher_fixture,
};

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn portable_publication_matches_source_and_preserves_conflict_guards(pool: PgPool) {
    let storage = crate::operations::evaluators::test_storage::Storage::start()
        .await
        .unwrap();
    let context = Context::new(
        database::Config::new(
            pool.connect_options().to_url_lossy().to_string(),
            5,
            std::time::Duration::from_secs(10),
            database::CircuitBreakerConfig::default(),
            database::PlacementConfig::default_single_database(),
        ),
        None,
        wasm::Config::default(),
        OutputFormat::Json,
    )
    .with_evaluator_registry(storage.binding.clone());
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../evaluators/sentiment-basic-en");
    let (prepared, files) = context
        .wasm()
        .await
        .unwrap()
        .prepare_evaluator(source.clone(), "release".into(), Default::default())
        .unwrap();
    let input = |bytes: Vec<u8>| PackageInput {
        name: prepared.name.clone(),
        version: prepared.version.clone(),
        description: prepared.description.clone(),
        tags: prepared.tags.clone(),
        metadata: prepared.metadata.clone(),
        abi: prepared.abi.clone(),
        wasm: bytes,
    };
    let dir = tempfile::tempdir().unwrap();
    let archive = dir.path().join("package.tar.gz");
    evaluator_package::write(
        &archive,
        input(prepared.wasm_bytes.clone()),
        files.clone(),
        Default::default(),
    )
    .unwrap();
    let signer = publisher_fixture::Signer::register(&pool, "vigilo")
        .await
        .unwrap();
    let id = crate::operations::evaluators::EvaluatorId::parse(&format!(
        "vigilo/{}:{}",
        prepared.name, prepared.version
    ))
    .unwrap();
    let signature = signer.sign(&id, &std::fs::read(&archive).unwrap()).unwrap();
    let original = publish_vigilo_evaluator(
        &context,
        source,
        "release".into(),
        Default::default(),
        "vigilo",
        signature.clone(),
    )
    .await
    .unwrap();
    assert!(!original.reused);
    for _ in 0..2 {
        let replay = publish_vigilo_evaluator(
            &context,
            archive.clone(),
            "dev".into(),
            Default::default(),
            "vigilo",
            signature.clone(),
        )
        .await
        .unwrap();
        assert!(replay.reused);
        assert_eq!(replay.evaluator.id, original.evaluator.id);
        assert_eq!(replay.evaluator.content_hash, prepared.wasm_hash);
        assert_eq!(
            replay.evaluator.wasm_size_bytes,
            prepared.wasm_bytes.len() as i64
        );
        assert_eq!(
            replay.evaluator.abi_contract_hash,
            prepared.abi.contract_hash
        );
    }
    let mut changed = prepared.wasm_bytes.clone();
    // An extra valid custom section changes content without changing the ABI.
    changed.extend_from_slice(&[0, 2, 1, b'x']);
    let conflict = dir.path().join("conflict.tar.gz");
    evaluator_package::write(&conflict, input(changed), files, Default::default()).unwrap();
    let signature = signer
        .sign(&id, &std::fs::read(&conflict).unwrap())
        .unwrap();
    let error = publish_vigilo_evaluator(
        &context,
        conflict,
        "dev".into(),
        Default::default(),
        "vigilo",
        signature,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("different package"));
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluators")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
    context
        .dbr()
        .await
        .unwrap()
        .control()
        .await
        .unwrap()
        .close()
        .await;
}

/// Fail after the object receipts are durable, retry the same signed bytes,
/// then discover across an index boundary with the object server shut down.
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn companion_publication_is_atomic_resumable_and_indexed(pool: PgPool) -> anyhow::Result<()> {
    use crate::{
        evaluator_companions,
        evaluator_package::companions::{
            Collection,
            Declarations,
        },
        operations::evaluators::{
            EvaluatorId,
            PageLimits,
            State,
            test_storage,
        },
    };
    let storage = test_storage::Storage::start().await?;
    let context = Context::new(
        database::Config::new(
            pool.connect_options().to_url_lossy().to_string(),
            5,
            std::time::Duration::from_secs(10),
            database::CircuitBreakerConfig::default(),
            database::PlacementConfig::default_single_database(),
        ),
        None,
        wasm::Config::default(),
        OutputFormat::Json,
    )
    .with_evaluator_registry(storage.binding.clone());
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../evaluators/sentiment-basic-en");
    let (component, files) =
        context
            .wasm()
            .await?
            .prepare_evaluator(source, "release".into(), Default::default())?;
    let id = EvaluatorId::parse(&format!("vigilo/{}:{}", component.name, component.version))?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("scorer.tar.gz");
    let collections = ["baseline", "edge"].map(|name| Collection {
        name: name.into(),
        description: None,
        files: vec![format!("{name}.jsonl")],
    });
    std::fs::write(dir.path().join("private.png"), b"opaque")?;
    let mut ids = vec![];
    for (c, count) in collections.iter().zip([258, 3]) {
        let mut rows = String::new();
        for _ in 0..count {
            let uuid = uuid::Uuid::now_v7();
            ids.push(uuid);
            rows.push_str(&serde_json::json!({"id":uuid,"input":uuid,"task_type":"classification","expected":"secret-answer","assets":{"input":{"sample":{"path":"private.png","media_type":"image/png"}}}}).to_string());
            rows.push('\n');
        }
        std::fs::write(dir.path().join(&c.files[0]), rows)?;
    }
    let staged = evaluator_companions::stage(
        dir.path(),
        &path,
        Declarations {
            collections: collections.into(),
        },
        &files,
        Default::default(),
        Default::default(),
    )?;
    let package = evaluator_package::write_package(
        &path,
        PackageInput {
            name: component.name,
            version: component.version,
            description: component.description,
            tags: component.tags,
            metadata: component.metadata,
            abi: component.abi,
            wasm: component.wasm_bytes,
        },
        files,
        Default::default(),
        Some(staged),
    )?;
    let client = EvaluatorClient::operator(context.clone(), "vigilo").await?;
    let signer = publisher_fixture::Signer::register(&pool, "vigilo").await?;
    let proof = signer.sign(&id, &std::fs::read(&path)?)?;
    let publish = || {
        publish_vigilo_evaluator(
            &context,
            path.clone(),
            "release".into(),
            Default::default(),
            "vigilo",
            proof.clone(),
        )
    };
    let limits = PageLimits::new(1, 4096)?;
    sqlx::query("ALTER TABLE evaluator_suite_pages ADD CONSTRAINT interrupt CHECK(kind<>'cases')")
        .execute(&pool)
        .await?;
    let error = publish().await.unwrap_err();
    assert!(format!("{error:#?}").contains("interrupt"), "{error:#?}");
    assert!(client.inspect(&id).await.is_err());
    assert!(client.list_collections(&id, limits, None).await.is_err());
    let attempt: uuid::Uuid =
        sqlx::query_scalar("SELECT attempt_id FROM evaluator_suite_pages WHERE kind='objects'")
            .fetch_one(&pool)
            .await?;
    let replacement = publisher_fixture::Signer::register(&pool, "vigilo").await?;
    let submit = async |key: &publisher_fixture::Signer| {
        let prepared = client
            .prepare_local_package(&path, &Default::default())
            .await?;
        client.publish(key.attach(prepared).unwrap()).await
    };
    let interrupted = submit(&replacement).await.unwrap_err();
    assert!(format!("{interrupted:#?}").contains("interrupt"));
    let attempts: i64 = sqlx::query_scalar(
        "SELECT count(DISTINCT attempt_id) FROM evaluator_suite_pages WHERE kind='objects'",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(attempts, 2, "a different signer must start its own stage");
    sqlx::query("ALTER TABLE evaluator_suite_pages DROP CONSTRAINT interrupt")
        .execute(&pool)
        .await?;
    let published = publish().await?;
    assert_eq!(published.evaluator.id, attempt);
    assert_eq!(published.publication_id, package.publication_id);
    let recovered = client.list_collections(&id, limits, None).await?;
    assert_eq!(recovered.release.publication_id, package.publication_id);
    assert_eq!(published.evaluator.case_count, 261);
    assert!(publish().await?.reused);

    // Both keys are active. A valid signature alone cannot claim an existing suite.
    let original = serde_json::to_value(client.publication_evidence(&id).await?.unwrap())?;
    let same = submit(&signer).await?;
    assert!(same.reused);
    assert_eq!(same.evaluator.id, attempt);
    let different_key = submit(&replacement).await;
    let mut changed = std::fs::read(&path)?;
    changed[4] ^= 1; // gzip MTIME, preserving every suite commitment
    std::fs::write(&path, &changed)?;
    let different_bytes = submit(&signer).await;
    changed[4] ^= 1;
    std::fs::write(&path, &changed)?;
    crate::operations::evaluators::PublisherTrust::new(pool.clone(), "vigilo")?
        .revoke(signer.key_id())
        .await?;
    assert_eq!(submit(&signer).await?.evaluator.id, attempt);
    assert_eq!(
        serde_json::to_value(client.publication_evidence(&id).await?)?,
        original
    );
    let pins: i64 = sqlx::query_scalar("SELECT count(*) FROM storage_retention WHERE source='release' AND owner_id=$1 AND object_key LIKE '%/cases/%'")
        .bind(attempt)
        .fetch_one(&pool)
        .await?;
    assert_eq!(pins, 4);
    assert!(
        sqlx::query("DELETE FROM evaluator_suite_pages WHERE attempt_id=$1")
            .bind(attempt)
            .execute(&pool)
            .await
            .is_err()
    );
    {
        use tokio_util::sync::CancellationToken;

        use crate::operations::datasets::{
            InputFormat,
            PreparedDataset,
            Segmentation,
        };
        let cancel = CancellationToken::new();
        let document=serde_json::json!({"cases":{"bundled":[{"evaluator":id.to_string(),"collections":["edge","baseline"]}]}}).to_string();
        let prepared = PreparedDataset::prepare_with_sources(
            document.as_bytes(),
            InputFormat::Json,
            Segmentation::default(),
            None,
            Some(&client),
            &cancel,
        )
        .await?;
        assert_eq!(prepared.identity().case_count, 261);
        let ranges = &prepared.inner.fields.files;
        assert_eq!(ranges[0].end, 3);
        assert_eq!(ranges[0].origin.as_ref().unwrap().collection, "edge");
        assert_eq!(ranges[1].end, 261);
        assert_eq!(ranges[1].origin.as_ref().unwrap().collection, "baseline");
        assert!(prepared.inner.identity.files_hash.is_some());
        prepared.inner.verify_assets(&cancel).await?;
        crate::db::workflows::dataset_upload::check_sources((&pool).into(), ranges).await?;
        crate::db::workflows::dataset_upload::postgres_tests::verify_bundled_import(
            &pool,
            &prepared.inner,
            attempt,
        )
        .await?;
        let mut bad = ranges.clone();
        bad[1].origin.as_mut().unwrap().publication_id =
            format!("v1:{}", "0".repeat(64)).parse().unwrap();
        assert!(
            crate::db::workflows::dataset_upload::check_sources((&pool).into(), &bad)
                .await
                .is_err()
        );
    }
    drop(storage);
    test_storage::check_discovery_access(&pool, &id).await?;
    assert_eq!(client.inspect(&id).await?.collection_count, 2);
    let first = client.list_collections(&id, limits, None).await?;
    assert_eq!(first.items[0].name, "baseline");
    let second = client
        .list_collections(&id, limits, first.next.as_deref())
        .await?;
    assert_eq!(second.items[0].name, "edge");
    assert!(second.next.is_none());
    assert_eq!(
        client
            .inspect_collection(&id, "edge")
            .await?
            .collection
            .case_count,
        3
    );
    assert!(
        client
            .list_collection_cases(&id, "baseline", limits, first.next.as_deref())
            .await
            .is_err()
    );
    let mut cursor = None;
    let mut actual = Vec::new();
    loop {
        let page = client
            .list_collection_cases(
                &id,
                "baseline",
                PageLimits::new(17, 8192)?,
                cursor.as_deref(),
            )
            .await?;
        let json = serde_json::to_string(&page)?;
        assert!(!json.contains("private.png") && !json.contains("secret-answer"));
        for row in page.items {
            assert_eq!(row.ordinal, actual.len());
            actual.push(row.id);
        }
        let Some(next) = page.next else { break };
        if cursor.is_none() {
            assert!(
                client
                    .list_collection_cases(&id, "edge", limits, Some(&next))
                    .await
                    .is_err()
            );
            assert!(
                client
                    .list_collection_cases(&id, "baseline", limits, Some(&format!("{next}0")))
                    .await
                    .is_err()
            );
        }
        cursor = Some(next);
    }
    assert_eq!(actual, ids[..258]);
    assert_eq!(
        client
            .list_collection_cases(&id, "edge", limits, None)
            .await?
            .items[0]
            .id,
        ids[258]
    );
    for state in [
        State::Deprecated,
        State::Yanked,
        State::Disabled,
        State::Removed,
    ] {
        client.set_state(&id, state, Some("fixture".into())).await?;
        let result = client.list_collections(&id, limits, None).await;
        if matches!(state, State::Disabled | State::Removed) {
            assert!(result.is_err())
        } else {
            assert!(result?.release.warning.is_some())
        }
    }
    context.dbr().await?.control().await?.close().await;
    use crate::operations::Error;
    anyhow::ensure!(
        matches!(different_key, Err(Error::Conflict(_)))
            && matches!(different_bytes, Err(Error::Conflict(_))),
        "suite mismatches must conflict, replacement signer {:?}, re-signed framing {:?}",
        different_key.map(|p| p.reused),
        different_bytes.map(|p| p.reused)
    );
    Ok(())
}
