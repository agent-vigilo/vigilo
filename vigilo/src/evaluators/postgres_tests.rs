//! Source and portable publication must converge on the same immutable registry row.
use sqlx::{
    ConnectOptions,
    PgPool,
};

#[path = "../../tests/support/publisher.rs"]
mod publisher_fixture;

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
