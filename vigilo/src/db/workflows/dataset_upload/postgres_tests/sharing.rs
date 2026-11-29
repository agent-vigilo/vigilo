//! Exact transfer and retention checks across dataset versions and upload leases.

use checkpoints::WriteState;
use serde_json::{
    Value,
    json,
};

use super::*;

async fn register(db: &PgPool, input: &ingestion::input::Prepared) -> (Upload, Lease) {
    let row = begin(
        db,
        Uuid::now_v7(),
        "cases",
        &"2".repeat(64),
        &input.identity,
        &input.limits,
    )
    .await
    .unwrap();
    let lease = claim(db, row.id, false).await.unwrap();
    (row, lease)
}

async fn abandon(db: &PgPool, id: Uuid) -> Lease {
    abort(db, id).await.unwrap();
    // No storage request from this test upload remains in flight.
    sqlx::query("UPDATE dataset_uploads SET cleanup_after=now()-interval '1 second' WHERE id=$1")
        .bind(id)
        .execute(db)
        .await
        .unwrap();
    claim(db, id, true).await.unwrap()
}

async fn publish_version(
    db: &PgPool,
    store: &Store<Memory>,
    cancel: &CancellationToken,
    document: &Value,
    limits: &FormatLimits,
) -> (Upload, Vec<Object>) {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), serde_json::to_vec(document).unwrap()).unwrap();
    let input = prepare(
        source.path().into(),
        InputFormat::Json,
        limits.clone(),
        cancel,
    )
    .await
    .unwrap();
    let (row, lease) = register(db, &input).await;
    let root = ingestion::ingest(db, store, &row, lease, &input, cancel)
        .await
        .unwrap();
    let bytes = ingestion::read_bytes(store, &root.manifest, Budget::standard(), cancel)
        .await
        .unwrap();
    let manifest: DatasetManifest =
        crate::contracts::case_storage::decode(&root.manifest.verify(&bytes, limits).unwrap())
            .unwrap();
    assert_eq!(
        manifest.dataset_version_id,
        input.identity.dataset_version_id
    );
    let files = objects(db, row.id, "segment", 0, -1).await.unwrap();
    for file in &files {
        assert_eq!(file.object_key, row.segment_key(&file.reference.digest));
    }
    (row, files)
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn revised_datasets_transfer_only_changed_segments(db: PgPool) {
    let memory = Memory::default();
    let cancel = CancellationToken::new();
    let mut limits = FormatLimits::default();
    limits.segment.max_cases = 2;
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        limits.clone(),
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/sharing".into(),
    )
    .await
    .unwrap();
    let mut document: Value = serde_json::from_slice(include_bytes!(
        "../../../../cli/commands/run/fixtures/dataset-identity.json"
    ))
    .unwrap();
    let mut extra = document["cases"][2].clone();
    extra["id"] = json!(Uuid::now_v7());
    let mut published = Vec::new();
    let mut stored = HashMap::new();
    for (version, expected_writes) in [("base", 2), ("append", 1), ("tail", 1), ("insert", 3)] {
        document["dataset_version"] = json!(version);
        match version {
            "append" => document["cases"]
                .as_array_mut()
                .unwrap()
                .push(extra.clone()),
            "tail" => document["cases"][3]["input"] = json!({"prompt":"new tail"}),
            "insert" => {
                extra["id"] = json!(Uuid::now_v7());
                document["cases"]
                    .as_array_mut()
                    .unwrap()
                    .insert(0, extra.clone());
            }
            _ => {}
        }
        let (row, files) = publish_version(&db, &store, &cancel, &document, &limits).await;
        let mut state = memory.0.lock().unwrap();
        let expected: Vec<_> = files
            .iter()
            .filter(|file| !stored.contains_key(&file.object_key))
            .map(|file| file.object_key.clone())
            .collect();
        assert_eq!(expected.len(), expected_writes, "{version}");
        assert_eq!(
            std::mem::take(&mut state.segment_puts),
            expected,
            "{version}"
        );
        let new_bytes: usize = expected.iter().map(|key| state.objects[key].len()).sum();
        let full_bytes: u64 = files.iter().map(|file| file.reference.byte_count).sum();
        eprintln!(
            "segment_write_observation revision={version} puts={expected_writes} bytes={new_bytes} full_revision_bytes={full_bytes}"
        );
        for file in &files {
            stored
                .entry(file.object_key.clone())
                .or_insert_with(|| state.objects[&file.object_key].clone());
        }
        assert_eq!(
            state
                .objects
                .keys()
                .filter(|key| key.contains("/segments/"))
                .count(),
            stored.len()
        );
        for (key, bytes) in &stored {
            assert_eq!(
                &state.objects[key], bytes,
                "published bytes changed at {key}"
            );
        }
        published.push((row, files));
    }
    let (base, base_files) = &published[0];
    let abandoned = begin(
        &db,
        Uuid::now_v7(),
        "cases",
        &base.binding_hash,
        &base.identity,
        &base.limits,
    )
    .await
    .unwrap();
    let lease = claim(&db, abandoned.id, false).await.unwrap();
    assert_eq!(
        checkpoints::plan(&db, lease, base_files).await.unwrap(),
        vec![WriteState::Verified; 2]
    );
    let cleaner = abandon(&db, abandoned.id).await;
    assert!(
        ingestion::cleanup(&db, &store, cleaner, 2, &cancel)
            .await
            .unwrap()
    );
    for (row, files) in published {
        assert!(catalog(&db, row.id).await.unwrap().is_some());
        for file in files {
            let bytes = ingestion::read_bytes(&store, &file.reference, Budget::standard(), &cancel)
                .await
                .unwrap();
            assert_eq!(bytes, stored[&file.object_key]);
        }
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn last_segment_cleanup_fences_adoption_through_failed_delete(db: PgPool) {
    let (first, writer) = fixture(&db).await;
    let second = begin(
        &db,
        Uuid::now_v7(),
        "cases",
        &first.binding_hash,
        &first.identity,
        &first.limits,
    )
    .await
    .unwrap();
    let adopter = claim(&db, second.id, false).await.unwrap();
    let object = segment(&first, 0, 1);
    assert!(!plan(&db, writer, &object, false).await.unwrap());
    let memory = Memory::default();
    let cancel = CancellationToken::new();
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        first.limits.0.clone(),
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/cleanup".into(),
    )
    .await
    .unwrap();
    memory
        .0
        .lock()
        .unwrap()
        .objects
        .insert(object.object_key.clone(), b"segment 0-1".to_vec());
    let cleaner = abandon(&db, first.id).await;
    memory.0.lock().unwrap().fail_delete = true;
    assert!(
        ingestion::cleanup(&db, &store, cleaner, 1, &cancel)
            .await
            .is_err()
    );
    assert!(plan(&db, adopter, &object, false).await.is_err());
    assert!(
        objects(&db, second.id, "segment", 0, -1)
            .await
            .unwrap()
            .is_empty()
    );
    release(&db, cleaner).await.unwrap();
    let retry = claim(&db, first.id, true).await.unwrap();
    assert!(
        segments::retired(Access::from(&db), cleaner, &object)
            .await
            .is_err()
    );
    let premature = ingestion::cleanup(&db, &store, retry, 1, &cancel)
        .await
        .unwrap_err();
    assert!(premature.to_string().contains("retry quarantine"));
    assert!(
        memory
            .0
            .lock()
            .unwrap()
            .objects
            .contains_key(&object.object_key)
    );
    elapse_delete_quarantine(&db, first.id).await;
    assert!(
        ingestion::cleanup(&db, &store, retry, 1, &cancel)
            .await
            .unwrap()
    );
    assert!(
        !memory
            .0
            .lock()
            .unwrap()
            .objects
            .contains_key(&object.object_key)
    );
    assert_eq!(
        checkpoints::plan(&db, adopter, &[object]).await.unwrap(),
        vec![WriteState::Missing]
    );
}
