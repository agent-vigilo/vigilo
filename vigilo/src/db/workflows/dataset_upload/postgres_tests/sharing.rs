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
    for (version, expected_writes) in [("base", 2), ("append", 1), ("tail", 1), ("insert", 1)] {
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
    // With two cases per page, a prepend splits into a singleton followed
    // by the entire old first page. Both original pages keep their keys.
    assert_eq!(published[3].1.len(), 3);
    for (old, new) in published[2].1.iter().zip(&published[3].1[1..]) {
        assert_eq!(old.object_key, new.object_key);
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

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn middle_edits_reuse_shifted_pages_without_rewriting_history(db: PgPool) {
    let memory = Memory::default();
    let cancel = CancellationToken::new();
    let limits = FormatLimits::default();
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        limits.clone(),
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/pages".into(),
    )
    .await
    .unwrap();
    let case = |i| json!({"id":Uuid::from_u128(i),"task_type":"test","input":{"prompt":"x".repeat(1024),"n":i as u64}});
    let mut doc =
        json!({"dataset_id":Uuid::now_v7(),"cases":(1..=1000).map(case).collect::<Vec<_>>()});
    let (_, base) = publish_version(&db, &store, &cancel, &doc, &limits).await;
    assert_eq!(base.len(), 10);
    memory.0.lock().unwrap().segment_puts.clear();
    doc["cases"].as_array_mut().unwrap().insert(450, case(1001));
    let (_, revision) = publish_version(&db, &store, &cancel, &doc, &limits).await;
    {
        let mut state = memory.0.lock().unwrap();
        let puts = std::mem::take(&mut state.segment_puts);
        let bytes: usize = puts.iter().map(|k| state.objects[k].len()).sum();
        eprintln!("middle insert: {} page PUTs, {bytes} bytes", puts.len());
        assert_eq!(puts.len(), 2, "only the split page may require new objects");
        assert_eq!(revision.len(), 11);
        assert_eq!(
            (revision[4].range_start, revision[4].range_end),
            (Some(400), Some(450))
        );
        assert_eq!(
            (revision[5].range_start, revision[5].range_end),
            (Some(450), Some(501))
        );
        for (index, page) in base.iter().enumerate() {
            if index == 4 {
                continue;
            }
            let shifted = &revision[index + usize::from(index > 4)];
            assert_eq!(shifted.object_key, page.object_key);
            assert_eq!(shifted.reference.digest, page.reference.digest);
            assert_eq!(
                shifted.range_start.unwrap(),
                page.range_start.unwrap() + i32::from(index > 4)
            );
            assert!(!puts.contains(&page.object_key));
        }
    }
    doc["cases"].as_array_mut().unwrap().remove(450);
    let (_, deleted) = publish_version(&db, &store, &cancel, &doc, &limits).await;
    assert_eq!(deleted.last().unwrap().object_key, base[9].object_key);
    let cases = doc["cases"].as_array_mut().unwrap();
    let moved = cases.remove(35);
    cases.insert(752, moved);
    let (_, reordered) = publish_version(&db, &store, &cancel, &doc, &limits).await;
    for i in [1, 2, 3, 5, 6, 8, 9] {
        assert!(reordered.iter().any(|p| p.object_key == base[i].object_key));
    }
    for page in &base {
        ingestion::read_bytes(&store, &page.reference, Budget::standard(), &cancel)
            .await
            .unwrap();
    }

    // Repeated insertions at the exact same page boundary grow the page
    // to its right instead of accumulating single-row fragments.
    let mut history =
        json!({"dataset_id":Uuid::now_v7(),"cases":(1..=300).map(case).collect::<Vec<_>>()});
    let (_, before) = publish_version(&db, &store, &cancel, &history, &limits).await;
    for i in 0..5 {
        history["cases"]
            .as_array_mut()
            .unwrap()
            .insert(100, case(500 + i));
        let (_, pages) = publish_version(&db, &store, &cancel, &history, &limits).await;
        assert_eq!(pages.len(), 4);
        assert_eq!(pages[0].object_key, before[0].object_key);
        assert_eq!(pages[3].object_key, before[2].object_key);
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn retry_keeps_the_registered_base_through_concurrent_publication_and_byte_splits(
    db: PgPool,
) -> Result<()> {
    let memory = Memory::default();
    let cancel = CancellationToken::new();
    let mut limits = FormatLimits::default();
    limits.segment.max_bytes = 1024;
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        limits.clone(),
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/bytes".into(),
    )
    .await?;
    let mut doc = json!({"dataset_id":Uuid::now_v7(),"cases":(1..=24).map(|i|json!({"id":Uuid::from_u128(i),"task_type":"test","input":i as u64})).collect::<Vec<_>>()});
    let (base, pages) = publish_version(&db, &store, &cancel, &doc, &limits).await;
    assert!(pages.len() > 2 && pages[0].range_end.unwrap() > 1);
    doc["cases"][1]["input"] = json!("x".repeat(600));
    let file = tempfile::NamedTempFile::new()?;
    std::fs::write(file.path(), serde_json::to_vec(&doc)?)?;
    let reopen = || {
        prepare(
            file.path().into(),
            InputFormat::Json,
            limits.clone(),
            &cancel,
        )
    };
    let input = reopen().await?;
    let (row, lease) = register(&db, &input).await;
    assert_eq!(row.base_upload_id, Some(base.id));
    memory.0.lock().unwrap().stop_after_segment = true;
    assert!(
        ingestion::ingest(&db, &store, &row, lease, &input, &cancel)
            .await
            .is_err()
    );
    release(&db, lease).await?;
    drop(input);
    assert!(catalog(&db, row.id).await?.is_none());
    let mut other = doc.clone();
    other["cases"].as_array_mut().unwrap().reverse();
    let (later, _) = publish_version(&db, &store, &cancel, &other, &limits).await;
    let input = reopen().await?;
    let new = begin(
        &db,
        Uuid::now_v7(),
        "cases",
        &base.binding_hash,
        &input.identity,
        &limits,
    )
    .await?;
    assert_eq!(new.base_upload_id, Some(later.id));
    let mut changed = limits.clone();
    changed.segment.max_cases = 1;
    let independent = begin(
        &db,
        Uuid::now_v7(),
        "cases",
        &base.binding_hash,
        &input.identity,
        &changed,
    )
    .await?;
    assert!(independent.base_upload_id.is_none());
    let retry = begin(
        &db,
        row.id,
        "cases",
        &base.binding_hash,
        &input.identity,
        &limits,
    )
    .await?;
    assert_eq!(retry.base_upload_id, Some(base.id));
    let lease = claim(&db, row.id, false).await?;
    ingestion::ingest(&db, &store, &retry, lease, &input, &cancel).await?;
    let revised = objects(&db, row.id, "segment", 0, -1).await?;
    assert!(revised.len() > pages.len());
    assert!(revised.iter().all(|p| p.reference.byte_count <= 1024));
    for page in &pages[1..] {
        assert!(revised.iter().any(|p| p.object_key == page.object_key));
    }
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn cleanup_rejects_misdirected_publication_reference(db: PgPool) -> Result<()> {
    let (row, writer) = fixture(&db).await;
    let object = ingestion::reference(
        &row,
        "manifest",
        0,
        0,
        3,
        StorageFormat::DatasetManifest,
        b"root",
    )?;
    assert!(!plan(&db, writer, &object, false).await?);
    let cleaner = abandon(&db, row.id).await;
    let foreign = object
        .object_key
        .replace(&row.id.to_string(), &Uuid::now_v7().to_string());
    // Model a corrupted ledger in this disposable fixture. Normal updates are immutable.
    crate::db::test_support::rewrite_fixture(&db, "dataset_upload_objects", sqlx::query("UPDATE dataset_upload_objects SET reference=jsonb_set(reference,'{key}',to_jsonb($2::text)) WHERE upload_id=$1")
        .bind(row.id).bind(&foreign)).await?;
    let memory = Memory::default();
    let cancel = CancellationToken::new();
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        row.limits.0.clone(),
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/cleanup".into(),
    )
    .await?;
    memory
        .0
        .lock()
        .unwrap()
        .objects
        .insert(foreign.clone(), b"root".to_vec());
    assert!(
        ingestion::cleanup(&db, &store, cleaner, 1, &cancel)
            .await
            .is_err()
    );
    assert_eq!(memory.0.lock().unwrap().objects[&foreign], b"root");
    assert_eq!(pending_cleanup(&db, row.id, false, 1).await?.len(), 1);
    Ok(())
}
