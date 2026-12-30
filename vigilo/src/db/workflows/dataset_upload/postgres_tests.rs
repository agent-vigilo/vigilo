//! PostgreSQL authority, progress, replay and publication regression scenarios.
//! Runtime recovery uses a deterministic in-memory transport here; signed storage
//! and process interruption are verified separately by the named live CLI tier.
use std::{
    collections::HashMap,
    sync::{
        Arc,
        Mutex,
    },
};

use tokio_util::sync::CancellationToken;

use super::*;
#[path = "postgres_tests/scoped.rs"]
mod scoped;
#[path = "postgres_tests/checkpoints.rs"]
mod segment_tests;
#[path = "postgres_tests/sharing.rs"]
mod sharing;
use crate::{
    blob_storage::{
        Budget,
        Download,
        ErrorKind,
        Resources,
        StorageError,
        Store,
        Transport,
    },
    contracts::case_storage::StorageFormat,
    dataset_ingestion::{
        self as ingestion,
        input::{
            InputFormat,
            prepare,
        },
    },
};

async fn fixture(db: &PgPool) -> (Upload, Lease) {
    let identity = DatasetIdentity {
        dataset_id: Uuid::now_v7(),
        dataset_version: None,
        dataset_version_id: Uuid::now_v7(),
        dataset_hash: "1".repeat(64),
        files_hash: None,
        case_count: 3,
    };
    let row = begin(
        db,
        Uuid::now_v7(),
        "cases",
        &"2".repeat(64),
        &identity,
        &FormatLimits::default(),
    )
    .await
    .unwrap();
    let lease = claim(db, row.id, false).await.unwrap();
    (row, lease)
}
fn segment(row: &Upload, start: i32, end: i32) -> Object {
    ingestion::reference(
        row,
        "segment",
        0,
        start,
        end,
        StorageFormat::CaseSegment,
        format!("segment {start}-{end}").as_bytes(),
    )
    .unwrap()
}

/// A known fixture failure has finished, so the test can elapse its retry window.
async fn elapse_delete_quarantine(db: &PgPool, upload: Uuid) {
    let updated = sqlx::query(
        "UPDATE dataset_segments SET delete_retry_after=clock_timestamp()-interval '1 second'
         WHERE retiring_upload_id=$1",
    )
    .bind(upload)
    .execute(db)
    .await
    .unwrap();
    assert_eq!(updated.rows_affected(), 1);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn leases_fence_stale_owners_and_acknowledgements_are_contiguous(db: PgPool) {
    let (row, lease) = fixture(&db).await;
    assert!(claim(&db, row.id, false).await.is_err());
    let status = load(&db, row.id).await.unwrap();
    assert_eq!(status.lease_owner, Some(lease.owner));
    assert!(
        status
            .leased_until
            .is_some_and(|until| until > chrono::Utc::now())
    );
    assert!(status.expires_at > chrono::Utc::now());
    let first = segment(&row, 0, 1);
    let gap = segment(&row, 2, 3);
    assert!(!plan(&db, lease, &first, false).await.unwrap());
    plan(&db, lease, &gap, false).await.unwrap();
    assert!(acknowledge(&db, lease, &gap, false).await.is_err());
    acknowledge(&db, lease, &first, false).await.unwrap();
    acknowledge(&db, lease, &first, false).await.unwrap();
    let progress = load(&db, row.id).await.unwrap();
    assert_eq!((progress.case_cursor, progress.segment_count), (1, 1));
    let mut changed = first.clone();
    changed.reference.digest = "3".repeat(64);
    assert!(plan(&db, lease, &changed, false).await.is_err());
    sqlx::query("UPDATE dataset_uploads SET leased_until=now()-interval '1 second' WHERE id=$1")
        .bind(row.id)
        .execute(&db)
        .await
        .unwrap();
    let replacement = claim(&db, row.id, false).await.unwrap();
    assert!(replacement.generation > lease.generation);
    assert!(acknowledge(&db, lease, &gap, false).await.is_err());
    assert!(renew(&db, lease, false).await.is_err());
    assert!(finalizing(&db, replacement).await.is_err());
    assert!(catalog(&db, row.id).await.unwrap().is_none());
}
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn changed_input_owner_limits_and_unowned_keys_cannot_replay(db: PgPool) {
    let (row, lease) = fixture(&db).await;
    assert!(
        begin(
            &db,
            row.id,
            "other",
            &row.binding_hash,
            &row.identity,
            &row.limits
        )
        .await
        .is_err()
    );
    let mut changed = row.identity.0.clone();
    changed.dataset_hash = "4".repeat(64);
    assert!(
        begin(
            &db,
            row.id,
            &row.storage_alias,
            &row.binding_hash,
            &changed,
            &row.limits
        )
        .await
        .is_err()
    );
    let mut limits = row.limits.0.clone();
    limits.segment.max_cases = 1;
    assert!(
        begin(
            &db,
            row.id,
            &row.storage_alias,
            &row.binding_hash,
            &row.identity,
            &limits
        )
        .await
        .is_err()
    );
    let mut unowned = segment(&row, 0, 1);
    unowned.reference.key = "datasets/another-dataset/segments/unowned".into();
    unowned.object_key = unowned.reference.key.clone();
    assert!(plan(&db, lease, &unowned, false).await.is_err());
    abort(&db, row.id).await.unwrap();
    abort(&db, row.id).await.unwrap();
    assert!(plan(&db, lease, &segment(&row, 0, 1), false).await.is_err());
    assert!(claim(&db, row.id, true).await.is_err());
    sqlx::query("UPDATE dataset_uploads SET cleanup_after=now()-interval '1 second' WHERE id=$1")
        .bind(row.id)
        .execute(&db)
        .await
        .unwrap();
    let cleanup = claim(&db, row.id, true).await.unwrap();
    assert!(finish_cleanup(&db, cleanup).await.unwrap());
    assert!(renew(&db, cleanup, true).await.is_err());
}
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn expiry_is_bounded_and_revokes_authority(db: PgPool) {
    let (row, lease) = fixture(&db).await;
    sqlx::query("UPDATE dataset_uploads SET expires_at=now()-interval '1 second' WHERE id=$1")
        .bind(row.id)
        .execute(&db)
        .await
        .unwrap();
    assert!(renew(&db, lease, false).await.is_err());
    assert_eq!(expire(&db).await.unwrap(), vec![row.id]);
    assert_eq!(load(&db, row.id).await.unwrap().status, "expired");
    assert!(claim(&db, row.id, false).await.is_err());
    assert!(claim(&db, row.id, true).await.is_err());
}

#[derive(Default)]
struct State {
    objects: HashMap<String, Vec<u8>>,
    creates: HashMap<String, u32>,
    segment_puts: Vec<String>,
    stop_after_segment: bool,
    stop_after_pack: bool,
    stop_after_asset_page: bool,
    idle_pool: Option<PgPool>,
    stop_after_index: bool,
    fail_delete: bool,
    held: Option<String>,
    observe_upload: Option<(PgPool, Uuid)>,
    registrations_at_segment_put: Vec<i64>,
    stop_at_segment: Option<usize>,
    delay_segment_once: Option<std::time::Duration>,
    abort_after_segment: bool,
}
#[derive(Clone, Default)]
struct Memory(Arc<Mutex<State>>);
impl Memory {
    async fn assert_no_database_transaction(&self) {
        let pool = self.0.lock().unwrap().idle_pool.clone();
        if let Some(pool) = pool {
            let connection =
                tokio::time::timeout(std::time::Duration::from_secs(1), pool.acquire())
                    .await
                    .expect("dataset I/O retained the sole scoped database connection")
                    .unwrap();
            drop(connection);
        }
    }
}

fn error(kind: ErrorKind) -> StorageError {
    StorageError {
        kind,
        operation: "fixture",
        alias: String::new(),
        key: String::new(),
        status: None,
        uncertain: false,
        source: None,
    }
}
#[async_trait::async_trait]
impl Transport for Memory {
    async fn put(
        &self,
        r: &ObjectRef,
        path: &std::path::Path,
        _: usize,
        _: std::time::Duration,
    ) -> std::result::Result<Option<crate::contracts::case_storage::StorageVersion>, StorageError>
    {
        self.assert_no_database_transaction().await;
        if r.key.contains("/segments/") {
            let delay = self.0.lock().unwrap().delay_segment_once.take();
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            let observe = self.0.lock().unwrap().observe_upload.clone();
            if let Some((db, upload)) = observe {
                let count: i64 = sqlx::query_scalar("SELECT count(*) FROM dataset_upload_objects WHERE upload_id=$1 AND kind='segment'")
                    .bind(upload).fetch_one(&db).await.unwrap();
                let abort_now = self.0.lock().unwrap().abort_after_segment;
                if abort_now {
                    abort(&db, upload).await.unwrap();
                }
                self.0
                    .lock()
                    .unwrap()
                    .registrations_at_segment_put
                    .push(count);
            }
        }
        let bytes = tokio::fs::read(path).await.unwrap();
        let mut s = self.0.lock().unwrap();
        if r.schema == StorageFormat::CaseSegment {
            s.segment_puts.push(r.key.clone());
        }
        if s.objects.contains_key(&r.key) {
            return Err(error(ErrorKind::Conflict));
        }
        s.objects.insert(r.key.clone(), bytes);
        *s.creates.entry(r.key.clone()).or_default() += 1;
        if r.schema == StorageFormat::AssetIndex && std::mem::take(&mut s.stop_after_asset_page) {
            return Err(error(ErrorKind::Cancelled));
        }
        if r.schema == StorageFormat::AssetPack && std::mem::take(&mut s.stop_after_pack) {
            return Err(error(ErrorKind::Cancelled));
        }
        if r.key.contains("/segments/")
            && s.stop_at_segment == Some(s.registrations_at_segment_put.len())
        {
            s.stop_at_segment = None;
            return Err(error(ErrorKind::Cancelled));
        }
        if r.key.contains("/segments/") && s.stop_after_segment {
            s.stop_after_segment = false;
            return Err(error(ErrorKind::Cancelled));
        }
        if r.key.contains("/index/") && s.stop_after_index {
            s.stop_after_index = false;
            return Err(error(ErrorKind::Cancelled));
        }
        Ok(None)
    }
    async fn get(
        &self,
        r: &ObjectRef,
        _: std::time::Duration,
    ) -> std::result::Result<Download, StorageError> {
        self.assert_no_database_transaction().await;
        let s = self.0.lock().unwrap();
        let bytes = s
            .objects
            .get(&r.key)
            .ok_or_else(|| error(ErrorKind::Missing))?
            .clone();
        Ok(Download {
            length: bytes.len() as u64,
            revision: None,
            reader: Box::new(std::io::Cursor::new(bytes)),
        })
    }
    fn validate_read(&self, _: &ObjectRef) -> std::result::Result<(), StorageError> {
        Ok(())
    }
    async fn disposable_version(&self, _key: &str) -> std::result::Result<String, StorageError> {
        Ok("fixture".into())
    }
    async fn delete_object(
        &self,
        key: &str,
        _version: &str,
    ) -> std::result::Result<(), StorageError> {
        self.assert_no_database_transaction().await;
        let mut state = self.0.lock().unwrap();
        if state.held.as_deref() == Some(key) {
            return Err(error(ErrorKind::Unauthorized));
        }
        if state.fail_delete {
            state.fail_delete = false;
            return Err(error(ErrorKind::Transient));
        }
        state.objects.remove(key);
        Ok(())
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn segment_group_registers_before_io_and_partial_upload_keeps_atomic_progress(db: PgPool) {
    let input = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        input.path(),
        include_bytes!("../../../cli/commands/run/fixtures/dataset-identity.json"),
    )
    .unwrap();
    let mut limits = FormatLimits::default();
    limits.segment.max_cases = 1;
    let cancel = CancellationToken::new();
    let prepared = prepare(
        input.path().to_owned(),
        InputFormat::Json,
        limits.clone(),
        &cancel,
    )
    .await
    .unwrap();
    let row = begin(
        &db,
        Uuid::now_v7(),
        "cases",
        &"2".repeat(64),
        &prepared.identity,
        &limits,
    )
    .await
    .unwrap();
    let lease = claim(&db, row.id, false).await.unwrap();
    let memory = Memory::default();
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        limits,
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/fixture".into(),
    )
    .await
    .unwrap();
    {
        let mut state = memory.0.lock().unwrap();
        state.observe_upload = Some((db.clone(), row.id));
        state.stop_at_segment = Some(2);
    }
    assert!(
        ingestion::ingest(&db, &store, &row, lease, &prepared, &cancel)
            .await
            .is_err()
    );
    assert_eq!(
        memory.0.lock().unwrap().registrations_at_segment_put,
        vec![3, 3],
        "all exact group keys must be durable before any group PUT"
    );
    let progress = load(&db, row.id).await.unwrap();
    assert_eq!(
        (progress.case_cursor, progress.segment_count),
        (0, 0),
        "partial group must not advance progress"
    );
    assert!(catalog(&db, row.id).await.unwrap().is_none());
    release(&db, lease).await.unwrap();
    let resumed = claim(&db, row.id, false).await.unwrap();
    ingestion::ingest(&db, &store, &row, resumed, &prepared, &cancel)
        .await
        .unwrap();
    let progress = load(&db, row.id).await.unwrap();
    assert_eq!((progress.case_cursor, progress.segment_count), (3, 3));
    assert!(
        memory
            .0
            .lock()
            .unwrap()
            .creates
            .values()
            .all(|&count| count == 1),
        "uncertain writes must reconcile, not overwrite"
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn object_commit_before_ack_recovers_exactly_and_finalizes_multilevel_index(db: PgPool) {
    let input = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        input.path(),
        include_bytes!("../../../cli/commands/run/fixtures/dataset-identity.json"),
    )
    .unwrap();
    let mut limits = FormatLimits::default();
    limits.segment.max_cases = 1;
    limits.page_entries = 2;
    let cancel = CancellationToken::new();
    let prepared = prepare(
        input.path().to_owned(),
        InputFormat::Json,
        limits.clone(),
        &cancel,
    )
    .await
    .unwrap();
    let row = begin(
        &db,
        Uuid::now_v7(),
        "cases",
        &"2".repeat(64),
        &prepared.identity,
        &limits,
    )
    .await
    .unwrap();
    let lease = claim(&db, row.id, false).await.unwrap();
    let memory = Memory::default();
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        limits,
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/fixture".into(),
    )
    .await
    .unwrap();
    memory.0.lock().unwrap().stop_after_segment = true;
    assert!(
        ingestion::ingest(&db, &store, &row, lease, &prepared, &cancel)
            .await
            .is_err()
    );
    assert_eq!(load(&db, row.id).await.unwrap().case_cursor, 0);
    assert!(catalog(&db, row.id).await.unwrap().is_none());
    release(&db, lease).await.unwrap();
    let interrupted = claim(&db, row.id, false).await.unwrap();
    memory.0.lock().unwrap().stop_after_index = true;
    assert!(
        ingestion::ingest(&db, &store, &row, interrupted, &prepared, &cancel)
            .await
            .is_err()
    );
    let progress = load(&db, row.id).await.unwrap();
    assert_eq!(progress.status, "finalizing");
    assert_eq!(progress.case_cursor, 3);
    assert!(catalog(&db, row.id).await.unwrap().is_none());
    release(&db, interrupted).await.unwrap();
    let resumed = claim(&db, row.id, false).await.unwrap();
    let published = ingestion::ingest(&db, &store, &row, resumed, &prepared, &cancel)
        .await
        .unwrap();
    assert_eq!(load(&db, row.id).await.unwrap().status, "finalized");
    assert!(published.manifest.key.contains("/manifest/"));
    assert!(abort(&db, row.id).await.is_err());
    assert!(claim(&db, row.id, true).await.is_err());
    assert!(memory.0.lock().unwrap().creates.values().all(|&v| v == 1));
    assert!(
        reusable(&db, "cases", &row.binding_hash, &row.identity, &row.limits)
            .await
            .unwrap()
            .is_some()
    );
    // A sealed catalog is immutable; even the original lease cannot republish.
    assert!(renew(&db, resumed, false).await.is_err());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn corrupt_acknowledged_segment_never_publishes_and_abort_cleanup_is_exact(db: PgPool) {
    let input = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        input.path(),
        include_bytes!("../../../cli/commands/run/fixtures/dataset-identity.json"),
    )
    .unwrap();
    let cancel = CancellationToken::new();
    let prepared = prepare(
        input.path().to_owned(),
        InputFormat::Json,
        FormatLimits::default(),
        &cancel,
    )
    .await
    .unwrap();
    let row = begin(
        &db,
        Uuid::now_v7(),
        "cases",
        &"2".repeat(64),
        &prepared.identity,
        &prepared.limits,
    )
    .await
    .unwrap();
    let lease = claim(&db, row.id, false).await.unwrap();
    let memory = Memory::default();
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        prepared.limits.clone(),
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/fixture".into(),
    )
    .await
    .unwrap();
    // Seed an acknowledged segment whose physical content is then altered.
    let mut builder = crate::contracts::case_storage::CaseSegmentBuilder::new(
        prepared.identity.dataset_id,
        0,
        &prepared.limits,
    )
    .unwrap();
    for line in std::fs::read_to_string(prepared.records.path())
        .unwrap()
        .lines()
    {
        builder
            .try_push(&serde_json::from_str(line).unwrap())
            .unwrap();
    }
    let bytes = builder.finish().unwrap();
    let b =
        ingestion::reference(&row, "segment", 0, 0, 3, StorageFormat::CaseSegment, &bytes).unwrap();
    plan(&db, lease, &b, false).await.unwrap();
    memory
        .0
        .lock()
        .unwrap()
        .objects
        .insert(b.object_key.clone(), b"changed".to_vec());
    acknowledge(&db, lease, &b, false).await.unwrap();
    assert!(
        ingestion::ingest(&db, &store, &row, lease, &prepared, &cancel)
            .await
            .is_err()
    );
    assert!(catalog(&db, row.id).await.unwrap().is_none());
    memory
        .0
        .lock()
        .unwrap()
        .objects
        .insert("unrelated/published".into(), b"keep".to_vec());
    abort(&db, row.id).await.unwrap();
    sqlx::query("UPDATE dataset_uploads SET cleanup_after=now()-interval '1 second' WHERE id=$1")
        .bind(row.id)
        .execute(&db)
        .await
        .unwrap();
    let cleaner = claim(&db, row.id, true).await.unwrap();
    memory.0.lock().unwrap().fail_delete = true;
    assert!(
        ingestion::cleanup(&db, &store, cleaner, 1, &cancel)
            .await
            .is_err()
    );
    assert!(
        !pending_cleanup(&db, row.id, false, 1)
            .await
            .unwrap()
            .is_empty()
    );
    elapse_delete_quarantine(&db, row.id).await;
    let mut complete = false;
    for _ in 0..10 {
        complete = ingestion::cleanup(&db, &store, cleaner, 1, &cancel)
            .await
            .unwrap();
        if complete {
            break;
        }
    }
    assert!(complete);
    assert_eq!(memory.0.lock().unwrap().objects.len(), 1);
    assert!(
        memory
            .0
            .lock()
            .unwrap()
            .objects
            .contains_key("unrelated/published")
    );
    assert!(claim(&db, row.id, true).await.is_err());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn lease_expiring_while_waiting_for_row_lock_cannot_be_resurrected(db: PgPool) {
    let (row, lease) = fixture(&db).await;
    let expires = sqlx::query_scalar(
        "UPDATE dataset_uploads SET leased_until=clock_timestamp()+interval '6 seconds'
         WHERE id=$1 RETURNING leased_until",
    )
    .bind(row.id)
    .fetch_one(&db)
    .await
    .unwrap();
    let mut locked = db.begin().await.unwrap();
    sqlx::query("SELECT id FROM dataset_uploads WHERE id=$1 FOR UPDATE")
        .bind(row.id)
        .fetch_one(&mut *locked)
        .await
        .unwrap();
    let pool = db.clone();
    let b = segment(&row, 0, 1);
    let waiter = tokio::spawn(async move { plan(&pool, lease, &b, false).await });
    crate::db::test_support::wait_for_lease_expiry(&db, &mut locked, expires).await;
    locked.commit().await.unwrap();
    let error = waiter.await.unwrap().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("authority expired during lock acquisition"),
        "{error:#}"
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn concurrent_generated_ids_converge_before_claim_and_replay(db: PgPool) -> Result<()> {
    let file = tempfile::NamedTempFile::new()?;
    std::fs::write(
        file.path(),
        r#"{"cases":[{"task_type":"classification","input":1}]}"#,
    )?;
    let cancel = CancellationToken::new();
    let limits = FormatLimits::default();
    let load_source = || {
        prepare(
            file.path().to_owned(),
            InputFormat::Json,
            limits.clone(),
            &cancel,
        )
    };
    let id = Uuid::now_v7();
    let binding = "2".repeat(64);
    let first = load_source().await?.identity;
    let second = load_source().await?.identity;
    assert_ne!(first.dataset_id, second.dataset_id);
    let (a, b) = tokio::try_join!(
        register((&db).into(), id, "cases", &binding, &first, &limits, true),
        register((&db).into(), id, "cases", &binding, &second, &limits, true)
    )?;
    assert_eq!(a.identity, b.identity);
    assert!(a.identity.0 == first || a.identity.0 == second);
    let mut retry = load_source().await?;
    begin_prepared(&db, id, "cases", &binding, &mut retry, &cancel).await?;
    assert_eq!(retry.identity, a.identity.0);
    assert_eq!(retry.fields.generated_id, Some(a.identity.dataset_id));
    drop(retry);
    std::fs::write(
        file.path(),
        r#"{"cases":[{"task_type":"classification","input":2}]}"#,
    )?;
    let mut changed = load_source().await?;
    assert!(
        begin_prepared(&db, id, "cases", &binding, &mut changed, &cancel)
            .await
            .is_err()
    );
    assert_eq!(load(&db, id).await?.identity, a.identity);
    Ok(())
}

struct AssetFiles;
impl ingestion::sources::CaseFiles for AssetFiles {
    fn open(&self, path: &str) -> std::io::Result<Box<dyn std::io::Read + Send>> {
        Ok(Box::new(std::io::Cursor::new(path.as_bytes().to_vec())))
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn scoped_asset_split_retains_unselected_packs_across_sibling_groups(
    db: PgPool,
) -> Result<()> {
    let caller = crate::db::scope::UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    let scoped = access::Access::scoped(&db, caller);
    let dataset = Uuid::now_v7();
    let cancel = CancellationToken::new();
    let limits = FormatLimits::default();
    let memory = Memory::default();
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        limits.clone(),
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/split".into(),
    )
    .await?;

    // Fill a leaf, split it by selecting only one new file, then change
    // enough leaves to cross the deferred descriptor bound. Reselect all
    // files to verify every inherited byte range without new reservations.
    for range in [0..1024, 1024..1025, 1025..2304, 0..2304] {
        let reuse = range == (0..2304);
        let cases: Vec<_> = range.map(|i| serde_json::json!({
            "task_type":"generation", "input":{"prompt":"read"},
            "assets":{"input":{"data":{"path":format!("file-{i}"),"media_type":"application/octet-stream"}}}
        })).collect();
        let source = serde_json::json!({"dataset_id":dataset,"cases":cases}).to_string();
        let prepared = ingestion::input::prepare_reader(
            source.as_bytes(),
            Some(Arc::new(AssetFiles)),
            InputFormat::Json,
            limits.clone(),
            None,
            &cancel,
        )
        .await?;
        let row = begin(
            scoped,
            Uuid::now_v7(),
            "cases",
            &"2".repeat(64),
            &prepared.identity,
            &limits,
        )
        .await?;
        let lease = claim(scoped, row.id, false).await?;
        ingestion::ingest(scoped, &store, &row, lease, &prepared, &cancel).await?;
        let inventory =
            crate::db::workflows::run_storage::dataset_inventory(&db, &row, &store).await?;
        let state = memory.0.lock().unwrap();
        let packs = state.objects.keys().filter(|key| key.contains("/packs/"));
        assert!(packs.clone().next().is_some());
        for key in packs {
            assert!(inventory.contains(key), "lost inherited pack {key}");
        }
        if reuse {
            assert!(
                inventory
                    .iter()
                    .all(|key| !key.contains(&row.id.to_string()))
            );
        }
    }
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn interrupted_asset_group_recovers_and_reuses_multiple_index_pages(
    db: PgPool,
) -> Result<()> {
    let dataset = Uuid::now_v7();
    let cases:Vec<_>=(0..1025).map(|i|serde_json::json!({"task_type":"generation","input":{"prompt":"read"},"assets":{"input":{"data":{"path":format!("file-{i}"),"media_type":"application/octet-stream"}}}})).collect();
    let source = serde_json::json!({"dataset_id":dataset,"cases":cases}).to_string();
    let cancel = CancellationToken::new();
    let limits = FormatLimits::default();
    let prepared = ingestion::input::prepare_reader(
        source.as_bytes(),
        Some(Arc::new(AssetFiles)),
        InputFormat::Json,
        limits.clone(),
        None,
        &cancel,
    )
    .await?;
    let memory = Memory::default();
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        limits.clone(),
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/fixture".into(),
    )
    .await?;
    let register = |id| {
        begin(
            &db,
            id,
            "cases",
            "2222222222222222222222222222222222222222222222222222222222222222",
            &prepared.identity,
            &limits,
        )
    };
    let row = register(Uuid::now_v7()).await?;
    memory.0.lock().unwrap().stop_after_pack = true;
    let lease = claim(&db, row.id, false).await?;
    assert!(
        ingestion::ingest(&db, &store, &row, lease, &prepared, &cancel)
            .await
            .is_err()
    );
    assert!(!memory.0.lock().unwrap().stop_after_pack);
    assert!(catalog(&db, row.id).await?.is_none());
    release(&db, lease).await?;
    // Lose the first page receipt after pack acknowledgment, then reclaim
    // the upload again. Neither interruption may expose a partial root.
    memory.0.lock().unwrap().stop_after_asset_page = true;
    let lease = claim(&db, row.id, false).await?;
    assert!(
        ingestion::ingest(&db, &store, &row, lease, &prepared, &cancel)
            .await
            .is_err()
    );
    assert!(!memory.0.lock().unwrap().stop_after_asset_page);
    assert!(catalog(&db, row.id).await?.is_none());
    release(&db, lease).await?;
    let resumed = claim(&db, row.id, false).await?;
    let (result, statements) =
        crate::db::workflows::run_shard_summary::test_support::record_queries(ingestion::ingest(
            &db, &store, &row, resumed, &prepared, &cancel,
        ))
        .await;
    result?;
    // Segment verification renews independently. The catalog pin already
    // renews under lock before the first asset transfer.
    let calls = |sql: &str| statements.iter().filter(|s| *s == sql.trim()).count();
    assert_eq!(
        calls(queries::RENEW_LIVE_UPLOAD),
        calls(queries::LOCK_LIVE_UPLOAD) + 1,
        "unexpected standalone upload renewal"
    );
    // This split fits one reservation each for packs, leaves and root.
    let batches: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM dataset_upload_objects WHERE upload_id=$1 AND kind='assets'",
    )
    .bind(row.id)
    .fetch_one(&db)
    .await?;
    assert!(batches <= 3, "split catalog used {batches} reservations");
    let next = register(Uuid::now_v7()).await?;
    let lease = claim(&db, next.id, false).await?;
    ingestion::ingest(&db, &store, &next, lease, &prepared, &cancel).await?;
    let expected: std::collections::BTreeSet<_> = memory
        .0
        .lock()
        .unwrap()
        .objects
        .keys()
        .filter(|key| key.contains("/assets/"))
        .cloned()
        .collect();
    for publication in [&row, &next] {
        let inventory =
            crate::db::workflows::run_storage::dataset_inventory(&db, publication, &store).await?;
        assert_eq!(inventory, expected);
    }
    let inherited = expected.iter().find(|key| key.contains("/packs/")).unwrap();
    let bytes = memory.0.lock().unwrap().objects.remove(inherited).unwrap();
    assert!(
        crate::db::workflows::run_storage::dataset_inventory(&db, &next, &store)
            .await
            .is_err()
    );
    memory
        .0
        .lock()
        .unwrap()
        .objects
        .insert(inherited.clone(), bytes);
    assert_eq!(
        crate::db::workflows::run_storage::dataset_inventory(&db, &next, &store).await?,
        expected
    );
    let state = memory.0.lock().unwrap();
    assert!(
        state
            .objects
            .keys()
            .filter(|k| k.contains("/pages/"))
            .count()
            > 1
    );
    assert!(
        state
            .creates
            .iter()
            .filter(|(k, _)| k.contains("/assets/"))
            .all(|(k, n)| *n == 1 && k.contains(&row.id.to_string()))
    );
    Ok(())
}

fn asset_batch(row: &Upload) -> Result<Object> {
    let mut batch = ingestion::reference(row, "assets", 0, 0, 1, StorageFormat::AssetPack, b"a")?;
    batch.object_key = row.asset_key(StorageFormat::AssetPack, &batch.reference.digest);
    batch.reference.key.clone_from(&batch.object_key);
    let mut second = batch.reference.0.clone();
    second.digest = blake3::hash(b"b").to_hex().to_string();
    second.key = row.asset_key(second.schema, &second.digest);
    batch.asset_members = Some(Json(vec![second]));
    Ok(batch)
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn fresh_asset_reservation_avoids_slot_read_and_replay_restores_pins(
    db: PgPool,
) -> Result<()> {
    use crate::{
        contracts::case_storage::{
            ProtectionMode,
            StorageVersion,
        },
        db::workflows::run_shard_summary::test_support::record_queries,
    };

    let (row, lease) = fixture(&db).await;
    let batch = asset_batch(&row)?;
    let (result, queries) = record_queries(reserve((&db).into(), lease, &batch, false)).await;
    let mut written = result?;
    assert_eq!(queries.len(), 3, "lock, renew and register: {queries:?}");
    assert!(!written.acknowledged);
    assert_eq!(written.asset_members, batch.asset_members);
    assert_eq!(written.reference, batch.reference);

    // Reclaim the interrupted reservation before acknowledging either file.
    release(&db, lease).await?;
    let next = claim(&db, row.id, false).await?;
    assert!(reserve((&db).into(), lease, &batch, false).await.is_err());
    assert!(!plan(&db, next, &batch, false).await?);
    let pin = |id: &str| {
        Some(StorageVersion {
            binding: row.binding_hash.clone(),
            id: id.into(),
            mode: ProtectionMode::Governance,
            retain_until: 4_102_444_800,
        })
    };
    written.reference.revision = pin("primary");
    written.asset_members.as_mut().unwrap()[0].revision = pin("member");
    acknowledge(&db, next, &written, false).await?;
    let mut changed = batch.clone();
    changed.asset_members = Some(Json(vec![]));
    assert!(reserve((&db).into(), next, &changed, false).await.is_err());
    let mut moved = batch.clone();
    moved.range_start = Some(1);
    moved.range_end = Some(2);
    assert!(reserve((&db).into(), next, &moved, false).await.is_err());
    let mut replaced = batch.clone();
    std::mem::swap(
        &mut replaced.reference.0,
        &mut replaced.asset_members.as_mut().unwrap()[0],
    );
    replaced.object_key.clone_from(&replaced.reference.key);
    assert!(reserve((&db).into(), next, &replaced, false).await.is_err());

    let replay = reserve((&db).into(), next, &batch, false).await?;
    assert!(replay.acknowledged);
    assert_eq!(replay.reference, written.reference);
    assert_eq!(replay.asset_members, written.asset_members);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn abandoned_asset_batch_fences_late_writes_and_competing_cleaners(db: PgPool) -> Result<()> {
    let (row, lease) = fixture(&db).await;
    let memory = Memory::default();
    let cancel = CancellationToken::new();
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        row.limits.0.clone(),
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/fixture".into(),
    )
    .await?;
    let mut batch = asset_batch(&row)?;
    let second = batch.asset_members.as_ref().unwrap()[0].clone();
    let mut foreign = second.clone();
    foreign.key = foreign
        .key
        .replace(&row.id.to_string(), &Uuid::now_v7().to_string());
    batch.asset_members = Some(Json(vec![foreign.clone()]));
    assert!(plan(&db, lease, &batch, false).await.is_err());
    batch.asset_members = Some(Json(vec![second.clone()]));
    assert!(!plan(&db, lease, &batch, false).await?);
    abort(&db, row.id).await?;
    assert!(claim(&db, row.id, true).await.is_err());
    // Simulate delayed completion after revocation, inside the quarantine.
    {
        let mut state = memory.0.lock().unwrap();
        state.objects.insert(batch.object_key.clone(), vec![b'a']);
        state.objects.insert(second.key.clone(), vec![b'b']);
        state.objects.insert(foreign.key.clone(), vec![b'b']);
    }
    assert!(acknowledge(&db, lease, &batch, false).await.is_err());
    sqlx::query("UPDATE dataset_uploads SET cleanup_after=clock_timestamp()-interval '1 second' WHERE id=$1").bind(row.id).execute(&db).await?;
    let cleaner = claim(&db, row.id, true).await?;
    assert!(claim(&db, row.id, true).await.is_err());
    // A storage hold on the first deletion must not advance the ledger.
    memory.0.lock().unwrap().held = Some(second.key.clone());
    assert!(
        ingestion::cleanup(&db, &store, cleaner, 1, &cancel)
            .await
            .is_err()
    );
    let pending = pending_cleanup(&db, row.id, false, 1).await?;
    assert_eq!(pending[0].asset_members, batch.asset_members);
    assert_eq!(memory.0.lock().unwrap().objects.len(), 3);
    memory.0.lock().unwrap().held = None;
    assert!(!ingestion::cleanup(&db, &store, cleaner, 1, &cancel).await?);
    assert_eq!(memory.0.lock().unwrap().objects.len(), 2);
    release(&db, cleaner).await?;
    let replacement = claim(&db, row.id, true).await?;
    assert!(
        ingestion::cleanup(&db, &store, cleaner, 1, &cancel)
            .await
            .is_err()
    );
    assert!(ingestion::cleanup(&db, &store, replacement, 1, &cancel).await?);
    let state = memory.0.lock().unwrap();
    assert_eq!(state.objects.len(), 1);
    assert!(state.objects.contains_key(&foreign.key));
    Ok(())
}

/// Exercise the signed publication fixture through the real upload ledger.
/// Lose an asset acknowledgement, withdraw the source, then retry and
/// clean up a separate upload that shared the finalized publication's pages.
#[cfg(feature = "evaluator-abi-fixtures")]
pub(crate) async fn verify_bundled_import(
    db: &PgPool,
    prepared: &ingestion::input::Prepared,
    evaluator: Uuid,
) -> Result<()> {
    // The second policy read cannot refresh a repeatable-read snapshot.
    let mut stale = db.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *stale)
        .await?;
    let checked = guard_sources(&mut stale, &prepared.fields.files).await;
    stale.rollback().await?;
    assert!(
        checked.is_err(),
        "authorized bundled sources under repeatable read"
    );

    let cancel = CancellationToken::new();
    let memory = Memory::default();
    let store = Store::connect(
        memory.clone(),
        "cases".into(),
        prepared.limits.clone(),
        Resources::standard(),
        Budget::standard(),
        &cancel,
        "capability-probes/fixture".into(),
    )
    .await?;
    const BINDING: &str = "2222222222222222222222222222222222222222222222222222222222222222";
    let register = |id| {
        begin(
            db,
            id,
            "cases",
            BINDING,
            &prepared.identity,
            &prepared.limits,
        )
    };
    let row = register(Uuid::now_v7()).await?;
    let mut changed = prepared.identity.clone();
    changed.files_hash = Some("0".repeat(64));
    assert!(
        begin(db, row.id, "cases", BINDING, &changed, &prepared.limits)
            .await
            .is_err()
    );
    let lease = claim(db, row.id, false).await?;
    memory.0.lock().unwrap().stop_after_pack = true;
    assert!(
        ingestion::ingest(db, &store, &row, lease, prepared, &cancel)
            .await
            .is_err()
    );
    assert!(!memory.0.lock().unwrap().stop_after_pack);
    release(db, lease).await?;
    assert!(catalog(db, row.id).await?.is_none());
    sqlx::query("UPDATE evaluators SET state='disabled' WHERE id=$1")
        .bind(evaluator)
        .execute(db)
        .await?;
    let lease = claim(db, row.id, false).await?;
    let error = ingestion::ingest(db, &store, &row, lease, prepared, &cancel)
        .await
        .unwrap_err();
    assert!(
        format!("{error:#}").contains("unavailable bundled"),
        "{error:#}"
    );
    assert!(catalog(db, row.id).await?.is_none());
    release(db, lease).await?;
    sqlx::query("UPDATE evaluators SET state='active' WHERE id=$1")
        .bind(evaluator)
        .execute(db)
        .await?;
    let lease = claim(db, row.id, false).await?;
    let catalog = ingestion::ingest(db, &store, &row, lease, prepared, &cancel).await?;
    let stored = load(db, row.id).await?;
    let retained = memory.0.lock().unwrap().objects.clone();
    let abandoned = register(Uuid::now_v7()).await?;
    let lease = claim(db, abandoned.id, false).await?;
    sqlx::query("UPDATE evaluators SET state='disabled' WHERE id=$1")
        .bind(evaluator)
        .execute(db)
        .await?;
    assert!(
        ingestion::ingest(db, &store, &abandoned, lease, prepared, &cancel)
            .await
            .is_err()
    );
    abort(db, abandoned.id).await?;
    sqlx::query("UPDATE dataset_uploads SET cleanup_after=now()-interval '1 second' WHERE id=$1")
        .bind(abandoned.id)
        .execute(db)
        .await?;
    let cleaner = claim(db, abandoned.id, true).await?;
    let mut done = false;
    for _ in 0..20 {
        done = ingestion::cleanup(db, &store, cleaner, 16, &cancel).await?;
        if done {
            break;
        }
    }
    assert!(done);
    let reader = ingestion::reader::Reader {
        upload: &stored,
        store: &store,
        cancel: &cancel,
        planning: None,
    };
    let (_, fields, _) = reader.open(&catalog.manifest).await?;
    assert_eq!(fields.files, prepared.fields.files);
    assert!(
        !crate::db::workflows::run_storage::dataset_inventory(db, &stored, &store)
            .await?
            .is_empty()
    );
    {
        let state = memory.0.lock().unwrap();
        assert!(
            retained
                .iter()
                .all(|(key, v)| state.objects.get(key) == Some(v))
        );
    }
    sqlx::query("UPDATE evaluators SET state='active' WHERE id=$1")
        .bind(evaluator)
        .execute(db)
        .await?;
    Ok(())
}
