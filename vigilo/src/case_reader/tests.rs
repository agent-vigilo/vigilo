//! Service-free worker input verification with deterministic in-memory objects.
use std::{
    collections::BTreeMap,
    sync::Mutex,
    time::Duration,
};

use serde_json::json;

use super::*;
use crate::blob_storage::{
    Download,
    ErrorKind,
    Resources,
    StorageError,
    Store,
    Transport,
};

mod pinned;
mod saturation;

type GetLog = Arc<Mutex<Vec<(StorageFormat, u64)>>>;

#[derive(Clone, Default)]
struct Memory(
    Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    GetLog,
    Option<Arc<saturation::Gate>>,
);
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
        _: Duration,
    ) -> std::result::Result<Option<crate::contracts::case_storage::StorageVersion>, StorageError>
    {
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|_| error(ErrorKind::Local))?;
        let mut files = self.0.lock().unwrap();
        if files.contains_key(&r.key) {
            return Err(error(ErrorKind::Conflict));
        }
        files.insert(r.key.clone(), bytes);
        Ok(None)
    }
    async fn get(&self, r: &ObjectRef, _: Duration) -> std::result::Result<Download, StorageError> {
        if r.schema == StorageFormat::AssetPack
            && let Some(gate) = &self.2
        {
            gate.enter().await;
        }
        let bytes = self
            .0
            .lock()
            .unwrap()
            .get(&r.key)
            .cloned()
            .ok_or_else(|| error(ErrorKind::Missing))?;
        self.1.lock().unwrap().push((r.schema, bytes.len() as u64));
        Ok(Download {
            length: bytes.len() as u64,
            revision: None,
            reader: Box::new(std::io::Cursor::new(bytes)),
        })
    }
    async fn range(
        &self,
        r: &ObjectRef,
        offset: u64,
        length: u64,
        _: Duration,
    ) -> std::result::Result<Download, StorageError> {
        let objects = self.0.lock().unwrap();
        let object = objects
            .get(&r.key)
            .ok_or_else(|| error(ErrorKind::Missing))?;
        let bytes = object
            .get(offset as usize..(offset + length) as usize)
            .ok_or_else(|| error(ErrorKind::Corrupt))?;
        self.1.lock().unwrap().push((r.schema, length));
        Ok(Download {
            length,
            revision: None,
            reader: Box::new(std::io::Cursor::new(bytes.to_vec())),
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
        self.0.lock().unwrap().remove(key);
        Ok(())
    }
}
struct Fixture {
    reader: RunReader,
    chunks: Vec<ClaimedChunk>,
    memory: Memory,
    root: ObjectRef,
    segment: ObjectRef,
}
fn put(memory: &Memory, limits: &FormatLimits, kind: StorageFormat, bytes: Vec<u8>) -> ObjectRef {
    let key = format!("files/{}", blake3::hash(&bytes).to_hex());
    let r = ObjectRef::for_bytes("cases".into(), key, kind, &bytes, limits).unwrap();
    memory.0.lock().unwrap().insert(r.key.clone(), bytes);
    r
}
fn metadata<T: StorageDocument>(memory: &Memory, limits: &FormatLimits, value: &T) -> ObjectRef {
    put(memory, limits, T::SCHEMA, encode(value, limits).unwrap())
}
impl Fixture {
    async fn new() -> Self {
        Self::with_shape(101, 128, 0).await
    }
    async fn with_shape(count: usize, segment_cases: usize, padding: usize) -> Self {
        let limits = FormatLimits {
            segment: SegmentLimits {
                max_cases: segment_cases,
                ..Default::default()
            },
            ..Default::default()
        };
        Self::with_limits(count, padding, limits).await
    }
    async fn with_limits(count: usize, padding: usize, limits: FormatLimits) -> Self {
        Self::build(count, padding, limits, Memory::default(), None).await
    }
    async fn build(
        count: usize,
        padding: usize,
        limits: FormatLimits,
        memory: Memory,
        media: Option<pinned::Version<'_>>,
    ) -> Self {
        let segment_cases = limits.segment.max_cases;
        let cancel = CancellationToken::new();
        let store: Arc<dyn BlobStorage> = Arc::new(
            Store::connect(
                memory.clone(),
                "cases".into(),
                limits.clone(),
                memory
                    .2
                    .as_ref()
                    .map_or_else(Resources::standard, |gate| gate.resources.clone()),
                Budget::standard(),
                &cancel,
                "capability-probes/test".into(),
            )
            .await
            .unwrap(),
        );
        let run = media.as_ref().map_or(Uuid::from_u128(1), |m| m.run);
        let dataset_id = Uuid::from_u128(2);
        let dataset_version_id = media.as_ref().map_or(Uuid::from_u128(3), |m| m.version);
        let mut records=(0..count as u128).map(|n|{
            let source=json!({"id":Uuid::from_u128(n+10),"task_type":"classification","input":{"text":format!("case {n}{}", "x".repeat(padding))},"expected":null,"context":null,"tags":["zeta","release","alpha","release"],"metadata":{"position":n}});
            let typed=serde_json::from_value(source.clone()).unwrap();
            CaseRecord{bindings:vec![],generated_id:None,case_ordinal:n as i32,case_hash:identity::case_hash(&typed).unwrap(),source}
        }).collect::<Vec<_>>();
        let asset_root = media
            .as_ref()
            .map(|m| m.install(&memory, &limits, &mut records[0]));
        let mut entries = Vec::new();
        for records in records.chunks(segment_cases) {
            let start = records.first().unwrap().case_ordinal;
            let end = records.last().unwrap().case_ordinal + 1;
            let object = put(
                &memory,
                &limits,
                StorageFormat::CaseSegment,
                encode_segment(
                    &CaseSegmentHeader {
                        schema: StorageFormat::CaseSegment,
                        dataset_id,
                        ordinal_start: start,
                        ordinal_end: end,
                    },
                    records,
                    &limits,
                )
                .unwrap(),
            );
            entries.push(IndexEntry {
                range_start: start,
                range_end: end,
                object,
            });
        }
        let segment = entries[0].object.clone();
        let segments = metadata(
            &memory,
            &limits,
            &IndexPage {
                schema: StorageFormat::OrdinalIndex,
                kind: IndexKind::DatasetSegments,
                level: 0,
                range_start: 0,
                range_end: count as i32,
                entries,
            },
        );
        let fields = metadata(
            &memory,
            &limits,
            &DatasetSourceFields {
                schema: StorageFormat::DatasetSourceFields,
                cases_present: true,
                generated_id: None,
                files: vec![],
                fields: json!({"dataset_id":dataset_id}),
            },
        );
        let dataset = DatasetManifest {
            asset_root,
            schema: StorageFormat::DatasetManifest,
            dataset_id,
            dataset_version: None,
            dataset_version_id,
            dataset_hash: "0".repeat(64),
            identity_scheme: IdentityScheme::DatasetJson,
            case_count: count as i32,
            segment_limits: limits.segment,
            source_fields: fields,
            segments: IndexDescriptor {
                level: 0,
                range_start: 0,
                range_end: count as i32,
                object: segments,
            },
        };
        let mut dataset_ref = metadata(&memory, &limits, &dataset);
        if let Some(m) = &media {
            m.pin_manifest(&memory, &mut dataset_ref);
        }
        let mut chunks = Vec::new();
        let mut plans = Vec::new();
        for (index, start) in (0..count as i32).step_by(100).enumerate() {
            let end = (start + 100).min(count as i32);
            let id = Uuid::from_u128(index as u128 + 1000);
            let shard = index as i16;
            let mut hash = blake3::Hasher::new();
            hash.update(b"vigilo/run-shard-cases/v1");
            for record in &records[start as usize..end as usize] {
                case_projection::update_projection_hash(
                    &mut hash,
                    &RunShardCaseDraft {
                        run_id: run,
                        run_shard: shard,
                        dataset_version_id,
                        case_id: record.validate().unwrap().id,
                        case_ordinal: record.case_ordinal,
                        case_hash: record.case_hash.clone(),
                    },
                );
            }
            plans.push(crate::contracts::case_storage::RunChunk {
                chunk_index: index as i32,
                chunk_id: id,
                run_shard: shard,
                ordinal_start: start,
                ordinal_end: end,
                profile_group_id: "default".into(),
                case_projection_hash: hash.finalize().to_hex().to_string(),
            });
            chunks.push(ClaimedChunk {
                tenant_id: uuid::Uuid::nil(),
                execution_control: crate::operations::ExecutionControl::Enabled,
                write_epoch: 1,
                id,
                run_id: run,
                run_shard: shard,
                dataset_version_id,
                profile_group_id: "default".into(),
                ordinal_start: start,
                ordinal_end: end,
                status: "leased".into(),
                lease_token: Some(Uuid::nil()),
                leased_until: None,
                created_at: chrono::DateTime::UNIX_EPOCH,
                updated_at: chrono::DateTime::UNIX_EPOCH,
            });
        }
        let chunk_file = metadata(
            &memory,
            &limits,
            &RunChunkPage {
                schema: StorageFormat::RunChunks,
                run_id: run,
                chunk_index_start: 0,
                chunk_index_end: chunks.len() as i32,
                chunks: plans,
            },
        );
        let index = metadata(
            &memory,
            &limits,
            &IndexPage {
                schema: StorageFormat::OrdinalIndex,
                kind: IndexKind::RunChunks,
                level: 0,
                range_start: 0,
                range_end: chunks.len() as i32,
                entries: vec![IndexEntry {
                    range_start: 0,
                    range_end: chunks.len() as i32,
                    object: chunk_file,
                }],
            },
        );
        let profile: serde_json::Value =
            serde_yaml::from_str(crate::contracts::run::PROFILE_FIXTURE).unwrap();
        let execution =
            crate::contracts::evaluator_abi::EvaluatorExecutionPlan::new("1".repeat(64), vec![]);
        let profile_hash =
            identity::hash_serialized_json(&identity::canonical_json(&profile)).unwrap();
        let configuration = RunConfiguration {
            schema: StorageFormat::RunConfiguration,
            snapshot: json!({"profile":profile,"agent":profile["agent"],"dataset_ref":{"dataset_id":dataset_id,"dataset_version":null,"dataset_version_id":dataset_version_id,"dataset_hash":dataset.dataset_hash,"case_count":count},"dataset_version_id":dataset_version_id,"profile_version_id":"fixture/1","profile_hash":profile_hash,"dataset_hash":dataset.dataset_hash,"aggregation_policy_hash":execution.aggregation_policy_hash,"execution_plan_hash":execution.hash().unwrap(),"execution_plan":execution,"staged_evaluators":{},"chunk_size":100,"executability":{"expected_execution_count":count,"expected_evaluator_execution_count":count,"unique_evaluator_ref_count":1,"runnable_evaluator_ref_count":1}}),
        };
        let config = metadata(&memory, &limits, &configuration);
        let manifest = RunPlanManifest {
            schema: StorageFormat::RunPlanManifest,
            run_id: run,
            dataset: dataset_ref,
            profile_hash,
            aggregation_policy_hash: execution.aggregation_policy_hash.clone(),
            execution_plan_hash: execution.hash().unwrap(),
            configuration: config,
            chunk_count: chunks.len() as i32,
            chunks: IndexDescriptor {
                level: 0,
                range_start: 0,
                range_end: chunks.len() as i32,
                object: index,
            },
            shards: (0..chunks.len() as i16)
                .map(|n| RunPlanShard {
                    run_shard: n,
                    case_count: (count as i32 - i32::from(n) * 100).min(100),
                    chunk_count: 1,
                    planned_chunk_hash: "2".repeat(64),
                    gate_counts: GateCountDescriptor {
                        first: None,
                        page_count: 0,
                        entry_count: 0,
                    },
                })
                .collect(),
        };
        let root = metadata(&memory, &limits, &manifest);
        let reader = RunReader::open_cached(
            store,
            &root,
            limits,
            run,
            &cancel,
            Arc::new(ReadCache::default()),
            media.map_or_else(|| "fixture-owner".into(), |_| pinned::binding()),
        )
        .await
        .unwrap();
        Self {
            reader,
            chunks,
            memory,
            root,
            segment,
        }
    }
}
#[tokio::test]
async fn assigned_ranges_preserve_order_nulls_and_metadata_across_file_boundaries() {
    let f = Fixture::new().await;
    for (i, chunk) in f.chunks.iter().enumerate() {
        let cases = f
            .reader
            .cases(chunk, &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(cases.len(), if i == 0 { 100 } else { 1 });
        for (offset, c) in cases.iter().enumerate() {
            assert_eq!(c.case_ordinal, chunk.ordinal_start + offset as i32);
            assert_eq!(c.metadata["position"], c.case_ordinal);
            assert!(c.expected_output.is_null() && c.context_payload.is_null());
            assert_eq!(c.tags, json!(["alpha", "release", "release", "zeta"]));
        }
    }
}
#[tokio::test]
async fn changed_claim_missing_corrupt_and_cancelled_objects_fail_closed() {
    let f = Fixture::new().await;
    for field in 0..5 {
        let mut chunk = f.chunks[0].clone();
        match field {
            0 => chunk.id = Uuid::nil(),
            1 => chunk.run_id = Uuid::nil(),
            2 => chunk.dataset_version_id = Uuid::nil(),
            3 => chunk.ordinal_end = 99,
            _ => chunk.run_shard = 7,
        }
        assert!(
            f.reader
                .cases(&chunk, &CancellationToken::new())
                .await
                .is_err()
        );
    }
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(f.reader.cases(&f.chunks[0], &cancelled).await.is_err());
    let original = f.memory.0.lock().unwrap().remove(&f.segment.key).unwrap();
    assert!(
        f.reader
            .cases(&f.chunks[0], &CancellationToken::new())
            .await
            .is_err()
    );
    let mut changed = original;
    changed[0] ^= 1;
    f.memory
        .0
        .lock()
        .unwrap()
        .insert(f.segment.key.clone(), changed);
    assert!(
        f.reader
            .cases(&f.chunks[0], &CancellationToken::new())
            .await
            .is_err()
    );
    assert!(
        RunReader::open(
            f.reader.store.clone(),
            &f.root,
            f.reader.limits.clone(),
            Uuid::nil(),
            &CancellationToken::new()
        )
        .await
        .is_err()
    );
}
#[tokio::test]
async fn an_unrequested_invalid_tail_rejects_the_whole_case_file() {
    let mut f = Fixture::new().await;
    let original = f.memory.0.lock().unwrap().remove(&f.segment.key).unwrap();
    let mut lines = String::from_utf8(original)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let mut tail: serde_json::Value = serde_json::from_str(lines.last().unwrap()).unwrap();
    tail["case_ordinal"] = json!(999);
    *lines.last_mut().unwrap() = serde_json::to_string(&identity::canonical_json(&tail)).unwrap();
    let segment = put(
        &f.memory,
        &f.reader.limits,
        StorageFormat::CaseSegment,
        format!("{}\n", lines.join("\n")).into_bytes(),
    );
    let index = metadata(
        &f.memory,
        &f.reader.limits,
        &IndexPage {
            schema: StorageFormat::OrdinalIndex,
            kind: IndexKind::DatasetSegments,
            level: 0,
            range_start: 0,
            range_end: 101,
            entries: vec![IndexEntry {
                range_start: 0,
                range_end: 101,
                object: segment,
            }],
        },
    );
    f.reader.dataset.segments.object = index;
    let mut first_reads = None;
    for _ in 0..2 {
        assert!(
            f.reader
                .cases(&f.chunks[0], &CancellationToken::new())
                .await
                .unwrap_err()
                .to_string()
                .contains("ordinal")
        );
        let reads = f.memory.1.lock().unwrap().len();
        if let Some(first) = first_reads {
            assert_eq!(
                reads, first,
                "invalid tail must also be rejected on a cache hit"
            );
        }
        first_reads = Some(reads);
    }
}

#[tokio::test]
async fn memory_budget_falls_back_to_verified_segment_rereads_without_losing_cases() {
    let mut f = Fixture::new().await;
    f.reader.limits.resident_segments = 1;
    f.reader.limits.resident_segment_bytes = f.reader.limits.segment.max_bytes;
    for chunk in &f.chunks {
        let mut prepared = f
            .reader
            .prepare(chunk, &CancellationToken::new())
            .await
            .unwrap();
        assert!(prepared.cached.is_none());
        let cases = prepared
            .next(&CancellationToken::new())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            cases.len(),
            (chunk.ordinal_end - chunk.ordinal_start) as usize
        );
        assert!(
            prepared
                .next(&CancellationToken::new())
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn incorrect_shard_distribution_is_rejected_before_admission() {
    let f = Fixture::new().await;
    let mut manifest = f.reader.manifest.clone();
    manifest.shards[0].case_count = 1;
    manifest.shards[1].case_count = 100;
    let changed = metadata(&f.memory, &f.reader.limits, &manifest);
    let error = RunReader::open(
        f.reader.store.clone(),
        &changed,
        f.reader.limits.clone(),
        manifest.run_id,
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("shard totals"));
}

/// Counts every root, index and payload download through the real input reader,
/// including a retry. Each shard context opens its own reader, as workers do.
#[tokio::test]
async fn worker_input_traffic_observations() {
    for (name, count, segment_cases, padding, segment_bytes) in [
        ("aligned", 400, 100, 1024, 8 * 1024 * 1024),
        ("smaller_files", 400, 64, 1024, 8 * 1024 * 1024),
        ("larger_files", 400, 250, 1024, 8 * 1024 * 1024),
        ("reread", 200, 4, 4096, 24 * 1024),
        ("oversize_uncached", 200, 100, 12 * 1024, 8 * 1024 * 1024),
    ] {
        let mut limits = FormatLimits::default();
        limits.segment.max_cases = segment_cases;
        limits.segment.max_bytes = segment_bytes;
        limits.resident_segment_bytes = segment_bytes * limits.resident_segments;
        let f = Fixture::with_limits(count, padding, limits).await;
        let cache = Arc::new(ReadCache::default());
        let mut observations = Vec::new();
        for cached in [false, true] {
            f.memory.1.lock().unwrap().clear();
            let mut readers = Vec::new();
            for chunk in &f.chunks {
                let reader = if cached {
                    RunReader::open_cached(
                        f.reader.store.clone(),
                        &f.root,
                        f.reader.limits.clone(),
                        chunk.run_id,
                        &CancellationToken::new(),
                        cache.clone(),
                        "fixture-owner".into(),
                    )
                    .await
                    .unwrap()
                } else {
                    RunReader::open(
                        f.reader.store.clone(),
                        &f.root,
                        f.reader.limits.clone(),
                        chunk.run_id,
                        &CancellationToken::new(),
                    )
                    .await
                    .unwrap()
                };
                assert_cases(&reader, chunk).await;
                readers.push(reader);
            }
            assert_cases(&readers[0], &f.chunks[0]).await;
            let traffic = f.memory.1.lock().unwrap();
            let payload = traffic
                .iter()
                .filter(|(kind, _)| *kind == StorageFormat::CaseSegment)
                .collect::<Vec<_>>();
            let bytes = traffic.iter().map(|(_, n)| n).sum::<u64>();
            observations.push((traffic.len(), bytes));
            println!(
                "worker_input_traffic={}",
                json!({"scenario":name,"cases":count,
                "retry_chunks":1,"gets":traffic.len(),"get_bytes":bytes,
                "payload_gets":payload.len(),"payload_bytes":payload.iter().map(|(_,n)|n).sum::<u64>(),
                "mode":if cached {"cached"} else {"uncached"}})
            );
            if cached {
                let expected_payload = if name == "oversize_uncached" {
                    3
                } else {
                    count.div_ceil(segment_cases)
                };
                assert_eq!(payload.len(), expected_payload);
                assert_eq!(traffic.len(), expected_payload + 6);
            }
        }
        assert!(observations[1].0 < observations[0].0);
        assert!(observations[1].1 < observations[0].1);
    }
}
async fn assert_cases(reader: &RunReader, chunk: &ClaimedChunk) {
    let cases = reader
        .cases(chunk, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        cases.len(),
        (chunk.ordinal_end - chunk.ordinal_start) as usize
    );
    for (offset, case) in cases.iter().enumerate() {
        let ordinal = chunk.ordinal_start + offset as i32;
        assert_eq!(case.case_id, Uuid::from_u128(ordinal as u128 + 10));
        assert_eq!(case.case_ordinal, ordinal);
        assert_eq!(case.metadata["position"], ordinal);
        assert_eq!(case.tags, json!(["alpha", "release", "release", "zeta"]));
        assert!(case.expected_output.is_null() && case.context_payload.is_null());
    }
}
#[tokio::test]
async fn retry_reuses_complete_verified_files_without_remote_reads() {
    let f = Fixture::new().await;
    assert_cases(&f.reader, &f.chunks[0]).await;
    f.memory.1.lock().unwrap().clear();
    assert_cases(&f.reader, &f.chunks[0]).await;
    assert_eq!(
        f.memory.1.lock().unwrap().len(),
        0,
        "retry should reuse verified immutable bytes"
    );
}

#[path = "tests/cache.rs"]
mod cache_tests;

/// Prepare one pinned selection through the worker. Keep the transport log
/// alive so guest reads can be checked against the post-preparation baseline.
#[cfg(feature = "evaluator-abi-fixtures")]
pub(crate) async fn capacity_grants(
    size: usize,
    requirements: &[vigilo::response::AssetRequirement],
) -> Result<(
    Vec<crate::contracts::evaluator::Asset>,
    impl Fn() -> usize + use<>,
)> {
    let memory = Memory::default();
    let limits = FormatLimits {
        assets: crate::contracts::case_storage::assets::AssetLimits::MAX,
        ..Default::default()
    };
    let f = Fixture::build(
        1,
        0,
        limits,
        memory.clone(),
        Some(pinned::Version {
            run: Uuid::from_u128(10),
            version: Uuid::from_u128(11),
            payload: pinned::Payload::Capacity(size),
        }),
    )
    .await;
    let assets = pinned::pinned(&f).await?;
    let selected = requirements
        .iter()
        .map(|r| (r.role.as_str(), r.name.as_str()))
        .collect::<Vec<_>>();
    let log = memory.1;
    log.lock().unwrap().clear();
    let prepared = assets.prepare(&selected, &CancellationToken::new()).await?;
    let grants = prepared.for_evaluator(requirements)?;
    {
        let gets = log.lock().unwrap();
        assert_eq!(
            gets.iter()
                .filter(|(s, _)| *s == StorageFormat::AssetIndex)
                .count(),
            1
        );
        let payloads = gets.iter().filter(|(s, _)| *s == StorageFormat::AssetPack);
        assert_eq!(payloads.clone().count(), 48);
        assert_eq!(payloads.map(|(_, len)| len).sum::<u64>(), 4 * size as u64);
    }
    Ok((grants, move || log.lock().unwrap().len()))
}

/// Use the same verified packed or file-backed reference as worker scoring.
#[cfg(feature = "evaluator-abi-fixtures")]
pub(crate) async fn image_reference(
    media: &str,
    body: &[u8],
    requirements: &[vigilo::response::AssetRequirement],
) -> Result<Vec<crate::contracts::evaluator::Asset>> {
    let f = Fixture::build(
        1,
        0,
        FormatLimits {
            assets: crate::contracts::case_storage::assets::AssetLimits::MAX,
            ..Default::default()
        },
        Memory::default(),
        Some(pinned::Version {
            run: Uuid::from_u128(10),
            version: Uuid::from_u128(11),
            payload: pinned::Payload::Reference(body, media),
        }),
    )
    .await;
    pinned::pinned(&f)
        .await?
        .prepare(&[("expected", "reference")], &CancellationToken::new())
        .await?
        .for_evaluator(requirements)
}
