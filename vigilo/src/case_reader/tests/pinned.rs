//! Drive worker chunk verification through pinned publications sharing one store.
//! The same case ID and source path have different content in the two versions.
use tokio::io::AsyncReadExt;

use super::*;
use crate::contracts::case_storage::{
    asset_catalog::{
        Location,
        Page,
        SMALL,
    },
    assets::{
        self,
        Fingerprint,
    },
};

pub(super) enum Payload<'a> {
    Shared(&'a [u8]),
    FourFiles(usize),
    #[cfg(feature = "evaluator-abi-fixtures")]
    Capacity(usize),
    #[cfg(feature = "evaluator-abi-fixtures")]
    Reference(&'a [u8], &'a str),
}

pub(super) struct Version<'a> {
    pub run: Uuid,
    pub version: Uuid,
    pub(super) payload: Payload<'a>,
}
pub(super) fn binding() -> String {
    "2".repeat(64)
}
fn dataset() -> String {
    format!(
        "tenants/{}/storage/{}/datasets/{}",
        Uuid::nil(),
        binding(),
        Uuid::from_u128(2)
    )
}
fn rename(memory: &Memory, r: &mut ObjectRef, key: String) {
    let mut objects = memory.0.lock().unwrap();
    let bytes = objects.remove(&r.key).unwrap();
    r.key = key;
    objects.insert(r.key.clone(), bytes);
}
impl Version<'_> {
    pub(super) fn pin_manifest(&self, memory: &Memory, r: &mut ObjectRef) {
        let key = format!(
            "{}/versions/{}/publications/{}/manifest/0/0-1/{}",
            dataset(),
            self.version,
            self.run,
            r.digest
        );
        rename(memory, r, key);
    }
    pub(super) fn install(
        &self,
        memory: &Memory,
        limits: &FormatLimits,
        record: &mut CaseRecord,
    ) -> ObjectRef {
        let create = |kind, bytes| {
            let mut r = put(memory, limits, kind, bytes);
            let folder = if kind == StorageFormat::AssetPack {
                "packs"
            } else {
                "pages"
            };
            let key = format!("{}/assets/{}/{folder}/{}", dataset(), self.run, r.digest);
            rename(memory, &mut r, key);
            r
        };
        let body = match self.payload {
            Payload::Shared(body) => body,
            #[cfg(feature = "evaluator-abi-fixtures")]
            Payload::Reference(body, _) => body,
            #[cfg(feature = "evaluator-abi-fixtures")]
            Payload::Capacity(size) => {
                // Fill exactly four file equivalents. The last large member
                // leaves one byte for each of the 44 packed members.
                let pack = create(StorageFormat::AssetPack, (4..48).collect());
                let mut entries = BTreeMap::new();
                let mut hashes = BTreeMap::new();
                for i in 0..48u8 {
                    let role = ["input", "context", "expected"][usize::from(i / 16)];
                    let name = format!("file{}", i % 16);
                    let path = format!("{i}.bin");
                    record.source["assets"][role][&name] =
                        json!({"path":path,"media_type":"application/octet-stream"});
                    let (digest, loc) = if i < 4 {
                        let length = if i == 3 { size - 44 } else { size };
                        let object = create(StorageFormat::AssetPack, vec![i; length]);
                        (
                            object.digest.clone(),
                            Location {
                                object,
                                offset: 0,
                                length: length as u64,
                            },
                        )
                    } else {
                        (
                            blake3::hash(&[i]).to_hex().to_string(),
                            Location {
                                object: pack.clone(),
                                offset: u64::from(i - 4),
                                length: 1,
                            },
                        )
                    };
                    hashes.insert(path, (digest.clone(), loc.length));
                    entries.insert(digest, loc);
                }
                record.bindings = assets::resolve(&record.source, limits.assets, |path, _| {
                    let (hash, len) = &hashes[path];
                    Ok(Fingerprint {
                        blake3: hash.clone(),
                        byte_length: *len,
                    })
                })
                .unwrap();
                return create(
                    StorageFormat::AssetIndex,
                    serde_json::to_vec(&Page::Leaf(entries)).unwrap(),
                );
            }
            Payload::FourFiles(size) => {
                let mut entries = BTreeMap::new();
                let mut hashes = BTreeMap::new();
                for (i, name) in ["a", "b", "c", "d"].iter().enumerate() {
                    let object = create(StorageFormat::AssetPack, vec![i as u8; size]);
                    record.source["assets"]["input"][*name] =
                        json!({"path":name,"media_type":"application/octet-stream"});
                    hashes.insert(*name, object.digest.clone());
                    entries.insert(
                        object.digest.clone(),
                        Location {
                            object,
                            offset: 0,
                            length: size as u64,
                        },
                    );
                }
                record.bindings = assets::resolve(&record.source, limits.assets, |path, _| {
                    Ok(Fingerprint {
                        blake3: hashes[path].clone(),
                        byte_length: size as u64,
                    })
                })
                .unwrap();
                return create(
                    StorageFormat::AssetIndex,
                    serde_json::to_vec(&Page::Leaf(entries)).unwrap(),
                );
            }
        };
        let digest = blake3::hash(body).to_hex().to_string();
        let length = body.len() as u64;
        let (pack, offset) = if length <= SMALL {
            ([b"private".as_slice(), body, b"sibling"].concat(), 7)
        } else {
            (body.to_vec(), 0)
        };
        let object = create(StorageFormat::AssetPack, pack);
        let declaration = json!({"path":"same.bin","media_type":"application/octet-stream"});
        record.source["assets"] =
            json!({"input":{"sample":declaration},"expected":{"answer":declaration}});
        #[cfg(feature = "evaluator-abi-fixtures")]
        if let Payload::Reference(_, media) = self.payload {
            record.source["assets"] =
                json!({"expected":{"reference":{"path":"reference.bin","media_type":media}}});
        }
        record.bindings = assets::resolve(&record.source, limits.assets, |_, _| {
            Ok(Fingerprint {
                blake3: digest.clone(),
                byte_length: length,
            })
        })
        .unwrap();
        let leaf = Page::Leaf(BTreeMap::from([(
            digest.clone(),
            Location {
                object,
                offset,
                length,
            },
        )]));
        let child = create(
            StorageFormat::AssetIndex,
            serde_json::to_vec(&leaf).unwrap(),
        );
        let branch = Page::Branch(BTreeMap::from([(digest[..1].into(), child)]));
        create(
            StorageFormat::AssetIndex,
            serde_json::to_vec(&branch).unwrap(),
        )
    }
}
async fn fixture(memory: &Memory, n: u128, body: &[u8]) -> Fixture {
    Fixture::build(
        1,
        0,
        FormatLimits::default(),
        memory.clone(),
        Some(Version {
            run: Uuid::from_u128(n),
            version: Uuid::from_u128(n + 1),
            payload: Payload::Shared(body),
        }),
    )
    .await
}
pub(super) async fn pinned(f: &Fixture) -> Result<media::Pinned> {
    let mut rows = f
        .reader
        .cases(&f.chunks[0], &CancellationToken::new())
        .await?;
    Ok(rows.pop().unwrap().assets.unwrap())
}
const INPUT: (&str, &str) = ("input", "sample");
const EXPECTED: (&str, &str) = ("expected", "answer");
#[tokio::test]
async fn same_path_replays_original_ranges_and_separate_role_grants() -> Result<()> {
    let memory = Memory::default();
    let first = fixture(&memory, 10, b"first").await;
    let second = fixture(&memory, 20, b"changed").await;
    let cancel = CancellationToken::new();
    for (f, expected) in [
        (&second, b"changed".as_slice()),
        (&first, b"first"),
        (&first, b"first"),
    ] {
        let assets = pinned(f).await?;
        memory.1.lock().unwrap().clear();
        assert!(
            assets
                .prepare(&[("input", "answer")], &cancel)
                .await
                .is_err()
        );
        assert!(assets.prepare(&[INPUT, INPUT], &cancel).await.is_err());
        assert!(memory.1.lock().unwrap().is_empty());
        let prepared = assets.prepare(&[INPUT], &cancel).await?;
        assert!(prepared.reader("expected", "answer").await.is_err());
        for _ in 0..2 {
            let (binding, mut reader) = prepared.reader("input", "sample").await?;
            assert_eq!(binding.media_type, "application/octet-stream");
            let mut bytes = vec![];
            reader.read_to_end(&mut bytes).await?;
            assert_eq!(bytes, expected);
        }
        let log = memory.1.lock().unwrap();
        let reads: Vec<_> = log
            .iter()
            .copied()
            .filter(|(kind, _)| *kind == StorageFormat::AssetPack)
            .collect();
        assert_eq!(reads, [(StorageFormat::AssetPack, expected.len() as u64)]);
    }
    Ok(())
}
#[tokio::test]
async fn standalone_spool_is_shared_only_within_one_attempt() -> Result<()> {
    let memory = Memory::default();
    let bytes = vec![7; SMALL as usize + 1];
    let f = fixture(&memory, 10, &bytes).await;
    let assets = pinned(&f).await?;
    let cancel = CancellationToken::new();
    let prepared = assets.prepare(&[INPUT, EXPECTED], &cancel).await?;
    assert_eq!(
        memory
            .1
            .lock()
            .unwrap()
            .iter()
            .filter(|(kind, _)| *kind == StorageFormat::AssetPack)
            .count(),
        1
    );
    memory
        .0
        .lock()
        .unwrap()
        .retain(|key, _| !key.contains("/packs/"));
    for (role, name) in [INPUT, EXPECTED] {
        let mut read = vec![];
        prepared
            .reader(role, name)
            .await?
            .1
            .read_to_end(&mut read)
            .await?;
        assert_eq!(read, bytes);
    }
    drop(prepared);
    assert!(assets.prepare(&[INPUT], &cancel).await.is_err());
    Ok(())
}
#[tokio::test]
async fn wrong_owner_corruption_and_cancellation_fail_closed() -> Result<()> {
    let memory = Memory::default();
    let mut f = fixture(&memory, 10, b"secret").await;
    let cancel = CancellationToken::new();
    let mut foreign = f.chunks[0].clone();
    foreign.tenant_id = Uuid::from_u128(77);
    assert!(f.reader.prepare(&foreign, &cancel).await.is_err());
    f.reader.cache.as_mut().unwrap().binding = "3".repeat(64);
    assert!(pinned(&f).await.is_err());
    f.reader.cache.as_mut().unwrap().binding = binding();
    let assets = pinned(&f).await?;
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(assets.prepare(&[INPUT], &cancelled).await.is_err());
    for kind in ["/pages/", "/packs/"] {
        let key = memory
            .0
            .lock()
            .unwrap()
            .keys()
            .find(|k| k.contains(kind))
            .unwrap()
            .clone();
        memory.0.lock().unwrap().get_mut(&key).unwrap()[7] ^= 1;
        assert!(assets.prepare(&[INPUT], &cancel).await.is_err());
        memory.0.lock().unwrap().get_mut(&key).unwrap()[7] ^= 1;
    }
    assets.prepare(&[INPUT], &cancel).await?;
    Ok(())
}

#[tokio::test]
async fn waiting_attempt_cancellation_and_drop_restore_capacity() -> Result<()> {
    let memory = Memory::default();
    let mut f = fixture(&memory, 10, b"sample").await;
    f.reader.cache.as_mut().unwrap().cache = Arc::new(ReadCache::new(media::Limits {
        max_media_attempts: 1,
        ..Default::default()
    }));
    let assets = pinned(&f).await?;
    let cancel = CancellationToken::new();
    let first = assets.prepare(&[INPUT], &cancel).await?;
    let waiting = CancellationToken::new();
    let mut queued = Box::pin(assets.prepare(&[INPUT], &waiting));
    assert!(futures_util::poll!(&mut queued).is_pending());
    waiting.cancel();
    assert!(queued.await.is_err());
    drop(first);
    assets.prepare(&[EXPECTED], &cancel).await?;
    Ok(())
}

#[tokio::test]
async fn oversized_selection_fails_before_index_reads() -> Result<()> {
    let memory = Memory::default();
    let mut f = fixture(&memory, 10, b"sample").await;
    // An accepted publication can exceed a different worker's local budget.
    f.reader.cache.as_mut().unwrap().cache = Arc::new(ReadCache::new(media::Limits {
        memory_bytes: 5,
        ..Default::default()
    }));
    let assets = pinned(&f).await?;
    memory.1.lock().unwrap().clear();
    let result = assets.prepare(&[INPUT], &CancellationToken::new()).await;
    assert!(result.is_err());
    assert!(memory.1.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn agent_selection_requires_all_inputs_and_keeps_context_and_expected_private() -> Result<()>
{
    let memory = Memory::default();
    let f = fixture(&memory, 10, b"first").await;
    let assets = pinned(&f).await?;
    let mut bindings = assets.bindings().to_vec();
    let mut context = bindings[0].clone();
    context.role = "context".into();
    bindings.push(context);
    let harness = |request: serde_json::Value| -> Result<vigilo::invocation::profile::Harness> {
        Ok(serde_json::from_value(
            json!({"kind":"direct_probe","completion":{"kind":"inline"},"http":{"url":"https://example.test/upload"},"request":request}),
        )?)
    };
    let text = harness(json!({"source":"input.prompt","media_type":"text/plain"}))?;
    assert!(media::selection(&text, &bindings).is_err());
    assert!(media::selection(&text, &bindings[1..])?.is_empty());
    let multipart = harness(
        json!({"media_type":"multipart/form-data","mapping":{"a":"assets.input.sample","b":"assets.input.sample"}}),
    )?;
    assert_eq!(media::selection(&multipart, &bindings)?, [INPUT]);
    assert!(media::selection(&multipart, &bindings[1..]).is_err());
    let raw = harness(json!({"source":"assets.input.sample","media_type":"image/png"}))?;
    assert!(media::selection(&raw, &bindings).is_err());
    bindings[0].media_type = "image/png".into();
    assert_eq!(media::selection(&raw, &bindings)?, [INPUT]);
    let generic =
        harness(json!({"source":"assets.input.sample","media_type":"application/octet-stream"}))?;
    assert_eq!(media::selection(&generic, &bindings)?, [INPUT]);
    Ok(())
}

#[tokio::test]
async fn agent_and_guest_share_verified_data_but_never_grants() -> Result<()> {
    use vigilo::response::{
        AssetRequirement,
        AssetRole,
    };
    for length in [32, SMALL as usize + 1] {
        let memory = Memory::default();
        let f = fixture(&memory, 10, &vec![7; length]).await;
        let assets = pinned(&f).await?;
        memory.1.lock().unwrap().clear();
        let cancel = CancellationToken::new();
        let prepared = assets.prepare(&[INPUT, EXPECTED], &cancel).await?;
        let agent = prepared.for_agent(&[INPUT])?;
        assert!(agent.info("expected", "answer").is_none());
        assert!(agent.open("expected", "answer").await.is_err());
        assert!(prepared.for_agent(&[EXPECTED]).is_err());
        let mut reader = agent.open("input", "sample").await?;
        let mut req = AssetRequirement {
            role: AssetRole::Expected,
            name: "answer".into(),
            media_types: vec!["image/png".into(), "application/octet-stream".into()],
        };
        let grants = prepared.for_evaluator(std::slice::from_ref(&req))?;
        let second = prepared.for_evaluator(std::slice::from_ref(&req))?;
        assert_eq!(second[0].reader.read(1, 2)?, [7; 2]);
        req.role = AssetRole::Input;
        assert!(prepared.for_evaluator(&[req]).is_err());
        drop(prepared);
        for _ in 0..3 {
            assert_eq!(grants[0].reader.read(length as u64 - 2, 2)?, [7; 2]);
        }
        let mut bytes = vec![];
        reader.read_to_end(&mut bytes).await?;
        assert_eq!(bytes, vec![7; length]);
        assert_eq!(
            memory
                .1
                .lock()
                .unwrap()
                .iter()
                .filter(|(kind, _)| *kind == StorageFormat::AssetPack)
                .count(),
            1
        );
        cancel.cancel();
        assert!(grants[0].reader.read(0, 1).is_err());
    }
    Ok(())
}
