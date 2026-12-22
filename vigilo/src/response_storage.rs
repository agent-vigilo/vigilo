//! Immutable response storage for one accepted run shard. Verified publication
//! precedes settlement. A caller authorizes an attempt before resolving its
//! member offset. Readers never receive an object URL or another member's bytes.
//! Media bypasses batching so a full set of spool permits cannot stall a batch.

use std::sync::Arc;

use anyhow::{
    Result,
    ensure,
};
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    blob_storage::{
        BlobStorage,
        Budget,
        Reader,
    },
    contracts::{
        case_storage::{
            HashScheme,
            ObjectRef,
            StorageFormat,
            validate_digest,
        },
        evaluator::stream::Writer,
        response_retention::{
            RetainedResponse,
            objects::{
                self,
                Location,
            },
        },
    },
};

mod uploads;
pub(crate) use uploads::sweep;

use crate::models::run_chunk::RunChunk;

pub(crate) const PACK_BYTES: usize = 4 * 1024 * 1024;
const MEMBERS: usize = 100;

pub(crate) struct Storage {
    store: Arc<dyn BlobStorage>,
    tenant: Uuid,
    run: Uuid,
    shard: i16,
    binding: String,
    alias: String,
}
impl std::fmt::Debug for Storage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResponseStorage")
            .field("run", &self.run)
            .field("shard", &self.shard)
            .finish_non_exhaustive()
    }
}

impl Storage {
    pub(crate) fn new(
        store: Arc<dyn BlobStorage>,
        tenant: Uuid,
        run: Uuid,
        shard: i16,
        binding: String,
        alias: String,
    ) -> Result<Self> {
        validate_digest(&binding)?;
        ensure!(
            !run.is_nil() && shard >= 0,
            "invalid response storage scope"
        );
        Ok(Self {
            store,
            tenant,
            run,
            shard,
            binding,
            alias,
        })
    }

    /// A conditional PUT and full verification GET cover every member.
    /// No database transaction spans the transfer.
    pub(crate) async fn publish(
        &self,
        db: &sqlx::PgPool,
        chunk: &RunChunk,
        packets: &mut [&mut RetainedResponse],
    ) -> Result<()> {
        ensure!(
            self.scope() == (chunk.tenant_id, chunk.run_id, chunk.run_shard),
            "response upload ownership mismatch"
        );
        self.publish_with(uploads::Authority::Chunk(db, chunk), packets)
            .await
    }

    async fn publish_with(
        &self,
        authority: uploads::Authority<'_>,
        mut packets: &mut [&mut RetainedResponse],
    ) -> Result<()> {
        for p in packets.iter() {
            ensure!(
                p.owner().run_id == self.run
                    && p.location().is_none()
                    && (p.stream().is_some() || !p.payload().is_empty()),
                "invalid response publication"
            );
        }
        while !packets.is_empty() {
            let (count, size, digest, input): (usize, u64, String, Reader) =
                if let Some(body) = packets[0].stream() {
                    let stream = futures_util::stream::try_unfold(
                        (body.clone(), 0u64),
                        |(b, offset)| async move {
                            if offset == b.len() {
                                return Ok::<_, std::io::Error>(None);
                            }
                            let n = (b.len() - offset).min(65536) as usize;
                            tokio::task::spawn_blocking(move || {
                                let data = b.read(offset, n)?;
                                Ok(Some((bytes::Bytes::from(data), (b, offset + n as u64))))
                            })
                            .await
                            .map_err(std::io::Error::other)?
                        },
                    );
                    (
                        1,
                        body.len(),
                        body.digest().to_owned(),
                        Box::new(tokio_util::io::StreamReader::new(Box::pin(stream))),
                    )
                } else {
                    let packet = &packets[0];
                    if packets.len() == 1
                        || packet.payload().len() + packets[1].payload().len() > PACK_BYTES
                        || packets[1].stream().is_some()
                    {
                        (
                            1,
                            packet.payload().len() as u64,
                            packet.digest().to_owned(),
                            Box::new(std::io::Cursor::new(packet.shared_payload())) as Reader,
                        )
                    } else {
                        let mut n = 0;
                        let mut data = Vec::new();
                        for p in packets.iter().take(MEMBERS) {
                            if p.stream().is_some()
                                || (n > 0 && data.len() + p.payload().len() > PACK_BYTES)
                            {
                                break;
                            }
                            data.extend_from_slice(p.payload());
                            n += 1;
                        }
                        let digest = blake3::hash(&data).to_hex().to_string();
                        (
                            n,
                            data.len() as u64,
                            digest,
                            Box::new(std::io::Cursor::new(data)) as Reader,
                        )
                    }
                };
            // Start the I/O clock before registration. A stalled caller cannot
            // receive a fresh transfer window after its reservation expires.
            let budget = Budget::standard();
            let upload_id = authority.reserve(&self.binding, &digest, size).await?;
            let reference = ObjectRef {
                storage_alias: self.alias.clone(),
                key: objects::key(
                    self.tenant,
                    self.run,
                    self.shard,
                    &self.binding,
                    upload_id,
                    &digest,
                ),
                schema: StorageFormat::ResponsePack,
                hash_scheme: HashScheme::Blake3,
                digest,
                byte_count: size,
                revision: None,
            };
            let object = self
                .store
                .create(&reference, input, budget, &CancellationToken::new())
                .await?;
            let mut expected = reference;
            expected.revision.clone_from(&object.revision);
            ensure!(object == expected, "storage changed response identity");
            let mut offset = 0;
            for packet in &mut packets[..count] {
                let length = packet
                    .stream()
                    .map_or(packet.payload().len() as u64, |b| b.len());
                packet.attach(Location {
                    object: object.clone(),
                    offset,
                    length,
                    streamed: packet.stream().is_some(),
                    binding: self.binding.clone(),
                    upload_id,
                })?;
                offset += length;
            }
            packets = &mut packets[count..];
        }
        Ok(())
    }

    pub(crate) fn scope(&self) -> (Uuid, Uuid, i16) {
        (self.tenant, self.run, self.shard)
    }

    pub(crate) async fn read(&self, packet: RetainedResponse) -> Result<RetainedResponse> {
        self.read_batch(vec![packet])
            .await?
            .pop()
            .ok_or_else(|| anyhow::anyhow!("missing response"))
    }

    /// Only accept previously authorized manifests. Validate the complete selection
    /// before I/O. One packed member uses a range. Shared objects are read once,
    /// in offset order, with each digest checked independently before return.
    pub(crate) async fn read_batch(
        &self,
        mut packets: Vec<RetainedResponse>,
    ) -> Result<Vec<RetainedResponse>> {
        ensure!(
            packets.len() <= MEMBERS,
            "response selection exceeds member budget"
        );
        let mut groups = std::collections::BTreeMap::<String, Vec<usize>>::new();
        let mut total = 0;
        for (i, packet) in packets.iter().enumerate() {
            ensure!(packet.owner().run_id == self.run, "wrong response run");
            let Some(loc) = packet.location() else {
                continue;
            };
            loc.check(self.tenant, self.run, self.shard)?;
            ensure!(
                loc.binding == self.binding && loc.object.storage_alias == self.alias,
                "response binding mismatch"
            );
            total += loc.length;
            ensure!(
                total <= 20 * 1024 * 1024 && (!loc.streamed || packets.len() == 1),
                "response selection exceeds replay budget"
            );
            groups.entry(loc.object.key.clone()).or_default().push(i);
        }
        let cancel = CancellationToken::new();
        for mut members in groups.into_values() {
            members.sort_by_key(|i| packets[*i].location().unwrap().offset);
            let i = members[0];
            let packet = &packets[i];
            let loc = packet.location().unwrap();
            if members.len() == 1 && loc.length < loc.object.byte_count {
                let data = self
                    .store
                    .member(
                        &loc.object,
                        loc.offset,
                        loc.length,
                        packet.digest(),
                        Budget::standard(),
                        &cancel,
                    )
                    .await?;
                packets[i] = packet.clone().restore(data, None)?;
                continue;
            }
            let object = loc.object.clone();
            let file = self
                .store
                .read(&object, Budget::standard(), &cancel)
                .await?;
            let mut reader = file.reader().await?;
            if loc.streamed {
                let mut writer = tokio::time::timeout(
                    std::time::Duration::from_secs(15),
                    Writer::start(packet.media()?, loc.length),
                )
                .await??;
                let mut buf = vec![0; 65536];
                loop {
                    let n = reader.read(&mut buf).await?;
                    if n == 0 {
                        break;
                    }
                    writer.append(&buf[..n]).await?;
                }
                packets[i] = packet
                    .clone()
                    .restore(Vec::new(), Some(writer.finish().await?))?;
                continue;
            }
            let mut position = 0;
            for index in members {
                let member = &packets[index];
                let location = member.location().unwrap();
                ensure!(
                    location.object == object && location.offset >= position,
                    "inconsistent response pack members"
                );
                let skip = location.offset - position;
                ensure!(
                    tokio::io::copy(&mut (&mut reader).take(skip), &mut tokio::io::sink()).await?
                        == skip,
                    "truncated response pack"
                );
                let mut data = vec![0; location.length as usize];
                reader.read_exact(&mut data).await?;
                position = location.offset + location.length;
                packets[index] = member.clone().restore(data, None)?;
            }
        }
        Ok(packets)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::{
        response_retention::tests::packet,
        run::PersistenceMode,
    };

    #[tokio::test]
    async fn packs_share_one_verified_object_and_reject_wrong_scope_or_offset() -> Result<()> {
        let run = Uuid::now_v7();
        let tenant = Uuid::now_v7();
        let store = crate::blob_storage::test_store().await;
        let scope = |tenant, shard, binding: &str| {
            Storage::new(
                store.clone(),
                tenant,
                run,
                shard,
                binding.repeat(64),
                "tests".into(),
            )
            .unwrap()
        };
        let storage = scope(tenant, 1, "a");
        let make = || packet(run, Uuid::now_v7(), Uuid::now_v7(), PersistenceMode::Full);
        let mut a = make();
        let mut b = make();
        let original = a.payload().to_vec();
        assert!(a.settlement_metadata(tenant, 1).is_err());
        storage
            .publish_with(uploads::Authority::Fixture, &mut [&mut a, &mut b])
            .await?;
        let first = a.location().unwrap();
        // Losing a PUT acknowledgement must not let cleanup of an abandoned
        // publication delete a later retry of the same immutable bytes.
        let mut retry_a = packet(
            run,
            a.owner().execution_id,
            a.owner().attempt_id,
            PersistenceMode::Full,
        );
        let mut retry_b = packet(
            run,
            b.owner().execution_id,
            b.owner().attempt_id,
            PersistenceMode::Full,
        );
        storage
            .publish_with(
                uploads::Authority::Fixture,
                &mut [&mut retry_a, &mut retry_b],
            )
            .await?;
        let retry = &retry_a.location().unwrap().object;
        assert_eq!(retry.digest, first.object.digest);
        assert_ne!(
            retry.key, first.object.key,
            "retry reused an abandoned object key"
        );
        let second = b.location().unwrap();
        assert_eq!(first.object, second.object);
        let scan = storage.read_batch(vec![b.clone(), a.clone()]).await?;
        assert_eq!(scan[0].owner().attempt_id, b.owner().attempt_id);
        assert_eq!(scan[1].owner().attempt_id, a.owner().attempt_id);
        assert_eq!(scan[0].payload(), original);
        assert_eq!(first.length, second.offset);
        assert_eq!(storage.read(b.clone()).await?.payload(), original);
        for other in [
            scope(Uuid::now_v7(), 1, "a"),
            scope(tenant, 2, "a"),
            scope(tenant, 1, "b"),
        ] {
            assert!(other.read(b.clone()).await.is_err());
        }
        assert!(
            storage
                .publish_with(uploads::Authority::Fixture, &mut [&mut a])
                .await
                .is_err()
        );
        let mut data = b.settlement_metadata(tenant, 1)?;
        let owner = b.owner();
        assert!(
            RetainedResponse::manifest(data.clone(), run, owner.execution_id, a.owner().attempt_id)
                .is_err()
        );
        data["location"]["offset"] = 0.into();
        assert!(
            RetainedResponse::manifest(data, run, owner.execution_id, owner.attempt_id).is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn large_media_verifies_across_spool_publication_and_replay() -> Result<()> {
        let run = Uuid::now_v7();
        let tenant = Uuid::now_v7();
        let storage = Storage::new(
            crate::blob_storage::test_store().await,
            tenant,
            run,
            0,
            "c".repeat(64),
            "tests".into(),
        )?;
        for media in [
            "image/png",
            "video/mp4",
            "application/pdf",
            "audio/wav",
            "application/octet-stream",
            "application/vnd.example+binary",
        ] {
            let original = packet(run, Uuid::now_v7(), Uuid::now_v7(), PersistenceMode::Full);
            let mut writer = Writer::start(media, PACK_BYTES as u64 + 1).await?;
            for i in 0..64 {
                writer.append(&vec![i; 65536]).await?;
            }
            writer.append(&[99]).await?;
            let body = writer.finish().await?;
            let mut evidence = RetainedResponse::capture_stream(
                original.owner().clone(),
                PersistenceMode::Full,
                body.clone(),
                None,
            )?;
            let summary = RetainedResponse::capture_stream(
                original.owner().clone(),
                PersistenceMode::Summary,
                body,
                None,
            )?;
            assert!(summary.stream().is_none() && summary.location().is_none());
            storage
                .publish_with(uploads::Authority::Fixture, &mut [&mut evidence])
                .await?;
            assert!(evidence.stream().is_none());
            let owner = evidence.owner();
            let restored = storage
                .read(RetainedResponse::manifest(
                    evidence.settlement_metadata(tenant, 0)?,
                    run,
                    owner.execution_id,
                    owner.attempt_id,
                )?)
                .await?;
            let replay = restored.stream().unwrap();
            assert_eq!(replay.media(), media);
            assert_eq!(replay.read(PACK_BYTES as u64 - 1, 2)?, [63, 99]);
            assert!(replay.read(PACK_BYTES as u64, 2).is_err());
            #[cfg(feature = "evaluator-abi-fixtures")]
            verify_wasm_replay(&restored)?;
        }
        Ok(())
    }

    #[cfg(feature = "evaluator-abi-fixtures")]
    fn verify_wasm_replay(response: &RetainedResponse) -> Result<()> {
        use crate::{
            context::wasm::{
                Config,
                Wasm,
            },
            contracts::evaluator::{
                EvaluatorInput,
                EvaluatorOutcome,
                Measurement,
            },
            evaluator_abi::{
                PreparedEvaluator,
                current_identity,
            },
        };
        let wasm = std::fs::read(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../target/wasm32-wasip2/release/response_resource_fixture.wasm"),
        )?;
        let runtime = Wasm::new(Config {
            timeout_ms: 0,
            fuel_per_evaluation: 10_000_000_000,
            ..Default::default()
        })?;
        let evaluator = PreparedEvaluator::compile(&runtime, &wasm, &current_identity())?;
        let body = response.stream().unwrap();
        let owner = response.owner();
        let mut input: EvaluatorInput = serde_json::from_value(serde_json::json!({
            "run_id": owner.run_id, "execution_id":owner.execution_id, "attempt_id":owner.attempt_id,
            "case":{"id":"case","task_type":"media","input":"test"}, "actual":{},
            "evaluator_config": format!("{}:{}:{}", body.media(),body.len(),response.digest())
        }))?;
        input.actual.streamed_body = Some(body.clone());
        assert!(matches!(
            evaluator.execute(&runtime, input)?.outcome,
            EvaluatorOutcome::Completed(Measurement::Binary { value: true })
        ));
        Ok(())
    }
}
