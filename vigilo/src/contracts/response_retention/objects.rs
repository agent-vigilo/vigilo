//! Response pack membership and integrity. A storage location is sealed into
//! the attempt metadata only after verification. Object names belong to a
//! single accepted run binding. A digest alone never grants read authority.

use super::*;
use crate::contracts::{
    case_storage::{
        ObjectRef,
        StorageFormat,
        validate_digest,
    },
    evaluator::stream::StreamedBody,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Location {
    pub object: ObjectRef,
    pub offset: u64,
    pub length: u64,
    pub streamed: bool,
    pub binding: String,
    pub upload_id: Uuid,
}

pub(crate) fn key(
    tenant: Uuid,
    run: Uuid,
    shard: i16,
    binding: &str,
    upload: Uuid,
    digest: &str,
) -> String {
    format!("tenants/{tenant}/runs/{run}/shards/{shard}/responses/{binding}/{upload}/{digest}")
}

impl Location {
    pub(crate) fn check(&self, tenant: Uuid, run: Uuid, shard: i16) -> anyhow::Result<()> {
        validate_digest(&self.binding)?;
        validate_digest(&self.object.digest)?;
        ensure!(
            self.object.schema == StorageFormat::ResponsePack
                && self.object.key
                    == key(
                        tenant,
                        run,
                        shard,
                        &self.binding,
                        self.upload_id,
                        &self.object.digest
                    )
                && self.length > 0
                && self.length <= MAX_PAYLOAD as u64
                && self
                    .offset
                    .checked_add(self.length)
                    .is_some_and(|end| end <= self.object.byte_count)
                && (!self.streamed || (self.offset == 0 && self.length == self.object.byte_count)),
            "invalid response pack ownership or range"
        );
        Ok(())
    }
}

/// The original always precedes any decoded resources in its member.
pub(crate) enum Original<'a> {
    Absent,
    Summary,
    Body {
        length: u64,
        digest: &'a str,
        content_type: Option<&'a str>,
    },
}

impl RetainedResponse {
    /// Inspect a sealed manifest before any blob read. Never use the member
    /// digest or total payload length as a substitute for the original.
    pub(crate) fn original(&self) -> anyhow::Result<Original<'_>> {
        let meta = &self.metadata;
        if matches!(meta.retention, PersistenceMode::Summary) {
            return Ok(Original::Summary);
        }
        let Some(length) = meta.original_length else {
            ensure!(
                self.location().is_none() && meta.original_hash.is_none(),
                "missing original response length"
            );
            return Ok(Original::Absent);
        };
        let digest = meta
            .original_hash
            .as_deref()
            .context("missing original digest")?;
        validate_digest(digest)?;
        if let Some(loc) = self.location() {
            ensure!(
                length > 0 && length <= loc.length,
                "invalid original response interval"
            );
            if loc.streamed {
                ensure!(
                    length <= crate::contracts::evaluator::stream::MAX_BYTES
                        && length == loc.length
                        && digest == loc.object.digest
                        && digest == self.digest(),
                    "invalid streamed response identity"
                );
            } else {
                ensure!(
                    length <= vigilo::invocation::wire::MAX_EVIDENCE_BYTES as u64
                        && (length < loc.length || digest == self.digest()),
                    "invalid buffered response length"
                );
            }
        } else {
            ensure!(
                length == 0 && digest == hash(&[]),
                "missing original object"
            )
        }
        Ok(Original::Body {
            length,
            digest,
            content_type: meta.content_type.as_deref(),
        })
    }

    pub(crate) fn capture_stream(
        provenance: Provenance,
        retention: PersistenceMode,
        body: StreamedBody,
        configuration: Option<&ResponseConfiguration>,
    ) -> anyhow::Result<Self> {
        let mut packet = Self::capture(provenance, retention, None, configuration, None)?;
        let meta = Arc::make_mut(&mut packet.metadata);
        meta.original_length = Some(body.len());
        meta.original_hash = Some(body.digest().into());
        if matches!(meta.retention, PersistenceMode::Full) {
            meta.content_type = Some(body.media().into());
            meta.payload_hash = body.digest().into();
            packet.stream = Some(body);
        }
        packet.seal()?;
        packet.validate()?;
        Ok(packet)
    }

    fn seal(&mut self) -> anyhow::Result<()> {
        let meta = Arc::make_mut(&mut self.metadata);
        meta.metadata_hash.clear();
        meta.metadata_hash = hash(&bounded_json(meta)?);
        Ok(())
    }

    pub(crate) fn owner(&self) -> &Provenance {
        &self.metadata.provenance
    }
    pub(crate) fn stream(&self) -> Option<&StreamedBody> {
        self.stream.as_ref()
    }
    pub(crate) fn location(&self) -> Option<&Location> {
        self.metadata.location.as_ref()
    }
    pub(crate) fn attach(&mut self, location: Location) -> anyhow::Result<()> {
        ensure!(
            self.location().is_none()
                && location.streamed == self.stream.is_some()
                && location.length
                    == self
                        .stream
                        .as_ref()
                        .map_or(self.payload.len() as u64, StreamedBody::len),
            "response already published or wrong member length"
        );
        Arc::make_mut(&mut self.metadata).location = Some(location);
        self.seal()?;
        self.stream = None;
        self.payload = bytes::Bytes::new();
        Ok(())
    }

    pub(crate) fn settlement_metadata(
        &self,
        tenant: Uuid,
        shard: i16,
    ) -> anyhow::Result<serde_json::Value> {
        ensure!(
            self.stream.is_none() && self.payload.is_empty(),
            "unpublished response bytes"
        );
        if let Some(location) = self.location() {
            location.check(tenant, self.owner().run_id, shard)?;
        } else {
            self.validate()?;
        }
        self.metadata_json()
    }

    /// Authenticate metadata and owner before requesting any object.
    pub(crate) fn manifest(
        value: serde_json::Value,
        run: Uuid,
        execution: Uuid,
        attempt: Uuid,
    ) -> anyhow::Result<Self> {
        let metadata: Metadata = serde_json::from_slice(&bounded_json(&value)?)?;
        let mut packet = Self {
            metadata: Arc::new(metadata),
            payload: bytes::Bytes::new(),
            stream: None,
        };
        packet.validate_owner(run, execution, attempt)?;
        let expected = packet.metadata.metadata_hash.clone();
        packet.seal()?;
        ensure!(
            packet.metadata.metadata_hash == expected,
            "response metadata integrity failure"
        );
        if packet.location().is_some() {
            ensure!(
                matches!(packet.metadata.retention, PersistenceMode::Full),
                "summary has response object"
            );
        } else {
            packet.validate()?;
        }
        Ok(packet)
    }
    pub(crate) fn shared_payload(&self) -> bytes::Bytes {
        self.payload.clone()
    }
    pub(crate) fn digest(&self) -> &str {
        &self.metadata.payload_hash
    }
    pub(crate) fn media(&self) -> anyhow::Result<&str> {
        self.metadata
            .content_type
            .as_deref()
            .context("missing response media type")
    }
    pub(crate) fn restore(
        mut self,
        payload: Vec<u8>,
        stream: Option<StreamedBody>,
    ) -> anyhow::Result<Self> {
        ensure!(
            self.location()
                .is_some_and(|l| l.streamed == stream.is_some()
                    && l.length
                        == stream
                            .as_ref()
                            .map_or(payload.len() as u64, StreamedBody::len)),
            "response length mismatch"
        );
        self.payload = payload.into();
        self.stream = stream;
        self.validate()?;
        Ok(self)
    }
}
