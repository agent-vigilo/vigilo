//! Canonical case identity and incremental ordered dataset identities.
//!
//! Source hashing preserves original fields, nulls, tags, and order. Case hashing
//! normalizes optional fields and tags. Dataset-version hashing uses normalized
//! membership. Hash preimages match the CLI's golden fixtures exactly; envelopes,
//! segmentation settings, and provider locations never enter logical identity.

use std::collections::BTreeMap;

use anyhow::{
    Result,
    ensure,
};
use serde_json::{
    Value,
    json,
};
use uuid::Uuid;

use super::{
    CaseRecord,
    DatasetSourceFields,
    FormatLimits,
    StorageDocument,
};
use crate::contracts::run::DatasetCase;

/// Logical identity binding a resumable upload to its complete ordered source.
/// Physical segmentation, storage locations and lease generations do not enter it.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct DatasetIdentity {
    pub dataset_id: Uuid,
    pub dataset_version: Option<String>,
    pub dataset_version_id: Uuid,
    pub dataset_hash: String,
    pub case_count: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files_hash: Option<String>,
}
/// Sorts object keys recursively while preserving array order and field presence.
pub(crate) fn canonical_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<_, _> = map
                .iter()
                .map(|(key, value)| (key.clone(), canonical_json(value)))
                .collect();
            Value::Object(sorted.into_iter().collect())
        }
        Value::Array(items) => Value::Array(items.iter().map(canonical_json).collect()),
        _ => value.clone(),
    }
}

/// Serializes a JSON value compactly and returns the BLAKE3 digest of those bytes.
/// Callers prepare canonical ordering and normalization; this helper adds neither
/// normalization nor a trailing newline.
pub(crate) fn hash_serialized_json(value: &Value) -> Result<String> {
    Ok(blake3::hash(&serde_json::to_vec(value)?)
        .to_hex()
        .to_string())
}

/// Keeps the pre-release version-8 UUID encoding fixed across all producers.
pub(crate) fn uuid_from_json(value: &Value) -> Result<Uuid> {
    Ok(uuid_from_digest(blake3::hash(&serde_json::to_vec(value)?)))
}

/// Only missing IDs use this domain. Content and membership hashes have
/// different inputs and remain independent of the case UUID.
pub(super) fn generated_id(
    task: &str,
    input: &Value,
    context: Option<&Value>,
    assets: &Value,
) -> Result<Uuid> {
    #[cfg(test)]
    GENERATED_COUNT.set(GENERATED_COUNT.get() + 1);
    let mut hash = blake3::Hasher::new();
    hash.update(b"vigilo/case-id/v1\0");
    serde_json::to_writer(
        &mut hash,
        &json!({"assets":assets,"context":context.map(canonical_json),"input":canonical_json(input),"task_type":task}),
    )?;
    Ok(uuid_from_digest(hash.finalize()))
}

#[cfg(test)]
thread_local! { pub(crate) static GENERATED_COUNT:std::cell::Cell<usize>=const{std::cell::Cell::new(0)}; }

pub(super) fn uuid_from_digest(digest: blake3::Hash) -> Uuid {
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

/// Builds normalized case content for hashing and CLI persistence; excludes the case ID.
pub(crate) fn normalized_case_payload(case: &DatasetCase) -> Result<Value> {
    let mut tags = case.tags.clone();
    tags.sort();
    Ok(json!({
        "task_type": case.task_type,
        "case_group": case.case_group,
        "input": canonical_json(&case.input),
        "expected_output": canonical_json(case.expected.as_ref().unwrap_or(&Value::Null)),
        "context": canonical_json(case.context.as_ref().unwrap_or(&Value::Null)),
        "tags": tags,
        "metadata": canonical_json(&serde_json::to_value(&case.metadata)?),
    }))
}

#[cfg(test)]
thread_local! {
    pub(crate) static CASE_HASH_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn case_hash(case: &DatasetCase) -> Result<String> {
    #[cfg(test)]
    CASE_HASH_COUNT.set(CASE_HASH_COUNT.get() + 1);
    hash_serialized_json(&normalized_case_payload(case)?)
}

/// Incrementally builds the source hash, dataset-version UUID, and case count.
/// Keeps running hash state and bounded top-level fields without retaining cases.
/// Callers independently detect duplicate case IDs with bounded disk sorting.
/// A failed append never advances either hash or the expected ordinal.
#[derive(Debug)]
pub(crate) struct DatasetIdentityBuilder {
    record_bytes: usize,
    dataset_id: Uuid,
    dataset_version: Option<String>,
    source: blake3::Hasher,
    membership: blake3::Hasher,
    // Keep the optional hash state off the stack for ordinary text datasets.
    bindings: Option<Box<blake3::Hasher>>,
    suffix: Vec<u8>,
    ordinal: i32,
}

impl DatasetIdentityBuilder {
    pub(crate) fn new(fields: &DatasetSourceFields, limits: &FormatLimits) -> Result<Self> {
        // Admission applies even when callers construct types without decoding.
        super::encode(fields, limits)?;
        fields.validate(limits)?;
        ensure!(
            fields.cases_present,
            "nonempty datasets require cases_present"
        );
        let dataset = fields.resolved()?;
        let prefix = serde_json::to_vec(
            &json!({ "dataset_id": dataset.dataset_id, "dataset_version": dataset.dataset_version }),
        )?;
        let mut membership = blake3::Hasher::new();
        membership.update(&prefix[..prefix.len() - 1]);
        membership.update(b",\"membership\":[");
        let mut source = blake3::Hasher::new();
        source.update(b"{");
        let mut before = true;
        let mut separator = false;
        let mut suffix = Vec::new();
        for (key, value) in canonical_json(&fields.fields)
            .as_object()
            .expect("validated fields")
        {
            if before && key.as_str() > "cases" {
                if separator {
                    source.update(b",");
                }
                source.update(b"\"cases\":[");
                before = false;
            }
            let encoded = serde_json::to_vec(&canonical_json(value))?;
            let key = serde_json::to_vec(key)?;
            if before {
                if separator {
                    source.update(b",");
                }
                source.update(&key).update(b":").update(&encoded);
                separator = true;
            } else {
                suffix.push(b',');
                suffix.extend_from_slice(&key);
                suffix.push(b':');
                suffix.extend_from_slice(&encoded);
            }
        }
        if before {
            if separator {
                source.update(b",");
            }
            source.update(b"\"cases\":[");
        }
        suffix.push(b'}');
        Ok(Self {
            record_bytes: limits.segment.max_bytes,
            dataset_id: dataset.dataset_id,
            dataset_version: dataset.dataset_version,
            source,
            membership,
            bindings: None,
            suffix,
            ordinal: 0,
        })
    }

    /// Construct and fold a fresh record together so a caller cannot supply an
    /// unchecked digest. Reuse the typed case for validation and ID sorting.
    pub(crate) fn push_source(&mut self, source: Value) -> Result<(CaseRecord, DatasetCase)> {
        ensure!(
            source.get("assets").is_none(),
            "unresolved asset declarations"
        );
        self.push_resolved(source, Vec::new())
    }
    pub(crate) fn push_resolved(
        &mut self,
        source: Value,
        bindings: Vec<super::assets::Binding>,
    ) -> Result<(CaseRecord, DatasetCase)> {
        let case = CaseRecord::resolved(&source, &bindings)?;
        let record = CaseRecord {
            bindings,
            generated_id: source.get("id").is_none().then_some(case.id),
            case_ordinal: self.ordinal,
            case_hash: case_hash(&case)?,
            source,
        };
        super::codec::compact(&record, self.record_bytes)?;
        self.append(&record, case.id)?;
        Ok((record, case))
    }

    /// Recheck stored content through the segment reader. Consume the entire
    /// segment, using the ID from the reader's validation of each record.
    pub(crate) fn push_segment(
        &mut self,
        mut reader: super::codec::CaseSegmentReader<'_>,
    ) -> Result<()> {
        ensure!(
            reader.header().dataset_id == self.dataset_id
                && reader.header().ordinal_start == self.ordinal,
            "segment does not match dataset identity or position"
        );
        while let Some(result) = reader.next_with_id() {
            let (record, id) = result?;
            self.append(&record, id)?;
        }
        ensure!(
            reader.header().ordinal_end == self.ordinal,
            "incomplete segment membership"
        );
        reader.validate_remaining()
    }

    /// Fold the reader's validated UUID without re-parsing or hashing the case.
    pub(crate) fn next_record(
        &mut self,
        reader: &mut super::codec::CaseSegmentReader<'_>,
    ) -> Result<Option<(CaseRecord, Uuid)>> {
        let Some((record, id)) = reader.next_with_id().transpose()? else {
            return Ok(None);
        };
        self.append(&record, id)?;
        Ok(Some((record, id)))
    }

    /// Independently verify records that arrive without a segment reader.
    pub(crate) fn push(&mut self, record: &CaseRecord) -> Result<()> {
        // Bound caller-constructed records before typed validation clones values.
        super::codec::compact(record, self.record_bytes)?;
        let case = record.validate()?;
        self.append(record, case.id)
    }

    fn append(&mut self, record: &CaseRecord, id: Uuid) -> Result<()> {
        ensure!(
            record.case_ordinal == self.ordinal,
            "dataset identity ordinal gap or overlap"
        );
        let next = self
            .ordinal
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("dataset case count exceeds i32"))?;
        let source = serde_json::to_vec(&canonical_json(&record.source))?;
        let membership = serde_json::to_vec(
            &json!({ "case_id": id, "case_ordinal": record.case_ordinal, "case_hash": record.case_hash }),
        )?;
        if self.ordinal > 0 {
            self.source.update(b",");
            self.membership.update(b",");
        }
        for binding in &record.bindings {
            let first = self.bindings.is_none();
            let hash = self.bindings.get_or_insert_with(|| {
                let mut h = blake3::Hasher::new();
                h.update(b"vigilo/asset-bindings/v1\0[");
                Box::new(h)
            });
            if !first {
                hash.update(b",");
            }
            serde_json::to_writer(
                hash,
                &(
                    id,
                    &binding.role,
                    &binding.name,
                    &binding.media_type,
                    binding.file.byte_length,
                    &binding.file.blake3,
                ),
            )?;
        }
        self.source.update(&source);
        self.membership.update(&membership);
        self.ordinal = next;
        Ok(())
    }

    /// Returns source hash, normalized dataset-version UUID, and exact case count.
    pub(crate) fn finish(mut self) -> Result<(String, Uuid, i32)> {
        ensure!(self.ordinal > 0, "dataset must contain at least one case");
        self.source.update(b"]").update(&self.suffix);
        self.membership.update(b"]}");
        Ok((
            self.source.finalize().to_hex().to_string(),
            version(self.membership.finalize(), self.bindings.as_deref_mut()),
            self.ordinal,
        ))
    }

    /// Checks logical identity independently of the manifest's object digest.
    /// This does not replace external duplicate-ID or descendant verification.
    pub(crate) fn verify(
        self,
        manifest: &super::DatasetManifest,
        limits: &FormatLimits,
    ) -> Result<()> {
        manifest.validate(limits)?;
        ensure!(
            self.dataset_id == manifest.dataset_id
                && self.dataset_version == manifest.dataset_version,
            "manifest/source dataset identity mismatch"
        );
        ensure!(
            self.bindings.is_some() == manifest.asset_root.is_some(),
            "asset root and membership disagree"
        );
        let (hash, version, count) = self.finish()?;
        ensure!(
            hash == manifest.dataset_hash
                && version == manifest.dataset_version_id
                && count == manifest.case_count,
            "manifest/source hash, version, or case count mismatch"
        );
        Ok(())
    }
}

fn version(membership: blake3::Hash, bindings: Option<&mut blake3::Hasher>) -> Uuid {
    let Some(bindings) = bindings else {
        return uuid_from_digest(membership);
    };
    let digest = bindings.update(b"]").finalize();
    let mut version = blake3::Hasher::new();
    version
        .update(b"vigilo/dataset-version/assets/v1\0")
        .update(membership.as_bytes())
        .update(digest.as_bytes());
    uuid_from_digest(version.finalize())
}
