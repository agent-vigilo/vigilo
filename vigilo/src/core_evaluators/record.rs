//! Authentication of immutable official releases. The signed bytes are
//! retained verbatim. A valid signature authenticates claims only. Match
//! those claims against an independently decoded package before admission.
//! No registry, filesystem, signing key or transport access lives here.
mod cases;
pub(crate) mod transfer;
const FORMAT: &str = "vigilo/evaluator-record/v1";
pub(super) mod oci;

use anyhow::{
    Result,
    ensure,
};
use serde::{
    Deserialize,
    Deserializer,
    Serialize,
};

use super::{
    SignedOfficialManifest,
    signing::{
        Purpose,
        Trust,
    },
    supported_wit,
    valid_hash,
    valid_hex,
};
use crate::{
    contracts::{
        evaluator_publication::PublicationId,
        evaluator_ref::validate_reference,
    },
    evaluator_package::{
        PackageLimits,
        VerifiedPackage,
        Wit,
    },
};

/// An omitted property is legal. Explicit null is not a wire value.
pub(super) fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Pin {
    pub blake3: String,
    pub bytes: u64,
}
impl Pin {
    pub fn validate(&self, max: u64) -> Result<()> {
        ensure!(
            (1..=max).contains(&self.bytes) && valid_hash(&self.blake3),
            "invalid official content pin"
        );
        Ok(())
    }
    pub fn check(&self, b: &[u8]) -> Result<()> {
        ensure!(
            self.bytes == b.len() as u64 && self.blake3 == blake3::hash(b).to_hex().as_str(),
            "official content pin differs"
        );
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    format: String,
    evaluator_ref: String,
    publication_id: PublicationId,
    source_commit: String,
    wit: Wit,
    artifact: Pin,
    archive: Pin,
    payload: oci::Address,
    documentation: String,
    license: String,
    #[serde(default, deserialize_with = "present")]
    cases: Option<cases::Cases>,
}

pub(crate) struct VerifiedRecord {
    record: std::sync::Arc<Record>,
    signed: std::sync::Arc<super::VerifiedOfficialManifest>,
}

impl VerifiedRecord {
    pub(super) fn case_identity(
        &self,
        reference: &str,
        publication_id: PublicationId,
        archive: &str,
        bytes: u64,
        summary: &crate::evaluator_package::companions::Summary,
    ) -> Result<()> {
        let r = &self.record;
        ensure!(
            r.evaluator_ref == reference
                && r.publication_id == publication_id
                && r.archive.blake3 == archive
                && r.archive.bytes == bytes
                && r.cases.as_ref().is_some_and(|c| &c.summary == summary),
            "installed official record differs"
        );
        Ok(())
    }
    pub(super) fn position(&self, index: bool, ordinal: usize) -> Result<(usize, usize)> {
        self.record
            .cases
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing signed cases"))?
            .position(index, ordinal)
    }

    pub(super) fn artifact_blake3(&self) -> &str {
        &self.record.artifact.blake3
    }

    #[cfg(feature = "release-verifier")]
    pub(super) fn verify_pages(
        &self,
        payload: &oci::Payload,
        load: impl Fn(&Pin) -> Result<Vec<u8>>,
    ) -> Result<()> {
        if let Some(cases) = &self.record.cases {
            for (i, group) in cases.groups.iter().enumerate() {
                self.verify_group(payload, i, &load(&group.page)?)?;
            }
        }
        Ok(())
    }

    pub(super) fn proof(&self) -> &SignedOfficialManifest {
        &self.signed.signed
    }
    pub(super) fn signer(&self) -> blake3::Hash {
        self.signed.signer
    }

    pub(super) fn authenticate(trust: &Trust, proof: SignedOfficialManifest) -> Result<Self> {
        let (verified, compatible) = Self::inspect(trust, proof)?;
        ensure!(compatible, "unsupported release WIT");
        Ok(verified)
    }

    /// Metadata inspection can report an unknown declaration, but only
    /// authenticate may hand a record to package and case consumers.
    fn inspect(trust: &Trust, proof: SignedOfficialManifest) -> Result<(Self, bool)> {
        let signer = trust.verify_for(Purpose::Record, &proof.manifest, &proof.signature)?;
        let record: Record = serde_json::from_slice(&proof.manifest)?;
        validate_reference(&record.evaluator_ref)?;
        ensure!(
            record.format == FORMAT
                && record.evaluator_ref.starts_with("vigilo/")
                && record
                    .evaluator_ref
                    .split_once(':')
                    .is_some_and(|(_, v)| !v.contains(['-', '+']))
                && valid_hex(&record.source_commit, 40)
                && record.documentation == "README.md"
                && record.license == "evaluators/LICENSE",
            "invalid official release metadata"
        );
        ensure!(
            valid_hash(&record.wit.contract_hash),
            "invalid release WIT hash"
        );
        let compatible = supported_wit(&record.wit)?;
        record
            .artifact
            .validate(PackageLimits::DEFAULT.wasm_bytes)?;
        record
            .archive
            .validate(PackageLimits::DEFAULT.archive_bytes)?;
        record.payload.validate()?;
        if let Some(c) = &record.cases {
            c.validate()?;
        }
        Ok((
            Self {
                signed: std::sync::Arc::new(super::VerifiedOfficialManifest {
                    digest: blake3::hash(&proof.manifest).to_string(),
                    signed: proof,
                    signer,
                    archives: std::collections::HashMap::from([(
                        record.evaluator_ref.clone(),
                        crate::contracts::evaluator_publication::digest(&record.archive.blake3)?,
                    )]),
                }),
                record: std::sync::Arc::new(record),
            },
            compatible,
        ))
    }

    /// Verify the signed claims for display without granting package access.
    pub(super) fn describe(
        trust: &Trust,
        proof: SignedOfficialManifest,
        reference: &str,
        id: PublicationId,
        archive: &Pin,
        wit: &Wit,
    ) -> Result<(blake3::Hash, String)> {
        let (record, _) = Self::inspect(trust, proof)?;
        record.matches(reference, id, archive, wit)?;
        Ok((record.signer(), record.record.artifact.blake3.clone()))
    }

    pub(super) fn matches(
        &self,
        reference: &str,
        id: PublicationId,
        archive: &Pin,
        wit: &Wit,
    ) -> Result<()> {
        let r = &self.record;
        ensure!(
            r.evaluator_ref == reference
                && r.publication_id == id
                && r.archive == *archive
                && r.wit == *wit,
            "release differs from signed history"
        );
        Ok(())
    }

    pub(super) fn signed(&self) -> &std::sync::Arc<super::VerifiedOfficialManifest> {
        &self.signed
    }
    pub(super) fn address(&self) -> &oci::Address {
        &self.record.payload
    }
    pub(super) fn payload(&self, manifest: &[u8]) -> Result<oci::Payload> {
        let r = &self.record;
        r.payload.check(manifest)?;
        let groups = r.cases.as_ref().map_or(&[][..], |c| c.groups.as_slice());
        oci::Payload::parse(
            manifest,
            r.archive.bytes,
            groups.iter().map(|g| g.page.bytes),
        )
    }

    pub(super) fn verify_group(
        &self,
        payload: &oci::Payload,
        index: usize,
        bytes: &[u8],
    ) -> Result<Vec<Pin>> {
        let cases = self
            .record
            .cases
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("no companion groups"))?;
        cases.verify_group(payload, index, bytes)
    }

    /// Use the digest and length collected by the caller's streaming decode.
    pub fn verify_package(
        &self,
        package: &VerifiedPackage,
        bytes: u64,
        digest: blake3::Hash,
    ) -> Result<()> {
        ensure!(
            self.record.archive.bytes == bytes
                && self.record.archive.blake3 == digest.to_hex().as_str(),
            "verified package differs from official release"
        );
        self.record.verify_content(package)
    }
}

impl Record {
    fn verify_content(&self, package: &VerifiedPackage) -> Result<()> {
        let r = self;
        let input = &package.input;
        let summary = &package.summary;
        ensure!(
            r.evaluator_ref == format!("vigilo/{}:{}", input.name, input.version)
                && r.publication_id == summary.publication_id
                && r.artifact.blake3 == summary.artifact_blake3
                && r.artifact.bytes == input.wasm.len() as u64
                && r.wit == summary.wit
                && package.files.contains_key(&r.documentation)
                && r.cases.as_ref().map(|c| &c.summary) == summary.cases.as_ref(),
            "verified package differs from official release"
        );
        Ok(())
    }
}

/// Stop decoding a capped array at the first excess element. Never reserve
/// capacity using a count supplied by the manifest or directory.
pub(super) fn bounded<'de, D, T, const N: usize>(d: D) -> Result<Vec<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    use std::{
        fmt,
        marker::PhantomData,
    };

    use serde::de::{
        Error,
        IgnoredAny,
        SeqAccess,
        Visitor,
    };

    struct List<T, const MAX: usize>(PhantomData<T>);
    impl<'de, T: Deserialize<'de>, const MAX: usize> Visitor<'de> for List<T, MAX> {
        type Value = Vec<T>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "at most {MAX} entries")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<T>, A::Error> {
            let mut rows = Vec::new();
            while rows.len() < MAX {
                match seq.next_element()? {
                    None => return Ok(rows),
                    Some(row) => rows.push(row),
                }
            }
            if seq.next_element::<IgnoredAny>()?.is_some() {
                return Err(A::Error::invalid_length(MAX + 1, &self));
            }
            Ok(rows)
        }
    }
    d.deserialize_seq(List::<T, N>(PhantomData))
}
