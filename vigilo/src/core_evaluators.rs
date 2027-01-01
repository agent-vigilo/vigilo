//! Official evaluator discovery, signed evidence and source access.
//!
//! Read-only discovery authenticates OCI or mirror metadata independently
//! of the installation workflow. Each reader shares admission across clones.
//! The embedding host supplies trust roots and owns checkpoint persistence.
//!
use std::{
    collections::{
        HashMap,
        HashSet,
    },
    sync::Arc,
};

use anyhow::{
    Context as _,
    ensure,
};
use serde::Deserialize;

use crate::{
    db::tables::evaluators::EvaluatorRuntimeMetadata,
    evaluator_abi::resolve_declaration,
    evaluator_package::Wit,
    operations::evaluators::SignedOfficialManifest,
};

pub(crate) mod checkpoint;
mod companions;
pub(crate) use companions::{
    Assets as OfficialAssets,
    Companions,
};
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "package admission helpers used by the release verifier"
    )
)]
pub(crate) mod directory;
mod http;
mod offline;
mod online;
pub(crate) use signing::Trust;
pub(crate) use source::{
    Reader,
    cases::Access as CaseAccess,
};
#[cfg(feature = "release-verifier")]
pub mod publisher;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "package and case verification used by source qualification"
    )
)]
mod record;
#[cfg(feature = "evaluator-oci-services")]
pub mod rehearsal;
#[cfg_attr(
    not(feature = "evaluator-oci-services"),
    expect(
        dead_code,
        reason = "payload and companion reads used by source qualification"
    )
)]
mod source;
pub(crate) use record::transfer::{
    OfficialMember,
    OriginalProof,
};
mod signing;
pub(crate) use signing::MAX_SIGNATURE_BYTES;
pub(crate) const MAX_CATALOG: u64 = 4 * 1024 * 1024;
const FORMAT: &str = "vigilo/core-evaluators/v3";

fn collection_key(value: &str) -> anyhow::Result<(chrono::NaiveDate, u32)> {
    let (date, sequence) = value.rsplit_once('.').context("expected YYYY.MM.DD.N")?;
    ensure!(
        date.len() == 10
            && date
                .get(..4)
                .is_some_and(|year| year.bytes().all(|b| b.is_ascii_digit()) && year != "0000"),
        "expected positive four-digit year"
    );
    let date = chrono::NaiveDate::parse_from_str(date, "%Y.%m.%d")?;
    let sequence: u32 = sequence.parse()?;
    ensure!(
        sequence > 0 && value == format!("{}.{sequence}", date.format("%Y.%m.%d")),
        "expected canonical YYYY.MM.DD.N with N >= 1"
    );
    Ok((date, sequence))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(test, derive(serde::Serialize))]
struct Catalog {
    format: String,
    collection: String,
    source_commit: String,
    evaluators: Vec<Entry>,
    #[serde(skip)]
    signed: Option<Arc<VerifiedOfficialManifest>>,
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
#[cfg_attr(test, derive(serde::Serialize))]
struct Entry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cases: Option<companions::Assets>,
    name: String,
    version: String,
    asset: String,
    size_bytes: u64,
    archive_blake3: String,
    artifact_blake3: String,
    wit: Wit,
}

pub(crate) fn valid_hash(value: &str) -> bool {
    valid_hex(value, 64)
}

fn valid_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Only the authenticated catalog parser can issue this receipt. Every entry
/// uses the same signed bytes, so verification and indexing happen once.
pub(crate) struct VerifiedOfficialManifest {
    digest: String,
    signer: blake3::Hash,
    archives: HashMap<String, blake3::Hash>,
    signed: SignedOfficialManifest,
}

impl VerifiedOfficialManifest {
    pub(crate) fn signer_id(&self) -> String {
        self.signer.to_string()
    }

    pub(crate) fn proof(&self) -> (&str, &SignedOfficialManifest) {
        (&self.digest, &self.signed)
    }

    /// Match exact bytes and address before attributing a signature to a package.
    pub(crate) fn verify_archive(
        &self,
        reference: &str,
        archive: blake3::Hash,
    ) -> anyhow::Result<()> {
        if self.archives.get(reference) != Some(&archive) {
            return Err(crate::operations::Error::InvalidInput(
                "official evaluator archive differs from signed manifest",
            )
            .into());
        }
        Ok(())
    }
}

/// A retained original authenticated independently of discovery and later
/// collections. Index once even when several exports share this proof.
pub(crate) struct OriginalCatalog {
    collection: String,
    pub(crate) signed: Arc<VerifiedOfficialManifest>,
    entries: HashMap<String, Entry>,
}

impl OriginalCatalog {
    fn from_trust(
        trust: &Trust,
        proof: SignedOfficialManifest,
        digest: &str,
        signer: &str,
    ) -> anyhow::Result<Self> {
        let catalog =
            Catalog::authenticate_body(trust, proof.manifest, proof.signature, None, u64::MAX)?;
        let signed = catalog.signed.context("missing original official proof")?;
        ensure!(
            signed.digest == digest && signed.signer_id() == signer,
            "official proof attribution differs"
        );
        Ok(Self {
            signed,
            collection: catalog.collection,
            entries: catalog
                .evaluators
                .into_iter()
                .map(|e| (format!("vigilo/{}:{}", e.name, e.version), e))
                .collect(),
        })
    }

    pub(crate) fn verify_member(
        &self,
        reference: &str,
        bytes: u64,
        archive: &str,
        wasm: &str,
        abi: &crate::contracts::evaluator_abi::EvaluatorAbiIdentity,
    ) -> anyhow::Result<(&SignedOfficialManifest, Option<OfficialAssets>)> {
        let entry = self
            .entries
            .get(reference)
            .context("missing signed official release")?;
        ensure!(
            entry.size_bytes == bytes && entry.archive_blake3 == archive,
            "official archive or companion commitments differ"
        );
        verify_artifact(wasm, abi, entry)?;
        Ok((self.signed.proof().1, entry.cases.clone()))
    }
}

impl Catalog {
    /// Index only entries decoded from this exact authenticated catalog. Admission
    /// can then check the reference and digest together without reparsing the JWS.
    #[cfg(test)]
    fn authenticate(
        trust: &signing::Trust,
        bytes: Vec<u8>,
        signature: Vec<u8>,
        collection: &str,
        archive_bytes: u64,
    ) -> anyhow::Result<Self> {
        Self::authenticate_body(trust, bytes, signature, Some(collection), archive_bytes)
    }

    fn authenticate_body(
        trust: &Trust,
        bytes: Vec<u8>,
        signature: Vec<u8>,
        collection: Option<&str>,
        archive_bytes: u64,
    ) -> anyhow::Result<Self> {
        ensure!(
            bytes.len() as u64 <= MAX_CATALOG && signature.len() as u64 <= MAX_SIGNATURE_BYTES,
            "official proof exceeds limits"
        );
        let signer = trust.verify(&bytes, &signature)?;
        let mut catalog: Self = serde_json::from_slice(&bytes)?;
        collection_key(&catalog.collection)?;
        let archives =
            catalog.validate(collection.unwrap_or(&catalog.collection), archive_bytes)?;
        catalog.signed = Some(Arc::new(VerifiedOfficialManifest {
            digest: blake3::hash(&bytes).to_string(),
            signed: SignedOfficialManifest {
                manifest: bytes,
                signature,
            },
            signer,
            archives,
        }));
        Ok(catalog)
    }

    /// Rejects malformed catalogs before deciding whether their ABI is supported.
    fn validate(
        &self,
        collection: &str,
        archive_bytes: u64,
    ) -> anyhow::Result<HashMap<String, blake3::Hash>> {
        use crate::contracts::{
            evaluator_publication::digest,
            evaluator_ref::{
                MAX_REFERENCE_BYTES,
                validate_identity,
            },
        };
        ensure!(
            self.format == FORMAT && self.collection == collection,
            "catalog format or collection mismatch"
        );
        ensure!(
            valid_hex(&self.source_commit, 40),
            "invalid evaluator source commit"
        );
        ensure!(
            !self.evaluators.is_empty() && self.evaluators.len() <= 1000,
            "catalog must contain 1..=1000 evaluators"
        );
        let mut names = HashSet::with_capacity(self.evaluators.len());
        let mut archives = HashMap::with_capacity(self.evaluators.len());
        for entry in &self.evaluators {
            ensure!(
                "vigilo/:".len() + entry.name.len() + entry.version.len() <= MAX_REFERENCE_BYTES,
                "official evaluator reference exceeds limit"
            );
            validate_identity(&entry.name, &entry.version)?;
            ensure!(
                !entry.version.contains(['-', '+']),
                "expected a stable three-part official version"
            );
            if let Some(c) = &entry.cases {
                c.validate()?;
            }
            ensure!(names.insert(&entry.name), "duplicate evaluator name");
            ensure!(
                entry.asset == format!("{}-{}.tar.gz", entry.name, entry.version),
                "unexpected evaluator asset name"
            );
            ensure!(
                entry.size_bytes > 0 && entry.size_bytes <= archive_bytes,
                "invalid evaluator archive size"
            );
            ensure!(
                valid_hash(&entry.artifact_blake3) && valid_hash(&entry.wit.contract_hash),
                "invalid catalog checksum"
            );
            archives.insert(
                format!("vigilo/{}:{}", entry.name, entry.version),
                digest(&entry.archive_blake3).context("invalid catalog checksum")?,
            );
        }
        Ok(archives)
    }
}

/// Unknown declarations may be skipped during discovery. A changed
/// contract on an existing adapter is never an incompatibility fallback.
fn supported_wit(wit: &Wit) -> anyhow::Result<bool> {
    let Ok(adapter) = resolve_declaration(&wit.package, &wit.world, &wit.interface, &wit.version)
    else {
        return Ok(false);
    };
    ensure!(
        adapter.identity().contract_hash == wit.contract_hash,
        "catalog changes a supported WIT contract"
    );
    Ok(true)
}

fn asset_url(collection: &str, asset: &str) -> anyhow::Result<reqwest::Url> {
    let mut url = reqwest::Url::parse("https://github.com/agent-vigilo/vigilo/releases/download/")?;
    url.path_segments_mut()
        .map_err(|_| anyhow::anyhow!("invalid release URL"))?
        .pop_if_empty()
        .push(&format!("evaluators/{collection}"))
        .push(asset);
    Ok(url)
}

pub(crate) fn verify_runtime(
    existing: &EvaluatorRuntimeMetadata,
    artifact: &str,
    wit: &Wit,
) -> anyhow::Result<()> {
    ensure!(
        existing.content_hash == artifact
            && existing.abi_contract_hash == wit.contract_hash
            && existing.interface_name == format!("{}/{}", wit.package, wit.interface)
            && existing.interface_version == wit.version
            && existing.wit_world == wit.world
            && existing.abi_adapter
                == resolve_declaration(&wit.package, &wit.world, &wit.interface, &wit.version)?
                    .identity()
                    .adapter,
        "installed evaluator conflicts with catalog"
    );
    Ok(())
}

fn verify_artifact(
    hash: &str,
    abi: &crate::contracts::evaluator_abi::EvaluatorAbiIdentity,
    entry: &Entry,
) -> anyhow::Result<()> {
    ensure!(
        hash == entry.artifact_blake3
            && abi.package == entry.wit.package
            && abi.world == entry.wit.world
            && abi.interface == entry.wit.interface
            && abi.version == entry.wit.version
            && abi.contract_hash == entry.wit.contract_hash,
        "package does not match catalog"
    );
    Ok(())
}

#[cfg(test)]
mod tests;
