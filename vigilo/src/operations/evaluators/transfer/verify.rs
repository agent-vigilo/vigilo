//! Offline verification and confined transfer reads. Authenticate the exact
//! inventory before interpreting it, validate the full set before file work,
//! and release each decoded package and replay spool before the next ordinal.
mod files;
mod schema;
use std::{
    collections::{
        HashMap,
        HashSet,
    },
    io::{
        BufWriter,
        Read,
        Seek,
        Write,
    },
    path::Path,
    sync::Arc,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use files::{
    Budget,
    Cases,
    Directory,
};
pub(super) use schema::{
    commitments,
    entries,
    evidence,
};
use tokio_util::sync::CancellationToken;

use super::{
    ARCHIVE,
    Entry,
    EvaluatorId,
    FORMAT,
    INVENTORY_LIMIT,
    Inventory,
    PublicationEvidence,
    PublicationId,
};
use crate::{
    contracts::{
        evaluator_abi::MAX_DEPENDENCIES,
        evaluator_publication::digest,
    },
    core_evaluators::{
        MAX_CATALOG,
        MAX_SIGNATURE_BYTES,
        OfficialMember,
        OriginalProof,
    },
    dataset_ingestion::sources::Opener,
    evaluator_companions::{
        self,
        CompanionLimits,
        DigestReader,
    },
    evaluator_package::{
        self,
        PackageLimits,
        VerifiedPackage,
    },
    operations::{
        datasets::AssetLimits,
        evaluators::{
            ArchiveReceipt,
            SignedOfficialManifest,
            publisher_trust,
        },
    },
};

/// Local verification limits and independent (namespace, ML-DSA-87 public
/// key PEM) grants. A key shared across namespaces needs a grant for each.
/// Official evidence always requires a bundled official trust root.
#[derive(Default)]
pub struct TransferVerification<'a> {
    pub publisher_keys: &'a [(&'a str, &'a [u8])],
    pub package_limits: PackageLimits,
    pub companions: CompanionLimits,
    pub assets: AssetLimits,
}

/// Verified facts about the bytes read, in inventory order. This is not a
/// destination grant. Recheck the bytes and authority before any later use.
#[derive(Debug)]
pub struct VerifiedTransferEntry {
    pub evaluator_ref: String,
    pub publication_id: PublicationId,
    pub archive_blake3: String,
    pub publication_evidence: PublicationEvidence,
    pub collection_count: usize,
}

/// Verify a complete local directory against an independently supplied
/// lowercase BLAKE3-256 inventory digest. Run on a blocking thread. Reads
/// one package at a time and may use temporary disk for suite replay.
/// Returns no partial result on error, deadline expiry or cancellation.
pub fn verify_transfer(
    root: &Path,
    expected_digest: &str,
    options: &TransferVerification<'_>,
    cancel: &CancellationToken,
) -> Result<Vec<VerifiedTransferEntry>> {
    verify_with(
        root,
        expected_digest,
        options,
        cancel,
        OriginalProof::authenticate,
    )
}

pub(super) type Keys = HashMap<(String, String), Vec<u8>>;
type Authenticate<'a> = dyn Fn(SignedOfficialManifest, &str, &str) -> Result<OriginalProof> + 'a;

pub(crate) fn verify_with(
    root: &Path,
    expected_digest: &str,
    options: &TransferVerification<'_>,
    cancel: &CancellationToken,
    authenticate: impl Fn(SignedOfficialManifest, &str, &str) -> Result<OriginalProof>,
) -> Result<Vec<VerifiedTransferEntry>> {
    let opened = open(root, expected_digest, options, cancel, None)?;
    let mut keys = Keys::new();
    ensure!(
        options.publisher_keys.len() <= MAX_DEPENDENCIES,
        "too many trusted publisher keys"
    );
    for &(namespace, pem) in options.publisher_keys {
        opened.budget.check()?;
        crate::operations::evaluators::namespace(namespace)?;
        let der = publisher_trust::public_key(pem)?;
        keys.insert((namespace.to_owned(), blake3::hash(&der).to_string()), der);
    }
    opened.verify(options, &keys, authenticate, |_| Ok(()))
}

/// Keep the authenticated selection and its original directory handle together
/// across the destination's bounded metadata lookup.
pub(super) struct Opened {
    root: Directory,
    budget: Budget,
    pub inventory: Inventory,
}

pub(super) fn open(
    root: &Path,
    expected_digest: &str,
    options: &TransferVerification<'_>,
    cancel: &CancellationToken,
    admission: Option<tokio::sync::OwnedSemaphorePermit>,
) -> Result<Opened> {
    let expected = digest(expected_digest)?;
    options.package_limits.validate()?;
    options.companions.validate(options.assets)?;
    let budget = Budget::new(
        cancel,
        options.companions.transfer.staging_seconds,
        admission,
    );
    let root = Directory::root(root, budget.clone())?;
    let bytes = root.read("inventory.json", INVENTORY_LIMIT as u64)?;
    ensure!(
        blake3::hash(&bytes) == expected,
        "transfer inventory digest mismatch"
    );
    ensure!(
        bytes.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'{'),
        "expected inventory object"
    );
    let inventory: Inventory =
        serde_json::from_slice(&bytes).context("invalid transfer inventory")?;
    ensure!(inventory.format == FORMAT, "unsupported transfer format");
    let mut ids = HashSet::new();
    let mut previous = "";
    for entry in &inventory.publications {
        budget.check()?;
        ensure!(
            previous < entry.evaluator_ref.as_str() && ids.insert(entry.publication_id),
            "unordered or duplicate transfer publication"
        );
        previous = &entry.evaluator_ref;
        ensure!(
            (1..=options.package_limits.archive_bytes).contains(&entry.archive_bytes),
            "archive outside transfer limits"
        );
        EvaluatorId::parse(previous)?;
        digest(&entry.archive_blake3)?;
    }
    root.exact(
        std::iter::once("inventory.json".into())
            .chain((0..inventory.publications.len()).map(|i| format!("{i:03}"))),
    )?;
    Ok(Opened {
        root,
        budget,
        inventory,
    })
}

impl Opened {
    pub(super) fn verify(
        self,
        options: &TransferVerification<'_>,
        keys: &Keys,
        authenticate: impl Fn(SignedOfficialManifest, &str, &str) -> Result<OriginalProof>,
        mut prepare: impl FnMut(evaluator_package::PackageInput) -> Result<()>,
    ) -> Result<Vec<VerifiedTransferEntry>> {
        let Self {
            root,
            budget,
            inventory,
        } = self;
        for entry in &inventory.publications {
            budget.check()?;
            let id = EvaluatorId::parse(&entry.evaluator_ref)?;
            let archive = digest(&entry.archive_blake3)?;
            match &entry.publication_evidence {
                PublicationEvidence::Publisher { key_id, .. } => {
                    let der = keys
                        .get(&(id.namespace, key_id.clone()))
                        .context("untrusted publisher key for namespace")?;
                    entry.publication_evidence.verify_retained_publisher(
                        &entry.evaluator_ref,
                        archive,
                        der,
                    )?;
                }
                PublicationEvidence::Official {
                    archive_blake3,
                    manifest_digest,
                    signer_id,
                } => {
                    ensure!(
                        id.namespace() == "vigilo" && archive_blake3 == &entry.archive_blake3,
                        "official reference or archive mismatch"
                    );
                    digest(manifest_digest)?;
                    digest(signer_id)?;
                }
            }
        }
        let mut verified = Vec::with_capacity(inventory.publications.len());
        for (i, entry) in inventory.publications.into_iter().enumerate() {
            let dir = root.child(&format!("{i:03}"))?;
            verified.push(
                verify_entry(&dir, entry, options, &authenticate, &mut prepare)
                    .with_context(|| format!("verify transfer ordinal {i:03}"))?,
            );
        }
        budget.check()?;
        Ok(verified)
    }
}

fn original_proof(
    dir: &Directory,
    entry: &Entry,
    authenticate: &Authenticate<'_>,
) -> Result<Option<OriginalProof>> {
    if let PublicationEvidence::Official {
        manifest_digest,
        signer_id,
        ..
    } = &entry.publication_evidence
    {
        Ok(Some(authenticate(
            SignedOfficialManifest {
                manifest: dir.read("manifest.json", MAX_CATALOG)?,
                signature: dir.read("manifest.jws", MAX_SIGNATURE_BYTES)?,
            },
            manifest_digest,
            signer_id,
        )?))
    } else {
        Ok(None)
    }
}

/// Both preflight and publication bind the exact package and companion
/// presence to the original signer, independently of the active catalog.
fn official_assets(
    original: Option<&OriginalProof>,
    entry: &Entry,
    package: &VerifiedPackage,
) -> Result<Option<OfficialMember>> {
    let Some(original) = original else {
        return Ok(None);
    };
    let claims = original.member(
        &entry.evaluator_ref,
        entry.archive_bytes,
        &entry.archive_blake3,
        &package.summary.artifact_blake3,
        &package.input.abi,
    )?;
    let assets = claims
        .map(|member| member.verify(package))
        .transpose()?
        .flatten();
    ensure!(
        assets.is_some() == entry.cases.is_some(),
        "official suite presence mismatch"
    );
    Ok(assets)
}

fn verify_entry(
    dir: &Directory,
    entry: Entry,
    options: &TransferVerification<'_>,
    authenticate: &Authenticate<'_>,
    prepare: &mut impl FnMut(evaluator_package::PackageInput) -> Result<()>,
) -> Result<VerifiedTransferEntry> {
    let file = archive(dir, &entry)?;
    let mut reader = DigestReader::new(file);
    let package = evaluator_package::decode(&mut reader, options.package_limits)?;
    let id = EvaluatorId::parse(&entry.evaluator_ref)?;
    ensure!(
        reader.digest.count() == entry.archive_bytes
            && reader.digest.finalize().to_hex().as_str() == entry.archive_blake3
            && package.summary.publication_id == entry.publication_id
            && id.name() == package.input.name
            && id.version() == package.input.version,
        "archive content or publication identity mismatch"
    );
    let original = original_proof(dir, &entry, authenticate)?;
    let official = official_assets(original.as_ref(), &entry, &package)?;
    let collection_count = match (&entry.cases, &package.summary.cases) {
        (None, None) => 0,
        (Some(pins), Some(summary)) if pins.matches(summary) => {
            verify_cases(dir, &package, options, official)?;
            summary.collections.len()
        }
        _ => anyhow::bail!("companion commitments differ from archive"),
    };
    prepare(package.input)?;
    Ok(VerifiedTransferEntry {
        evaluator_ref: entry.evaluator_ref,
        publication_id: entry.publication_id,
        archive_blake3: entry.archive_blake3,
        publication_evidence: entry.publication_evidence,
        collection_count,
    })
}

fn verify_cases(
    dir: &Directory,
    package: &VerifiedPackage,
    options: &TransferVerification<'_>,
    official: Option<OfficialMember>,
) -> Result<()> {
    let summary = package
        .summary
        .cases
        .as_ref()
        .context("missing case summary")?;
    let source = case_source(dir)?;
    let mut index = official
        .as_ref()
        .map(|_| tempfile::tempfile().map(BufWriter::new))
        .transpose()?;
    let members = evaluator_companions::check_opened(
        Opener::Host(source.clone()),
        summary,
        &package.files,
        options.companions,
        options.assets,
        index.as_mut(),
        |names| source.volumes.exact(names),
    )?;
    if let (Some(pins), Some(mut index)) = (official, index) {
        index.rewind()?;
        pins.verify_replay(
            summary,
            &members,
            index.into_inner().map_err(|e| e.into_error())?,
        )?;
    }
    Ok(())
}

fn archive(dir: &Directory, entry: &Entry) -> Result<files::CheckedFile> {
    let mut names = vec![ARCHIVE];
    if entry.cases.is_some() {
        names.push("package.tar.gz.cases");
    }
    if matches!(
        entry.publication_evidence,
        PublicationEvidence::Official { .. }
    ) {
        names.extend(["manifest.json", "manifest.jws"]);
    }
    dir.exact(names.into_iter().map(String::from))?;
    let file = dir.file(ARCHIVE)?;
    ensure!(file.len == entry.archive_bytes, "archive length mismatch");
    Ok(file)
}

fn case_source(dir: &Directory) -> Result<Arc<Cases>> {
    let root = dir.child("package.tar.gz.cases")?;
    root.exact(["inventory.jsonl".into(), "volumes".into()])?;
    let volumes = root.child("volumes")?;
    Ok(Arc::new(Cases { root, volumes }))
}

impl Opened {
    /// Reopen the exact ordinal under the pinned directory handle. Never
    /// delegate a transfer path to the trusted local development reader.
    pub(super) async fn prepare_publication(
        self: &Arc<Self>,
        client: &super::EvaluatorClient,
        i: usize,
        cancel: &CancellationToken,
    ) -> Result<crate::operations::evaluators::PreparedPackage> {
        let source = self.clone();
        let authority = client.clone();
        let (file, cases, official) = tokio::task::spawn_blocking(move || -> Result<_> {
            let entry = &source.inventory.publications[i];
            let dir = source.root.child(&format!("{i:03}"))?;
            let file = archive(&dir, entry)?;
            let cases = entry
                .cases
                .as_ref()
                .map(|_| case_source(&dir))
                .transpose()?;
            let official = original_proof(&dir, entry, &|proof, digest, signer| {
                authority.original_proof(proof, digest, signer)
            })?;
            Ok((file, cases, official))
        })
        .await??;
        let entry = &self.inventory.publications[i];
        let companions = client.runtime.options.companions;
        let assets = client.runtime.options.assets;
        let expected = (entry.archive_bytes, digest(&entry.archive_blake3)?);
        // Keep the checked reader, both permits and scratch work together.
        // Dropping an async file alone can leave its underlying read queued.
        let permit = client.preparation_permit(cancel).await?;
        let receipt = tokio::task::spawn_blocking(move || -> Result<ArchiveReceipt> {
            let mut reader = DigestReader::new(file.take(expected.0 + 1));
            let mut scratch = tempfile::NamedTempFile::new()?;
            let mut out = BufWriter::with_capacity(32 * 1024, &mut scratch);
            let length = std::io::copy(&mut reader, &mut out)?;
            let archive_blake3 = reader.digest.finalize();
            ensure!(
                (length, archive_blake3) == expected,
                super::Error::InvalidInput("archive changed during import")
            );
            out.flush()?;
            drop(out);
            Ok(ArchiveReceipt {
                file: scratch,
                length,
                archive_blake3,
                permit,
            })
        })
        .await??;
        let signed = official.as_ref().map(|o| o.signed().clone());
        let source = self.clone();
        let prepared = client
            .prepare_receipt(receipt, false, cancel, move |package| {
                let entry = &source.inventory.publications[i];
                let signed_cases = official_assets(official.as_ref(), entry, package)?;
                match (cases, &entry.cases, &package.summary.cases) {
                    (None, None, None) => Ok(None),
                    (Some(source), Some(pins), Some(summary)) if pins.matches(summary) => {
                        let mut suite = evaluator_companions::VerifiedSuite::prepare_opened(
                            source.clone(),
                            summary,
                            &package.files,
                            companions,
                            assets,
                            |names| source.volumes.exact(names),
                        )?;
                        if let Some(assets) = signed_cases {
                            assets.verify_replay(
                                &suite.summary,
                                &suite.members,
                                suite.index.try_clone()?,
                            )?;
                            suite.index.rewind()?;
                        }
                        Ok(Some(suite))
                    }
                    _ => anyhow::bail!("case commitments changed during import"),
                }
            })
            .await?;
        let id = EvaluatorId::parse(&entry.evaluator_ref)?;
        ensure!(
            prepared.publication_id() == entry.publication_id
                && id.name() == prepared.name()
                && id.version() == prepared.version(),
            "package changed during import"
        );
        Ok(match signed {
            Some(manifest) => prepared.with_official_manifest(manifest),
            None => prepared,
        })
    }
}
