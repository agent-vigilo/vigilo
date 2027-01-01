//! Portable transfer of authenticated frozen evaluator dependencies.
//! Selection and proof reads are batched. No database connection spans file
//! transfer. Only a complete, rechecked bundle can become visible.
mod companions;
mod directory;
mod import;
mod preflight;
pub use import::{
    ImportFailure,
    ImportProgress,
};
pub(super) mod registry;
mod verify;
use std::{
    collections::{
        BTreeMap,
        HashSet,
    },
    path::Path,
    time::Duration,
};

use anyhow::{
    Context,
    ensure,
};
use registry::Receipt;
use serde::Serialize;
use tokio_util::sync::CancellationToken;
#[cfg(test)]
pub(crate) use verify::verify_with;
pub use verify::{
    TransferVerification,
    VerifiedTransferEntry,
    verify_transfer,
};

use super::{
    Error,
    EvaluatorClient,
    EvaluatorId,
    EvaluatorSelector,
    PublicationEvidence,
    PublicationId,
    RegistryBinding,
    assets::ARCHIVE,
};
use crate::{
    contracts::{
        case_storage::identity::canonical_json,
        evaluator_abi::ResolvedEvaluator,
    },
    core_evaluators::{
        OfficialMember,
        OriginalProof,
    },
    evaluator_package,
};

// Test keys are confined to one client. Production always authenticates
// retained proofs against the bundled trust roots.
#[cfg(test)]
pub(super) type TestProof = std::sync::Arc<
    dyn Fn(super::SignedOfficialManifest, &str, &str) -> anyhow::Result<OriginalProof>
        + Send
        + Sync,
>;

impl EvaluatorClient {
    pub(super) fn original_proof(
        &self,
        proof: super::SignedOfficialManifest,
        digest: &str,
        signer: &str,
    ) -> anyhow::Result<OriginalProof> {
        #[cfg(test)]
        if let Some(authenticate) = &self.test_proof {
            return authenticate(proof, digest, signer);
        }
        OriginalProof::authenticate(proof, digest, signer)
    }
}

/// Locked profile bytes and explicit companion selection. The embedding host
/// chooses the output location independently of the request.
pub struct ExportRequest<'a> {
    pub profile: Option<&'a [u8]>,
    pub case_sources: &'a [EvaluatorSelector],
    pub include_cases: bool,
}

/// Share this digest independently of the directory to pin its exact inventory.
#[derive(Serialize, Debug)]
pub struct ExportReceipt {
    pub digest: String,
}

const FORMAT: &str = "vigilo/evaluator-transfer/v1";
const INVENTORY_LIMIT: usize = 8 * 1024 * 1024;

#[derive(Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Inventory {
    format: String,
    #[serde(deserialize_with = "verify::entries")]
    publications: Vec<Entry>,
}

#[derive(Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    evaluator_ref: String,
    publication_id: PublicationId,
    archive_bytes: u64,
    archive_blake3: String,
    #[serde(deserialize_with = "verify::evidence")]
    publication_evidence: PublicationEvidence,
    #[serde(deserialize_with = "verify::commitments")]
    cases: Option<Commitments>,
}

#[derive(Clone, Serialize, serde::Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Commitments {
    inventory_bytes: u64,
    inventory_blake3: String,
    root_bytes: u64,
    root_blake3: String,
}

impl Commitments {
    fn matches(&self, summary: &evaluator_package::companions::Summary) -> bool {
        self.inventory_bytes == summary.inventory_bytes
            && self.inventory_blake3 == summary.inventory_blake3
            && self.root_bytes == summary.root_bytes
            && self.root_blake3 == summary.root_blake3
    }
}

impl EvaluatorClient {
    /// Write authenticated packages under a trusted host-owned parent.
    /// Require explicit consent for every complete case suite.
    /// Cancellation before publication discards staging.
    pub async fn export_evaluators(
        &self,
        request: ExportRequest<'_>,
        destination: &Path,
        cancel: &CancellationToken,
    ) -> Result<ExportReceipt, Error> {
        let limit = self.runtime.options.companions.transfer.staging_seconds;
        // Keep storage and database futures off the embedding caller's stack.
        let work = Box::pin(self.stage_export(request, destination));
        let (dir, digest) = tokio::select! {
            biased;
            _=cancel.cancelled()=>return Err(Error::Cancelled),
            result=tokio::time::timeout(Duration::from_secs(limit),work)=>result
                .map_err(|_|Error::Dependency(anyhow::anyhow!("evaluator export timed out")))?
                .map_err(|err| match err.downcast::<Error>(){Ok(e)=>e,Err(e)=>Error::Dependency(e)})?,
        };
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        directory::commit(dir, destination).map_err(|err| Error::Dependency(err.into()))?;
        Ok(ExportReceipt { digest })
    }

    async fn stage_export(
        &self,
        request: ExportRequest<'_>,
        destination: &Path,
    ) -> anyhow::Result<(tempfile::TempDir, String)> {
        let sources = request.case_sources;
        if sources.len() > 64 || (!sources.is_empty() && !request.include_cases) {
            return Err(Error::InvalidInput(
                "expected at most 64 case sources with --include-cases",
            )
            .into());
        }
        let pins = sources
            .iter()
            .map(|s| {
                s.publication_id()
                    .ok_or(Error::InvalidInput("expected pinned case source"))
            })
            .collect::<Result<HashSet<_>, _>>()?;
        let profile = request
            .profile
            .map(|bytes| self.parse_profile(bytes).map(|(_, p)| p))
            .transpose()?;
        if profile.is_none() && pins.is_empty() {
            return Err(Error::InvalidInput("expected a locked profile or case sources").into());
        }
        self.validate_release_permissions().await?;
        let mut selected = super::bounded(async {
            let mut connection = self.connection().await?;
            let resolved = crate::db::workflows::run_profile_validation::resolve_export_with(
                &mut connection,
                profile.as_ref(),
                sources,
            )
            .await?;
            connection.finish().await?;
            Ok(resolved)
        })
        .await?;
        selected.sort_by(|a, b| a.evaluator_ref.cmp(&b.evaluator_ref));
        let ids = selected.iter().map(|d| d.evaluator_id).collect::<Vec<_>>();
        let store = self.runtime.registry_storage().await?;
        // Bound simultaneous proof batches and archive streams per binding.
        let _admission = store.stage_permit().await?;
        let rows = registry::receipts(self, &ids).await?;
        let limits = self.runtime.options.package_limits;
        let mut publications = Vec::with_capacity(rows.len());
        let mut groups = BTreeMap::new();
        for (index, (r, dep)) in rows.iter().zip(&selected).enumerate() {
            ensure!(
                r.attempt_id == dep.evaluator_id
                    && r.registry_ref == dep.evaluator_ref
                    && r.publication_id.parse::<PublicationId>()? == dep.publication_id,
                "registry release differs from selected publication"
            );
            if r.cases.is_some() && !request.include_cases {
                return Err(
                    Error::InvalidInput("case-bearing release requires --include-cases").into(),
                );
            }
            if pins.contains(&dep.publication_id) && r.cases.is_none() {
                return Err(Error::InvalidInput("case source has no bundled cases").into());
            }
            store.validate_member(
                r.registry,
                r.attempt_id,
                &r.binding,
                &r.archive,
                None,
                limits,
            )?;
            r.verify_origin()?;
            if let PublicationEvidence::Official {
                manifest_digest,
                signer_id,
                ..
            } = &r.evidence.0
            {
                groups
                    .entry((manifest_digest.as_str(), signer_id.as_str()))
                    .or_insert_with(Vec::new)
                    .push(index);
            }
            publications.push(Entry {
                evaluator_ref: dep.evaluator_ref.clone(),
                publication_id: dep.publication_id,
                archive_bytes: r.archive.bytes,
                archive_blake3: r.archive.blake3.clone(),
                publication_evidence: r.evidence.0.clone(),
                cases: r.cases.as_ref().map(|c| c.0.clone()),
            });
        }
        let inventory = Inventory {
            format: FORMAT.into(),
            publications,
        };
        let bytes = serde_json::to_vec(&canonical_json(&serde_json::to_value(inventory)?))?;
        ensure!(
            bytes.len() <= INVENTORY_LIMIT,
            "export inventory exceeds 8 MiB"
        );
        if rows.iter().any(|r| r.cases.is_some()) {
            self.suite_permissions().await?;
        }
        let mut official = BTreeMap::new();
        let dir = directory::stage(destination)?;
        for i in 0..rows.len() {
            std::fs::create_dir(dir.path().join(format!("{i:03}")))?;
        }
        let groups = groups.into_iter().collect::<Vec<_>>();
        for batch in groups.chunks(4) {
            let representatives = batch
                .iter()
                .map(|(_, indexes)| ids[indexes[0]])
                .collect::<Vec<_>>();
            let proofs = registry::proofs(self, &representatives).await?;
            for (((digest, signer), indexes), proof) in batch.iter().zip(proofs) {
                let original = self.original_proof(proof, digest, signer)?;
                for &index in indexes {
                    let dep = &selected[index];
                    let archive = &rows[index].archive;
                    let proof = original.signed().proof().1;
                    let claims = original.member(
                        &dep.evaluator_ref,
                        archive.bytes,
                        &archive.blake3,
                        &dep.content_hash,
                        &dep.abi,
                    )?;
                    if let Some(claims) = claims {
                        official.insert(index, claims);
                    }
                    let root = dir.path().join(format!("{index:03}"));
                    tokio::fs::write(root.join("manifest.json"), &proof.manifest).await?;
                    tokio::fs::write(root.join("manifest.jws"), &proof.signature).await?;
                }
            }
        }
        let mut pages = registry::Pages::new(&rows);
        let mut order = (0..rows.len()).collect::<Vec<_>>();
        order.sort_unstable_by_key(|&i| rows[i].stage);
        for i in order {
            let (row, dep) = (&rows[i], &selected[i]);
            let path = dir.path().join(format!("{i:03}")).join(ARCHIVE);
            if let Some((suite, assets)) =
                Box::pin(self.export_archive(store, row, dep, &path, official.remove(&i))).await?
            {
                Box::pin(suite.export(self, row, &path, assets, &mut pages)).await?;
            }
        }
        pages.finish(self).await?;
        let digest = blake3::hash(&bytes).to_string();
        tokio::fs::write(dir.path().join("inventory.json"), bytes).await?;
        registry::recheck(self, &ids).await?;
        Ok((dir, digest))
    }

    async fn export_archive(
        &self,
        store: &RegistryBinding,
        row: &Receipt,
        dep: &ResolvedEvaluator,
        path: &Path,
        claims: Option<OfficialMember>,
    ) -> anyhow::Result<Option<(companions::Suite, Option<OfficialMember>)>> {
        let mut file = companions::copy_object(
            store,
            &row.archive,
            path,
            self.runtime.options.companions.transfer,
        )
        .await?
        .into_std()
        .await;
        let permit = self.runtime.prepare.clone().acquire_owned().await?;
        let limits = self.runtime.options.package_limits;
        let (name, version, abi, summary, files, assets) =
            tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
                use std::io::Seek;
                let _permit = permit;
                file.rewind()?;
                let package = evaluator_package::decode(file, limits)?;
                let assets = claims
                    .map(|member| member.verify(&package))
                    .transpose()?
                    .flatten();
                Ok((
                    package.input.name,
                    package.input.version,
                    package.input.abi,
                    package.summary,
                    package.files,
                    assets,
                ))
            })
            .await
            .context("archive verification task failed")??;
        let id = EvaluatorId::parse(&dep.evaluator_ref)?;
        ensure!(
            name == id.name()
                && version == id.version()
                && abi == dep.abi
                && summary.publication_id == dep.publication_id
                && summary.artifact_blake3 == dep.content_hash
                && summary.cases.is_some() == row.cases.is_some(),
            "archive does not match the selected evaluator"
        );
        if matches!(row.evidence.0, PublicationEvidence::Official { .. }) {
            ensure!(
                assets.is_some() == row.cases.is_some(),
                "official companion attribution differs"
            );
        }
        Ok(summary
            .cases
            .map(|summary| (companions::Suite { summary, files }, assets)))
    }
}
