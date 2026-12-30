//! Export authorized frozen evaluator dependencies to a private directory.
//! Selection and proof reads are batched. No database connection spans file
//! transfer. Only a complete, rechecked bundle can become visible.
mod directory;
mod registry;

use std::{
    collections::BTreeMap,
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
    core_evaluators::OriginalCatalog,
    evaluator_package,
};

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

#[derive(Serialize)]
struct Inventory<'a> {
    format: &'static str,
    publications: Vec<Entry<'a>>,
}

#[derive(Serialize)]
struct Entry<'a> {
    evaluator_ref: &'a str,
    publication_id: PublicationId,
    archive_bytes: u64,
    archive_blake3: &'a str,
    publication_evidence: &'a PublicationEvidence,
    cases: (),
}

impl EvaluatorClient {
    /// Write an authenticated archive-only export to a new directory under
    /// a trusted host-owned parent. Reject unpinned profiles and any release
    /// with case material. Cancellation before publication discards staging.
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
        if !request.case_sources.is_empty() {
            return Err(Error::InvalidInput("case source export is unavailable").into());
        }
        let (_, profile) = self.parse_profile(
            request
                .profile
                .ok_or(Error::InvalidInput("expected a locked profile"))?,
        )?;
        for binding in profile.case_groups.iter().flat_map(|g| &g.evaluators) {
            if EvaluatorSelector::parse(&binding.evaluator_ref)?
                .publication_id()
                .is_none()
            {
                return Err(Error::InvalidInput("export requires a fully locked profile").into());
            }
        }
        let mut selected = self.resolve_profile(&profile).await?;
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
            if r.has_cases {
                return Err(Error::InvalidInput(if request.include_cases {
                    "case-bearing export is unavailable"
                } else {
                    "case-bearing release requires --include-cases"
                })
                .into());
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
                evaluator_ref: &dep.evaluator_ref,
                publication_id: dep.publication_id,
                archive_bytes: r.archive.bytes,
                archive_blake3: &r.archive.blake3,
                publication_evidence: &r.evidence,
                cases: (),
            });
        }
        let inventory = Inventory {
            format: "vigilo/evaluator-transfer/v1",
            publications,
        };
        let bytes = serde_json::to_vec(&canonical_json(&serde_json::to_value(inventory)?))?;
        ensure!(
            bytes.len() <= 8 * 1024 * 1024,
            "export inventory exceeds 8 MiB"
        );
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
                let original = OriginalCatalog::authenticate(proof, digest, signer)?;
                for &index in indexes {
                    let dep = &selected[index];
                    let archive = &rows[index].archive;
                    let proof = original.verify_member(
                        &dep.evaluator_ref,
                        archive.bytes,
                        &archive.blake3,
                        &dep.content_hash,
                        &dep.abi,
                    )?;
                    let root = dir.path().join(format!("{index:03}"));
                    tokio::fs::write(root.join("manifest.json"), &proof.manifest).await?;
                    tokio::fs::write(root.join("manifest.jws"), &proof.signature).await?;
                }
            }
        }
        for (i, (row, dep)) in rows.iter().zip(&selected).enumerate() {
            let path = dir.path().join(format!("{i:03}")).join(ARCHIVE);
            Box::pin(self.export_archive(store, row, dep, &path)).await?;
        }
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
    ) -> anyhow::Result<()> {
        let transport = store.transport().await?;
        let object = &row.archive;
        let transfer = self.runtime.options.companions.transfer;
        let mut file = tokio::fs::File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
            .await?;
        let mut attempt = 0;
        loop {
            attempt += 1;
            let copy = transport.registry_copy_with(
                &object.key,
                object.bytes,
                Some(&object.revision),
                &mut file,
                Some((
                    transfer.buffer_bytes,
                    Duration::from_secs(transfer.idle_seconds),
                )),
            );
            let result = tokio::time::timeout(Duration::from_secs(transfer.request_seconds), copy)
                .await
                .map_err(anyhow::Error::from)
                .and_then(|v| v);
            match result {
                Ok((digest, _)) => {
                    ensure!(
                        digest.to_hex().as_str() == object.blake3,
                        "archive digest differs"
                    );
                    break;
                }
                Err(error) if attempt < transfer.attempts && super::registry::transient(&error) => {
                    use tokio::io::AsyncSeekExt;
                    file.set_len(0).await?;
                    file.rewind().await?;
                    tokio::time::sleep(Duration::from_millis(100 << (attempt - 1))).await;
                }
                Err(error) => return Err(error),
            }
        }
        let mut file = file.into_std().await;
        let permit = self.runtime.prepare.clone().acquire_owned().await?;
        let limits = self.runtime.options.package_limits;
        let (name, version, abi, summary) =
            tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
                use std::io::Seek;
                let _permit = permit;
                file.rewind()?;
                let package = evaluator_package::decode(file, limits)?;
                Ok((
                    package.input.name,
                    package.input.version,
                    package.input.abi,
                    package.summary,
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
                && summary.cases.is_none(),
            "archive does not match the selected evaluator"
        );
        Ok(())
    }
}
