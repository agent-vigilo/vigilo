//! Use the same collision and visibility checks as transfer import. Match
//! every visible release to its immutable archive, ABI and original proof.
//! Group retained signatures by body and publisher before loading them.
use std::collections::HashMap;

use anyhow::{
    Context,
    Result,
    ensure,
};

use super::{
    Batch,
    EvaluatorClient,
    InstallProgress,
    Warning,
    bounded,
};
use crate::{
    core_evaluators::{
        OriginalProof,
        verify_runtime,
    },
    db::tables::evaluators::select_evaluator_runtime_metadata_by_identities,
    models::evaluator::EvaluatorState,
    operations::evaluators::{
        PublicationEvidence,
        official::Authorities,
        transfer::registry,
    },
};

impl EvaluatorClient {
    pub(super) async fn check_official(
        &self,
        batch: &Batch,
        trust: &Authorities,
        exact: bool,
        progress: &mut InstallProgress,
    ) -> Result<Vec<bool>> {
        if batch.is_empty() {
            return Ok(Vec::new());
        }
        let limits = self.runtime.options.package_limits;
        let mut requests = Vec::new();
        for (ord, (item, _)) in batch.iter().enumerate() {
            let v = &item.release.version;
            ensure!(
                v.archive_bytes <= limits.archive_bytes,
                "official archive exceeds configured limit"
            );
            requests.push(serde_json::json!({
                "ord": ord, "ns": "vigilo", "n": v.reference.name(), "v": v.reference.version(),
                "pin": v.advertised_publication_id, "signer": item.release.signer_id,
                "official": true, "suite": false
            }));
        }
        let store = self.runtime.registry_storage().await?;
        let rows = self.destination_rows(&requests).await?;
        ensure!(
            rows.len() == batch.len(),
            "official destination unavailable or conflicting"
        );
        let mut ids = Vec::new();
        let mut names = Vec::new();
        let mut existing = Vec::new();
        for (i, (id, _)) in rows.iter().enumerate() {
            if let Some(id) = id {
                ids.push(*id);
                let v = &batch[i].0.release.version;
                names.push((
                    "vigilo".to_owned(),
                    v.reference.name().to_owned(),
                    v.reference.version().to_owned(),
                ));
                existing.push(i);
            }
        }
        let flags = rows.iter().map(|(id, _)| id.is_some()).collect();
        if ids.is_empty() {
            return Ok(flags);
        }
        let runtime = bounded(async {
            select_evaluator_runtime_metadata_by_identities(self.database.pool().await?, &names)
                .await
        })
        .await?;
        let metadata: HashMap<_, _> = runtime.into_iter().map(|m| (m.id, m)).collect();
        let receipts = registry::receipts(self, &ids).await?;
        let mut groups = HashMap::new();
        for (i, row) in existing.into_iter().zip(receipts) {
            let (item, release) = &batch[i];
            let detail = &item.release;
            let v = &detail.version;
            let m = metadata
                .get(&row.attempt_id)
                .context("missing installed evaluator")?;
            verify_runtime(m, &detail.artifact_blake3, &v.wit)?;
            if m.state != EvaluatorState::Active {
                ensure!(exact, "automatic selection unavailable locally");
                progress.releases[i].warning = Some(match m.state {
                    EvaluatorState::Yanked => Warning::Yanked,
                    EvaluatorState::Deprecated => Warning::Deprecated,
                    _ => anyhow::bail!("official release unavailable locally"),
                });
            }
            store.validate_member(
                row.registry,
                row.attempt_id,
                &row.binding,
                &row.archive,
                None,
                limits,
            )?;
            row.verify_origin()?;
            let PublicationEvidence::Official {
                manifest_digest,
                signer_id,
                ..
            } = &row.evidence.0
            else {
                anyhow::bail!("unofficial destination release")
            };
            ensure!(
                row.registry_ref == v.reference.as_str()
                    && row.publication_id == v.advertised_publication_id.to_string()
                    && row.archive.blake3 == v.archive_blake3
                    && row.archive.bytes == v.archive_bytes
                    && signer_id == &detail.signer_id
                    && manifest_digest == release.signed().proof().0,
                "installed official authority or archive differs"
            );
            groups.insert((manifest_digest.clone(), signer_id.clone()), row.attempt_id);
        }
        let (keys, ids): (Vec<_>, Vec<_>) = groups.into_iter().unzip();
        let proofs = registry::proofs(self, &ids).await?;
        let publishers = trust.publishers.clone();
        tokio::task::spawn_blocking(move || {
            for ((hash, signer), proof) in keys.into_iter().zip(proofs) {
                OriginalProof::from_trust(&publishers, proof, &hash, &signer)?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        Ok(flags)
    }
}
