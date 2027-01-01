//! Operator apply. Authenticate current independently of selection, then
//! preflight the complete destination before reading any payload. A commit
//! belongs to one release. The same selection and pin reconcile interrupted
//! or unacknowledged writes through the immutable registry.
use std::sync::Arc;

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::{
    super::{
        ArchiveReceipt,
        EvaluatorClient,
        PackageRegistry,
        PublicationId,
        bounded,
    },
    Client,
    Exact,
    PlannedRelease,
    ResolvedSnapshot,
    Selection,
    SnapshotPin,
    Warning,
};
use crate::core_evaluators::{
    checkpoint::{
        self,
        Accepted,
    },
    directory::install::Release,
};

mod destination;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum InstallStatus {
    /// Outstanding work or a reuse awaiting whole-selection confirmation.
    Pending,
    Installed,
    Reused,
    Failed,
    /// A commit was attempted but the result could not be confirmed.
    Uncertain,
}

#[derive(Debug, Serialize)]
pub struct InstallOutcome {
    pub reference: Exact,
    /// Advertised until verified by installation or confirmed reuse.
    pub publication_id: PublicationId,
    pub archive_bytes: u64,
    pub archive_blake3: String,
    pub artifact_bytes: Option<u64>,
    pub artifact_blake3: String,
    pub warning: Option<Warning>,
    pub status: InstallStatus,
}

/// Metadata is present only after authentication. Release outcomes are
/// populated in selection order once the full policy check succeeds.
#[derive(Default, Debug, Serialize)]
pub struct InstallProgress {
    pub snapshot: Option<SnapshotPin>,
    pub generation: Option<u64>,
    pub releases: Vec<InstallOutcome>,
}

/// Retain the progress even when the next transfer or the final check fails.
#[derive(Debug, thiserror::Error)]
#[error("official evaluator installation failed: {source}")]
pub struct InstallFailure {
    pub progress: InstallProgress,
    #[source]
    pub source: anyhow::Error,
}

/// Check policy inside the release transaction. Only an error after issuing
/// COMMIT leaves the caller uncertain about this attempt.
pub(in crate::operations::evaluators) struct InstallGuard<'a> {
    expected: Option<Accepted>,
    cancel: &'a CancellationToken,
    status: &'a mut InstallStatus,
}
impl InstallGuard<'_> {
    pub(in crate::operations::evaluators) async fn fence(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ) -> Result<()> {
        checkpoint::fence(tx, self.expected).await?;
        ensure!(!self.cancel.is_cancelled(), "installation cancelled");
        Ok(())
    }
    pub(in crate::operations::evaluators) fn committing(&mut self) -> Result<()> {
        ensure!(!self.cancel.is_cancelled(), "installation cancelled");
        *self.status = InstallStatus::Uncertain;
        Ok(())
    }
}
type Batch = Vec<(PlannedRelease, Arc<Release>)>;

impl EvaluatorClient {
    /// Install only as the registry operator for vigilo. Source authorities
    /// must be configured by that operator. Retry a failure with the same
    /// selection and returned pin. No companion payload is fetched.
    pub async fn install_official(
        &self,
        source: &Client,
        pin: Option<SnapshotPin>,
        selection: Selection,
        cancel: &CancellationToken,
    ) -> Result<InstallProgress, InstallFailure> {
        let mut progress = InstallProgress::default();
        let token = cancel.child_token();
        let _guard = token.clone().drop_guard();
        match Box::pin(self.apply_official(source, pin, selection, &token, &mut progress)).await {
            Ok(()) => Ok(progress),
            Err(source) => {
                if let Some(pin) = source.downcast_ref::<ResolvedSnapshot>() {
                    progress.snapshot = Some(pin.0);
                }
                Err(InstallFailure { progress, source })
            }
        }
    }

    async fn apply_official(
        &self,
        source: &Client,
        pin: Option<SnapshotPin>,
        selection: Selection,
        cancel: &CancellationToken,
        progress: &mut InstallProgress,
    ) -> Result<()> {
        ensure!(
            self.caller.is_none() && self.namespace == "vigilo",
            "official installation requires the vigilo operator"
        );
        ensure!(!cancel.is_cancelled(), "installation cancelled");
        let prior =
            bounded(async { checkpoint::load(&mut *self.connection().await?).await }).await?;
        let exact = matches!(selection, Selection::Exact(_));
        let trust = &source.authorities;
        let session = source
            .reader
            .installation(
                trust.directory.clone(),
                trust.publishers.clone(),
                prior,
                pin,
                selection,
                cancel,
            )
            .await?;
        progress.snapshot = Some(session.snapshot);
        progress.generation = Some(session.generation);
        ensure!(!cancel.is_cancelled(), "installation cancelled");
        let expected = if let Some(observation) = &session.observation {
            Some(bounded(async { observation.accept(&mut *self.connection().await?).await }).await?)
        } else {
            prior
        };
        let (mut scorers, items) = tokio::task::spawn_blocking(move || session.resolve()).await??;
        let mut batch = Batch::with_capacity(items.len());
        for (mut item, release) in items {
            let v = &item.release.version;
            progress.releases.push(InstallOutcome {
                reference: v.reference.clone(),
                publication_id: v.advertised_publication_id,
                archive_bytes: v.archive_bytes,
                archive_blake3: v.archive_blake3.clone(),
                artifact_bytes: item.release.artifact_bytes,
                artifact_blake3: item.release.artifact_blake3.clone(),
                warning: item.warning.take(),
                status: InstallStatus::Pending,
            });
            batch.push((item, Arc::new(release)));
        }
        let existing = self.check_official(&batch, trust, exact, progress).await?;
        for ((item, release), (reuse, outcome)) in batch
            .iter()
            .zip(existing.into_iter().zip(&mut progress.releases))
        {
            ensure!(!cancel.is_cancelled(), "installation cancelled");
            if reuse {
                continue;
            }
            outcome.status = InstallStatus::Failed;
            let permit = self.preparation_permit(cancel).await?;
            let v = &item.release.version;
            let length = v.archive_bytes;
            let archive_blake3 = blake3::Hash::from_hex(&v.archive_blake3)?;
            let selected = release.clone();
            let (session, receipt) = tokio::task::spawn_blocking(move || {
                let file = scorers.stage(&selected)?;
                Ok::<_, anyhow::Error>((
                    scorers,
                    ArchiveReceipt {
                        file,
                        length,
                        archive_blake3,
                        permit,
                    },
                ))
            })
            .await?
            .with_context(|| format!("stage {}", v.reference.as_str()))?;
            scorers = session;
            let selected = release.clone();
            let prepared = self
                .prepare_receipt(receipt, true, cancel, move |package| {
                    selected.verify_package(package, length, archive_blake3)?;
                    Ok(None)
                })
                .await?
                .with_official_manifest(release.signed().clone());
            ensure!(!cancel.is_cancelled(), "installation cancelled");
            let mut guard = InstallGuard {
                expected,
                cancel,
                status: &mut outcome.status,
            };
            let publication = Box::pin(PackageRegistry::publish_local(
                self,
                prepared,
                Some(&mut guard),
            ))
            .await?;
            ensure!(
                publication.publication_id == outcome.publication_id,
                "published identity differs"
            );
            outcome.status = if publication.reused {
                InstallStatus::Pending
            } else {
                InstallStatus::Installed
            };
        }
        ensure!(!cancel.is_cancelled(), "installation cancelled");
        let verified = self.check_official(&batch, trust, exact, progress).await?;
        ensure!(verified.iter().all(|v| *v), "official publication missing");
        bounded(async {
            ensure!(
                checkpoint::load(&mut *self.connection().await?).await? == expected,
                "official checkpoint changed"
            );
            Ok(())
        })
        .await?;
        for outcome in &mut progress.releases {
            if outcome.status == InstallStatus::Pending {
                outcome.status = InstallStatus::Reused;
            }
        }
        Ok(())
    }
}
