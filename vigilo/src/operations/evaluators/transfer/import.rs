//! Signed imports preflight the entire selection, then admit one private
//! archive at a time through the existing publication transaction. Only
//! acknowledged outcomes advance progress. Replaying the same digest resolves
//! a lost acknowledgement without deleting or rewriting committed releases.
use std::{
    path::Path,
    sync::Arc,
    time::Duration,
};

use anyhow::{
    Result,
    ensure,
};
use base64::{
    Engine as _,
    engine::general_purpose::STANDARD,
};
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    super::{
        EvaluatorService,
        PublisherSignature,
        State,
        UserContext,
        bounded,
        collections::CASE_PAGE,
    },
    Error,
    EvaluatorClient,
    EvaluatorId,
    PublicationEvidence,
    TransferVerification,
    companions,
    preflight::Scope,
    registry,
    verify,
};
use crate::evaluator_package::companions::Summary;

/// Confirmed new commits and fully validated reuses. Reuse stays at zero
/// until the final batch check. A lost acknowledgement can hide a commit.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ImportProgress {
    pub installed: usize,
    pub reused: usize,
}

/// Retry the original directory and digest. The zero-based ordinal is absent
/// for whole-set validation or final confirmation failures.
#[derive(Debug, thiserror::Error)]
#[error("evaluator import incomplete after {} installed and {} reused: {source}", .progress.installed, .progress.reused)]
pub struct ImportFailure {
    pub progress: ImportProgress,
    pub ordinal: Option<usize>,
    #[source]
    pub source: Error,
}

#[derive(Default)]
struct Attempt {
    progress: ImportProgress,
    ordinal: Option<usize>,
}

impl EvaluatorClient {
    /// Import publisher and official releases from a trusted local parent.
    /// Operators supply explicit authorized namespaces. Caller handles remain
    /// restricted to their bound namespace. No key registration or overwrite.
    pub async fn import_evaluators(
        &self,
        root: &Path,
        expected_digest: &str,
        namespaces: &[&str],
        cancel: &CancellationToken,
    ) -> Result<ImportProgress, ImportFailure> {
        if self.caller.is_some() && namespaces != [self.namespace.as_str()] {
            return Err(ImportFailure {
                progress: Default::default(),
                ordinal: None,
                source: Error::InvalidInput("transfer outside publication scope"),
            });
        }
        self.import_scoped(root, expected_digest, Scope::Authorized(namespaces), cancel)
            .await
    }

    /// The CLI uses deployment credentials. Destination grants, ownership and
    /// signer checks still apply to every release at preflight and publication.
    pub(crate) async fn import_as_operator(
        &self,
        root: &Path,
        digest: &str,
        cancel: &CancellationToken,
    ) -> Result<ImportProgress, ImportFailure> {
        self.import_scoped(root, digest, Scope::RegistryOperator, cancel)
            .await
    }

    async fn import_scoped(
        &self,
        root: &Path,
        digest: &str,
        scope: Scope<'_>,
        cancel: &CancellationToken,
    ) -> Result<ImportProgress, ImportFailure> {
        let mut attempt = Attempt::default();
        let token = cancel.child_token();
        let _guard = token.clone().drop_guard();
        let timeout = Duration::from_secs(self.runtime.options.companions.transfer.staging_seconds);
        let result = {
            let work = Box::pin(attempt.run(self, root, digest, scope, &token));
            tokio::select! {
                biased;
                _ = token.cancelled() => Err(Error::Cancelled),
                result = tokio::time::timeout(timeout, work) => match result {
                    Err(e) => Err(Error::Dependency(e.into())),
                    Ok(outcome) => outcome.map_err(|e| match e.downcast::<Error>() {
                        Ok(e) => e,
                        Err(e) => Error::Dependency(e),
                    }),
                }
            }
        };
        result
            .map(|()| attempt.progress)
            .map_err(|source| ImportFailure {
                progress: attempt.progress,
                ordinal: attempt.ordinal,
                source,
            })
    }
}

impl EvaluatorService {
    /// Import on behalf of an authenticated caller. The host must authorize
    /// every namespace independently before passing it to this operation.
    pub async fn import_evaluators(
        &self,
        caller: UserContext,
        root: &Path,
        digest: &str,
        namespaces: &[&str],
        cancel: &CancellationToken,
    ) -> Result<ImportProgress, ImportFailure> {
        self.user(caller)
            .import_scoped(root, digest, Scope::Authorized(namespaces), cancel)
            .await
    }
}

impl Attempt {
    async fn run(
        &mut self,
        client: &EvaluatorClient,
        root: &Path,
        digest: &str,
        scope: Scope<'_>,
        cancel: &CancellationToken,
    ) -> Result<()> {
        client.check_transfer(root, digest, scope, cancel).await?;
        // Preflight has released its preparation permit. Wait without holding
        // an inventory or connection, then use one slot through confirmation.
        let store = client.runtime.registry_storage().await?;
        let admission = store.stage_permit().await?;
        // Reauthenticate the exact inventory before using its ordinal paths.
        let root = root.to_owned();
        let digest = digest.to_owned();
        let token = cancel.clone();
        let options = TransferVerification {
            package_limits: client.runtime.options.package_limits,
            assets: client.runtime.options.assets,
            companions: client.runtime.options.companions,
            ..Default::default()
        };
        let source = tokio::task::spawn_blocking(move || {
            verify::open(&root, &digest, &options, &token).map(|opened| {
                Arc::new(verify::ImportSource {
                    opened,
                    _admission: admission,
                })
            })
        })
        .await??;
        let entries = &source.opened.inventory.publications;
        let mut suites = Vec::new();
        for (i, entry) in entries.iter().enumerate() {
            self.ordinal = Some(i);
            let mut scoped = client.clone();
            // Only the exact names authorized by preflight can reach this point.
            scoped.namespace = EvaluatorId::parse(&entry.evaluator_ref)?.namespace;
            let prepared = source.prepare_publication(&scoped, i, cancel).await?;
            let prepared = match &entry.publication_evidence {
                PublicationEvidence::Publisher {
                    key_id, signature, ..
                } => prepared.with_signature(PublisherSignature::new(
                    key_id,
                    &STANDARD.decode(signature)?,
                )?),
                PublicationEvidence::Official { .. } => prepared,
            };
            let suite = prepared.suite.as_ref().map(|s| s.summary.clone());
            if cancel.is_cancelled() {
                return Err(Error::Cancelled.into());
            }
            let outcome = scoped.publish(prepared).await?;
            ensure!(
                outcome.publication_id == entry.publication_id
                    && matches!(
                        outcome.evaluator.state,
                        State::Active | State::Deprecated | State::Yanked
                    ),
                Error::Conflict("evaluator no longer available")
            );
            if !outcome.reused {
                self.progress.installed += 1;
            }
            if let Some(summary) = suite {
                suites.push((outcome.evaluator.id, summary, outcome.reused));
            }
        }
        self.ordinal = None;
        if !suites.is_empty() {
            check_suites(client, store, suites).await?;
        }
        let (_, rows) = client.destination_keys(entries, scope).await?;
        ensure!(
            rows.len() == entries.len(),
            Error::Conflict("incomplete evaluator import")
        );
        // Existing publication proofs alone cannot establish current authority.
        // Count reuse only after the batch and its retained cases are confirmed.
        self.progress.reused = entries.len() - self.progress.installed;
        Ok(())
    }
}

/// Check committed companion pages under the caller's policies independently
/// of the transfer directory. Activation already enforces exact page spans.
async fn check_suites(
    client: &EvaluatorClient,
    store: &super::RegistryBinding,
    suites: Vec<(Uuid, Summary, bool)>,
) -> Result<()> {
    let ids = suites.iter().map(|s| s.0).collect::<Vec<_>>();
    let rows = registry::receipts(client, &ids).await?;
    let mut ordered = suites.into_iter().zip(&rows).collect::<Vec<_>>();
    ordered.sort_unstable_by_key(|(_, row)| row.stage);
    let stages = rows.iter().filter_map(|r| r.stage).collect::<Vec<_>>();
    ensure!(stages.len() == rows.len(), "missing local case storage");
    let mut pages = registry::Pages::new(&rows);
    let mut expected = 0usize;
    for ((id, summary, reused), row) in ordered {
        ensure!(
            row.attempt_id == id && row.binding == store.storage_hash(),
            "unexpected companion owner"
        );
        let count = summary
            .collections
            .iter()
            .map(|c| c.case_count as usize)
            .sum::<usize>();
        expected += count.div_ceil(CASE_PAGE);
        companions::check_installed(client, row, &summary, reused, &mut pages).await?;
    }
    pages.finish(client).await?;
    bounded(async {
        let mut conn = client.connection().await?;
        let actual: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM evaluator_suite_pages WHERE attempt_id=ANY($1) AND kind='cases'",
        )
        .bind(&stages)
        .fetch_one(&mut *conn)
        .await?;
        conn.finish().await?;
        ensure!(actual == expected as i64, "incomplete evaluator case index");
        Ok(())
    })
    .await?;
    Ok(())
}
