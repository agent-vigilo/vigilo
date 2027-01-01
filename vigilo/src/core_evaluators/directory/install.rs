//! Bind a selection to its original evidence and check the same versions
//! against current policy. Only an online current observation can advance the
//! control registry. Keep one admitted session through the last scorer read.
use std::{
    sync::Arc,
    time::{
        Duration,
        Instant,
    },
};

use anyhow::{
    Result,
    ensure,
};
use tokio_util::sync::CancellationToken;

pub(crate) use super::history::Release;
use super::{
    Snapshot,
    Trust,
    budget::Operation,
    resolve::Resolver,
};
use crate::{
    contracts::official::{
        PlannedRelease,
        Selection,
        SnapshotPin,
        State,
    },
    core_evaluators::{
        checkpoint::{
            Accepted,
            Observation,
        },
        online::EXCHANGES_PER_READ,
        source::{
            Budget,
            Reader,
            Source,
        },
    },
};

pub(crate) struct Session {
    source: Source,
    selected: Snapshot,
    policy: Option<(Snapshot, Budget)>,
    pub observation: Option<Observation>,
    operation: Operation,
    selection: Selection,
    publishers: Arc<Trust>,
    pub snapshot: SnapshotPin,
    pub generation: u64,
}
pub(crate) struct Scorers(Source);

impl Reader {
    pub(crate) async fn installation(
        &self,
        directory: Arc<Trust>,
        publishers: Arc<Trust>,
        prior: Option<Accepted>,
        pin: Option<SnapshotPin>,
        selection: Selection,
        cancel: &CancellationToken,
    ) -> Result<Session> {
        let operation = Operation::selection(&selection);
        let limits = operation.limits();
        let pinned = self.pinned() || pin.is_some();
        // A pinned request may need a second independently bounded view.
        // Payloads use one manifest and one archive per selected release.
        let views = if pinned { 2 } else { 1 };
        let reads = limits.reads * views + 2 * limits.proofs as u64;
        let budget = Budget {
            reads: limits.reads,
            bytes: limits.bytes,
            deadline: Instant::now() + Duration::from_secs(limits.seconds),
        };
        let mut reader = self.clone();
        reader.accepted = prior.map(Accepted::baseline);
        let catchup = if pinned && prior.is_some() {
            3 * (super::MAX_SUCCESSORS - 1) as u64
        } else {
            0
        };
        let reader = reader.scoped(pin, (reads + catchup) * EXCHANGES_PER_READ)?;
        let (_, session) = reader
            .admitted(
                directory.clone(),
                budget,
                cancel,
                move |mut source, root, raw| {
                    let snapshot = SnapshotPin::parse(raw)?;
                    let baseline = prior.map(Accepted::baseline);
                    let (selected, policy, current) = if !pinned {
                        let (selected, current) =
                            source.compare_head(root, snapshot, baseline, &directory)?;
                        (selected, None, Some(current))
                    } else if source.remote() {
                        let remaining = source.exchange_budget(budget);
                        let (head, raw) = source.discover("current", &directory)?;
                        let pin = SnapshotPin::parse(&raw)?;
                        let (head, current) =
                            source.compare_head(head, pin, baseline, &directory)?;
                        let policy_budget = source.exchange_budget(remaining);
                        (
                            root,
                            (pin != snapshot).then_some((head, policy_budget)),
                            Some(current),
                        )
                    } else {
                        let policy = if let Some(accepted) = prior.filter(|p| p.pin != snapshot) {
                            let remaining = source.exchange_budget(budget);
                            let head = source.snapshot(&accepted.pin.encode(), &directory)?;
                            ensure!(
                                head.generation() == accepted.generation,
                                "accepted generation differs"
                            );
                            Some((head, source.exchange_budget(remaining)))
                        } else {
                            ensure!(
                                prior.is_none_or(|p| p.generation == root.generation()),
                                "accepted generation differs"
                            );
                            None
                        };
                        (root, policy, None)
                    };
                    source.check()?;
                    Ok(Session {
                        source,
                        generation: selected.generation(),
                        selected,
                        policy,
                        observation: current.map(|current| Observation { prior, current }),
                        operation,
                        selection,
                        publishers,
                        snapshot,
                    })
                },
            )
            .await?;
        Ok(session)
    }
}
impl Session {
    pub(crate) fn resolve(mut self) -> Result<(Scorers, Vec<(PlannedRelease, Release)>)> {
        let mut limits = self.operation.limits();
        let mut resolver = Resolver::new(&mut self.source, &mut limits, &self.publishers);
        resolver.capture = Some(Vec::new());
        let mut plan = resolver
            .plan(self.selected, &self.selection, None)?
            .into_releases();
        let releases = resolver.capture.take().unwrap();
        ensure!(plan.len() == releases.len(), "missing original evidence");
        if let Some((policy, budget)) = self.policy {
            self.source.exchange_budget(budget);
            let mut limits = self.operation.limits();
            let mut resolver = Resolver::new(&mut self.source, &mut limits, &self.publishers);
            for item in &mut plan {
                let old = &item.release;
                let new = resolver.exact(&policy, &old.version.reference, None)?;
                ensure!(
                    old.authority == new.authority
                        && old.signer_id == new.signer_id
                        && old.proof_manifest_digest == new.proof_manifest_digest
                        && old.artifact_blake3 == new.artifact_blake3
                        && old.version.advertised_publication_id
                            == new.version.advertised_publication_id
                        && old.version.wit == new.version.wit
                        && old.version.archive_bytes == new.version.archive_bytes
                        && old.version.archive_blake3 == new.version.archive_blake3,
                    "official release identity changed"
                );
                if matches!(self.selection, Selection::Exact(_)) {
                    item.warning = new.version.state.exact_warning()?.or(item.warning.take());
                } else {
                    ensure!(
                        new.version.state == State::Active,
                        "automatic selection no longer active"
                    );
                }
            }
        }
        self.source.check()?;
        self.source.payload_budget(
            plan.len(),
            plan.iter().map(|p| p.release.version.archive_bytes).sum(),
        );
        Ok((
            Scorers(self.source),
            plan.into_iter().zip(releases).collect(),
        ))
    }
}
impl Scorers {
    #[cfg(feature = "evaluator-oci-services")]
    pub(in crate::core_evaluators) fn remaining_exchanges(&self) -> u64 {
        self.0.remaining().2
    }

    pub(crate) fn stage(&mut self, release: &Release) -> Result<tempfile::NamedTempFile> {
        release.stage(&mut self.0)
    }
}
