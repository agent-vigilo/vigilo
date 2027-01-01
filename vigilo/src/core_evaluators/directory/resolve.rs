//! Resolve one pinned metadata view. Exact lookups jump to the signed
//! version range. Automatic selection scans newest first and commits to the
//! first compatible active row before loading its proof. A failed proof or
//! an unfinished scan discards the whole plan. No payload reads occur here.
use std::sync::Arc;

use anyhow::{
    Context,
    Result,
    bail,
    ensure,
};
use tokio_util::sync::CancellationToken;

use super::{
    Name,
    Snapshot,
    Trust,
    browse::{
        load,
        lookup,
    },
    budget::{
        HISTORY_PAGES,
        Limits,
        Operation,
    },
    history::{
        Evidence,
        Row,
    },
    stable,
};
use crate::{
    contracts::official::{
        AsOf,
        Detail,
        Exact,
        MAX_SELECTIONS,
        Plan,
        Selection,
        SnapshotPin,
    },
    core_evaluators::source::{
        Reader,
        Repository,
        Source,
    },
};

impl Reader {
    /// Show lifecycle and compatibility even for an ineligible release.
    pub(in crate::core_evaluators) async fn show(
        &self,
        directory: Arc<Trust>,
        publishers: Arc<Trust>,
        pin: Option<SnapshotPin>,
        id: Exact,
        cancel: &CancellationToken,
    ) -> Result<AsOf<Detail>> {
        self.directory_read(
            directory,
            pin,
            Operation::Exact,
            cancel,
            move |s, root, limits, _| Resolver::new(s, limits, &publishers).exact(root, &id, None),
        )
        .await
    }

    pub(in crate::core_evaluators) async fn resolve(
        &self,
        directory: Arc<Trust>,
        publishers: Arc<Trust>,
        pin: Option<SnapshotPin>,
        selection: Selection,
        cancel: &CancellationToken,
    ) -> Result<AsOf<Plan>> {
        let operation = match &selection {
            Selection::Exact(_) => Operation::Exact,
            Selection::LatestCompatible(_) => Operation::Latest,
            Selection::All => Operation::Bulk,
        };
        self.directory_read(
            directory,
            pin,
            operation,
            cancel,
            move |s, root, limits, _| {
                Resolver::new(s, limits, &publishers).plan(root, &selection, None)
            },
        )
        .await
    }
}

pub(super) struct Resolver<'a> {
    source: &'a mut Source,
    limits: &'a mut Limits,
    evidence: Evidence<'a>,
}

impl<'a> Resolver<'a> {
    pub(super) fn new(source: &'a mut Source, limits: &'a mut Limits, trust: &'a Trust) -> Self {
        Self {
            source,
            limits,
            evidence: Evidence::new(trust),
        }
    }

    fn verify(&mut self, name: &Name, row: &Row) -> Result<Detail> {
        self.limits.reserve(row.archive_bytes())?;
        let repo = Repository::evaluator(&name.name)?;
        let (manifest, proof) = self.source.original(&repo, row.address())?;
        self.evidence.verify(&name.name, row, &manifest, proof)
    }

    /// The caller may already hold the exact history page. Charge it and
    /// verify its signed pin and bounds just as for a fresh read.
    fn exact(&mut self, root: Snapshot, id: &Exact, cached: Option<&[u8]>) -> Result<Detail> {
        let name = lookup(self.source, root, self.limits, id.name())?;
        let target = stable(id.version())?;
        for (index, range) in name.history.iter().enumerate() {
            self.source.check()?;
            if target > stable(&range.first)? {
                break;
            }
            if target < stable(&range.last)? {
                continue;
            }
            self.limits.page(range.count, range.page.bytes)?;
            let fetched;
            let bytes = if let Some(bytes) = cached {
                bytes
            } else {
                fetched = self.source.page(&range.page)?;
                &fetched
            };
            let history = name.history(index, bytes)?;
            return self.verify(&name, history.exact(id.version())?);
        }
        bail!("missing exact version")
    }

    fn latest(&mut self, name: &Name) -> Result<Option<Detail>> {
        let mut active = false;
        for (index, range) in name.history.iter().enumerate() {
            ensure!(index < HISTORY_PAGES, "history scan budget exhausted");
            let bytes = load(self.source, self.limits, range)?;
            let history = name.history(index, &bytes)?;
            if let Some(row) = history.compatible(&mut active)? {
                return self.verify(name, row).map(Some);
            }
        }
        ensure!(!active, "no compatible active version for {}", name.name);
        Ok(None)
    }

    fn append(&mut self, names: &[Name], details: &mut Vec<Detail>) -> Result<()> {
        for name in names {
            if let Some(detail) = self.latest(name)? {
                details.push(detail);
            }
        }
        Ok(())
    }

    pub(super) fn plan(
        &mut self,
        root: Snapshot,
        selection: &Selection,
        cached: Option<&[u8]>,
    ) -> Result<Plan> {
        match selection {
            Selection::Exact(id) => selection.preflight([self.exact(root, id, cached)]),
            Selection::LatestCompatible(name) => {
                let target = lookup(self.source, root, self.limits, name.as_str())?;
                selection.preflight([self.latest(&target)?.context("no active official version")])
            }
            Selection::All => {
                let mut details = Vec::with_capacity(MAX_SELECTIONS);
                self.append(root.inline(), &mut details)?;
                for (index, range) in root.root.pages.iter().enumerate() {
                    let bytes = load(self.source, self.limits, range)?;
                    self.append(&root.page(index, &bytes)?, &mut details)?;
                }
                selection.preflight(details.into_iter().map(Ok))
            }
        }
    }
}
