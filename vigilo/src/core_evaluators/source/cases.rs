//! An installed release supplies the complete native payload address. No
//! directory or scorer lookup is permitted. Selection visits objects in
//! inventory order and index pages in ordinal order, so keeping one verified
//! group is sufficient even for a sparse selection spanning many volumes.
use std::{
    fs::File,
    path::PathBuf,
    time::Instant,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;

use super::{
    Backend,
    Budget,
    Location,
    MANIFEST_BYTES,
    Reader,
    Repository,
    Root,
    Source,
};
use crate::{
    core_evaluators::{
        companions::{
            ROWS,
            WIDTH,
        },
        record::{
            Pin,
            VerifiedRecord,
            oci::{
                self,
                Layer,
                Payload,
            },
        },
    },
    evaluator_companions::CompanionLimits,
};

pub(crate) struct Access {
    pub directory: Option<PathBuf>,
    pub reader: Option<Reader>,
    pub limits: CompanionLimits,
    pub cancel: CancellationToken,
    pub deadline: Instant,
    pub slot: OwnedSemaphorePermit,
}
impl Access {
    pub(in crate::core_evaluators) fn local(&self) -> Option<&std::path::Path> {
        match self.reader.as_ref().map(|r| &r.location) {
            Some(Location::Local(path, _)) => Some(path),
            _ => self.directory.as_deref(),
        }
    }
}

struct Group {
    index: usize,
    members: Vec<(Pin, Layer)>,
}
pub(in crate::core_evaluators) struct Cases {
    source: Source,
    repo: Repository,
    record: VerifiedRecord,
    payload: Option<Payload>,
    group: Option<Group>,
    index: bool,
}

impl Cases {
    pub(in crate::core_evaluators) fn new(
        access: Access,
        record: VerifiedRecord,
        name: &str,
        index: bool,
    ) -> Result<Self> {
        let limits = access.limits;
        let (members, groups, data) = if index {
            (2, 2, 2 * (ROWS * WIDTH) as u64)
        } else {
            let n = limits.max_volumes as u64 + 1;
            (n, n.div_ceil(256), limits.total_bytes)
        };
        let reads = 1 + 2 * groups + members;
        let metadata = MANIFEST_BYTES + groups * (MANIFEST_BYTES + 71 + (4 << 20));
        let budget = Budget {
            reads,
            bytes: data + metadata,
            deadline: access.deadline,
        };
        budget.check(&access.cancel)?;
        let backend = if let Some(path) = access.local() {
            Backend::Local(Root::open(path)?)
        } else {
            let Some(Location::Remote(mut registry, _)) = access.reader.map(|r| r.location) else {
                anyhow::bail!("native cases require an official case source or mirror")
            };
            registry.cap_exchanges(reads * 5 * u64::from(limits.transfer.attempts));
            Backend::Remote(registry.session())
        };
        let source = Source {
            _slot: access.slot,
            backend,
            budget,
            limits,
            cancel: access.cancel,
        };
        Ok(Self {
            source,
            repo: Repository::evaluator(name)?,
            record,
            payload: None,
            group: None,
            index,
        })
    }

    /// Return the original scratch file, never a second copy. Both the
    /// transport and signed member digests must match before exposure.
    pub(in crate::core_evaluators) fn fetch(
        &mut self,
        ordinal: usize,
        expected: Option<(u64, &str)>,
    ) -> Result<File> {
        self.source.check()?;
        ensure!(
            self.index == expected.is_none(),
            "wrong official case request"
        );
        let (index, offset) = self.record.position(self.index, ordinal)?;
        if self.group.as_ref().is_none_or(|g| g.index != index) {
            ensure!(
                self.group.as_ref().is_none_or(|g| g.index < index),
                "unordered case groups"
            );
            if self.payload.is_none() {
                let body = self.source.payload(&self.repo, self.record.address())?;
                self.payload = Some(self.record.payload(&body)?);
            }
            let payload = self.payload.as_ref().context("missing case payload")?;
            let page = self.source.blob(&self.repo.0, payload.descriptor(index)?)?;
            let pins = self.record.verify_group(payload, index, &page)?;
            let manifest = self
                .source
                .locate(&self.repo.0, format!("group-{}", blake3::hash(&page)))?;
            let layers = oci::members(&manifest, &pins)?;
            self.group = Some(Group {
                index,
                members: pins.into_iter().zip(layers).collect(),
            });
        }
        let (pin, layer) = self
            .group
            .as_ref()
            .and_then(|g| g.members.get(offset))
            .context("missing case member")?;
        let cap = if self.index {
            (ROWS * WIDTH) as u64
        } else if ordinal == 0 {
            self.source.limits.inventory_bytes
        } else {
            self.source.limits.volume_bytes
        };
        pin.validate(cap)?;
        if let Some((size, digest)) = expected {
            ensure!(
                pin.bytes == size && pin.blake3 == digest,
                "official member differs from inventory"
            );
        }
        let mut file = tempfile::tempfile()?;
        self.source
            .stage_into(&self.repo, layer, pin, None, &mut file)?;
        Ok(file)
    }
}
