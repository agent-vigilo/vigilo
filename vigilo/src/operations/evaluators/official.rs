//! Official evaluator discovery and operator installation. One client owns
//! source policy, separate trust roots and shared admission. Each call authenticates
//! a selection snapshot. Only explicit installation through an operator
//! evaluator client updates the registry or accepts a current checkpoint.
mod install;
use std::{
    path::PathBuf,
    sync::Arc,
};

use anyhow::Result;
pub(super) use install::InstallGuard;
pub use install::{
    InstallFailure,
    InstallOutcome,
    InstallProgress,
    InstallStatus,
};
use tokio_util::sync::CancellationToken;

pub use crate::contracts::{
    evaluator_abi::Wit,
    official::{
        AsOf,
        Authority,
        BrowsePage,
        Change,
        Checkpoint,
        Detail,
        Exact,
        Name,
        Page,
        Plan,
        PlannedRelease,
        Query,
        ResolvedSnapshot,
        Search,
        Selection,
        SnapshotPin,
        State,
        Summary,
        Version,
        Warning,
        paging::{
            Cursor,
            PageRequest,
        },
    },
};
use crate::{
    core_evaluators::{
        Reader,
        Trust,
    },
    tls::ClientPolicy,
};

/// Host-provisioned ML-DSA-87 public keys. Never take these from the source.
#[derive(Clone)]
pub struct Authorities {
    directory: Arc<Trust>,
    pub(super) publishers: Arc<Trust>,
}

impl Authorities {
    #[cfg(all(test, feature = "evaluator-abi-fixtures"))]
    pub(crate) fn fixture(directory: Arc<Trust>, publishers: Arc<Trust>) -> Self {
        Self {
            directory,
            publishers,
        }
    }
    /// Parse bounded PEM key sets independently for directory and release proofs.
    pub fn from_pem(directory: &[u8], publishers: &[u8]) -> Result<Self> {
        Ok(Self {
            directory: Arc::new(Trust::from_pem(directory)?),
            publishers: Arc::new(Trust::from_pem(publishers)?),
        })
    }
}

/// Clone this handle to share the same four operation slots across tasks.
/// Cancellation stops waiting immediately. A running worker retains its slot
/// until cleanup finishes. Errors after authentication carry [ResolvedSnapshot].
#[derive(Clone)]
pub struct Client {
    pub(super) reader: Reader,
    pub(super) authorities: Authorities,
}

impl Client {
    /// Read only the selected mirror snapshot. No network client is constructed.
    pub fn offline(root: PathBuf, pin: SnapshotPin, authorities: Authorities) -> Result<Self> {
        let reader = Reader::offline(root, pin.encode(), Default::default(), Default::default())?;
        Ok(Self {
            reader,
            authorities,
        })
    }

    /// Use the fixed official registry and token service with host TLS policy.
    /// Construction performs no lookup. Unpinned requests observe current once.
    pub fn online(tls: &ClientPolicy, authorities: Authorities) -> Result<Self> {
        Ok(Self {
            reader: Reader::official(tls)?,
            authorities,
        })
    }

    /// Compare subsequent floating reads against this trusted baseline.
    /// Pins and continuations stay historical. No call updates the baseline.
    pub fn with_checkpoint(&self, accepted: Checkpoint) -> Self {
        Self {
            reader: self.reader.with_checkpoint(accepted),
            authorities: self.authorities.clone(),
        }
    }

    /// List names, search literal text or read ordered versions. Resume even
    /// an empty page when its next cursor is present.
    pub async fn browse(
        &self,
        request: PageRequest,
        cancel: &CancellationToken,
    ) -> Result<AsOf<BrowsePage>> {
        self.reader
            .browse(self.authorities.directory.clone(), request, cancel)
            .await
    }

    /// Authenticate one exact release, including withdrawn or unsupported versions.
    pub async fn show(
        &self,
        pin: Option<SnapshotPin>,
        id: Exact,
        cancel: &CancellationToken,
    ) -> Result<AsOf<Detail>> {
        self.reader
            .show(
                self.authorities.directory.clone(),
                self.authorities.publishers.clone(),
                pin,
                id,
                cancel,
            )
            .await
    }

    /// Preflight a complete selection. A plan never authorizes installation.
    pub async fn resolve(
        &self,
        pin: Option<SnapshotPin>,
        selection: Selection,
        cancel: &CancellationToken,
    ) -> Result<AsOf<Plan>> {
        self.reader
            .resolve(
                self.authorities.directory.clone(),
                self.authorities.publishers.clone(),
                pin,
                selection,
                cancel,
            )
            .await
    }

    #[cfg(any(test, feature = "evaluator-oci-services"))]
    pub(crate) fn rehearsal(reader: Reader, authorities: Authorities) -> Self {
        Self {
            reader,
            authorities,
        }
    }
}
