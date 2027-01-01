//! Read-only official evaluator discovery. Selectors validate user input
//! before I/O. Results describe one signed snapshot and never authorize
//! installation. Directory claims and original publisher evidence stay distinct.
pub(crate) mod paging;
#[cfg(test)]
mod tests;
use anyhow::{
    Context,
    Result,
    ensure,
};
use base64::{
    Engine as _,
    engine::general_purpose::URL_SAFE_NO_PAD,
};
pub(crate) use paging::{
    Cursor,
    Position,
};
use serde::{
    Deserialize,
    Serialize,
};

use super::{
    evaluator_abi::Wit,
    evaluator_publication::PublicationId,
    evaluator_ref::{
        MAX_REFERENCE_BYTES,
        validate_identity,
        validate_reference,
    },
};

/// Both digests are required. Neither an OCI address nor a root digest
/// alone identifies the proof that a caller observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotPin {
    pub manifest: [u8; 32],
    pub root: [u8; 32],
}
impl SnapshotPin {
    pub fn parse(text: &str) -> Result<Self> {
        ensure!(text.len() == 89, "invalid snapshot selector length");
        let raw = URL_SAFE_NO_PAD.decode(
            text.strip_prefix("v1.")
                .context("unknown snapshot selector")?,
        )?;
        Ok(Self {
            manifest: raw[..32].try_into()?,
            root: raw[32..].try_into()?,
        })
    }
    pub fn encode(&self) -> String {
        format!(
            "v1.{}",
            URL_SAFE_NO_PAD.encode([self.manifest, self.root].concat())
        )
    }
}
impl Serialize for SnapshotPin {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.encode())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Name(String);
impl Name {
    pub fn parse(name: &str) -> Result<Self> {
        ensure!(
            name.len() <= MAX_REFERENCE_BYTES - "vigilo/:0.0.0".len(),
            "official name too long"
        );
        validate_identity(name, "0.0.0")?;
        Ok(Self(name.to_owned()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Exact(String);
impl Exact {
    pub fn parse(reference: &str) -> Result<Self> {
        validate_reference(reference)?;
        let version = reference.rsplit_once(':').context("missing version")?.1;
        ensure!(
            reference.starts_with("vigilo/") && !version.contains(['-', '+']),
            "expected stable official reference"
        );
        Ok(Self(reference.to_owned()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub fn version(&self) -> &str {
        self.0.split_once(':').expect("validated exact ID").1
    }
    pub fn name(&self) -> &str {
        self.0["vigilo/".len()..]
            .split_once(':')
            .expect("validated exact ID")
            .0
    }
}

/// Mutually exclusive selectors. All requires a complete preflight for
/// every name with active versions, even when the newest is withdrawn.
#[derive(Debug, PartialEq, Eq)]
pub enum Selection {
    Exact(Exact),
    LatestCompatible(Name),
    All,
}

impl Selection {
    /// Reject conflicting inputs before parsing or resolving any one selector.
    pub fn parse(exact: Option<&str>, latest: Option<&str>, all: bool) -> Result<Self> {
        match (exact, latest, all) {
            (Some(reference), None, false) => Ok(Self::Exact(Exact::parse(reference)?)),
            (None, Some(name), false) => Ok(Self::LatestCompatible(Name::parse(name)?)),
            (None, None, true) => Ok(Self::All),
            _ => anyhow::bail!("expected one official evaluator selector"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Search(String);
impl Search {
    pub fn parse(text: &str) -> Result<Self> {
        ensure!(
            text.len() <= MAX_REFERENCE_BYTES && !text.trim().is_empty(),
            "invalid official search"
        );
        Ok(Self(text.to_lowercase()))
    }

    /// Literal matching stays within a single field. Keep identity and
    /// ordering byte-exact even when case differs only in the query.
    pub(crate) fn matches(&self, name: &str, tasks: &[String], collections: &[String]) -> bool {
        std::iter::once(name)
            .chain(tasks.iter().chain(collections).map(String::as_str))
            .any(|field| field.to_lowercase().contains(&self.0))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Query {
    List,
    Search(Search),
    Versions(Name),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Active,
    Deprecated,
    Yanked,
    Disabled,
    Removed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Authority {
    #[serde(rename = "catalog-v3")]
    Catalog,
    #[serde(rename = "record-v1")]
    Record,
}

/// Downcast an operation error to this context to recover the verified pin.
#[derive(Debug, Clone, Copy)]
pub struct ResolvedSnapshot(pub SnapshotPin);

impl std::fmt::Display for ResolvedSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "read official snapshot {}", self.0.encode())
    }
}

/// An accepted generation and signed root digest for one trusted directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Checkpoint {
    pub(crate) generation: u64,
    pub(crate) digest: blake3::Hash,
}

impl Checkpoint {
    /// Restore a trusted baseline. This does not verify its provenance.
    pub fn new(generation: u64, root: [u8; 32]) -> Result<Self> {
        ensure!(generation > 0, "invalid checkpoint generation");
        Ok(Self {
            generation,
            digest: root.into(),
        })
    }
}

/// Only floating observations can establish or advance a checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Change {
    Establish,
    Replay,
    Advance,
    Historical,
}

/// The generation describes the observation, without asserting freshness.
#[derive(Serialize)]
pub struct AsOf<T> {
    pub snapshot: SnapshotPin,
    pub generation: u64,
    pub change: Change,
    pub result: T,
}

impl<T> AsOf<T> {
    /// A candidate for caller-owned acceptance. Historical reads never supply one.
    pub fn checkpoint(&self) -> Option<Checkpoint> {
        (self.change != Change::Historical).then(|| Checkpoint {
            generation: self.generation,
            digest: self.snapshot.root.into(),
        })
    }
}

#[derive(Serialize)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next: Option<Cursor>,
}

/// Each query produces a homogeneous page under the same snapshot.
#[derive(Serialize)]
#[serde(untagged)]
pub enum BrowsePage {
    Names(Page<Summary>),
    Versions(Page<Version>),
}

#[derive(Serialize)]
pub struct Summary {
    pub name: Name,
    pub latest: String,
    pub state: State,
    pub archive_bytes: u64,
    pub task_types: Vec<String>,
    pub collections: Vec<String>,
}

/// A historical catalog does not attest to the advertised publication ID.
/// Reconcile it with decoded package contents before admitting a release.
#[derive(Serialize)]
pub struct Version {
    pub reference: Exact,
    pub state: State,
    pub wit: Wit,
    pub compatible: bool,
    pub archive_bytes: u64,
    pub archive_blake3: String,
    pub advertised_publication_id: PublicationId,
}

#[derive(Serialize)]
pub struct Detail {
    pub version: Version,
    pub authority: Authority,
    pub signer_id: String,
    pub proof_manifest_digest: String,
    pub artifact_blake3: String,
    /// Only native records attest to the component length.
    pub artifact_bytes: Option<u64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Warning {
    Deprecated,
    Yanked,
}

impl State {
    pub(crate) fn exact_warning(self) -> Result<Option<Warning>> {
        match self {
            Self::Active => Ok(None),
            Self::Deprecated => Ok(Some(Warning::Deprecated)),
            Self::Yanked => Ok(Some(Warning::Yanked)),
            Self::Disabled | Self::Removed => {
                anyhow::bail!("official evaluator release unavailable")
            }
        }
    }
}

#[derive(Serialize)]
pub struct PlannedRelease {
    pub release: Detail,
    pub warning: Option<Warning>,
}

/// Only a successfully completed preflight produces a plan.
#[derive(Serialize)]
pub struct Plan {
    releases: Vec<PlannedRelease>,
    archive_bytes: u64,
}

impl Plan {
    pub(crate) fn into_releases(self) -> Vec<PlannedRelease> {
        self.releases
    }
    pub fn releases(&self) -> &[PlannedRelease] {
        &self.releases
    }
    pub fn archive_bytes(&self) -> u64 {
        self.archive_bytes
    }
}

pub(crate) const MAX_SELECTIONS: usize = 16;
pub(crate) const MAX_PLANNED_BYTES: u64 = 512 << 20;

impl Selection {
    /// Each active name must contribute either its verified choice or a
    /// failure. The resolver owns the history scan and proof reservations.
    /// A late error discards every earlier choice.
    pub(crate) fn preflight(
        &self,
        outcomes: impl IntoIterator<Item = Result<Detail>>,
    ) -> Result<Plan> {
        let mut releases: Vec<PlannedRelease> = Vec::new();
        let mut archive_bytes = 0u64;
        for outcome in outcomes {
            let release = outcome?;
            let v = &release.version;
            ensure!(v.compatible, "incompatible official release");
            ensure!(
                releases.len() < MAX_SELECTIONS,
                "too many selected releases"
            );
            let warning = match self {
                Self::Exact(id) => {
                    ensure!(
                        releases.is_empty() && id == &v.reference,
                        "exact selection differs"
                    );
                    v.state.exact_warning()?
                }
                Self::LatestCompatible(name) => {
                    ensure!(
                        releases.is_empty()
                            && name.as_str() == v.reference.name()
                            && v.state == State::Active,
                        "latest selection differs"
                    );
                    None
                }
                Self::All => {
                    ensure!(
                        v.state == State::Active
                            && releases.last().is_none_or(|prior| prior
                                .release
                                .version
                                .reference
                                .name()
                                < v.reference.name()),
                        "inactive, duplicate or unordered selection"
                    );
                    None
                }
            };
            archive_bytes = archive_bytes
                .checked_add(v.archive_bytes)
                .context("planned archive size overflow")?;
            ensure!(
                archive_bytes <= MAX_PLANNED_BYTES,
                "planned archive budget exhausted"
            );
            releases.push(PlannedRelease { release, warning });
        }
        ensure!(
            !releases.is_empty() || matches!(self, Self::All),
            "missing selection"
        );
        Ok(Plan {
            releases,
            archive_bytes,
        })
    }
}
