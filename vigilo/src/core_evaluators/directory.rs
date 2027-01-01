//! Authenticates snapshot roots and each selected metadata page. A summary
//! can locate a version but cannot authorize publication. Checkpoint decisions
//! are pure and leave persistence and concurrent head acceptance to the caller.
mod browse;
mod budget;
#[cfg(feature = "evaluator-oci-services")]
pub(super) mod callers;
mod history;
pub(crate) mod install;
mod resolve;

use std::collections::HashSet;

use anyhow::{
    Context,
    Result,
    ensure,
};
use cargo_metadata::semver::Version;
use serde::Deserialize;

use super::{
    SignedOfficialManifest,
    record::{
        Pin,
        oci,
        present,
    },
    signing::{
        Purpose,
        Trust,
    },
    valid_hash,
};
use crate::{
    contracts::{
        evaluator_ref::{
            MAX_REFERENCE_BYTES,
            validate_identity,
        },
        official::{
            self,
            SnapshotPin,
            State,
        },
    },
    evaluator_package::{
        PackageLimits,
        companions::{
            MAX_TASK_TYPES,
            collection,
        },
    },
};

pub(super) const PAGE_BYTES: u64 = 4 << 20;
const WIDTH: usize = 200;

fn stable(v: &str) -> Result<Version> {
    ensure!(!v.contains(['-', '+']), "unstable official version");
    Ok(Version::parse(v)?)
}

fn identity(name: &str, version: &str) -> Result<()> {
    ensure!(
        "vigilo/:".len() + name.len() + version.len() <= MAX_REFERENCE_BYTES,
        "official reference too long"
    );
    validate_identity(name, version)?;
    stable(version)?;
    Ok(())
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Range {
    first: String,
    last: String,
    count: usize,
    page: Pin,
}
impl Range {
    fn validate(&self) -> Result<()> {
        self.page.validate(PAGE_BYTES)?;
        ensure!(
            (1..=WIDTH).contains(&self.count) && (self.first == self.last) == (self.count == 1),
            "invalid page count"
        );
        Ok(())
    }
    fn bounds(&self, count: usize, first: &str, last: &str) -> Result<()> {
        ensure!(
            count == self.count && first == self.first && last == self.last,
            "page range differs"
        );
        Ok(())
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Name {
    name: String,
    latest: String,
    state: State,
    archive_bytes: u64,
    #[serde(deserialize_with = "crate::core_evaluators::record::bounded::<_,_,64>")]
    task_types: Vec<String>,
    #[serde(deserialize_with = "crate::core_evaluators::record::bounded::<_,_,64>")]
    collections: Vec<String>,
    history: Vec<Range>,
}
impl Name {
    pub fn summary(&self) -> Result<official::Summary> {
        Ok(official::Summary {
            name: official::Name::parse(&self.name)?,
            latest: self.latest.clone(),
            state: self.state,
            archive_bytes: self.archive_bytes,
            task_types: self.task_types.clone(),
            collections: self.collections.clone(),
        })
    }

    pub fn check_version_position(&self, pos: official::Position) -> Result<()> {
        pos.check(0, |i| self.history.get(i).map(|range| range.count))
    }

    fn validate(&self) -> Result<()> {
        identity(&self.name, &self.latest)?;
        ensure!(
            (1..=PackageLimits::DEFAULT.archive_bytes).contains(&self.archive_bytes)
                && self.task_types.len() <= MAX_TASK_TYPES
                && self.collections.len() <= 64
                && self
                    .task_types
                    .iter()
                    .all(|t| !t.trim().is_empty() && t.len() <= 256)
                && self.task_types.windows(2).all(|ts| ts[0] < ts[1]),
            "invalid name summary"
        );
        let mut names = HashSet::new();
        for name in &self.collections {
            collection(name, None)?;
            ensure!(names.insert(name), "duplicate collection");
        }
        ensure!(
            self.history.first().is_some_and(|r| r.first == self.latest),
            "latest version differs"
        );
        let mut previous = None;
        for range in &self.history {
            range.validate()?;
            let first = stable(&range.first)?;
            let last = stable(&range.last)?;
            ensure!(
                first >= last && previous.is_none_or(|prior| prior > first),
                "unordered version ranges"
            );
            previous = Some(last);
        }
        Ok(())
    }
}
fn ordered(names: &[Name]) -> Result<()> {
    ensure!(
        names.windows(2).all(|n| n[0].name < n[1].name),
        "unordered directory names"
    );
    names.iter().try_for_each(Name::validate)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Root {
    format: String,
    generation: u64,
    #[serde(default, deserialize_with = "present")]
    previous: Option<String>,
    #[serde(deserialize_with = "crate::core_evaluators::record::bounded::<_,_,200>")]
    names: Vec<Name>,
    pages: Vec<Range>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Names {
    format: String,
    #[serde(deserialize_with = "crate::core_evaluators::record::bounded::<_,_,200>")]
    names: Vec<Name>,
}

pub(super) struct Snapshot {
    root: Root,
    signer: blake3::Hash,
    proof: SignedOfficialManifest,
    digest: blake3::Hash,
}

impl Snapshot {
    #[cfg(feature = "release-verifier")]
    pub(super) fn verify_pages(&self, load: impl Fn(&Pin) -> Result<Vec<u8>>) -> Result<()> {
        let verify = |name: &Name| -> Result<()> {
            for (i, range) in name.history.iter().enumerate() {
                name.history(i, &load(&range.page)?)?;
            }
            Ok(())
        };
        for name in self.inline() {
            verify(name)?;
        }
        for (i, range) in self.root.pages.iter().enumerate() {
            for name in self.page(i, &load(&range.page)?)? {
                verify(&name)?;
            }
        }
        Ok(())
    }

    pub fn proof(&self) -> &SignedOfficialManifest {
        &self.proof
    }
    pub fn signer(&self) -> blake3::Hash {
        self.signer
    }

    pub fn authenticate(trust: &Trust, proof: SignedOfficialManifest) -> Result<Self> {
        let signer = trust.verify_for(Purpose::Directory, &proof.manifest, &proof.signature)?;
        let digest = blake3::hash(&proof.manifest);
        let root: Root = serde_json::from_slice(&proof.manifest)?;
        ensure!(
            root.format == "vigilo/evaluator-directory/v1"
                && root.generation > 0
                && match &root.previous {
                    None => root.generation == 1,
                    Some(p) =>
                        root.generation > 1 && valid_hash(p) && p != digest.to_hex().as_str(),
                },
            "invalid directory generation"
        );
        ensure!(
            if root.pages.is_empty() {
                (1..=100).contains(&root.names.len())
            } else {
                root.names.len() <= 50
            },
            "invalid inline directory size"
        );
        ordered(&root.names)?;
        let mut previous = root.names.last().map(|n| &n.name);
        for page in &root.pages {
            page.validate()?;
            identity(&page.first, "0.0.0")?;
            identity(&page.last, "0.0.0")?;
            ensure!(
                page.first <= page.last && previous.is_none_or(|v| v < &page.first),
                "overlapping name ranges"
            );
            previous = Some(&page.last);
        }
        Ok(Self {
            root,
            signer,
            proof,
            digest,
        })
    }

    pub(super) fn manifest_pin(&self, manifest: &[u8]) -> Result<String> {
        oci::proof(manifest, &self.proof)?;
        Ok(SnapshotPin {
            manifest: oci::sha(manifest),
            root: *self.digest.as_bytes(),
        }
        .encode())
    }

    /// A pin selects a historical snapshot without advancing the current head.
    pub fn check_pin(&self, pin: &str, manifest: &[u8]) -> Result<()> {
        let SnapshotPin {
            manifest: address,
            root,
        } = SnapshotPin::parse(pin)?;
        ensure!(
            manifest.len() <= 1 << 20
                && root == *self.digest.as_bytes()
                && address == oci::sha(manifest),
            "snapshot selector differs"
        );
        oci::proof(manifest, &self.proof)
    }

    pub fn check_name_position(&self, pos: official::Position) -> Result<()> {
        pos.check(self.root.names.len(), |i| {
            self.root.pages.get(i).map(|range| range.count)
        })
    }

    pub fn inline(&self) -> &[Name] {
        &self.root.names
    }

    pub fn page(&self, i: usize, body: &[u8]) -> Result<Vec<Name>> {
        let range = self.root.pages.get(i).context("unknown directory page")?;
        range.page.check(body)?;
        let names: Names = serde_json::from_slice(body)?;
        ensure!(
            names.format == "vigilo/evaluator-names/v1" && !names.names.is_empty(),
            "invalid name page"
        );
        let rows = names.names;
        range.bounds(rows.len(), &rows[0].name, &rows[rows.len() - 1].name)?;
        ordered(&rows)?;
        Ok(rows)
    }

    pub(super) fn previous(&self) -> Option<&str> {
        self.root.previous.as_deref()
    }

    pub fn generation(&self) -> u64 {
        self.root.generation
    }

    pub fn head(&self) -> Head {
        Head {
            generation: self.root.generation,
            digest: self.digest,
        }
    }
}

pub(super) use official::Change;
use official::Checkpoint as Head;

pub(super) const MAX_SUCCESSORS: usize = 16;

/// A verified floating observation. Unlike public metadata projections this
/// carries the baseline used for chain validation. Historical reads never
/// produce one. The source supplies the pin of the authenticated OCI envelope.
#[derive(Clone, Copy)]
pub(super) struct Current {
    baseline: Option<Head>,
    head: Head,
    pin: SnapshotPin,
    pub change: Change,
}

impl Current {
    pub(super) fn verify(
        baseline: Option<Head>,
        chain: &[Snapshot],
        pin: SnapshotPin,
    ) -> Result<Self> {
        let (change, head) = evaluate(baseline, chain, None)?;
        let head = head.context("missing official directory head")?;
        ensure!(
            head.digest.as_bytes() == &pin.root,
            "directory root differs from pin"
        );
        Ok(Self {
            baseline,
            head,
            pin,
            change,
        })
    }

    pub(super) fn parts(self) -> (Option<Head>, Head, SnapshotPin) {
        (self.baseline, self.head, self.pin)
    }
}

/// Return a candidate for compare-and-swap only after the complete chain
/// passes. The first observation is a baseline without a freshness assertion.
pub(super) fn evaluate(
    accepted: Option<Head>,
    chain: &[Snapshot],
    pinned: Option<(&str, &[u8])>,
) -> Result<(Change, Option<Head>)> {
    if let Some((pin, manifest)) = pinned {
        let [snapshot] = chain else {
            anyhow::bail!("expected one pinned directory")
        };
        snapshot.check_pin(pin, manifest)?;
        return Ok((Change::Historical, accepted));
    }
    ensure!(
        (1..=MAX_SUCCESSORS).contains(&chain.len()),
        "invalid checkpoint chain length"
    );
    let mut prior = accepted;
    for snapshot in chain {
        let next = snapshot.head();
        if let Some(head) = prior {
            ensure!(next.generation >= head.generation, "rollback");
            if next.generation == head.generation {
                ensure!(next == head, "fork");
                ensure!(chain.len() == 1, "repeated checkpoint");
                return Ok((Change::Replay, Some(head)));
            }
            ensure!(next.generation - head.generation == 1, "gap");
            ensure!(
                snapshot.root.previous.as_deref() == Some(head.digest.to_hex().as_str()),
                "disconnected"
            );
        }
        prior = Some(next);
    }
    Ok((
        if accepted.is_none() {
            Change::Establish
        } else {
            Change::Advance
        },
        prior,
    ))
}
