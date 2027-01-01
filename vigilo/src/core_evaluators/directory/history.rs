//! A page binds an ordered version range to one name. Authenticate the
//! exact original authority selected by the row before using the package.
//! Historical catalogs retain their signed bytes across directory rotation.
use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::Deserialize;

use super::{
    Name,
    State,
    identity,
    stable,
};
use crate::{
    contracts::{
        evaluator_publication::PublicationId,
        official::{
            self,
            Authority,
        },
    },
    core_evaluators::{
        MAX_CATALOG,
        MAX_SIGNATURE_BYTES,
        OriginalCatalog,
        SignedOfficialManifest,
        Trust,
        record::{
            Pin,
            VerifiedRecord,
            oci,
            present,
        },
        valid_hash,
    },
    evaluator_package::{
        PackageLimits,
        VerifiedPackage,
        Wit,
    },
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Proof {
    body: Pin,
    signature: Pin,
    manifest: oci::Address,
    signer_id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    version: String,
    publication_id: PublicationId,
    archive: Pin,
    wit: Wit,
    state: State,
    authority: Authority,
    proof: Proof,
    #[serde(default, deserialize_with = "present")]
    payload: Option<oci::Address>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    format: String,
    name: String,
    #[serde(deserialize_with = "crate::core_evaluators::record::bounded::<_,_,200>")]
    versions: Vec<Row>,
}

pub(in crate::core_evaluators) struct History<'a> {
    name: &'a Name,
    rows: Vec<Row>,
}
impl Name {
    pub fn history(&self, index: usize, bytes: &[u8]) -> Result<History<'_>> {
        let range = self.history.get(index).context("unknown history range")?;
        range.page.check(bytes)?;
        let page: Page = serde_json::from_slice(bytes)?;
        let rows = page.versions;
        ensure!(
            page.format == "vigilo/evaluator-history/v1"
                && page.name == self.name
                && !rows.is_empty(),
            "wrong history page"
        );
        range.bounds(rows.len(), &rows[0].version, &rows[rows.len() - 1].version)?;
        if index == 0 {
            ensure!(
                rows[0].archive.bytes == self.archive_bytes && rows[0].state == self.state,
                "latest summary differs"
            );
        }
        let mut previous = None;
        for row in &rows {
            identity(&self.name, &row.version)?;
            let version = stable(&row.version)?;
            ensure!(
                previous.is_none_or(|prior| prior > version),
                "unordered history"
            );
            previous = Some(version);
            crate::core_evaluators::supported_wit(&row.wit)?;
            row.proof.body.validate(MAX_CATALOG)?;
            row.proof.signature.validate(MAX_SIGNATURE_BYTES)?;
            row.proof.manifest.validate()?;
            row.archive.validate(PackageLimits::DEFAULT.archive_bytes)?;
            ensure!(
                valid_hash(&row.proof.signer_id)
                    && valid_hash(&row.wit.contract_hash)
                    && (row.authority == Authority::Catalog) == row.payload.is_some(),
                "invalid version authority"
            );
            if let Some(payload) = &row.payload {
                payload.validate()?;
            }
        }
        Ok(History { name: self, rows })
    }
}

enum Original {
    Record(Box<VerifiedRecord>),
    Catalog(OriginalCatalog),
}

pub(in crate::core_evaluators) struct Release<'a> {
    original: Original,
    name: &'a Name,
    row: &'a Row,
}
impl Row {
    fn project(&self, name: &str) -> Result<official::Version> {
        Ok(official::Version {
            reference: official::Exact::parse(&format!("vigilo/{name}:{}", self.version))?,
            state: self.state,
            compatible: crate::core_evaluators::supported_wit(&self.wit)?,
            wit: self.wit.clone(),
            archive_bytes: self.archive.bytes,
            archive_blake3: self.archive.blake3.clone(),
            advertised_publication_id: self.publication_id,
        })
    }
}

impl History<'_> {
    pub fn version(&self, index: usize) -> Result<official::Version> {
        self.rows
            .get(index)
            .context("unknown history row")?
            .project(&self.name.name)
    }

    pub fn authenticate(
        &self,
        trust: &Trust,
        version: &str,
        manifest: &[u8],
        proof: SignedOfficialManifest,
    ) -> Result<Release<'_>> {
        let row = self
            .rows
            .iter()
            .find(|r| r.version == version)
            .context("missing exact version")?;
        let reference = format!("vigilo/{}:{version}", self.name.name);
        let pins = &row.proof;
        pins.manifest.check(manifest)?;
        pins.body.check(&proof.manifest)?;
        pins.signature.check(&proof.signature)?;
        oci::proof(manifest, &proof)?;
        let original = match row.authority {
            Authority::Record => {
                let r = VerifiedRecord::authenticate(trust, proof)?;
                ensure!(
                    r.signer().to_hex().as_str() == pins.signer_id,
                    "original signer differs"
                );
                r.matches(&reference, row.publication_id, &row.archive, &row.wit)?;
                Original::Record(Box::new(r))
            }
            Authority::Catalog => {
                let catalog =
                    OriginalCatalog::from_trust(trust, proof, &pins.body.blake3, &pins.signer_id)?;
                let entry = catalog
                    .entries
                    .get(&reference)
                    .context("missing original release")?;
                ensure!(
                    entry.archive_blake3 == row.archive.blake3
                        && entry.size_bytes == row.archive.bytes
                        && entry.wit == row.wit,
                    "original catalog differs"
                );
                Original::Catalog(catalog)
            }
        };
        Ok(Release {
            original,
            name: self.name,
            row,
        })
    }
}

impl Release<'_> {
    /// Original authority supplies the component hash. Historical catalogs
    /// retain the directory's advertised ID until archive verification.
    pub fn detail(&self) -> Result<official::Detail> {
        let version = self.row.project(&self.name.name)?;
        let artifact_blake3 = match &self.original {
            Original::Record(r) => r.artifact_blake3(),
            Original::Catalog(c) => {
                &c.entries
                    .get(version.reference.as_str())
                    .context("missing original release")?
                    .artifact_blake3
            }
        };
        Ok(official::Detail {
            version,
            authority: self.row.authority,
            signer_id: self.row.proof.signer_id.clone(),
            proof_manifest_digest: self.row.proof.manifest.digest.clone(),
            artifact_blake3: artifact_blake3.to_owned(),
        })
    }

    /// A seeded historical archive retains its original case pins in the
    /// catalog. Its OCI address comes from the authenticated history row.
    pub fn payload(&self, manifest: &[u8]) -> Result<oci::Payload> {
        match &self.original {
            Original::Record(record) => record.payload(manifest),
            Original::Catalog(_) => {
                self.row
                    .payload
                    .as_ref()
                    .context("missing historical payload")?
                    .check(manifest)?;
                oci::Payload::parse(manifest, self.row.archive.bytes, std::iter::empty())
            }
        }
    }

    /// A verified history alone never authorizes a package. Reconcile even
    /// historical publication IDs with the locally verified archive.
    pub fn verify_package(
        &self,
        p: &VerifiedPackage,
        bytes: u64,
        digest: blake3::Hash,
    ) -> Result<()> {
        let row = self.row;
        ensure!(
            row.publication_id == p.summary.publication_id
                && self.name.name == p.input.name
                && row.version == p.input.version,
            "package identity differs"
        );
        if row.version == self.name.latest {
            let cases = p.summary.cases.as_ref();
            ensure!(
                cases.map_or(&[][..], |c| c.task_types.as_slice()) == self.name.task_types
                    && cases
                        .into_iter()
                        .flat_map(|s| s.collections.iter().map(|c| &c.name))
                        .eq(&self.name.collections),
                "package summary differs"
            );
        }
        match &self.original {
            Original::Record(r) => r.verify_package(p, bytes, digest),
            Original::Catalog(c) => {
                let reference = format!("vigilo/{}:{}", p.input.name, p.input.version);
                let (_, assets) = c.verify_member(
                    &reference,
                    bytes,
                    &digest.to_string(),
                    &p.summary.artifact_blake3,
                    &p.input.abi,
                )?;
                ensure!(
                    assets.is_some() == p.summary.cases.is_some(),
                    "historical suite presence differs"
                );
                if let (Some(assets), Some(summary)) = (assets, &p.summary.cases) {
                    assets.check_summary(summary)?;
                }
                Ok(())
            }
        }
    }
}

/// Select only from a validated page. An unknown ABI may be skipped.
/// Authentication of the selected row is terminal on failure.
#[cfg(feature = "evaluator-oci-services")]
impl History<'_> {
    pub(super) fn compatible(
        &self,
        exact: Option<&str>,
    ) -> Result<Option<(&str, &oci::Address, PublicationId, u64)>> {
        for row in &self.rows {
            if exact.is_none_or(|v| v == row.version)
                && row.state == State::Active
                && crate::core_evaluators::supported_wit(&row.wit)?
            {
                return Ok(Some((
                    &row.version,
                    &row.proof.manifest,
                    row.publication_id,
                    row.archive.bytes,
                )));
            }
        }
        Ok(None)
    }
}
