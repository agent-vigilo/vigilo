//! Bind a retained release proof to a portable package. The body format
//! selects exactly one mandatory JWS purpose. No directory, transport or
//! signing key is needed. Only compact member claims survive an export batch.
use std::sync::Arc;

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::Deserialize;

use super::{
    Record,
    VerifiedRecord,
};
use crate::{
    contracts::{
        evaluator_abi::EvaluatorAbiIdentity,
        evaluator_publication::digest,
    },
    core_evaluators::{
        FORMAT,
        MAX_CATALOG,
        MAX_SIGNATURE_BYTES,
        OfficialAssets,
        OriginalCatalog,
        SignedOfficialManifest,
        VerifiedOfficialManifest,
        signing::Trust,
    },
    evaluator_companions::Member,
    evaluator_package::{
        VerifiedPackage,
        companions::Summary,
    },
};

pub(crate) enum OriginalProof {
    Catalog(OriginalCatalog),
    Record {
        signed: Arc<VerifiedOfficialManifest>,
        claims: Native,
    },
}

#[derive(Clone)]
pub(crate) struct Native(Arc<Record>);

/// Only historical catalog entries can use external flat companion files.
/// Native imports must retain their complete suite in registry storage.
pub(crate) enum OfficialMember {
    Historical(OfficialAssets),
    Native(Native),
}

impl OriginalProof {
    pub(crate) fn authenticate(
        proof: SignedOfficialManifest,
        hash: &str,
        signer: &str,
    ) -> Result<Self> {
        Self::from_trust(&Trust::bundled()?, proof, hash, signer)
    }

    pub(in crate::core_evaluators) fn from_trust(
        trust: &Trust,
        proof: SignedOfficialManifest,
        hash: &str,
        signer: &str,
    ) -> Result<Self> {
        ensure!(
            proof.manifest.len() as u64 <= MAX_CATALOG
                && proof.signature.len() as u64 <= MAX_SIGNATURE_BYTES,
            "official proof exceeds limits"
        );
        #[derive(Deserialize)]
        struct Format<'a> {
            format: &'a str,
        }
        match serde_json::from_slice::<Format>(&proof.manifest)?.format {
            FORMAT => Ok(Self::Catalog(OriginalCatalog::from_trust(
                trust, proof, hash, signer,
            )?)),
            super::FORMAT => {
                let VerifiedRecord {
                    record,
                    proof,
                    signer: key,
                } = VerifiedRecord::authenticate(trust, proof)?;
                let actual = blake3::hash(&proof.manifest).to_string();
                ensure!(
                    actual == hash && key.to_hex().as_str() == signer,
                    "official proof attribution differs"
                );
                let archives = std::collections::HashMap::from([(
                    record.evaluator_ref.clone(),
                    digest(&record.archive.blake3)?,
                )]);
                Ok(Self::Record {
                    signed: Arc::new(VerifiedOfficialManifest {
                        signed: proof,
                        digest: actual,
                        signer: key,
                        archives,
                    }),
                    claims: Native(Arc::new(record)),
                })
            }
            _ => anyhow::bail!("unsupported official release evidence"),
        }
    }
    pub(crate) fn signed(&self) -> &Arc<VerifiedOfficialManifest> {
        match self {
            Self::Catalog(c) => &c.signed,
            Self::Record { signed, .. } => signed,
        }
    }
    pub(crate) fn member(
        &self,
        reference: &str,
        bytes: u64,
        archive: &str,
        wasm: &str,
        abi: &EvaluatorAbiIdentity,
    ) -> Result<Option<OfficialMember>> {
        match self {
            Self::Catalog(c) => Ok(c
                .verify_member(reference, bytes, archive, wasm, abi)?
                .1
                .map(OfficialMember::Historical)),
            Self::Record { claims, .. } => {
                ensure!(
                    claims.0.evaluator_ref == reference
                        && claims.0.archive.bytes == bytes
                        && claims.0.archive.blake3 == archive,
                    "official record archive differs"
                );
                Ok(Some(OfficialMember::Native(claims.clone())))
            }
        }
    }
}

impl OfficialMember {
    /// Consume scorer-only claims after verifying the decoded archive. Keep
    /// only case-bearing claims for the subsequent full suite replay.
    pub(crate) fn verify(self, package: &VerifiedPackage) -> Result<Option<Self>> {
        match &self {
            Self::Historical(pins) => pins.check_summary(
                package
                    .summary
                    .cases
                    .as_ref()
                    .context("missing official cases")?,
            )?,
            Self::Native(record) => record.0.verify_content(package)?,
        }
        Ok(package.summary.cases.is_some().then_some(self))
    }

    pub(crate) fn external(&self) -> Result<&OfficialAssets> {
        match self {
            Self::Historical(pins) => Ok(pins),
            Self::Native(_) => anyhow::bail!("missing locally retained official suite"),
        }
    }

    pub(crate) fn verify_replay(
        &self,
        summary: &Summary,
        members: &[Member],
        index: std::fs::File,
    ) -> Result<()> {
        match self {
            Self::Historical(pins) => pins.verify_replay(summary, members, index),
            Self::Native(record) => record
                .0
                .cases
                .as_ref()
                .context("missing signed suite")?
                .verify_replay(members, index),
        }
    }
}
