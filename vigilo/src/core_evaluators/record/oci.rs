//! Pure OCI descriptor verification. The caller supplies exact manifest and
//! layer bytes. Only OCI transport uses SHA-256. Reference and publication
//! authority come from independently authenticated Vigilo commitments.

use anyhow::{
    Result,
    ensure,
};
use aws_lc_rs::digest::{
    SHA256,
    digest,
};
use serde::Deserialize;

use super::super::{
    SignedOfficialManifest,
    valid_hash,
};

const MANIFEST: &str = "application/vnd.oci.image.manifest.v1+json";
const EMPTY: &str = "application/vnd.oci.empty.v1+json";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::core_evaluators) struct Address {
    pub bytes: u64,
    pub digest: String,
}

fn valid(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(valid_hash)
}

pub(in crate::core_evaluators) fn sha(bytes: &[u8]) -> [u8; 32] {
    digest(&SHA256, bytes)
        .as_ref()
        .try_into()
        .expect("SHA-256 is 32 bytes")
}

impl Address {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=1 << 20).contains(&self.bytes) && valid(&self.digest),
            "invalid OCI address"
        );
        Ok(())
    }
    pub fn check(&self, bytes: &[u8]) -> Result<()> {
        self.validate()?;
        ensure!(
            self.bytes == bytes.len() as u64 && matches_digest(&self.digest, bytes),
            "OCI manifest differs"
        );
        Ok(())
    }
}

fn matches_digest(expected: &str, bytes: &[u8]) -> bool {
    use std::fmt::Write as _;
    let mut actual = String::with_capacity(71);
    actual.push_str("sha256:");
    for byte in sha(bytes) {
        write!(actual, "{byte:02x}").expect("string write");
    }
    actual == expected
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Layer {
    media_type: String,
    digest: String,
    size: u64,
}
impl Layer {
    fn validate(&self, media: &str, size: u64) -> Result<()> {
        ensure!(
            self.media_type == media && self.size == size && valid(&self.digest),
            "invalid OCI layer"
        );
        Ok(())
    }
    fn verify(&self, media: &str, bytes: &[u8]) -> Result<()> {
        self.validate(media, bytes.len() as u64)?;
        ensure!(
            matches_digest(&self.digest, bytes),
            "OCI layer digest differs"
        );
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Manifest {
    schema_version: u8,
    media_type: String,
    config: Layer,
    // One archive and up to 161 descriptor pages.
    #[serde(deserialize_with = "crate::core_evaluators::record::bounded::<_,_,162>")]
    layers: Vec<Layer>,
}
impl Manifest {
    fn parse(b: &[u8], count: usize) -> Result<Self> {
        ensure!(b.len() <= 1 << 20, "oversized OCI manifest");
        let m: Self = serde_json::from_slice(b)?;
        ensure!(
            m.schema_version == 2 && m.media_type == MANIFEST && m.layers.len() == count,
            "invalid OCI manifest"
        );
        m.config.verify(EMPTY, b"{}")?;
        Ok(m)
    }
}

pub(in crate::core_evaluators) fn proof(bytes: &[u8], p: &SignedOfficialManifest) -> Result<()> {
    let m = Manifest::parse(bytes, 2)?;
    m.layers[0].verify("application/json", &p.manifest)?;
    m.layers[1].verify("application/jose+json", &p.signature)
}

/// Bound to the signed payload manifest. Metadata verification does not
/// require fetching the archive or any companion descriptors.
pub(in crate::core_evaluators) struct Payload(Vec<Layer>);

impl Payload {
    pub(in crate::core_evaluators) fn parse(
        bytes: &[u8],
        archive: u64,
        pages: impl ExactSizeIterator<Item = u64>,
    ) -> Result<Self> {
        let m = Manifest::parse(bytes, 1 + pages.len())?;
        m.layers[0].validate("application/gzip", archive)?;
        for (layer, size) in m.layers[1..].iter().zip(pages) {
            layer.validate("application/json", size)?;
        }
        Ok(Self(m.layers))
    }
    pub fn archive(&self, bytes: &[u8]) -> Result<()> {
        self.0[0].verify("application/gzip", bytes)
    }
    pub(super) fn page(&self, i: usize, bytes: &[u8]) -> Result<()> {
        self.0[1..]
            .get(i)
            .ok_or_else(|| anyhow::anyhow!("missing OCI layer"))?
            .verify("application/json", bytes)
    }
}
