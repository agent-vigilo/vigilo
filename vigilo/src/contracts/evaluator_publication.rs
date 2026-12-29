//! Portable evaluator publication identity. This module frames exact package
//! fields and raw digests independently of storage, trust and lifecycle policy.
//! Callers authenticate the original reference, signer and archive separately.

use std::{
    fmt,
    str::FromStr,
};

use anyhow::{
    Result,
    ensure,
};
use serde::{
    Deserialize,
    Serialize,
};

use super::evaluator_ref::{
    MAX_REFERENCE_BYTES,
    valid_namespace,
    validate_identity,
};

const CONTEXT: &str = "vigilo evaluator publication id";

/// A portable pin for one signing key, package name, version and compressed archive.
/// Parsing or deriving a pin does not establish publisher authority.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct PublicationId(blake3::Hash);

impl PublicationId {
    /// Derive a v1 pin offline from the exact signed reference, original ML-DSA-87
    /// SPKI DER fingerprint and compressed archive digest (both lowercase BLAKE3 hex).
    pub fn derive(
        signed_reference: &str,
        original_key_id: &str,
        archive_blake3: &str,
    ) -> Result<Self> {
        Self::from_digests(
            signed_reference,
            digest(original_key_id)?,
            digest(archive_blake3)?,
        )
    }

    pub(crate) fn from_digests(
        reference: &str,
        key: blake3::Hash,
        archive: blake3::Hash,
    ) -> Result<Self> {
        let mut hash = blake3::Hasher::new_derive_key(CONTEXT);
        frame(reference, key, archive, |part| {
            hash.update(part);
        })?;
        Ok(Self(hash.finalize()))
    }
}

// Stream the exact encoding into the hash without constructing a second buffer.
fn frame(
    reference: &str,
    key: blake3::Hash,
    archive: blake3::Hash,
    mut write: impl FnMut(&[u8]),
) -> Result<()> {
    ensure!(
        reference.len() <= MAX_REFERENCE_BYTES,
        "evaluator identifier exceeds limit"
    );
    // Signed text must never pass through a whitespace-normalizing parser.
    let (namespace, package) = reference
        .split_once('/')
        .ok_or_else(|| anyhow::anyhow!("missing evaluator namespace"))?;
    ensure!(valid_namespace(namespace), "invalid evaluator namespace");
    let (name, version) = package
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("missing evaluator version"))?;
    validate_identity(name, version)?;
    write(&[1]);
    write(key.as_bytes());
    for field in [name, version] {
        write(&u16::try_from(field.len())?.to_be_bytes());
        write(field.as_bytes());
    }
    write(archive.as_bytes());
    Ok(())
}

pub(crate) fn digest(value: &str) -> Result<blake3::Hash> {
    ensure!(
        value.len() == 64 && !value.bytes().any(|b| b.is_ascii_uppercase()),
        "expected lowercase BLAKE3-256 hex"
    );
    Ok(blake3::Hash::from_hex(value)?)
}

impl fmt::Display for PublicationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v1:{}", self.0.to_hex())
    }
}

impl FromStr for PublicationId {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        let hash = value
            .strip_prefix("v1:")
            .ok_or_else(|| anyhow::anyhow!("unknown publication ID format"))?;
        Ok(Self(digest(hash)?))
    }
}

impl Serialize for PublicationId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for PublicationId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Pin;
        impl serde::de::Visitor<'_> for Pin {
            type Value = PublicationId;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a canonical v1 publication ID")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                value.parse().map_err(E::custom)
            }
        }
        deserializer.deserialize_str(Pin)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_publication_framing() -> Result<()> {
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../fixtures/examples/evaluator-publication-id/vectors.json"
        ))?;
        assert_eq!(vectors["context"], CONTEXT);
        for row in vectors["valid"].as_array().unwrap() {
            let mut bytes = Vec::new();
            frame(
                row["signed_reference"].as_str().unwrap(),
                digest(row["original_key_id"].as_str().unwrap())?,
                digest(row["archive_blake3"].as_str().unwrap())?,
                |part| bytes.extend_from_slice(part),
            )?;
            let hex = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
            assert_eq!(hex, row["encoded_hex"], "{}", row["case"]);
        }
        let hash = blake3::hash(b"fixture");
        let mut size = 0;
        frame(
            &format!("a/{}:1.0.0", "x".repeat(4088)),
            hash,
            hash,
            |part| size += part.len(),
        )?;
        assert_eq!(size, 4162);
        Ok(())
    }
}
