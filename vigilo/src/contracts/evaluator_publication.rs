//! Portable content-derived publication IDs. A parsed ID identifies a package
//! candidate. Authorization requires a separately authenticated archive claim.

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

/// Versioned identity of a verified logical evaluator package.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct PublicationId(blake3::Hash);

impl PublicationId {
    pub(crate) fn from_content(hash: blake3::Hash) -> Self {
        Self(hash)
    }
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

impl TryFrom<String> for PublicationId {
    type Error = anyhow::Error;
    fn try_from(value: String) -> Result<Self> {
        value.parse()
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
    fn publication_id_frozen_frames_match_their_digests() -> Result<()> {
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../fixtures/examples/evaluator-publication-id/vectors.json"
        ))?;
        assert_eq!(
            vectors["context"],
            "vigilo evaluator package fingerprint v1"
        );
        for row in vectors["valid"].as_array().unwrap() {
            let hex = row["encoded_hex"].as_str().unwrap();
            let bytes = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
                .collect::<Result<Vec<_>, _>>()?;
            assert_eq!(bytes[0], 1);
            let mut hash = blake3::Hasher::new_derive_key(vectors["context"].as_str().unwrap());
            hash.update(&bytes);
            assert_eq!(
                row["publication_id"],
                format!("v1:{}", hash.finalize()),
                "{}",
                row["case"]
            );
        }
        Ok(())
    }
}
