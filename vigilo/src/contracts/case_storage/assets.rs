//! Logical case asset bindings. The case record keeps the authored declarations
//! alongside verified lengths and digests in deterministic role/name order.
//! Object locations belong to the publication catalog and never affect IDs.
use std::collections::BTreeMap;

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::{
    Deserialize,
    Serialize,
};
use serde_json::Value;

use super::{
    limits::MIB,
    validate_digest,
    validate_source_path,
};

/// Numeric admission limits for local and caller-provided case assets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AssetLimits {
    pub max_per_role: usize,
    pub max_per_case: usize,
    pub max_file_bytes: u64,
    pub max_case_bytes: u64,
    pub max_paths: usize,
    pub max_dataset_bytes: u64,
}

impl Default for AssetLimits {
    fn default() -> Self {
        Self {
            max_per_role: 4,
            max_per_case: 12,
            max_file_bytes: 8 << 20,
            max_case_bytes: 16 << 20,
            max_paths: 65536,
            max_dataset_bytes: 64 << 30,
        }
    }
}
impl AssetLimits {
    pub(crate) const MAX: Self = Self {
        max_per_role: 16,
        max_per_case: 48,
        max_file_bytes: 16 << 20,
        max_case_bytes: 64 << 20,
        max_paths: 1 << 20,
        max_dataset_bytes: 1 << 40,
    };
    pub(crate) fn validate(self) -> Result<()> {
        ensure!(
            (1..=16).contains(&self.max_per_role),
            "runtime.assets.max_per_role must be 1..=16"
        );
        ensure!(
            (1..=48).contains(&self.max_per_case),
            "runtime.assets.max_per_case must be 1..=48"
        );
        ensure!(
            (1..=16 * MIB as u64).contains(&self.max_file_bytes),
            "runtime.assets.max_file_bytes must be 1..=16777216"
        );
        ensure!(
            (self.max_file_bytes..=64 * MIB as u64).contains(&self.max_case_bytes),
            "runtime.assets.max_case_bytes must cover max_file_bytes and be at most 67108864"
        );
        ensure!(
            (1..=1 << 20).contains(&self.max_paths),
            "runtime.assets.max_paths must be 1..=1048576"
        );
        ensure!(
            (self.max_file_bytes..=1 << 40).contains(&self.max_dataset_bytes),
            "runtime.assets.max_dataset_bytes must cover max_file_bytes and be at most 1099511627776"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Fingerprint {
    pub byte_length: u64,
    pub blake3: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Declaration {
    path: String,
    media_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    pub role: String,
    pub name: String,
    pub media_type: String,
    pub file: Fingerprint,
}

pub(crate) fn resolve(
    source: &Value,
    limits: AssetLimits,
    mut file: impl FnMut(&str, &str) -> Result<Fingerprint>,
) -> Result<Vec<Binding>> {
    let Some(assets) = source.get("assets") else {
        return Ok(Vec::new());
    };
    let mut declarations: BTreeMap<String, BTreeMap<String, Declaration>> =
        serde_json::from_value(assets.clone()).context("invalid case assets")?;
    let mut result = Vec::new();
    let mut total = 0;
    for role in ["input", "context", "expected"] {
        let Some(group) = declarations.remove(role) else {
            continue;
        };
        ensure!(
            group.len() <= limits.max_per_role && group.len() + result.len() <= limits.max_per_case,
            "case asset count exceeds limits"
        );
        for (name, d) in group {
            ensure!(valid_name(&name), "invalid asset name");
            validate_source_path(&d.path)?;
            ensure!(!d.path.contains('#'), "invalid asset path");
            ensure!(
                vigilo::response::valid_media_type(&d.media_type),
                "invalid asset media type"
            );
            let fingerprint =
                file(&d.path, &d.media_type).with_context(|| format!("assets.{role}.{name}"))?;
            validate_digest(&fingerprint.blake3)?;
            ensure!(
                (1..=limits.max_file_bytes).contains(&fingerprint.byte_length),
                "asset is empty or exceeds max_file_bytes"
            );
            total += fingerprint.byte_length;
            ensure!(
                total <= limits.max_case_bytes,
                "assets exceed max_case_bytes"
            );
            result.push(Binding {
                role: role.into(),
                name,
                media_type: d.media_type,
                file: fingerprint,
            });
        }
    }
    ensure!(
        declarations.is_empty() && !result.is_empty(),
        "unknown or empty case assets"
    );
    Ok(result)
}

/// A case-local identifier, shared by the declaration and selector contracts.
pub(crate) fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name.as_bytes()[0].is_ascii_lowercase()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn validates_asset_contract_before_opening_paths() {
        let entry = json!({"path":"in/sample","media_type":"image/png"});
        for bad in [
            json!(null),
            json!({}),
            json!({"other":{"file":entry}}),
            json!({"input":{"Bad":entry}}),
            json!({"input":{"file":{"path":"a","media_type":"image/*"}}}),
            json!({"input":{"file":{"path":"a","media_type":"image/png","size":1}}}),
            json!({"input":{"file":{"path":"../outside","media_type":"image/png"}}}),
            json!({"input":{"file":{"path":"https://example.org","media_type":"image/png"}}}),
        ] {
            assert!(
                resolve(
                    &json!({"assets":bad}),
                    AssetLimits::default(),
                    |_, _| panic!("unauthorized open")
                )
                .is_err()
            );
        }
    }

    #[test]
    fn enforces_reference_counts_and_combined_bytes() {
        let entry = json!({"path":"sample","media_type":"video/mp4"});
        let source =
            json!({"assets":{"expected":{"one":entry,"two":entry},"context":{"three":entry}}});
        let check = |limits| {
            resolve(&source, limits, |_, _| {
                Ok(Fingerprint {
                    byte_length: 3,
                    blake3: "a".repeat(64),
                })
            })
        };
        let limits = AssetLimits {
            max_file_bytes: 3,
            max_case_bytes: 9,
            ..Default::default()
        };
        assert_eq!(check(limits).unwrap().len(), 3);
        for bad in [
            AssetLimits {
                max_case_bytes: 8,
                ..limits
            },
            AssetLimits {
                max_per_role: 1,
                ..limits
            },
            AssetLimits {
                max_per_case: 2,
                ..limits
            },
            AssetLimits {
                max_file_bytes: 2,
                ..limits
            },
        ] {
            assert!(check(bad).is_err());
        }
        AssetLimits::MAX.validate().unwrap();
        assert!(
            AssetLimits {
                max_paths: 0,
                ..limits
            }
            .validate()
            .is_err()
        );
        assert!(
            AssetLimits {
                max_dataset_bytes: 2,
                ..limits
            }
            .validate()
            .is_err()
        );
        assert!(toml::from_str::<AssetLimits>("max_paths='1'").is_err());
    }
}
