//! Shared asset trie encoding and ownership checks. The pinned publication
//! authorizes inherited pages within the same dataset and original binding.
//! Callers verify the bytes before decoding and own durable traversal state.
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

use super::{
    FormatLimits,
    ObjectRef,
    StorageFormat,
    strict_json,
    validate_digest,
};

/// Larger assets own a whole object and are streamed into a verified file.
pub(crate) const SMALL: u64 = 256 << 10;
pub(crate) const LEAF: usize = 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Location {
    pub(crate) object: ObjectRef,
    pub(crate) offset: u64,
    pub(crate) length: u64,
}
pub(crate) type Entries = BTreeMap<String, Location>;
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Page {
    Leaf(Entries),
    Branch(BTreeMap<String, ObjectRef>),
}

pub(crate) struct Scope<'a> {
    pub(crate) dataset: String,
    pub(crate) alias: &'a str,
    pub(crate) binding: &'a str,
    pub(crate) limits: &'a FormatLimits,
}

impl Scope<'_> {
    pub(crate) fn check(&self, object: &ObjectRef, schema: StorageFormat) -> Result<uuid::Uuid> {
        object.validate(self.limits)?;
        let scope = format!("{}/assets/", self.dataset);
        let path = object
            .key
            .strip_prefix(&scope)
            .context("asset outside dataset")?;
        let (id, tail) = path.split_once('/').context("invalid asset owner")?;
        let kind = if schema == StorageFormat::AssetIndex {
            "pages"
        } else {
            "packs"
        };
        ensure!(
            object.storage_alias == self.alias
                && schema == object.schema
                && object
                    .revision
                    .as_ref()
                    .is_none_or(|v| v.binding == self.binding)
                && tail == format!("{kind}/{}", object.digest),
            "invalid asset reference"
        );
        let owner = uuid::Uuid::parse_str(id)?;
        ensure!(owner.to_string() == id, "invalid asset publication");
        Ok(owner)
    }

    pub(crate) fn decode(&self, prefix: &str, bytes: &[u8]) -> Result<Page> {
        ensure!(prefix.len() <= 8, "asset index depth exceeded");
        let page = serde_json::from_value(strict_json(bytes)?)?;
        match &page {
            Page::Leaf(entries) => {
                ensure!(
                    !entries.is_empty() && entries.len() <= LEAF,
                    "invalid asset leaf size"
                );
                for (digest, loc) in entries {
                    validate_digest(digest)?;
                    self.check(&loc.object, StorageFormat::AssetPack)?;
                    ensure!(
                        digest.starts_with(prefix)
                            && loc.length > 0
                            && loc
                                .offset
                                .checked_add(loc.length)
                                .is_some_and(|end| end <= loc.object.byte_count),
                        "invalid asset member"
                    );
                }
            }
            Page::Branch(children) => {
                ensure!(
                    prefix.len() < 8 && !children.is_empty() && children.len() <= 16,
                    "invalid asset branch"
                );
                for (key, child) in children {
                    ensure!(
                        key.len() == 1 && b"0123456789abcdef".contains(&key.as_bytes()[0]),
                        "invalid asset prefix"
                    );
                    self.check(child, StorageFormat::AssetIndex)?;
                }
            }
        }
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::case_storage::{
        ProtectionMode,
        StorageVersion,
    };

    #[test]
    fn catalog_links_preserve_original_scope_and_member_bounds() -> Result<()> {
        let limits = FormatLimits::default();
        let binding = "a".repeat(64);
        let scope = Scope {
            dataset: format!("tenants/t/storage/{binding}/datasets/d"),
            alias: "cases",
            binding: &binding,
            limits: &limits,
        };
        let owner = uuid::Uuid::now_v7();
        let digest = blake3::hash(b"bytes").to_hex().to_string();
        let key = format!("{}/assets/{owner}/packs/{digest}", scope.dataset);
        let mut pack = ObjectRef::for_bytes(
            "cases".into(),
            key.clone(),
            StorageFormat::AssetPack,
            b"bytes",
            &limits,
        )?;
        pack.revision = Some(StorageVersion {
            binding: binding.clone(),
            id: "immutable".into(),
            mode: ProtectionMode::Governance,
            retain_until: 1,
        });
        assert_eq!(scope.check(&pack, StorageFormat::AssetPack)?, owner);
        let leaf = |length: u64| {
            serde_json::to_vec(&Page::Leaf(BTreeMap::from([(
                digest.clone(),
                Location {
                    object: pack.clone(),
                    offset: 0,
                    length,
                },
            )])))
        };
        scope.decode(&digest[..1], &leaf(5)?)?;
        assert!(scope.decode("", &leaf(6)?).is_err());
        assert!(scope.decode("x", &leaf(5)?).is_err());
        for wrong in [
            key.replace("tenants/t", "tenants/u"),
            key.replace("datasets/d", "datasets/e"),
            key.replace("/packs/", "/pages/"),
            key.replace(&owner.to_string(), "unknown"),
        ] {
            pack.key = wrong;
            assert!(scope.check(&pack, StorageFormat::AssetPack).is_err());
        }
        pack.key = key;
        pack.revision.as_mut().unwrap().binding = "b".repeat(64);
        assert!(scope.check(&pack, StorageFormat::AssetPack).is_err());
        Ok(())
    }
}
