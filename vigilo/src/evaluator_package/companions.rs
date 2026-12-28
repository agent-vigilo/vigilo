//! Authenticated collection summaries and author declarations. This layer
//! checks bounded metadata without opening or trusting any external files.
use std::collections::BTreeSet;

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::{
    Deserialize,
    Serialize,
};

use crate::contracts::case_storage::validate_digest;

pub(crate) const MAX_TASK_TYPES: usize = 64;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Declarations {
    pub(crate) collections: Vec<Collection>,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Collection {
    pub(crate) name: String,
    pub(crate) description: Option<String>,
    pub(crate) files: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Summary {
    pub(crate) inventory_bytes: u64,
    pub(crate) inventory_blake3: String,
    pub(crate) root_bytes: u64,
    pub(crate) root_blake3: String,
    pub(crate) task_types: Vec<String>,
    pub(crate) collections: Vec<Selection>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Selection {
    pub(crate) name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) description: Option<String>,
    pub(crate) file_count: usize,
    pub(crate) case_count: i32,
    pub(crate) tasks: Vec<usize>,
}

pub(crate) fn collection(name: &str, description: Option<&str>) -> Result<()> {
    ensure!(
        (1..=64).contains(&name.len())
            && name.as_bytes()[0].is_ascii_lowercase()
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b)),
        "invalid collection name"
    );
    ensure!(
        description.is_none_or(|s| !s.trim().is_empty() && s.len() <= 512),
        "invalid collection description"
    );
    Ok(())
}
impl Summary {
    pub(crate) fn validate(&self, cap: u64) -> Result<()> {
        validate_digest(&self.root_blake3)?;
        validate_digest(&self.inventory_blake3)?;
        ensure!(
            (1..=1 << 20).contains(&self.root_bytes)
                && self.root_bytes < self.inventory_bytes
                && self.inventory_bytes <= cap,
            "invalid companion inventory bounds"
        );
        ensure!(
            (1..=64).contains(&self.collections.len())
                && (1..=MAX_TASK_TYPES).contains(&self.task_types.len())
                && self.task_types.windows(2).all(|p| p[0] < p[1])
                && self
                    .task_types
                    .iter()
                    .all(|s| !s.trim().is_empty() && s.len() <= 256),
            "invalid collection count or task dictionary"
        );
        let mut seen = BTreeSet::new();
        let mut used = BTreeSet::new();
        let mut total = 0i32;
        let mut files = 0;
        for c in &self.collections {
            collection(&c.name, c.description.as_deref())?;
            ensure!(
                seen.insert(&c.name)
                    && (1..=4096).contains(&c.file_count)
                    && c.case_count >= c.file_count as i32
                    && !c.tasks.is_empty()
                    && c.tasks.windows(2).all(|p| p[0] < p[1])
                    && c.tasks.iter().all(|&i| i < self.task_types.len()),
                "invalid collection summary"
            );
            total = total
                .checked_add(c.case_count)
                .context("case count overflow")?;
            files += c.file_count;
            used.extend(c.tasks.iter().copied());
        }
        ensure!(
            files <= 4096 && used.len() == self.task_types.len(),
            "invalid file count or unused task type"
        );
        Ok(())
    }
}
