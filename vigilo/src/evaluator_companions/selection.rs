//! Read authenticated inventory once per release. Expand only volumes owned
//! by the requested collections into an origin-private spool. Caller order
//! affects the returned file list, never archive offsets or extraction paths.
use std::sync::Arc;

use super::*;
use crate::dataset_ingestion::sources::CaseFiles;

#[derive(Default)]
pub(crate) struct Budget {
    text: u64,
    media: u64,
    files: usize,
    paths: usize,
}
pub(crate) struct Selected {
    pub files: BTreeMap<String, Vec<String>>,
    pub provider: Arc<dyn CaseFiles>,
}

/// Fetch returns a private file after checking exact length, digest and version.
pub(crate) fn read(
    summary: &Summary,
    names: &[String],
    limits: CompanionLimits,
    assets: AssetLimits,
    budget: &mut Budget,
    mut fetch: impl FnMut(usize, u64, &str) -> Result<File>,
) -> Result<Selected> {
    summary.validate(limits.inventory_bytes.min(limits.total_bytes))?;
    let mut owners = BTreeSet::new();
    for name in names {
        let i = summary
            .collections
            .iter()
            .position(|s| &s.name == name)
            .context("unknown collection")?;
        ensure!(owners.insert(i), "duplicate collection");
    }
    ensure!(!owners.is_empty(), "empty selection");
    let mut inventory = fetch(0, summary.inventory_bytes, &summary.inventory_blake3)?;
    inventory.rewind()?;
    let (tables, limits) = inventory::read(inventory, summary, limits, assets)?;
    let mut total = summary.inventory_bytes;
    let mut wanted = BTreeSet::new();
    for (i, v) in tables.volumes.iter().enumerate() {
        total = total
            .checked_add(v.bytes)
            .context("companion byte overflow")?;
        ensure!(
            total <= limits.total_bytes
                && (1..=limits.volume_bytes).contains(&v.bytes)
                && (1..=limits.volume_bytes).contains(&v.expanded),
            "invalid companion size"
        );
        if v.owners.iter().any(|o| owners.contains(o)) {
            wanted.insert(i);
        }
    }
    let mut files = BTreeMap::<String, Vec<String>>::new();
    let mut counts = vec![0i32; summary.collections.len()];
    for f in &tables.files {
        let c = summary
            .collections
            .get(f.collection)
            .context("invalid file collection")?;
        if owners.contains(&f.collection) {
            validate_source_path(&f.path)?;
            budget.files += 1;
            budget.text = budget
                .text
                .checked_add(f.bytes)
                .context("source overflow")?;
            ensure!(
                budget.files <= 4096 && budget.text <= input::SOURCE_CAP && f.count > 0,
                "selected case sources exceed budget"
            );
            counts[f.collection] = counts[f.collection]
                .checked_add(f.count)
                .context("case count overflow")?;
            files
                .entry(c.name.clone())
                .or_default()
                .push(f.path.clone());
        }
    }
    for i in owners {
        let c = &summary.collections[i];
        ensure!(
            counts[i] == c.case_count
                && files.get(&c.name).is_some_and(|v| v.len() == c.file_count),
            "incomplete selected collection"
        );
    }
    for a in &tables.assets {
        if wanted.contains(&a.volume) {
            budget.paths += 1;
            budget.media = budget
                .media
                .checked_add(a.bytes)
                .context("asset overflow")?;
            ensure!(
                budget.paths <= assets.max_paths && budget.media <= assets.max_dataset_bytes,
                "selected assets exceed budget"
            );
        }
    }
    let mut staged = verify::Staged {
        spool: tempfile::NamedTempFile::new()?,
        files: BTreeMap::new(),
    };
    verify::expand(
        |i, v| fetch(i + 1, v.bytes, &v.blake3),
        |i| wanted.contains(&i),
        &tables,
        limits,
        assets,
        &mut staged,
    )?;
    for f in tables
        .files
        .iter()
        .filter(|f| files.contains_key(&summary.collections[f.collection].name))
    {
        ensure!(
            staged.files.get(&f.path).is_some_and(|s| s.1 == f.bytes),
            "incomplete selected file"
        );
    }
    Ok(Selected {
        files,
        provider: Arc::new(staged),
    })
}
