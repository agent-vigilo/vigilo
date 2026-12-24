//! Frozen SQL policy for creation with shared or distinct files.
//! Validate the matched control and allowance before starting a campaign.
use anyhow::{
    Context,
    Result,
    ensure,
};

use super::Workload;

/// A fixed inventory and SQL allowance relative to a matched text control.
pub(in crate::perf) struct Rule {
    pub(in crate::perf) control: String,
    pub(in crate::perf) expected_batches: u32,
    pub(in crate::perf) allowance: u64,
}

/// Older measurement-only registries have no policy. Once a statement
/// ceiling exists, require a complete, consistent frozen asset policy.
pub(in crate::perf) fn rule(workload: &Workload, tuple: &str) -> Result<Option<Rule>> {
    if workload.id != "run.create-ingestion.v1" {
        return Ok(None);
    }
    let Some((base, layout)) = tuple.split_once("-assets-") else {
        return Ok(None);
    };
    if layout == "text-0" {
        return Ok(None);
    }
    let control = format!("{base}-assets-text-0");
    let expected_batches = *workload
        .expected_asset_batches
        .get(tuple)
        .with_context(|| format!("missing expected asset batches for {tuple}"))?;
    ensure!(
        expected_batches > 0,
        "zero expected asset batches for {tuple}"
    );
    let allowance = if base.ends_with("-reuse") {
        0
    } else {
        ensure!(base.ends_with("-fresh"), "invalid asset creation mode");
        8 + 11 * u64::from(expected_batches)
    };
    let text = workload
        .statement_budgets
        .get(&control)
        .context("missing text control ceiling")?;
    ensure!(
        text.checked_add(allowance)
            .is_some_and(|total| workload.statement_budgets.get(tuple) == Some(&total)),
        "inconsistent asset statement ceiling for {tuple}"
    );
    Ok(Some(Rule {
        control,
        expected_batches,
        allowance,
    }))
}

pub(super) fn validate_policy(workload: &Workload) -> Result<()> {
    let mut matched = 0;
    for tuple in workload.statement_budgets.keys() {
        if rule(workload, tuple)?.is_some() {
            matched += 1;
        }
    }
    ensure!(
        matched == workload.expected_asset_batches.len(),
        "unexpected asset batch policy for {}",
        workload.id
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::perf::{
        artifact,
        config,
    };

    const FRESH: &str = "cases-513-payload-1024-fresh-assets-distinct-2";
    const REUSE: &str = "cases-513-payload-1024-reuse-assets-distinct-2";

    #[test]
    fn asset_controls_require_equal_repetitions() {
        let root = artifact::workspace_root().unwrap();
        let registry = config::load_registry(&root).unwrap();
        let mut profile = config::load_profile(&root, "creation-assets-v1").unwrap();
        config::validate_profile_registry(&profile, &registry).unwrap();
        let control = "cases-513-payload-1024-fresh-assets-text-0";
        profile
            .workloads
            .iter_mut()
            .find(|w| w.tuple == control)
            .unwrap()
            .blocks += 2;
        assert!(config::validate_profile_registry(&profile, &registry).is_err());
        profile.workloads.retain(|w| w.tuple != control);
        assert!(config::validate_profile_registry(&profile, &registry).is_err());
    }

    #[test]
    fn registry_requires_independent_batches_and_consistent_ceilings() {
        let mut w = config::load_registry(&artifact::workspace_root().unwrap())
            .unwrap()
            .workloads
            .into_iter()
            .find(|w| w.id == "run.create-ingestion.v1")
            .unwrap();
        w.expected_asset_batches.remove(FRESH);
        assert!(validate_policy(&w).is_err());
        w.expected_asset_batches.insert(FRESH.into(), 4);
        assert!(validate_policy(&w).is_err());
        w.expected_asset_batches.insert(FRESH.into(), 3);
        assert!(validate_policy(&w).is_ok());
        w.statement_budgets.insert(REUSE.into(), 211);
        assert!(validate_policy(&w).is_err());
    }
}
