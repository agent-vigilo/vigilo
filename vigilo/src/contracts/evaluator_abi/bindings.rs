//! Freeze the link between each profile invocation and its signed dependency.
//! Positions refer only to this plan's canonically sorted table. Workers verify
//! coverage against the immutable profile before using the positions directly.
//! Neither a namespace hint nor a binding ID alone identifies a dependency.

use std::collections::{
    BTreeMap,
    HashMap,
    HashSet,
};

use anyhow::{
    Context as _,
    Result,
    ensure,
};

use super::{
    EvaluatorExecutionPlan,
    MAX_DEPENDENCIES,
    ResolvedEvaluator,
};
use crate::contracts::{
    evaluator_ref::EvaluatorSelector,
    run::RunProfile,
};

pub(super) type Bindings = BTreeMap<String, BTreeMap<String, u8>>;

impl EvaluatorExecutionPlan {
    /// Resolve selectors against the already authorized batch, without I/O.
    pub(crate) fn freeze(
        policy: String,
        resolved: Vec<ResolvedEvaluator>,
        profile: &RunProfile,
    ) -> Result<Self> {
        let mut plan = Self::new(policy, resolved);
        plan.bindings = plan.mapping(profile)?;
        Ok(plan)
    }

    fn mapping(&self, profile: &RunProfile) -> Result<Bindings> {
        ensure!(
            self.version == 1 && (1..=MAX_DEPENDENCIES).contains(&self.evaluators.len()),
            "invalid execution plan version or dependency count"
        );
        let mut refs = HashMap::new();
        let mut pins = HashMap::new();
        let mut releases = HashSet::new();
        for (index, e) in self.evaluators.iter().enumerate() {
            let slot = u8::try_from(index)?;
            ensure!(
                (index == 0 || self.evaluators[index - 1].evaluator_ref < e.evaluator_ref)
                    && pins.insert(e.publication_id, slot).is_none()
                    && releases.insert(e.evaluator_id),
                "duplicate or unordered frozen evaluator dependency"
            );
            refs.insert(e.evaluator_ref.as_str(), slot);
        }
        let mut groups = Bindings::new();
        let mut selectors = HashMap::new();
        let mut used = HashSet::new();
        for group in &profile.case_groups {
            let mut bindings = BTreeMap::new();
            for binding in &group.evaluators {
                let authored = binding.evaluator_ref.as_str();
                let slot = if let Some(&slot) = selectors.get(authored) {
                    slot
                } else {
                    ensure!(
                        selectors.len() < MAX_DEPENDENCIES,
                        "too many evaluator selectors"
                    );
                    let selector = EvaluatorSelector::parse(authored)?;
                    let slot = *match selector.publication_id() {
                        Some(pin) => pins.get(&pin),
                        None => refs.get(selector.reference()),
                    }
                    .context("profile selector has no frozen evaluator")?;
                    ensure!(
                        selector.matches(&self.evaluators[usize::from(slot)].evaluator_ref),
                        "profile selector disagrees with frozen evaluator"
                    );
                    selectors.insert(authored, slot);
                    slot
                };
                used.insert(slot);
                ensure!(
                    bindings.insert(binding.id.clone(), slot).is_none(),
                    "duplicate evaluator binding in case group"
                );
            }
            ensure!(
                groups.insert(group.id.clone(), bindings).is_none(),
                "duplicate case group in frozen profile"
            );
        }
        ensure!(
            used.len() == self.evaluators.len(),
            "unused frozen evaluator dependency"
        );
        Ok(groups)
    }

    pub(crate) fn verify_bindings(&self, profile: &RunProfile) -> Result<()> {
        ensure!(
            self.mapping(profile)? == self.bindings,
            "frozen evaluator binding map disagrees with profile"
        );
        Ok(())
    }

    /// Attach only verified positions to the in-memory worker copy. Source
    /// selectors remain untouched and cannot set a position during decoding.
    pub(crate) fn bind_worker(&self, profile: &mut RunProfile) -> Result<()> {
        self.verify_bindings(profile)?;
        for group in &mut profile.case_groups {
            let bindings = &self.bindings[&group.id];
            for binding in &mut group.evaluators {
                binding.dependency = Some(bindings[&binding.id]);
            }
        }
        Ok(())
    }
}
