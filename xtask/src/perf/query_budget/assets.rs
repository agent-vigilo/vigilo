//! Paired SQL and publication inventory checks for asset creation.
//!
//! Derive the control from the registered fixture dimensions and match by
//! block and pair. A publication's measured batch count never sets its budget.
use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::Serialize;

use super::{
    Groups,
    Repetitions,
    Verdict,
};
use crate::perf::{
    config::asset_budget::Rule,
    model::Workload,
};

#[derive(Serialize)]
pub(super) struct Comparison {
    control: String,
    expected_batches: u32,
    minimum_batches: u32,
    maximum_batches: u32,
    allowance: u64,
    maximum_extra: u64,
    pub(super) passed: bool,
}

impl Rule {
    pub(super) fn compare(
        self,
        workload: &Workload,
        samples: &Repetitions,
        groups: &Groups,
    ) -> Result<Comparison> {
        let controls = groups
            .get(&(workload.id.clone(), self.control.clone()))
            .with_context(|| format!("missing matched control {}", self.control))?;
        ensure!(
            !samples.is_empty() && samples.len() == controls.len(),
            "unequal asset and control repetitions"
        );
        let mut minimum_batches = u32::MAX;
        let mut maximum_batches = 0;
        let mut maximum_extra = 0;
        for (key, sample) in samples {
            let control = controls
                .get(key)
                .context("missing matched text repetition")?;
            ensure!(
                control.durable_counts.get("asset_batches") == Some(&0),
                "invalid text batch inventory"
            );
            let batches = u32::try_from(
                *sample
                    .durable_counts
                    .get("asset_batches")
                    .context("missing asset batch inventory")?,
            )
            .context("invalid asset batch inventory")?;
            minimum_batches = minimum_batches.min(batches);
            maximum_batches = maximum_batches.max(batches);
            let extra = sample
                .sql_calls
                .context("missing asset SQL counter")?
                .saturating_sub(control.sql_calls.context("missing text SQL counter")?);
            maximum_extra = maximum_extra.max(extra);
        }
        Ok(Comparison {
            control: self.control,
            expected_batches: self.expected_batches,
            minimum_batches,
            maximum_batches,
            allowance: self.allowance,
            maximum_extra,
            passed: minimum_batches == self.expected_batches
                && maximum_batches == self.expected_batches
                && maximum_extra <= self.allowance,
        })
    }
}

pub(super) fn append_summary(text: &mut String, verdicts: &[Verdict]) {
    if !verdicts.iter().any(|v| v.assets.is_some()) {
        return;
    }
    text.push_str("\n## Matched asset checks\n\n| Tuple | Batches min–max | Expected | Max extra SQL | Allowance | Result |\n| --- | ---: | ---: | ---: | ---: | --- |\n");
    for v in verdicts {
        if let Some(a) = &v.assets {
            text.push_str(&format!(
                "| {} | {}–{} | {} | {} | {} | {} |\n",
                v.tuple,
                a.minimum_batches,
                a.maximum_batches,
                a.expected_batches,
                a.maximum_extra,
                a.allowance,
                if a.passed { "PASS" } else { "FAIL" }
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::perf::{
        artifact,
        config::{
            self,
            asset_budget::rule,
        },
        model::ExternalMeasurements,
    };

    const FRESH: &str = "cases-513-payload-1024-fresh-assets-distinct-2";
    const REUSE: &str = "cases-513-payload-1024-reuse-assets-distinct-2";

    fn workload() -> Workload {
        config::load_registry(&artifact::workspace_root().unwrap())
            .unwrap()
            .workloads
            .into_iter()
            .find(|w| w.id == "run.create-ingestion.v1")
            .unwrap()
    }

    fn repetitions(sql: [u64; 4], batches: i64) -> Repetitions {
        sql.into_iter()
            .enumerate()
            .map(|(i, count)| {
                let mut sample = ExternalMeasurements {
                    sql_calls: Some(count),
                    ..Default::default()
                };
                sample
                    .durable_counts
                    .insert("asset_batches".into(), batches);
                (((i / 2) as u32, (i % 2) as u8), sample)
            })
            .collect()
    }

    #[test]
    fn each_pair_uses_its_own_text_control_even_under_the_absolute_cap() {
        let w = workload();
        let check = || rule(&w, FRESH).unwrap().unwrap();
        let controls = Groups::from([(
            (w.id.clone(), check().control),
            repetitions([288, 289, 290, 291], 0),
        )]);
        let exact = repetitions([329, 330, 331, 332], 3);
        assert!(check().compare(&w, &exact, &controls).unwrap().passed);
        let over = repetitions([330, 330, 331, 332], 3);
        let result = check().compare(&w, &over, &controls).unwrap();
        assert!(!result.passed);
        assert_eq!((result.maximum_extra, result.allowance), (42, 41));
        assert!(check().compare(&w, &exact, &Groups::new()).is_err());
    }

    #[test]
    fn reuse_carries_inventory_but_has_no_incremental_allowance() {
        let w = workload();
        let check = || rule(&w, REUSE).unwrap().unwrap();
        let controls = Groups::from([((w.id.clone(), check().control), repetitions([197; 4], 0))]);
        let evaluate = |samples: &Repetitions| check().compare(&w, samples, &controls);
        assert!(evaluate(&repetitions([197; 4], 3)).unwrap().passed);
        assert!(
            !evaluate(&repetitions([197, 197, 197, 198], 3))
                .unwrap()
                .passed
        );
        for batches in [2, 4] {
            let mut wrong = repetitions([197; 4], 3);
            wrong
                .get_mut(&(0, 1))
                .unwrap()
                .durable_counts
                .insert("asset_batches".into(), batches);
            assert!(!evaluate(&wrong).unwrap().passed);
        }
        let mut invalid = repetitions([197; 4], 3);
        invalid.get_mut(&(0, 0)).unwrap().durable_counts.clear();
        assert!(evaluate(&invalid).is_err());
        assert!(evaluate(&repetitions([197; 4], -1)).is_err());
        invalid.remove(&(0, 0));
        assert!(evaluate(&invalid).is_err());
    }
}
