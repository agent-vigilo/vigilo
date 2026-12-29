//! Persisted evaluator WebAssembly interface identities and execution plans.
//!
//! Runtime support for individual WIT versions belongs to `crate::evaluator_abi`.

use std::collections::BTreeMap;

use anyhow::{
    Context as _,
    Result,
    ensure,
};
use serde::{
    Deserialize,
    Serialize,
};
use uuid::Uuid;

use super::case_storage::{
    FormatLimits,
    ObjectRef,
    StorageFormat,
    validate_digest,
};

/// Maximum size of an evaluator Wasm object accepted for registry and cell use.
pub(crate) const MAX_WASM_ARTIFACT_BYTES: u64 = 64 * 1024 * 1024;

/// Complete identity of one supported evaluator component contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EvaluatorAbiIdentity {
    pub(crate) package: String,
    pub(crate) world: String,
    pub(crate) interface: String,
    pub(crate) version: String,
    pub(crate) contract_hash: String,
    pub(crate) adapter: String,
}

impl EvaluatorAbiIdentity {
    pub(crate) fn cache_key(&self, content_hash: &str) -> String {
        format!("{}:{}:{}", content_hash, self.contract_hash, self.adapter)
    }
}

/// Immutable evaluator artifact and ABI selected when a run is created.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ResolvedEvaluator {
    /// Immutable outbound permission ceiling; no rules means no HTTP authority.
    pub(crate) http_rules: Vec<vigilo::evaluator_http::Rule>,
    pub(crate) evaluator_ref: String,
    pub(crate) evaluator_id: Uuid,
    pub(crate) content_hash: String,
    pub(crate) wasm_size_bytes: i64,
    pub(crate) abi: EvaluatorAbiIdentity,
    pub(crate) runtime: String,
    pub(crate) runtime_version: String,
    pub(crate) runtime_fingerprint: String,
}

/// Deduplicate by digest before taking locks. A repeated digest with a different
/// size is invalid even if it came from independently resolved versions.
pub(crate) fn artifact_identities(
    evaluators: &[ResolvedEvaluator],
) -> Result<BTreeMap<&str, (Uuid, i64)>> {
    let mut unique = BTreeMap::new();
    for evaluator in evaluators {
        validate_digest(&evaluator.content_hash)?;
        ensure!(
            (1..=MAX_WASM_ARTIFACT_BYTES as i64).contains(&evaluator.wasm_size_bytes),
            "invalid pinned Wasm size"
        );
        if let Some((_, size)) = unique.insert(
            evaluator.content_hash.as_str(),
            (evaluator.evaluator_id, evaluator.wasm_size_bytes),
        ) {
            ensure!(
                size == evaluator.wasm_size_bytes,
                "pinned Wasm size disagrees for the same digest"
            );
        }
    }
    Ok(unique)
}

/// Verify that every distinct frozen Wasm identity has one cell object reference.
pub(crate) fn staged_objects(
    snapshot: &serde_json::Value,
    evaluators: &[ResolvedEvaluator],
    limits: &FormatLimits,
) -> Result<BTreeMap<String, ObjectRef>> {
    let expected = artifact_identities(evaluators)?;
    let objects: BTreeMap<String, ObjectRef> = serde_json::from_value(
        snapshot
            .get("staged_evaluators")
            .context("run plan has no staged evaluator objects")?
            .clone(),
    )?;
    ensure!(
        objects.len() == expected.len(),
        "staged evaluator coverage differs from run plan"
    );
    for (digest, (_, bytes)) in expected {
        let object = objects.get(digest).context("missing staged evaluator")?;
        object.validate(limits)?;
        ensure!(
            object.digest == digest
                && object.byte_count as i64 == bytes
                && object.schema == StorageFormat::EvaluatorWasm,
            "staged evaluator reference differs from the frozen plan"
        );
    }
    Ok(objects)
}

/// Frozen evaluator execution plan stored in each run snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EvaluatorExecutionPlan {
    pub(crate) version: u32,
    pub(crate) aggregation_policy_hash: String,
    pub(crate) evaluators: Vec<ResolvedEvaluator>,
}

impl EvaluatorExecutionPlan {
    pub(crate) fn new(
        aggregation_policy_hash: String,
        mut evaluators: Vec<ResolvedEvaluator>,
    ) -> Self {
        evaluators.sort_by(|left, right| left.evaluator_ref.cmp(&right.evaluator_ref));
        Self {
            version: 1,
            aggregation_policy_hash,
            evaluators,
        }
    }

    pub(crate) fn hash(&self) -> anyhow::Result<String> {
        Ok(blake3::hash(&serde_json::to_vec(self)?)
            .to_hex()
            .to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn abi_identity() -> EvaluatorAbiIdentity {
        EvaluatorAbiIdentity {
            package: "test:evaluator".to_string(),
            world: "test-world".to_string(),
            interface: "evaluator".to_string(),
            version: "1.0.0".to_string(),
            contract_hash: "contract-hash".to_string(),
            adapter: "test-adapter@1".to_string(),
        }
    }

    fn dependency(id: u128) -> serde_json::Value {
        serde_json::json!({
            "evaluator_ref":"acme/judge:1.2.3","evaluator_id":Uuid::from_u128(id),
            "http_rules":[],"content_hash":"ab".repeat(32),"wasm_size_bytes":1,
            "abi":crate::evaluator_abi::current_identity(),"runtime":"wasmtime",
            "runtime_version":"fixture","runtime_fingerprint":"fixture"
        })
    }

    #[test]
    fn selector_frozen_dependencies_require_a_separate_canonical_pin() {
        let mut invalid = vec![dependency(1)];
        for pin in [
            serde_json::Value::Null,
            serde_json::json!("v1:bad"),
            serde_json::json!(format!("v2:{}", "ab".repeat(32))),
        ] {
            let mut item = dependency(1);
            item["publication_id"] = pin;
            invalid.push(item);
        }
        let mut inline = dependency(1);
        inline["evaluator_ref"] = format!("acme/judge:1.2.3@v1:{}", "ab".repeat(32)).into();
        inline["publication_id"] = format!("v1:{}", "ab".repeat(32)).into();
        invalid.push(inline);
        let mut extra = dependency(1);
        extra["publication_id"] = format!("v1:{}", "ab".repeat(32)).into();
        extra["publcation_id"] = serde_json::Value::Null;
        invalid.push(extra);
        for item in invalid {
            assert!(
                serde_json::from_value::<ResolvedEvaluator>(item.clone()).is_err(),
                "accepted invalid frozen dependency {item}"
            );
        }
    }

    #[test]
    fn selector_same_ref_distinct_pins_are_order_independent_and_share_only_wasm() -> Result<()> {
        let resolved = |id, byte: &str| {
            let mut item = dependency(id);
            item["publication_id"] = format!("v1:{}", byte.repeat(32)).into();
            serde_json::from_value::<ResolvedEvaluator>(item)
        };
        let a = resolved(1, "ab")?;
        let b = resolved(2, "cd")?;
        let plan = |items| EvaluatorExecutionPlan::new("policy".into(), items);
        let first = plan(vec![a.clone(), b.clone()]);
        assert_eq!(first.hash()?, plan(vec![b.clone(), a.clone()]).hash()?);
        assert_ne!(
            plan(vec![a.clone()]).hash()?,
            plan(vec![resolved(1, "cd")?]).hash()?
        );
        assert_eq!(artifact_identities(&first.evaluators)?.len(), 1);
        let catalog = crate::db::workflows::execution_processing::build_pinned_evaluator_catalog(
            first.evaluators,
        )?;
        assert_eq!(catalog.len(), 2);
        assert!(
            crate::db::workflows::execution_processing::build_pinned_evaluator_catalog(vec![
                a.clone(),
                a
            ])
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn execution_plan_hash_is_order_independent_and_artifact_specific() {
        let evaluator = |evaluator_ref: &str, content_hash: &str| ResolvedEvaluator {
            http_rules: vec![],
            evaluator_ref: evaluator_ref.to_string(),
            evaluator_id: Uuid::nil(),
            content_hash: content_hash.to_string(),
            wasm_size_bytes: 1,
            abi: abi_identity(),
            runtime: "wasmtime".to_string(),
            runtime_version: "44.0.0".to_string(),
            runtime_fingerprint: "runtime-fingerprint".to_string(),
        };
        let first = EvaluatorExecutionPlan::new(
            "policy".to_string(),
            vec![evaluator("vigilo/b:1", "b"), evaluator("vigilo/a:1", "a")],
        );
        let reordered = EvaluatorExecutionPlan::new(
            "policy".to_string(),
            vec![evaluator("vigilo/a:1", "a"), evaluator("vigilo/b:1", "b")],
        );
        assert_eq!(first.hash().unwrap(), reordered.hash().unwrap());

        let changed = EvaluatorExecutionPlan::new(
            "policy".to_string(),
            vec![
                evaluator("vigilo/a:1", "changed"),
                evaluator("vigilo/b:1", "b"),
            ],
        );
        assert_ne!(first.hash().unwrap(), changed.hash().unwrap());

        let mut changed_adapter = first.clone();
        changed_adapter.evaluators[0].abi.adapter = "different-adapter".to_string();
        assert_ne!(first.hash().unwrap(), changed_adapter.hash().unwrap());

        let mut changed_grants = first.clone();
        changed_grants.evaluators[0]
            .http_rules
            .push(vigilo::evaluator_http::Rule {
                uri: "https://judge.example/score".into(),
                method: "POST".into(),
                action: vigilo::evaluator_http::Action::Allow,
                networks: vec![],
            });
        assert_ne!(first.hash().unwrap(), changed_grants.hash().unwrap());
    }
}
