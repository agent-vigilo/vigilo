//! Persisted evaluator WebAssembly interface identities and execution plans.
//!
//! Runtime support for individual WIT versions belongs to `crate::evaluator_abi`.

#[path = "evaluator_abi/bindings.rs"]
mod bindings;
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

/// Declared component contract before resolving a host adapter.
#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Wit {
    pub(crate) package: String,
    pub(crate) world: String,
    pub(crate) interface: String,
    pub(crate) version: String,
    pub(crate) contract_hash: String,
}

/// Each binding stores a zero-based byte index into the dependency table.
pub(crate) const MAX_DEPENDENCIES: usize = u8::MAX as usize + 1;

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
    #[serde(deserialize_with = "crate::contracts::evaluator_ref::signed")]
    pub(crate) evaluator_ref: String,
    pub(crate) publication_id: super::evaluator_publication::PublicationId,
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
        // Any authorized source has identical verified bytes. Pick one local
        // UUID deterministically even when a caller supplies a different order.
        let (source, size) = unique
            .entry(evaluator.content_hash.as_str())
            .or_insert((evaluator.evaluator_id, evaluator.wasm_size_bytes));
        ensure!(
            *size == evaluator.wasm_size_bytes,
            "pinned Wasm size disagrees for the same digest"
        );
        *source = (*source).min(evaluator.evaluator_id);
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
    bindings: bindings::Bindings,
}

impl EvaluatorExecutionPlan {
    pub(crate) fn new(
        aggregation_policy_hash: String,
        mut evaluators: Vec<ResolvedEvaluator>,
    ) -> Self {
        evaluators.sort_by(|left, right| left.evaluator_ref.cmp(&right.evaluator_ref));
        Self {
            version: 1,
            bindings: BTreeMap::new(),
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

    #[test]
    fn execution_plan_hash_is_order_independent_and_artifact_specific() {
        let evaluator = |evaluator_ref: &str, content_hash: &str| ResolvedEvaluator {
            publication_id: format!("v1:{}", "b".repeat(64)).parse().unwrap(),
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
