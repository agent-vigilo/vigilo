//! Dependency resolution checks that also require the runtime catalog and ABI.
use anyhow::Result;
use uuid::Uuid;

use super::evaluator_abi::*;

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
