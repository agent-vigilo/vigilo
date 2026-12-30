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

fn resolved(id: u128, namespace: &str, byte: &str) -> Result<ResolvedEvaluator> {
    let mut item = dependency(id);
    item["evaluator_ref"] = format!("{namespace}/judge:1.2.3").into();
    item["publication_id"] = format!("v1:{}", byte.repeat(32)).into();
    Ok(serde_json::from_value(item)?)
}

#[test]
fn selector_one_pin_cannot_identify_two_frozen_releases() -> Result<()> {
    let a = resolved(1, "acme", "11")?;
    let b = resolved(2, "other", "11")?;
    assert!(
        crate::db::workflows::execution_processing::build_pinned_evaluator_catalog(vec![a, b])
            .is_err()
    );
    Ok(())
}

#[test]
fn selector_distinct_signed_origins_are_order_independent_and_share_only_wasm() -> Result<()> {
    let a = resolved(1, "acme", "11")?;
    let b = resolved(2, "other", "22")?;
    let plan = |items| EvaluatorExecutionPlan::new("policy".into(), items);
    let first = plan(vec![a.clone(), b.clone()]);
    assert_eq!(first.hash()?, plan(vec![b.clone(), a.clone()]).hash()?);
    assert_ne!(
        plan(vec![a.clone()]).hash()?,
        plan(vec![resolved(1, "acme", "22")?]).hash()?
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
fn selector_replay_binds_aliases_by_frozen_pin_and_checks_package_identity() -> Result<()> {
    use crate::db::workflows::execution_processing::{
        bind_profile_catalog,
        build_pinned_evaluator_catalog,
    };
    let a = resolved(1, "acme", "11")?;
    let b = resolved(2, "other", "22")?;
    let frozen = vec![b.clone(), a.clone()];
    let bind = |selectors: &[&str]| {
        let mut profile: super::run::RunProfile =
            serde_yaml::from_str(super::run::PROFILE_FIXTURE)?;
        profile.case_groups.truncate(1);
        let group = &mut profile.case_groups[0];
        let binding = group.evaluators[0].clone();
        group.evaluators = selectors
            .iter()
            .map(|s| {
                let mut item = binding.clone();
                item.evaluator_ref = s.to_string();
                item
            })
            .collect();
        bind_profile_catalog(
            &profile,
            &frozen,
            build_pinned_evaluator_catalog(frozen.clone())?,
        )
    };
    let first = format!("hint/judge:1.2.3@{}", a.publication_id);
    let second = format!("hint/judge:1.2.3@{}", b.publication_id);
    let catalog = bind(&[&a.evaluator_ref, &first, &second])?;
    assert_eq!(
        catalog[&a.evaluator_ref].evaluator_id,
        catalog[&first].evaluator_id
    );
    assert_eq!(catalog[&first].evaluator_ref, a.evaluator_ref);
    assert_eq!(catalog[&second].evaluator_ref, b.evaluator_ref);
    assert!(bind(&[&first]).is_err());
    for invalid in [
        second.replace("judge", "wrong"),
        second.replace("1.2.3", "1.2.4"),
        format!("other/judge:1.2.3@v1:{}", "33".repeat(32)),
        "hint/judge:1.2.3".into(),
    ] {
        assert!(bind(&[&first, &invalid]).is_err());
    }
    Ok(())
}
