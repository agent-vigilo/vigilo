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
    use crate::db::workflows::execution_processing::build_pinned_evaluator_catalog;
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
            .enumerate()
            .map(|(i, s)| {
                let mut item = binding.clone();
                item.id = format!("binding_{i}");
                item.evaluator_ref = s.to_string();
                item
            })
            .collect();
        let plan = EvaluatorExecutionPlan::freeze("policy".into(), frozen.clone(), &profile)?;
        plan.bind_worker(&mut profile)?;
        let catalog = build_pinned_evaluator_catalog(plan.evaluators)?;
        Ok::<_, anyhow::Error>(
            profile.case_groups[0]
                .evaluators
                .iter()
                .map(|b| catalog[usize::from(b.dependency.unwrap())].clone())
                .collect::<Vec<_>>(),
        )
    };
    let first = format!("hint/judge:1.2.3@{}", a.publication_id);
    let second = format!("hint/judge:1.2.3@{}", b.publication_id);
    let catalog = bind(&[&a.evaluator_ref, &first, &second])?;
    assert_eq!(catalog[0].evaluator_id, catalog[1].evaluator_id);
    assert_eq!(catalog[1].evaluator_ref, a.evaluator_ref);
    assert_eq!(catalog[2].evaluator_ref, b.evaluator_ref);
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

#[test]
fn frozen_dependencies_cannot_be_reassigned_between_bindings() -> Result<()> {
    use crate::db::tables::run_snapshots::decode_worker_snapshot;
    let a = resolved(1, "acme", "11")?;
    let b = resolved(2, "other", "22")?;
    let mut profile: super::run::RunProfile = serde_yaml::from_str(super::run::PROFILE_FIXTURE)?;
    let group = &mut profile.case_groups[0];
    group.evaluators[0].evaluator_ref = format!("hint/judge:1.2.3@{}", a.publication_id);
    let mut sibling = group.evaluators[0].clone();
    sibling.id = "sibling".into();
    sibling.evaluator_ref = format!("hint/judge:1.2.3@{}", b.publication_id);
    group.evaluators.push(sibling);
    let plan =
        EvaluatorExecutionPlan::freeze("policy".into(), vec![b.clone(), a.clone()], &profile)?;
    let mut reordered = profile.clone();
    reordered.case_groups[0].evaluators.reverse();
    assert_eq!(
        plan.hash()?,
        EvaluatorExecutionPlan::freeze("policy".into(), vec![a, b], &reordered)?.hash()?
    );
    let mut snapshot = serde_json::json!({"profile":profile,"aggregation_policy_hash":"policy",
        "execution_plan_hash":plan.hash()?,"execution_plan":plan});
    let bound = decode_worker_snapshot(snapshot.clone())?;
    assert_eq!(
        bound.profile.case_groups[0].evaluators[0].dependency,
        Some(0)
    );
    assert_eq!(
        bound.profile.case_groups[0].evaluators[1].dependency,
        Some(1)
    );
    assert_eq!(serde_json::to_value(&bound.profile)?, snapshot["profile"]);
    let group = &profile.case_groups[0].id;
    let first_id = &profile.case_groups[0].evaluators[0].id;
    for changed in [
        serde_json::json!(1),
        serde_json::json!(2),
        serde_json::json!(255),
    ] {
        let mut corrupt = snapshot.clone();
        corrupt["execution_plan"]["bindings"][group][first_id] = changed;
        let modified: EvaluatorExecutionPlan =
            serde_json::from_value(corrupt["execution_plan"].clone())?;
        assert_ne!(modified.hash()?, plan.hash()?);
        corrupt["execution_plan_hash"] = modified.hash()?.into();
        assert!(decode_worker_snapshot(corrupt).is_err());
    }
    let mut missing = snapshot.clone();
    missing["execution_plan"]
        .as_object_mut()
        .unwrap()
        .remove("bindings");
    assert!(decode_worker_snapshot(missing).is_err());
    let bindings = snapshot["profile"]["case_groups"][0]["evaluators"]
        .as_array_mut()
        .unwrap();
    let first = bindings[0]["ref"].take();
    bindings[0]["ref"] = bindings[1]["ref"].take();
    bindings[1]["ref"] = first;
    assert!(
        decode_worker_snapshot(snapshot).is_err(),
        "same dependencies silently accepted for swapped bindings"
    );
    Ok(())
}

#[test]
fn frozen_dependencies_choose_one_deterministic_staging_source() -> Result<()> {
    let a = resolved(1, "acme", "11")?;
    let b = resolved(2, "other", "22")?;
    let ab = [a.clone(), b.clone()];
    let ba = [b, a];
    assert_eq!(artifact_identities(&ab)?, artifact_identities(&ba)?);
    Ok(())
}

#[test]
fn frozen_dependencies_scope_repeated_ids_to_groups_and_cover_the_last_slot() -> Result<()> {
    let mut profile: super::run::RunProfile = serde_yaml::from_str(super::run::PROFILE_FIXTURE)?;
    let template = profile.case_groups.remove(0);
    let mut releases = Vec::new();
    for i in 0..=255u8 {
        let mut group = template.clone();
        group.id = format!("group_{i}");
        let e = resolved(
            u128::from(i) + 1,
            &format!("origin{i:03}"),
            &format!("{i:02x}"),
        )?;
        group.evaluators[0].evaluator_ref = format!("hint/judge:1.2.3@{}", e.publication_id);
        profile.case_groups.push(group);
        releases.push(e);
    }
    let plan = EvaluatorExecutionPlan::freeze("policy".into(), releases.clone(), &profile)?;
    profile.case_groups.reverse();
    plan.bind_worker(&mut profile)?;
    assert_eq!(profile.case_groups[0].evaluators[0].dependency, Some(255));
    assert_eq!(profile.case_groups[255].evaluators[0].dependency, Some(0));
    let mut alias = template;
    alias.id = "extra".into();
    alias.evaluators[0].evaluator_ref = releases[0].evaluator_ref.clone();
    profile.case_groups.push(alias);
    assert!(EvaluatorExecutionPlan::freeze("policy".into(), releases, &profile).is_err());
    Ok(())
}
