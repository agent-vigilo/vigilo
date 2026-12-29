//! Exercise selector admission and frozen evidence through signed local releases and real Wasm.

use super::*;

async fn pin(f: &E2eFixture, namespace: &str) -> anyhow::Result<String> {
    Ok(sqlx::query_scalar("SELECT publication_id FROM evaluator_package_releases WHERE namespace=$1 AND name='sentiment-basic-en' AND version='0.2.0'")
        .bind(namespace).fetch_one(&f.primary).await?)
}

async fn check_selection(f: &E2eFixture, selector: &str, allowed: bool) -> anyhow::Result<()> {
    let profile = profile_yaml("selector", &f.agent.url, selector);
    let dataset = dataset_yaml(1, CaseMode::Passing);
    let id = Uuid::now_v7();
    let run = id.to_string();
    let mut codes = Vec::new();
    for args in [
        &["evaluator", selector, "show"][..],
        &[
            "run",
            "validate",
            "--profile",
            &profile,
            "--dataset",
            &dataset,
        ],
        &[
            "run",
            "create",
            "--profile",
            &profile,
            "--dataset",
            &dataset,
            "--run-id",
            &run,
        ],
    ] {
        let output = run_vigilo_output(
            &f.config,
            PRIMARY_ALIAS,
            "single-default",
            args.iter().copied(),
        )?;
        codes.push(output.status.code());
        if output.status.success() != allowed {
            eprintln!(
                "{} {}: {}",
                args[0],
                args[1],
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
    let ready: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM run_plans WHERE run_id=$1 AND status='ready')",
    )
    .bind(id)
    .fetch_one(&f.primary)
    .await?;
    assert_eq!(
        (codes, ready),
        (vec![Some(if allowed { 0 } else { 1 }); 3], allowed)
    );
    Ok(())
}

#[tokio::test]
async fn exact_pin_resolves_in_show_validation_and_creation() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    check_selection(&f, SENTIMENT_EVALUATOR_REF, true).await?;
    let id = pin(&f, "vigilo").await?;
    check_selection(&f, &format!("{SENTIMENT_EVALUATOR_REF}@{id}"), true).await
}

#[tokio::test]
async fn identical_archive_from_another_signer_cannot_override_reference() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    seed_evaluator(
        &f.config.primary_url,
        "other",
        "sentiment-basic-en",
        &sentiment_wasm_path()?,
    )
    .await?;
    let other = pin(&f, "other").await?;
    assert_ne!(other, pin(&f, "vigilo").await?);
    check_selection(&f, &format!("{SENTIMENT_EVALUATOR_REF}@{other}"), false).await
}

async fn execute(f: &E2eFixture, reference: &str) -> anyhow::Result<(Uuid, Value)> {
    let id = create_run(
        &f.config,
        RunCreateInput {
            default_execution_alias: PRIMARY_ALIAS,
            shard_assignment_policy: "single-default",
            agent_url: &f.agent.url,
            profile_id: "selector",
            case_count: 1,
            case_mode: CaseMode::Passing,
            evaluator_ref: reference,
        },
    )?;
    drive_run_to_status(
        f,
        "selector",
        PRIMARY_ALIAS,
        "single-default",
        id,
        "completed",
    )
    .await?;
    let rows: Vec<Value> =
        sqlx::query_scalar("SELECT to_jsonb(t) FROM evaluator_results t WHERE run_id=$1")
            .bind(id)
            .fetch_all(&f.primary)
            .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["evaluator_ref"], reference);
    Ok((id, rows.into_iter().next().unwrap()))
}

#[tokio::test]
async fn wasm_reporting_another_namespace_fails_exact_output_identity() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    seed_evaluator(
        &f.config.primary_url,
        "other",
        "sentiment-basic-en",
        &sentiment_wasm_path()?,
    )
    .await?;
    let (_, row) = execute(&f, "other/sentiment-basic-en:0.2.0").await?;
    assert_eq!(row["error_code"], "identity_mismatch");
    Ok(())
}

#[tokio::test]
async fn bare_authoring_freezes_pin_in_plan_result_and_export() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let expected = pin(&f, "vigilo").await?;
    let (id, row) = execute(&f, SENTIMENT_EVALUATOR_REF).await?;
    assert!(row["error_code"].is_null());
    let plan: Value = sqlx::query_scalar("SELECT execution_plan FROM run_plans WHERE run_id=$1")
        .bind(id)
        .fetch_one(&f.primary)
        .await?;
    let dep = &plan["evaluators"][0];
    assert_eq!(dep["evaluator_ref"], SENTIMENT_EVALUATOR_REF);
    let output = run_vigilo_ok(
        &f.config,
        PRIMARY_ALIAS,
        "single-default",
        ["run", &id.to_string(), "export", "--format", "jsonl"],
    )?;
    let lines = parse_jsonl(&output.stdout)?;
    let mut results = lines
        .iter()
        .filter(|line| line["type"] == "evaluator_result");
    let exported = &results.next().unwrap()["evaluator_result"];
    assert!(results.next().is_none());
    assert_eq!(exported["evaluator_ref"], SENTIMENT_EVALUATOR_REF);
    assert_eq!(
        [dep, &row, exported].map(|entry| entry["publication_id"].as_str()),
        [Some(expected.as_str()); 3]
    );
    Ok(())
}
