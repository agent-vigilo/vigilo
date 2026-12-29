//! Exercise scoring runtime attribution independently of the frozen publication metadata.

use super::*;

#[tokio::test]
async fn full_results_report_the_scoring_runtime() -> anyhow::Result<()> {
    check_runtime("full").await
}

#[tokio::test]
async fn summary_results_report_the_scoring_runtime() -> anyhow::Result<()> {
    check_runtime("summary").await
}

async fn check_runtime(mode: &str) -> anyhow::Result<()> {
    let Some(f) = E2eFixture::unseeded(false).await? else {
        return Ok(());
    };
    // Simulate publication by an older host at insertion, leaving the signed
    // archive and the immutable catalog, plan and replay checks intact.
    sqlx::raw_sql(
        "CREATE FUNCTION simulate_publish_runtime() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             NEW.runtime_version := '0.0.0-probe';
             RETURN NEW;
         END $$;
         CREATE TRIGGER simulate_publish_runtime BEFORE INSERT ON evaluators
             FOR EACH ROW EXECUTE FUNCTION simulate_publish_runtime();",
    )
    .execute(&f.primary)
    .await?;
    seed_sentiment_evaluator(&f.config.primary_url).await?;
    let profile = profile_yaml("runtime", &f.agent.url, SENTIMENT_EVALUATOR_REF)
        .replace("mode: full", &format!("mode: {mode}"));
    let dataset = dataset_yaml(4, CaseMode::Passing)
        .replace("case 2: this is good and reliable", "force-blank-text")
        .replace("case 3: this is good and reliable", "force-mapping-error");
    let id = Uuid::now_v7();
    let run = id.to_string();
    let create = [
        "run",
        "create",
        "--profile",
        &profile,
        "--dataset",
        &dataset,
        "--run-id",
        &run,
    ];
    for _ in 0..2 {
        run_vigilo_ok(&f.config, PRIMARY_ALIAS, "single-default", create)?;
    }
    drive_run_to_status(
        &f,
        "runtime attribution",
        PRIMARY_ALIAS,
        "single-default",
        id,
        "completed",
    )
    .await?;
    let version: String = sqlx::query_scalar(
        "SELECT execution_plan #>> '{evaluators,0,runtime_version}' FROM run_plans WHERE run_id=$1",
    )
    .bind(id)
    .fetch_one(&f.primary)
    .await?;
    assert_eq!(version, "0.0.0-probe");

    let rows: Vec<Value> = sqlx::query_scalar(
        "SELECT to_jsonb(r) FROM evaluator_results r WHERE run_id=$1 ORDER BY id",
    )
    .bind(id)
    .fetch_all(&f.primary)
    .await?;
    let output = run_vigilo_ok(
        &f.config,
        PRIMARY_ALIAS,
        "single-default",
        [
            "run",
            &run,
            "export",
            "--format",
            "jsonl",
            "--batch-size",
            "1",
        ],
    )?;
    let document = run_vigilo_json(
        &f.config,
        PRIMARY_ALIAS,
        "single-default",
        [
            "run",
            &run,
            "export",
            "--format",
            "json",
            "--batch-size",
            "1",
        ],
    )?;
    let mut structured: Vec<_> = document["data"]["executions"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|execution| execution["attempts"].as_array().unwrap())
        .flat_map(|attempt| attempt["evaluator_results"].as_array().unwrap())
        .collect();
    structured.sort_by_key(|r| r["id"].to_string());
    let mut exported: Vec<_> = parse_jsonl(&output.stdout)?
        .into_iter()
        .filter(|line| line["type"] == "evaluator_result")
        .map(|mut line| line["evaluator_result"].take())
        .collect();
    exported.sort_by_key(|r| r["id"].to_string());
    assert_eq!(rows.len(), 4);
    assert_eq!(structured, exported.iter().collect::<Vec<_>>());
    assert_eq!(exported.len(), rows.len());
    let mut actual = Vec::new();
    for (row, export) in rows.iter().zip(exported) {
        assert_eq!(row["id"], export["id"]);
        assert_eq!(
            row.get("evaluator_runtime_version"),
            export.get("evaluator_runtime_version")
        );
        actual.push((
            row["error_code"].as_str(),
            row["evaluator_runtime_version"].as_str(),
        ));
    }
    actual.sort();
    let worker = Some(env!("VIGILO_WASMTIME_VERSION"));
    assert_eq!(
        actual,
        [
            (None, worker),
            (None, worker),
            (Some("invalid_input"), worker),
            (Some("response_mapping_error"), None)
        ]
    );
    Ok(())
}
