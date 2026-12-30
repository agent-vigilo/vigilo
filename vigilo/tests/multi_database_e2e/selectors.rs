//! Exercise selector admission and frozen evidence through signed local releases and real Wasm.

use super::*;

#[path = "selector_authority.rs"]
mod authority;

async fn pin(f: &E2eFixture, namespace: &str) -> anyhow::Result<String> {
    Ok(sqlx::query_scalar(
        "SELECT publication_id FROM evaluator_package_releases
         WHERE namespace=$1 AND name='sentiment-basic-en' AND version='0.2.0'",
    )
    .bind(namespace)
    .fetch_one(&f.primary)
    .await?)
}

async fn selection(f: &E2eFixture, selector: &str) -> anyhow::Result<(Vec<Option<i32>>, bool)> {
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
    }
    let ready: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM run_plans WHERE run_id=$1 AND status='ready')",
    )
    .bind(id)
    .fetch_one(&f.primary)
    .await?;
    Ok((codes, ready))
}

#[tokio::test]
async fn exact_pin_resolves_in_show_validation_and_creation() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let success = (vec![Some(0); 3], true);
    assert_eq!(selection(&f, SENTIMENT_EVALUATOR_REF).await?, success);
    let id = pin(&f, "vigilo").await?;
    assert_eq!(
        selection(&f, &format!("{SENTIMENT_EVALUATOR_REF}@{id}")).await?,
        success
    );
    Ok(())
}

const OTHER: &str = "other/sentiment-basic-en:0.2.0";

async fn publish_other(
    f: &E2eFixture,
    files: &[(&str, &[u8])],
) -> anyhow::Result<(
    String,
    Result<vigilo::operations::evaluators::Publication, vigilo::operations::Error>,
)> {
    let publisher = fixture_publisher(&f.config.primary_url, "other")?;
    let signer = publisher_fixture::Signer::register(&f.primary, "other").await?;
    let archive = evaluator_package::archive("sentiment-basic-en", &sentiment_wasm_path()?, files)?;
    let prepared = publisher
        .prepare_package(
            archive.as_slice(),
            &tokio_util::sync::CancellationToken::new(),
        )
        .await?;
    let candidate = prepared.publication_id().to_string();
    Ok((candidate, publisher.publish(signer.attach(prepared)?).await))
}

async fn distinct_release(f: &E2eFixture) -> anyhow::Result<String> {
    let (candidate, publication) =
        publish_other(f, &[("README.md", b"independent package")]).await?;
    assert!(!publication?.reused);
    assert_ne!(candidate, pin(f, "vigilo").await?);
    assert_eq!(candidate, pin(f, "other").await?);
    let counts: (i64, i64) = sqlx::query_as(
        "SELECT count(*),count(DISTINCT content_hash) FROM evaluators
         WHERE name='sentiment-basic-en' AND version='0.2.0'",
    )
    .fetch_one(&f.primary)
    .await?;
    assert_eq!(counts, (2, 1));
    Ok(candidate)
}

#[tokio::test]
async fn identical_archive_from_another_signer_preserves_the_unique_release() -> anyhow::Result<()>
{
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let releases = || {
        sqlx::query_scalar::<_, Value>(
            "SELECT to_jsonb(r) || jsonb_build_object('local_id',e.id)
             FROM evaluator_package_releases r JOIN evaluators e USING(namespace,name,version)
             WHERE name='sentiment-basic-en'",
        )
        .fetch_all(&f.primary)
    };
    let before = releases().await?;
    assert_eq!(before.len(), 1);
    let (candidate, result) = publish_other(&f, &[]).await?;
    assert_eq!(before[0]["publication_id"], candidate);
    assert!(matches!(
        result,
        Err(vigilo::operations::Error::Conflict(_))
    ));
    assert_eq!(before, releases().await?);
    Ok(())
}

#[tokio::test]
async fn unknown_pin_and_mismatched_name_or_version_fail_without_fallback() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let id = pin(&f, "vigilo").await?;
    let mut observed = Vec::new();
    for selector in [
        format!("{SENTIMENT_EVALUATOR_REF}@v1:{}", "0".repeat(64)),
        format!("vigilo/different:0.2.0@{id}"),
        format!("vigilo/sentiment-basic-en:0.2.1@{id}"),
    ] {
        observed.push(selection(&f, &selector).await?);
    }
    assert_eq!(observed, vec![(vec![Some(1); 3], false); 3]);
    Ok(())
}

pub(super) async fn replay(f: &E2eFixture, profile: &str) -> anyhow::Result<(Uuid, Value)> {
    let id = Uuid::now_v7();
    let run = id.to_string();
    let dataset = dataset_yaml(1, CaseMode::Passing);
    let create = || {
        run_vigilo_ok(
            &f.config,
            PRIMARY_ALIAS,
            "single-default",
            [
                "run",
                "create",
                "--profile",
                profile,
                "--dataset",
                &dataset,
                "--run-id",
                &run,
            ],
        )
    };
    let read = || {
        sqlx::query_scalar::<_, Value>("SELECT execution_plan FROM run_plans WHERE run_id=$1")
            .bind(id)
            .fetch_one(&f.primary)
    };
    create()?;
    let plan = read().await?;
    create()?;
    assert_eq!(plan, read().await?);
    Ok((id, plan))
}

pub(super) async fn score(f: &E2eFixture, id: Uuid) -> anyhow::Result<Vec<Value>> {
    drive_run_to_status(
        f,
        "selector",
        PRIMARY_ALIAS,
        "single-default",
        id,
        "completed",
    )
    .await?;
    let rows: Vec<Value> = sqlx::query_scalar(
        "SELECT to_jsonb(t) FROM evaluator_results t WHERE run_id=$1 ORDER BY binding_id",
    )
    .bind(id)
    .fetch_all(&f.primary)
    .await?;
    let manifest: Value =
        sqlx::query_scalar("SELECT evaluator_manifest FROM executions WHERE run_id=$1")
            .bind(id)
            .fetch_one(&f.primary)
            .await?;
    let bindings = manifest.as_array().unwrap();
    assert_eq!(bindings.len(), rows.len());
    for row in &rows {
        let binding = bindings
            .iter()
            .find(|b| b["id"] == row["binding_id"])
            .unwrap();
        assert_eq!(binding["ref"], row["evaluator_ref"]);
        assert_eq!(binding["publication_id"], row["publication_id"]);
        assert!(binding["publication_id"].is_string());
    }
    Ok(rows)
}

async fn execute(
    f: &E2eFixture,
    selector: &str,
    expected: &str,
) -> anyhow::Result<(Uuid, Value, Value)> {
    let (id, plan) = replay(f, &profile_yaml("selector", &f.agent.url, selector)).await?;
    let mut rows = score(f, id).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["evaluator_ref"], expected);
    Ok((id, plan, rows.pop().unwrap()))
}

#[tokio::test]
async fn wasm_reporting_another_namespace_fails_exact_output_identity() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    distinct_release(&f).await?;
    let (run, plan, row) = execute(&f, OTHER, OTHER).await?;
    assert_eq!(row["error_code"], "identity_mismatch");
    let failures: Value =
        sqlx::query_scalar("SELECT blocking_failures FROM execution_aggregates WHERE run_id=$1")
            .bind(run)
            .fetch_one(&f.primary)
            .await?;
    assert_eq!(
        failures[0]["publication_id"],
        plan["evaluators"][0]["publication_id"]
    );
    Ok(())
}

#[tokio::test]
async fn bare_authoring_freezes_pin_in_plan_result_and_export() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let expected = pin(&f, "vigilo").await?;
    let (id, plan, row) = execute(&f, SENTIMENT_EVALUATOR_REF, SENTIMENT_EVALUATOR_REF).await?;
    assert!(row["error_code"].is_null());
    let dep = &plan["evaluators"][0];
    assert_eq!(dep["evaluator_ref"], SENTIMENT_EVALUATOR_REF);
    let json = run_vigilo_ok(
        &f.config,
        PRIMARY_ALIAS,
        "single-default",
        ["run", &id.to_string(), "export", "--format", "json"],
    )?;
    let export: Value = serde_json::from_slice(&json.stdout)?;
    let execution = &export["data"]["executions"][0];
    assert_eq!(
        execution["execution"]["evaluator_manifest"][0]["publication_id"],
        expected
    );
    assert_eq!(
        execution["attempts"][0]["evaluator_results"][0]["publication_id"],
        expected
    );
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

#[tokio::test]
async fn authorized_handle_mismatch_warns_and_executes_the_original_release() -> anyhow::Result<()>
{
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    distinct_release(&f).await?;
    let id = pin(&f, "vigilo").await?;
    let selector = format!("{OTHER}@{id}");
    let show = |reference: &str| {
        runtime_command(
            &f.config,
            PRIMARY_ALIAS,
            "single-default",
            &["evaluator", reference, "show"],
        )
        .env("RUST_LOG", "vigilo=warn")
        .output()
    };
    let bare = show(OTHER)?;
    assert!(bare.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&bare.stdout)?["data"]["namespace"],
        "other"
    );
    let selected = show(&selector)?;
    assert_eq!(selected.status.code(), Some(0));
    let data = serde_json::from_slice::<Value>(&selected.stdout)?;
    let original: Uuid = sqlx::query_scalar(
        "SELECT attempt_id FROM evaluator_package_releases WHERE publication_id=$1",
    )
    .bind(&id)
    .fetch_one(&f.primary)
    .await?;
    assert_eq!(data["data"]["id"], original.to_string());
    let warning = String::from_utf8_lossy(&selected.stderr).to_ascii_lowercase();
    assert!(
        warning.contains("warn") && warning.contains("other") && warning.contains("vigilo"),
        "{warning}"
    );
    let (_, _, row) = execute(&f, &selector, SENTIMENT_EVALUATOR_REF).await?;
    assert!(row["error_code"].is_null());
    assert_eq!(row["publication_id"], id);
    Ok(())
}

async fn bindings(
    f: &E2eFixture,
    first: &str,
    second: &str,
) -> anyhow::Result<(Value, Vec<Value>)> {
    let mut profile: Value = serde_yaml::from_str(&profile_yaml("selector", &f.agent.url, first))?;
    let bindings = profile["case_groups"][0]["evaluators"]
        .as_array_mut()
        .unwrap();
    let mut additional = bindings[0].clone();
    additional["id"] = "sibling".into();
    additional["ref"] = second.into();
    bindings.push(additional);
    let (id, plan) = replay(f, &serde_yaml::to_string(&profile)?).await?;
    let slots = &plan["bindings"]["sentiment"];
    for (binding, authored) in [("sentiment", first), ("sibling", second)] {
        let index = slots[binding].as_u64().unwrap() as usize;
        let dependency = &plan["evaluators"][index];
        if let Some((_, pin)) = authored.split_once('@') {
            assert_eq!(dependency["publication_id"], pin);
        } else {
            assert_eq!(dependency["evaluator_ref"], authored);
        }
    }
    let rows = score(f, id).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["binding_id"], "sentiment");
    assert_eq!(rows[1]["binding_id"], "sibling");
    Ok((plan, rows))
}

#[tokio::test]
async fn bare_and_pinned_bindings_share_one_dependency_and_score_separately() -> anyhow::Result<()>
{
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let id = pin(&f, "vigilo").await?;
    let (plan, rows) = bindings(
        &f,
        SENTIMENT_EVALUATOR_REF,
        &format!("{SENTIMENT_EVALUATOR_REF}@{id}"),
    )
    .await?;
    let deps = plan["evaluators"].as_array().unwrap();
    assert_eq!(deps.len(), 1);
    assert_eq!(deps[0]["publication_id"], id);
    for row in &rows {
        assert_eq!(row["evaluator_ref"], SENTIMENT_EVALUATOR_REF);
        assert!(row["error_code"].is_null());
    }
    for row in rows {
        assert_eq!(row["publication_id"], id);
    }
    Ok(())
}

#[tokio::test]
async fn distinct_pins_with_one_authored_label_preserve_each_signed_reference() -> anyhow::Result<()>
{
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let id = pin(&f, "vigilo").await?;
    let other = distinct_release(&f).await?;
    let (plan, rows) = bindings(
        &f,
        &format!("{SENTIMENT_EVALUATOR_REF}@{id}"),
        &format!("{SENTIMENT_EVALUATOR_REF}@{other}"),
    )
    .await?;
    let deps = plan["evaluators"].as_array().unwrap();
    assert_eq!(deps.len(), 2);
    for (row, reference, expected) in [
        (&rows[0], SENTIMENT_EVALUATOR_REF, id.as_str()),
        (&rows[1], OTHER, other.as_str()),
    ] {
        assert!(
            deps.iter()
                .any(|dep| dep["evaluator_ref"] == reference && dep["publication_id"] == expected)
        );
        assert_eq!(row["evaluator_ref"], reference);
    }
    assert!(rows[0]["error_code"].is_null());
    assert_eq!(rows[1]["error_code"], "identity_mismatch");
    assert_eq!(rows[0]["publication_id"], id);
    assert_eq!(rows[1]["publication_id"], other);
    Ok(())
}

#[tokio::test]
async fn summary_retains_signed_identity_without_binding_configuration() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let expected = pin(&f, "vigilo").await?;
    let selector = format!("hint/sentiment-basic-en:0.2.0@{expected}");
    let mut profile: Value =
        serde_yaml::from_str(&profile_yaml("selector", &f.agent.url, &selector))?;
    profile["persistence"] =
        json!({"mode":"summary","persist_raw_outputs":"none","persist_evaluator_evidence":false});
    let (id, _) = replay(&f, &serde_yaml::to_string(&profile)?).await?;
    let rows = score(&f, id).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["publication_id"], expected);
    assert_eq!(rows[0]["evaluator_ref"], SENTIMENT_EVALUATOR_REF);
    assert!(rows[0]["error_code"].is_null());
    let manifest: Value =
        sqlx::query_scalar("SELECT evaluator_manifest FROM executions WHERE run_id=$1")
            .bind(id)
            .fetch_one(&f.primary)
            .await?;
    assert_eq!(manifest[0]["config"]["redacted"], true);
    Ok(())
}
