//! Exercise pin lookup and mutation under separate read and publisher grants.

use super::*;

// The caller may always read and manage vigilo. Independently vary read access to other.
async fn scoped_commands(
    f: &E2eFixture,
    visible: bool,
    commands: &[&[&str]],
) -> anyhow::Result<Vec<Output>> {
    let role = format!("selector_{}", Uuid::now_v7().simple());
    let mut url = url::Url::parse(&f.config.primary_url)?;
    url.set_username(&role).unwrap();
    url.set_password(Some("fixture")).unwrap();
    let config = IntegrationConfig {
        primary_url: url.to_string(),
        ..f.config.clone()
    };
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'fixture';
        GRANT USAGE ON SCHEMA public TO {role};
        ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;
        GRANT SELECT ON evaluators,evaluator_package_releases TO {role};
        GRANT UPDATE ON evaluators TO {role};
        CREATE POLICY fixture_read ON evaluators FOR SELECT TO {role} USING(namespace='vigilo' OR {visible});
        CREATE POLICY fixture_release ON evaluator_package_releases FOR SELECT TO {role} USING(namespace='vigilo' OR {visible});
        CREATE POLICY fixture_write ON evaluators FOR UPDATE TO {role} USING(namespace='vigilo');"
    ))).execute(&f.primary).await?;
    let result = commands
        .iter()
        .map(|args| {
            run_vigilo_output(
                &config,
                PRIMARY_ALIAS,
                "single-default",
                args.iter().copied(),
            )
        })
        .collect();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role}; DROP ROLE {role};"
    )))
    .execute(&f.primary)
    .await?;
    result
}

#[tokio::test]
async fn hidden_pin_is_indistinguishable_from_absent_and_cannot_fall_back() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let other = distinct_release(&f).await?;
    let hidden = format!("{SENTIMENT_EVALUATOR_REF}@{other}");
    let absent = format!("{SENTIMENT_EVALUATOR_REF}@v1:{}", "0".repeat(64));
    let outputs = scoped_commands(
        &f,
        false,
        &[
            &["evaluator", SENTIMENT_EVALUATOR_REF, "show"],
            &["evaluator", OTHER, "show"],
            &["evaluator", &hidden, "show"],
            &["evaluator", &absent, "show"],
        ],
    )
    .await?;
    assert!(
        outputs[0].status.success(),
        "{}",
        String::from_utf8_lossy(&outputs[0].stderr)
    );
    assert_eq!(outputs[1].status.code(), Some(1));
    for output in &outputs[2..] {
        assert_eq!(output.status.code(), Some(1));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("other"));
        assert!(!String::from_utf8_lossy(&output.stdout).contains("other"));
    }
    // Tracing prefixes each diagnostic with a per-process timestamp.
    let diagnostic = |output: &Output, pin: &str| {
        let text = String::from_utf8_lossy(&output.stderr);
        let message = text
            .split_once("ERROR")
            .map_or(text.as_ref(), |(_, message)| message);
        (
            String::from_utf8_lossy(&output.stdout).replace(pin, "PIN"),
            message.replace(pin, "PIN"),
        )
    };
    assert_eq!(
        diagnostic(&outputs[2], &other),
        diagnostic(&outputs[3], &format!("v1:{}", "0".repeat(64)))
    );
    Ok(())
}

#[tokio::test]
async fn mutation_checks_the_selected_release_even_when_the_hint_is_writable() -> anyhow::Result<()>
{
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let other = distinct_release(&f).await?;
    let selector = format!("{SENTIMENT_EVALUATOR_REF}@{other}");
    let outputs = scoped_commands(
        &f,
        true,
        &[
            &["evaluator", OTHER, "show"],
            &[
                "evaluator",
                SENTIMENT_EVALUATOR_REF,
                "set-state",
                "disabled",
                "--state-reason",
                "allowed",
            ],
            &[
                "evaluator",
                &selector,
                "set-state",
                "active",
                "--state-reason",
                "denied",
            ],
        ],
    )
    .await?;
    assert!(
        outputs[0].status.success(),
        "{}",
        String::from_utf8_lossy(&outputs[0].stderr)
    );
    assert!(
        outputs[1].status.success(),
        "{}",
        String::from_utf8_lossy(&outputs[1].stderr)
    );
    let states: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT namespace,state::text,state_reason FROM evaluators
         WHERE name='sentiment-basic-en' ORDER BY namespace",
    )
    .fetch_all(&f.primary)
    .await?;
    assert_eq!(
        states,
        vec![
            ("other".into(), "active".into(), None),
            ("vigilo".into(), "disabled".into(), Some("allowed".into()))
        ]
    );
    assert_eq!(outputs[2].status.code(), Some(1));
    Ok(())
}

#[tokio::test]
async fn compromise_cannot_cross_the_authorized_publisher_grant() -> anyhow::Result<()> {
    let Some(f) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let other = distinct_release(&f).await?;
    let key: String = sqlx::query_scalar(
        "SELECT publisher_key_id FROM evaluator_package_releases WHERE publication_id=$1",
    )
    .bind(pin(&f, "vigilo").await?)
    .fetch_one(&f.primary)
    .await?;
    let contain = |selector: &str| {
        run_vigilo_output(
            &f.config,
            PRIMARY_ALIAS,
            "single-default",
            [
                "evaluator",
                "publisher-key",
                &key,
                "--namespace",
                "vigilo",
                "contain-compromise",
                "--reason",
                "fixture",
                "--version",
                selector,
            ],
        )
    };
    let denied = contain(&format!("{SENTIMENT_EVALUATOR_REF}@{other}"))?;
    let affected = || {
        sqlx::query_scalar::<_,i64>("SELECT count(*) FROM evaluators e
             JOIN evaluator_package_releases r ON r.attempt_id=e.id
             JOIN evaluator_publisher_keys k ON (k.namespace,k.key_id)=(r.namespace,r.publisher_key_id)
             WHERE k.revoked_at IS NOT NULL OR e.publisher_compromised_at IS NOT NULL OR e.state <> 'active'").fetch_one(&f.primary)
    };
    assert_eq!(affected().await?, 0);
    let allowed = contain(SENTIMENT_EVALUATOR_REF)?;
    assert!(
        allowed.status.success(),
        "{}",
        String::from_utf8_lossy(&allowed.stderr)
    );
    assert_eq!(affected().await?, 1);
    assert_eq!(denied.status.code(), Some(1));
    Ok(())
}
