//! First acceptance must still be authorized when it becomes durable.
//! The fixture models mutable deployment grants with stable scope rows.
//! PostgreSQL observes contention directly, without timing assumptions.
use super::*;
use crate::db::test_support::wait_for_blocked_transaction;

async fn plan(
    pool: &PgPool,
    evaluator: crate::contracts::evaluator_abi::ResolvedEvaluator,
) -> Result<(Uuid, ObjectRef)> {
    let f = Fixture::with_evaluator(pool, 2, 2, 2, Some(evaluator)).await;
    let id = f.plan.run_id;
    Ok((id, f.prepare(pool, claim(pool, id).await?).await?))
}

async fn approved(pool: &PgPool, id: Uuid) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT accepted_manifest IS NOT NULL FROM run_plans WHERE run_id=$1")
            .bind(id)
            .fetch_one(pool)
            .await?,
    )
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn disabled_after_preparation_blocks_only_first_use(pool: PgPool) -> Result<()> {
    let (evaluator, _) = intent::registered(&pool).await;
    let (prior, accepted) = plan(&pool, evaluator.clone()).await?;
    let (next, root) = plan(&pool, evaluator.clone()).await?;
    admission::accept(&pool, prior, &accepted).await?;
    let mut change = pool.begin().await?;
    sqlx::query("UPDATE evaluators SET state='disabled',state_reason='disabled during preparation' WHERE id=$1")
        .bind(evaluator.evaluator_id).execute(&mut *change).await?;
    let settle = async {
        wait_for_blocked_transaction(&pool, &mut change).await;
        change.commit().await
    };
    let (result, done) = tokio::join!(admission::accept(&pool, next, &root), settle);
    done?;
    admission::accept(&pool, prior, &accepted).await?;
    assert!(approved(&pool, prior).await?);
    assert!(
        result.is_err() && !approved(&pool, next).await?,
        "first use accepted after disablement"
    );
    assert!(admission::claim(&pool, next).await.is_err());
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn acceptance_rejects_stale_transaction_snapshot(pool: PgPool) -> Result<()> {
    let (evaluator, _) = intent::registered(&pool).await;
    let (id, root) = plan(&pool, evaluator).await?;
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    let result = admission::accept(&mut *tx, id, &root).await;
    tx.rollback().await?;
    assert!(!approved(&pool, id).await?);
    admission::accept(&pool, id, &root).await?;
    assert!(result.is_err(), "accepted first use under repeatable read");
    Ok(())
}

// A deployment can protect both tables independently. The locking policy
// models a cooperating provider; a read without caller RLS bypasses both grants.
async fn scoped(pool: &PgPool, role: &str) -> Result<Transaction<'static, Postgres>> {
    let mut tx = pool.begin().await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("SET LOCAL ROLE {role}")))
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

async fn grants(
    pool: &PgPool,
    role: &str,
    id: Uuid,
    root: &ObjectRef,
    revoked: Option<&str>,
) -> Result<()> {
    let mut tx = scoped(pool, role).await?;
    const COUNTS: &str = "SELECT (SELECT count(*) FROM evaluators),
        (SELECT count(*) FROM evaluator_package_releases)";
    let visible: (i64, i64) = sqlx::query_as(COUNTS).fetch_one(&mut *tx).await?;
    assert_eq!(visible, (1, 1));
    admission::accept(&mut *tx, id, root).await?;
    tx.rollback().await?;
    assert!(!approved(pool, id).await?);

    if let Some(scope) = revoked {
        let mut revoke = pool.begin().await?;
        sqlx::query("UPDATE fixture_access SET permitted=false WHERE scope=$1")
            .bind(scope)
            .execute(&mut *revoke)
            .await?;
        // The version lock also forces the legacy approval trigger to wait.
        sqlx::query("SELECT id FROM evaluators FOR UPDATE")
            .execute(&mut *revoke)
            .await?;
        let mut caller = scoped(pool, role).await?;
        let settle = async {
            wait_for_blocked_transaction(pool, &mut revoke).await;
            revoke.commit().await
        };
        let (result, done) = tokio::join!(admission::accept(&mut *caller, id, root), settle);
        done?;
        if result.is_ok() {
            caller.commit().await?;
        } else {
            caller.rollback().await?;
        }
        let persisted = approved(pool, id).await?;
        let mut check = scoped(pool, role).await?;
        let counts: (i64, i64) = sqlx::query_as(COUNTS).fetch_one(&mut *check).await?;
        check.rollback().await?;
        assert_eq!(counts, if scope == "catalog" { (0, 1) } else { (1, 0) });
        assert!(
            !persisted,
            "first approval committed after {scope} revocation"
        );
        assert!(
            result.is_err(),
            "acceptance must report denial to the caller"
        );
        assert!(admission::claim(pool, id).await.is_err());
        sqlx::query("UPDATE fixture_access SET permitted=true WHERE scope=$1")
            .bind(scope)
            .execute(pool)
            .await?;
        let mut retry = scoped(pool, role).await?;
        admission::accept(&mut *retry, id, root).await?;
        retry.commit().await?;
        assert!(approved(pool, id).await?);
    } else {
        let mut caller = scoped(pool, role).await?;
        admission::accept(&mut *caller, id, root).await?;
        let mut unlocked = vec![];
        for scope in ["catalog", "release"] {
            let mut probe = pool.begin().await?;
            let result =
                sqlx::query("SELECT scope FROM fixture_access WHERE scope=$1 FOR UPDATE NOWAIT")
                    .bind(scope)
                    .fetch_one(&mut *probe)
                    .await;
            probe.rollback().await?;
            match result {
                Ok(_) => unlocked.push(scope),
                Err(e) => assert_eq!(
                    e.as_database_error().and_then(|d| d.code()).as_deref(),
                    Some("55P03"),
                    "{e}"
                ),
            }
        }
        caller.commit().await?;
        sqlx::query("UPDATE fixture_access SET permitted=false")
            .execute(pool)
            .await?;
        let mut retry = scoped(pool, role).await?;
        admission::accept(&mut *retry, id, root).await?;
        retry.commit().await?;
        assert!(approved(pool, id).await?);
        assert!(
            unlocked.is_empty(),
            "acceptance left grants unlocked {unlocked:?}"
        );
    }
    Ok(())
}

async fn check_grants(pool: PgPool, revoked: Option<&str>, stale_read: bool) -> Result<()> {
    use futures_util::FutureExt;
    let (evaluator, _) = intent::registered(&pool).await;
    let (id, root) = plan(&pool, evaluator).await?;
    let role = format!("accept_{}", Uuid::now_v7().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role};
         GRANT USAGE ON SCHEMA public TO {role};
         GRANT SELECT,UPDATE ON runs,run_plans TO {role};
         CREATE POLICY accept_run ON runs TO {role} USING(id='{id}');
         CREATE POLICY accept_plan ON run_plans TO {role} USING(run_id='{id}');
         CREATE TABLE fixture_access(scope text PRIMARY KEY, permitted boolean NOT NULL);
         INSERT INTO fixture_access VALUES('catalog',true),('release',true);
         CREATE FUNCTION fixture_grant(requested text) RETURNS boolean
           LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
           BEGIN RETURN (SELECT permitted FROM fixture_access WHERE scope=requested FOR SHARE); END $$;
         ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;
         GRANT SELECT ON evaluators,evaluator_package_releases,evaluator_http_policies TO {role};
         CREATE POLICY catalog ON evaluators FOR SELECT TO {role} USING(fixture_grant('catalog'));
         CREATE POLICY release ON evaluator_package_releases FOR SELECT TO {role} USING(fixture_grant('release'));"
    ))).execute(&pool).await?;
    if stale_read {
        // The policy's first decision predates its lock wait. Only a new
        // command after the wait can see the committed revocation.
        sqlx::raw_sql(
            "CREATE OR REPLACE FUNCTION fixture_grant(requested text) RETURNS boolean
             LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog,public AS $$
             DECLARE allowed boolean;
             BEGIN
                 SELECT permitted INTO STRICT allowed FROM fixture_access WHERE scope=requested;
                 PERFORM FROM fixture_access WHERE scope=requested FOR SHARE;
                 RETURN allowed;
             END $$;",
        )
        .execute(&pool)
        .await?;
    }
    let checked = std::panic::AssertUnwindSafe(grants(&pool, &role, id, &root, revoked))
        .catch_unwind()
        .await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role}; DROP ROLE {role}"
    )))
    .execute(&pool)
    .await?;
    checked.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn catalog_revocation_before_acceptance_denies_frozen_dependency(pool: PgPool) -> Result<()> {
    check_grants(pool, Some("catalog"), false).await
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn release_revocation_before_acceptance_denies_frozen_dependency(pool: PgPool) -> Result<()> {
    check_grants(pool, Some("release"), false).await
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn acceptance_pins_both_grants_until_commit_and_preserves_replay(pool: PgPool) -> Result<()> {
    check_grants(pool, None, false).await
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn preparation_rejects_missing_local_dependency(pool: PgPool) -> Result<()> {
    let (mut evaluator, _) = intent::registered(&pool).await;
    evaluator.evaluator_id = Uuid::now_v7();
    let Err(error) = Fixture::try_with_evaluator(&pool, 2, 2, 2, Some(evaluator)).await else {
        anyhow::bail!("prepared a plan for an absent evaluator UUID");
    };
    assert!(
        format!("{error:#}").contains("run preparation evaluator is no longer available"),
        "{error:#}"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM run_plans")
            .fetch_one(&pool)
            .await?,
        0
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn acceptance_rejects_wrong_reference_for_existing_uuid(pool: PgPool) -> Result<()> {
    let (mut evaluator, _) = intent::registered(&pool).await;
    let (valid, root) = plan(&pool, evaluator.clone()).await?;
    admission::accept(&pool, valid, &root).await?;
    assert!(approved(&pool, valid).await?);
    evaluator.evaluator_ref = "other/sentiment-basic-en:0.2.0".into();
    // Rejecting the inconsistent record during initial pinning is also safe.
    let f = match Fixture::try_with_evaluator(&pool, 2, 2, 2, Some(evaluator)).await {
        Ok(f) => f,
        Err(error) => {
            let message = format!("{error:#}");
            assert!(message.contains("evaluator"), "{message}");
            return Ok(());
        }
    };
    let id = f.plan.run_id;
    let root = f.prepare(&pool, claim(&pool, id).await?).await?;
    let result = admission::accept(&pool, id, &root).await;
    assert!(
        !approved(&pool, id).await?,
        "committed mismatched frozen reference"
    );
    assert!(result.is_err());
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn first_use_requires_the_frozen_artifact_and_a_signed_release(pool: PgPool) -> Result<()> {
    let (evaluator, _) = intent::registered(&pool).await;
    let mut changed = evaluator.clone();
    changed.content_hash = "c".repeat(64);
    let mut different_abi = evaluator.clone();
    different_abi.abi.adapter.push_str("-other");
    let mut unsigned = evaluator.clone();
    unsigned.evaluator_id = Uuid::now_v7();
    unsigned.evaluator_ref = "other/sentiment-basic-en:0.2.0".into();
    sqlx::query(
        "INSERT INTO evaluators(id,namespace,name,version,content_hash,wasm_size_bytes,
             interface_name,interface_version,wit_world,abi_contract_hash,abi_adapter,
             runtime,runtime_version,runtime_fingerprint)
         SELECT $1,'other',name,version,content_hash,wasm_size_bytes,
             interface_name,interface_version,wit_world,abi_contract_hash,abi_adapter,
             runtime,runtime_version,runtime_fingerprint FROM evaluators WHERE id=$2",
    )
    .bind(unsigned.evaluator_id)
    .bind(evaluator.evaluator_id)
    .execute(&pool)
    .await?;
    let mut wrong_pin = evaluator.clone();
    wrong_pin.publication_id = format!("v1:{}", "d".repeat(64)).parse()?;
    for candidate in [unsigned, wrong_pin] {
        let Err(error) = Fixture::try_with_evaluator(&pool, 2, 2, 2, Some(candidate)).await else {
            anyhow::bail!("prepared an unavailable or mismatched publication");
        };
        assert!(
            format!("{error:#}").contains("run preparation evaluator is no longer available"),
            "{error:#}"
        );
    }
    for candidate in [changed, different_abi] {
        let (id, root) = plan(&pool, candidate).await?;
        assert!(admission::accept(&pool, id, &root).await.is_err());
        assert!(!approved(&pool, id).await?);
        assert!(admission::claim(&pool, id).await.is_err());
    }
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn removed_release_blocks_new_use_but_keeps_exact_approval(pool: PgPool) -> Result<()> {
    use crate::db::workflows::run_shard_summary::test_support::record_queries;

    let (evaluator, _) = intent::registered(&pool).await;
    let (old, accepted) = plan(&pool, evaluator.clone()).await?;
    let (new, pending) = plan(&pool, evaluator).await?;
    let mut connection = pool.acquire().await?;
    let (result, calls) = record_queries(admission::accept(&mut *connection, old, &accepted)).await;
    result?;
    assert_eq!(calls.len(), 1);
    let mut removal = pool.begin().await?;
    sqlx::query("SET LOCAL vigilo.visibility_reason='withdraw release'")
        .execute(&mut *removal)
        .await?;
    sqlx::query("UPDATE evaluators SET state='removed',visibility_revision=visibility_revision+1")
        .execute(&mut *removal)
        .await?;
    removal.commit().await?;
    assert!(admission::accept(&pool, new, &pending).await.is_err());
    assert!(!approved(&pool, new).await?);
    let (retry, calls) = record_queries(admission::accept(&mut *connection, old, &accepted)).await;
    retry?;
    assert_eq!(calls.len(), 1);
    assert!(admission::claim(&pool, old).await.is_ok());
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn first_use_rechecks_a_policy_snapshot_taken_before_its_lock_wait(
    pool: PgPool,
) -> Result<()> {
    check_grants(pool, Some("release"), true).await
}
