//! Persisted ownership roots and synchronization for PostgreSQL tests.
use std::time::Duration;

use chrono::{
    DateTime,
    Utc,
};
use sqlx::{
    PgPool,
    Postgres,
    Transaction,
};
use uuid::Uuid;

pub(crate) async fn seed_run_owner(pool: &PgPool, run: Uuid) {
    sqlx::query("INSERT INTO dataset_versions(dataset_version_id,dataset_id,dataset_version) VALUES($1,$1,'fixture') ON CONFLICT DO NOTHING")
        .bind(run).execute(pool).await.unwrap();
    sqlx::query("INSERT INTO runs(id,run_key,dataset_id,dataset_version_id,dataset_version,evaluation_profile_id,evaluation_profile_version,profile_version_id,profile_hash,aggregation_policy_id,aggregation_policy_version,aggregation_policy_hash,agent_provider,agent_name,prompt_config_id,prompt_config_version) VALUES($1,$1::text,$1,$1,'fixture','profile','1','profile:1','hash','policy','1','hash','test','agent','prompt','1') ON CONFLICT(id) DO NOTHING")
        .bind(run).execute(pool).await.unwrap();
}

/// Observe a transaction waiting on the fixture's held lock before releasing it.
pub(crate) async fn wait_for_blocked_transaction(
    pool: &PgPool,
    blocker: &mut Transaction<'_, Postgres>,
) -> DateTime<Utc> {
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut **blocker)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let started = sqlx::query_scalar(
                "SELECT xact_start FROM pg_stat_activity
                 WHERE datname=current_database() AND xact_start IS NOT NULL
                   AND $1=ANY(pg_blocking_pids(pid)) LIMIT 1",
            )
            .bind(pid)
            .fetch_optional(pool)
            .await
            .unwrap();
            if let Some(started) = started {
                break started;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no transaction waited behind PostgreSQL session {pid}"))
}

/// Let the existing lease expire on PostgreSQL's clock while the waiter is blocked.
pub(crate) async fn wait_for_lease_expiry(
    pool: &PgPool,
    blocker: &mut Transaction<'_, Postgres>,
    expires: DateTime<Utc>,
) {
    let started = wait_for_blocked_transaction(pool, blocker).await;
    assert!(started < expires, "the waiter must start with a live lease");
    tokio::time::timeout(
        Duration::from_secs(15),
        sqlx::query("SELECT pg_sleep_until($1)")
            .bind(expires)
            .execute(&mut **blocker),
    )
    .await
    .expect("PostgreSQL did not reach the lease deadline")
    .unwrap();
}

/// Construct otherwise unreachable corruption or historical states in an
/// isolated SQLx database. Only the named retention trigger is suspended.
/// DDL and the fixture mutation commit together under the table lock, so
/// application code never observes a disabled guard. Keep foreign keys live.
pub(crate) async fn rewrite_fixture(
    pool: &PgPool,
    table: &'static str,
    mutation: sqlx::query::Query<'_, Postgres, sqlx::postgres::PgArguments>,
) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    mutate_fixture(pool, table, mutation, "retain_facts").await
}

/// Simulate missing history in an isolated database for corruption tests.
pub(crate) async fn remove_fixture(
    pool: &PgPool,
    table: &'static str,
    mutation: sqlx::query::Query<'_, Postgres, sqlx::postgres::PgArguments>,
) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    mutate_fixture(pool, table, mutation, "retain_record").await
}

async fn mutate_fixture(
    pool: &PgPool,
    table: &'static str,
    mutation: sqlx::query::Query<'_, Postgres, sqlx::postgres::PgArguments>,
    trigger: &'static str,
) -> Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let alter =
        |mode: &str| sqlx::AssertSqlSafe(format!("ALTER TABLE {table} {mode} TRIGGER {trigger}"));
    sqlx::query(alter("DISABLE")).execute(&mut *tx).await?;
    let outcome = mutation.execute(&mut *tx).await?;
    sqlx::query(alter("ENABLE")).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(outcome)
}

/// Give a catalog fixture the signed release required by caller-scoped selection.
pub(crate) async fn seed_test_release(pool: &PgPool, id: Uuid) {
    let signer = crate::publisher_fixture::Signer::register(pool, "test")
        .await
        .unwrap();
    sqlx::query("INSERT INTO evaluator_package_claims(attempt_id,published) VALUES ($1,true)")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO evaluator_package_releases(namespace,name,version,attempt_id,descriptor,publisher_key_id,publication_id)
        SELECT namespace,name,version,id,jsonb_build_object('archive',jsonb_build_object('blake3',repeat('a',64))),$2,'v1:'||repeat('b',64) FROM evaluators WHERE id=$1")
        .bind(id).bind(signer.key_id()).execute(pool).await.unwrap();
}
