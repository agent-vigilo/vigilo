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
