//! Database placement table access.
//!
//! The database placement catalog is authoritative for logical database
//! targets. Runtime configuration supplies secret URL values by resolving each
//! row's `database_url_env`.

use sqlx::{
    Executor,
    PgPool,
    Postgres,
    Transaction,
};

use crate::models::database_placement::DatabasePlacement;

/// Lists all database placements ordered by alias for admin output.
pub(crate) async fn list_database_placements(
    db: &PgPool,
) -> anyhow::Result<Vec<DatabasePlacement>> {
    let placements = sqlx::query_as::<_, DatabasePlacement>(
        r#"
        SELECT alias, database_url_env, role, status, created_at, updated_at
        FROM database_placements
        ORDER BY alias
        "#,
    )
    .fetch_all(db)
    .await?;

    Ok(placements)
}

/// Reads a bounded page using the catalog's primary-key order.
pub(crate) async fn list_database_placement_page(
    db: &PgPool,
    after: Option<&str>,
    limit: i64,
) -> anyhow::Result<Vec<DatabasePlacement>> {
    let rows = if let Some(after) = after {
        sqlx::query_as::<_, DatabasePlacement>(
            "SELECT alias, database_url_env, role, status, created_at, updated_at
             FROM database_placements WHERE alias > $1 ORDER BY alias LIMIT $2",
        )
        .bind(after)
        .bind(limit)
        .fetch_all(db)
        .await?
    } else {
        sqlx::query_as::<_, DatabasePlacement>(
            "SELECT alias, database_url_env, role, status, created_at, updated_at
             FROM database_placements ORDER BY alias LIMIT $1",
        )
        .bind(limit)
        .fetch_all(db)
        .await?
    };
    Ok(rows)
}

/// Lists active database placements ordered by alias for deterministic
/// validation and diagnostics.
pub(crate) async fn list_active_database_placements(
    db: &PgPool,
) -> anyhow::Result<Vec<DatabasePlacement>> {
    let placements = sqlx::query_as::<_, DatabasePlacement>(
        r#"
        SELECT alias, database_url_env, role, status, created_at, updated_at
        FROM database_placements
        WHERE status = 'active'
        ORDER BY alias
        "#,
    )
    .fetch_all(db)
    .await?;

    Ok(placements)
}

/// Lists placements that may serve existing runtime ownership.
pub(crate) async fn list_serviceable_database_placements(
    db: &PgPool,
) -> anyhow::Result<Vec<DatabasePlacement>> {
    list_activation_peers(db, None, None).await
}

/// Reads the live peer set from either control or the activation transaction.
pub(crate) async fn list_activation_peers<'e>(
    db: impl Executor<'e, Database = Postgres>,
    excluded_alias: Option<&str>,
    limit: Option<i64>,
) -> anyhow::Result<Vec<DatabasePlacement>> {
    let placements = sqlx::query_as::<_, DatabasePlacement>(
        r#"
        SELECT alias, database_url_env, role, status, created_at, updated_at
        FROM database_placements
        WHERE status IN ('active', 'draining')
          AND alias IS DISTINCT FROM $1
        ORDER BY alias
        LIMIT $2
        "#,
    )
    .bind(excluded_alias)
    .bind(limit)
    .fetch_all(db)
    .await?;

    Ok(placements)
}

/// Reads one database placement directly from the authoritative control table.
///
/// Runtime admission uses this query for live status and role checks. Connection
/// parameters remain process-local and are not refreshed by this lookup.
pub(crate) async fn select_database_placement(
    db: &PgPool,
    alias: &str,
) -> anyhow::Result<Option<DatabasePlacement>> {
    let placement = sqlx::query_as::<_, DatabasePlacement>(
        r#"
        SELECT alias, database_url_env, role, status, created_at, updated_at
        FROM database_placements
        WHERE alias = $1
        "#,
    )
    .bind(alias)
    .fetch_optional(db)
    .await?;

    Ok(placement)
}

/// Locks one placement against a concurrent lifecycle transition.
pub(crate) async fn select_database_placement_for_update(
    tx: &mut Transaction<'_, Postgres>,
    alias: &str,
) -> anyhow::Result<Option<DatabasePlacement>> {
    let placement = sqlx::query_as::<_, DatabasePlacement>(
        r#"
        SELECT alias, database_url_env, role, status, created_at, updated_at
        FROM database_placements
        WHERE alias = $1
        FOR UPDATE
        "#,
    )
    .bind(alias)
    .fetch_optional(&mut **tx)
    .await?;

    Ok(placement)
}

/// Takes a shared lifecycle lock while a caller assigns new ownership.
pub(crate) async fn select_database_placement_for_share(
    tx: &mut Transaction<'_, Postgres>,
    alias: &str,
) -> anyhow::Result<Option<DatabasePlacement>> {
    let placement = sqlx::query_as::<_, DatabasePlacement>(
        r#"
        SELECT alias, database_url_env, role, status, created_at, updated_at
        FROM database_placements
        WHERE alias = $1
        FOR SHARE
        "#,
    )
    .bind(alias)
    .fetch_optional(&mut **tx)
    .await?;

    Ok(placement)
}

/// Inserts a catalog row without rewriting a winner's metadata on conflict.
pub(crate) async fn try_insert_database_placement(
    db: &PgPool,
    alias: &str,
    database_url_env: &str,
    role: &str,
    status: &str,
) -> anyhow::Result<Option<DatabasePlacement>> {
    let placement = sqlx::query_as::<_, DatabasePlacement>(
        r#"
        INSERT INTO database_placements (alias, database_url_env, role, status)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (alias) DO NOTHING
        RETURNING alias, database_url_env, role, status, created_at, updated_at
        "#,
    )
    .bind(alias)
    .bind(database_url_env)
    .bind(role)
    .bind(status)
    .fetch_optional(db)
    .await?;

    Ok(placement)
}

pub(crate) async fn update_database_placement_status(
    tx: &mut Transaction<'_, Postgres>,
    alias: &str,
    status: &str,
) -> anyhow::Result<Option<DatabasePlacement>> {
    let placement = sqlx::query_as::<_, DatabasePlacement>(
        r#"
        UPDATE database_placements
        SET status = $2,
            updated_at = now()
        WHERE alias = $1
        RETURNING alias, database_url_env, role, status, created_at, updated_at
        "#,
    )
    .bind(alias)
    .bind(status)
    .fetch_optional(&mut **tx)
    .await?;

    Ok(placement)
}

/// Lists every active database alias.
///
/// Outbox publication runs once per active placement because workflows write
/// durable events in the same database transaction as the state they changed.
pub(crate) async fn list_active_database_aliases(db: &PgPool) -> anyhow::Result<Vec<String>> {
    let aliases = sqlx::query_scalar::<_, String>(
        r#"
        SELECT alias
        FROM database_placements
        WHERE status = 'active'
        ORDER BY alias
        "#,
    )
    .fetch_all(db)
    .await?;

    Ok(aliases)
}

/// Lists aliases that may finish existing work, including draining targets.
pub(crate) async fn list_serviceable_database_aliases(db: &PgPool) -> anyhow::Result<Vec<String>> {
    let aliases = sqlx::query_scalar::<_, String>(
        r#"
        SELECT alias
        FROM database_placements
        WHERE status IN ('active', 'draining')
        ORDER BY alias
        "#,
    )
    .fetch_all(db)
    .await?;

    Ok(aliases)
}

/// Lists every active shard-capable database alias.
///
/// Run creation assignment policies use this to choose placements for new
/// shards. This intentionally differs from lease recovery, which only scans
/// aliases that already own active shard rows.
pub(crate) async fn list_active_shard_capable_database_aliases(
    db: &PgPool,
) -> anyhow::Result<Vec<String>> {
    let aliases = sqlx::query_scalar::<_, String>(
        r#"
        SELECT alias
        FROM database_placements
        WHERE status = 'active'
          AND role IN ('shard', 'control_and_shard')
        ORDER BY alias
        "#,
    )
    .fetch_all(db)
    .await?;

    Ok(aliases)
}

/// Lists serviceable shard-capable aliases that own routed shard rows.
///
/// Recovery must include `moving` and `draining` routes so expired work can
/// clear before movement or drainage resumes. Aliases without routed shards do
/// not need a recovery pass.
pub(crate) async fn list_serviceable_shard_database_aliases(
    db: &PgPool,
) -> anyhow::Result<Vec<String>> {
    let aliases = sqlx::query_scalar::<_, String>("SELECT * FROM vigilo_execution_aliases()")
        .fetch_all(db)
        .await?;

    Ok(aliases)
}

/// Counts shard placement rows that route to an unserviceable database placement.
///
/// Provisioning and disabled targets cannot own routes. Draining targets remain
/// valid owners while their routes are evacuated.
pub(crate) async fn count_shard_placements_on_unserviceable_databases(
    db: &PgPool,
) -> anyhow::Result<i64> {
    let count = sqlx::query_scalar::<_, i64>("SELECT vigilo_unserviceable_routes()")
        .fetch_one(db)
        .await?;

    Ok(count)
}

#[cfg(test)]
mod tests {
    use sqlx::PgPool;
    use uuid::Uuid;

    use super::*;

    #[sqlx::test(migrations = "./migrations")]
    #[ignore = "requires a PostgreSQL DATABASE_URL for sqlx placement tests"]
    async fn list_active_database_aliases_filters_disabled(pool: PgPool) {
        sqlx::query(
            r#"
            INSERT INTO database_placements (alias, database_url_env, role, status)
            VALUES
                ('shard_001', 'VIGILO_SHARD_001_DATABASE_URL', 'shard', 'active'),
                ('shard_002', 'VIGILO_SHARD_002_DATABASE_URL', 'shard', 'disabled'),
                ('shard_003', 'VIGILO_SHARD_003_DATABASE_URL', 'shard', 'draining'),
                ('shard_004', 'VIGILO_SHARD_004_DATABASE_URL', 'shard', 'provisioning')
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        let aliases = list_active_database_aliases(&pool).await.unwrap();

        assert_eq!(
            aliases,
            vec!["primary".to_string(), "shard_001".to_string()]
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    #[ignore = "requires a PostgreSQL DATABASE_URL for sqlx placement tests"]
    async fn list_serviceable_database_aliases_includes_draining(pool: PgPool) {
        sqlx::query(
            r#"
            INSERT INTO database_placements (alias, database_url_env, role, status)
            VALUES
                ('shard_001', 'VIGILO_SHARD_001_DATABASE_URL', 'shard', 'active'),
                ('shard_002', 'VIGILO_SHARD_002_DATABASE_URL', 'shard', 'disabled'),
                ('shard_003', 'VIGILO_SHARD_003_DATABASE_URL', 'shard', 'draining'),
                ('shard_004', 'VIGILO_SHARD_004_DATABASE_URL', 'shard', 'provisioning')
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        let aliases = list_serviceable_database_aliases(&pool).await.unwrap();

        assert_eq!(
            aliases,
            vec![
                "primary".to_string(),
                "shard_001".to_string(),
                "shard_003".to_string()
            ]
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    #[ignore = "requires a PostgreSQL DATABASE_URL for sqlx placement tests"]
    async fn list_serviceable_shard_database_aliases_includes_draining_owners(pool: PgPool) {
        sqlx::query(
            r#"
            INSERT INTO database_placements (alias, database_url_env, role, status)
            VALUES
                ('shard_001', 'VIGILO_SHARD_001_DATABASE_URL', 'shard', 'active'),
                ('shard_002', 'VIGILO_SHARD_002_DATABASE_URL', 'shard', 'disabled'),
                ('shard_003', 'VIGILO_SHARD_003_DATABASE_URL', 'shard', 'draining')
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        let run_id = Uuid::now_v7();
        crate::db::test_support::seed_run_owner(&pool, run_id).await;
        sqlx::query(
            r#"
            INSERT INTO shard_placements (
                run_id,
                run_shard,
                database_alias,
                status,
                move_target_database_alias
            )
            VALUES
                ($1::uuid, 0, 'primary', 'active', NULL),
                ($1::uuid, 1, 'primary', 'moving', 'shard_001'),
                ($1::uuid, 2, 'shard_001', 'active', NULL),
                ($1::uuid, 3, 'shard_002', 'active', NULL),
                ($1::uuid, 4, 'shard_003', 'moving', 'shard_001')
            "#,
        )
        .bind(run_id)
        .execute(&pool)
        .await
        .unwrap();

        let aliases = list_serviceable_shard_database_aliases(&pool)
            .await
            .unwrap();

        assert_eq!(
            aliases,
            vec![
                "primary".to_string(),
                "shard_001".to_string(),
                "shard_003".to_string()
            ]
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    #[ignore = "requires a PostgreSQL DATABASE_URL for sqlx placement tests"]
    async fn list_active_shard_capable_database_aliases_includes_empty_active_shards(pool: PgPool) {
        sqlx::query(
            r#"
            INSERT INTO database_placements (alias, database_url_env, role, status)
            VALUES
                ('control_only', 'VIGILO_CONTROL_ONLY_DATABASE_URL', 'control', 'disabled'),
                ('shard_001', 'VIGILO_SHARD_001_DATABASE_URL', 'shard', 'active'),
                ('shard_002', 'VIGILO_SHARD_002_DATABASE_URL', 'shard', 'disabled')
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        let aliases = list_active_shard_capable_database_aliases(&pool)
            .await
            .unwrap();

        assert_eq!(
            aliases,
            vec!["primary".to_string(), "shard_001".to_string()]
        );
    }

    #[sqlx::test(migrations = "./migrations")]
    #[ignore = "requires a PostgreSQL DATABASE_URL for sqlx placement tests"]
    async fn list_activation_peers_excludes_target_before_limiting(pool: PgPool) {
        sqlx::query(
            "INSERT INTO database_placements (alias, database_url_env, role, status)
             VALUES ('shard_001', 'VIGILO_SHARD_001_DATABASE_URL', 'shard', 'active')",
        )
        .execute(&pool)
        .await
        .unwrap();

        let peers = list_activation_peers(&pool, Some("primary"), Some(1))
            .await
            .unwrap();
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].alias, "shard_001");
    }

    #[sqlx::test(migrations = "./migrations")]
    #[ignore = "requires a PostgreSQL DATABASE_URL for sqlx placement tests"]
    async fn count_shard_placements_on_unserviceable_databases_includes_provisioning(pool: PgPool) {
        sqlx::query(
            r#"
            INSERT INTO database_placements (alias, database_url_env, role, status)
            VALUES
                ('shard_001', 'VIGILO_SHARD_001_DATABASE_URL', 'shard', 'provisioning'),
                ('shard_002', 'VIGILO_SHARD_002_DATABASE_URL', 'shard', 'disabled')
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();
        let run_id = Uuid::now_v7();
        crate::db::test_support::seed_run_owner(&pool, run_id).await;
        sqlx::query(
            r#"
            INSERT INTO shard_placements (run_id, run_shard, database_alias, status)
            VALUES
                ($1, 0, 'shard_001', 'active'),
                ($1, 1, 'shard_002', 'active')
            "#,
        )
        .bind(run_id)
        .execute(&pool)
        .await
        .unwrap();

        let count = count_shard_placements_on_unserviceable_databases(&pool)
            .await
            .unwrap();

        assert_eq!(count, 2);
    }
}
