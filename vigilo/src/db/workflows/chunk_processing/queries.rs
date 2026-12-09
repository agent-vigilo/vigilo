//! PostgreSQL claims, renewal and release for execution-local chunk ownership.
//!
//! Claims run after verified admission scope. Follow-up transactions bind the
//! persisted owner carried by the claim, retain opaque lease/write-epoch guards,
//! and release scope before external work. Heartbeats preserve the claim token.

use super::*;

/// Claims a pending or expired chunk for a prepared run shard.
///
/// Returns `None` when another worker already owns the current lease or the
/// chunk's run is not currently processable.
///
/// Query behavior: one guarded `UPDATE ... RETURNING` claims ownership only if
/// the chunk is pending or its previous lease has expired and the execution
/// placement has a local run snapshot. Each claim receives an opaque token that
/// remains stable while heartbeats extend its deadline.
pub(super) async fn claim_chunk_for_processing_in_transaction(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_id: Uuid,
    run_shard: i16,
    chunk_id: Uuid,
    lease_seconds: i32,
    identity: Option<&AcceptedWork<'_>>,
) -> anyhow::Result<Option<RunChunk>> {
    #[cfg(not(test))]
    anyhow::ensure!(identity.is_some(), "accepted work identity is required");
    let updated = sqlx::query_as::<_, RunChunk>(
        r#"
		UPDATE run_chunks
		SET status = 'leased',
            deferred_wakeup_id = NULL,
			lease_token = gen_random_uuid(),
			leased_until = now() + ($4::int * interval '1 second'),
			updated_at = now()
		WHERE run_id = $1::uuid
          AND run_shard = $2
		  AND id = $3::uuid
          AND execution_control = 'enabled'
          AND ($5::uuid IS NULL OR tenant_id=$5)
		  AND (
			status = 'pending'
			OR (status = 'leased' AND leased_until < now())
		  )
		  AND EXISTS (
			SELECT 1
			FROM run_snapshots rs
			WHERE rs.run_id = run_chunks.run_id
			  AND rs.run_shard = run_chunks.run_shard
              AND ($6::text IS NULL OR rs.config_snapshot #>> '{run_plan,digest}' = $6)
		  )
		RETURNING
            tenant_id,
            execution_control,
			id,
			run_id,
            run_shard,
			dataset_version_id,
			profile_group_id,
			ordinal_start,
			ordinal_end,
			status,
			lease_token,
			leased_until,
			created_at,
			updated_at
		"#,
    )
    .bind(run_id)
    .bind(run_shard)
    .bind(chunk_id)
    .bind(lease_seconds)
    .bind(identity.map(|i| i.tenant_id))
    .bind(identity.map(|i| i.plan_digest))
    .fetch_optional(&mut **tx)
    .await?;

    Ok(updated)
}

/// Completes an owned lease and returns its locked, persisted receipt identity.
pub(super) async fn mark_chunk_completed(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    chunk: &RunChunk,
    lease_token: Uuid,
) -> anyhow::Result<Option<(i32, i32, String)>> {
    Ok(sqlx::query_as(
        r#"
        UPDATE run_chunks
        SET status = 'completed',
            lease_token = NULL,
            leased_until = NULL,
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
          AND id = $3::uuid
          AND status = 'leased'
          AND lease_token = $4::uuid
          AND leased_until >= now()
          AND EXISTS (
            SELECT 1
            FROM local_shard_admissions admission
            WHERE admission.run_id = run_chunks.run_id
              AND admission.run_shard = run_chunks.run_shard
              AND admission.write_epoch = $5
              AND admission.state IN ('open', 'draining')
          )
        RETURNING ordinal_start, ordinal_end, status
        "#,
    )
    .bind(chunk.run_id)
    .bind(chunk.run_shard)
    .bind(chunk.id)
    .bind(lease_token)
    .bind(chunk.write_epoch)
    .fetch_optional(&mut **tx)
    .await?)
}

/// Fails an owned lease and returns its locked, persisted receipt identity.
pub(super) async fn mark_chunk_failed(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    chunk: &RunChunk,
    lease_token: Uuid,
) -> anyhow::Result<Option<(i32, i32, String)>> {
    Ok(sqlx::query_as(
        r#"
        UPDATE run_chunks
        SET status = 'failed',
            lease_token = NULL,
            leased_until = NULL,
            updated_at = now()
        WHERE run_id = $1::uuid
          AND run_shard = $2
          AND id = $3::uuid
          AND status = 'leased'
          AND lease_token = $4::uuid
          AND leased_until >= now()
          AND EXISTS (SELECT 1 FROM local_shard_admissions a
              WHERE a.run_id = run_chunks.run_id AND a.run_shard = run_chunks.run_shard
                AND a.write_epoch = $5 AND a.state IN ('open', 'draining'))
        RETURNING ordinal_start, ordinal_end, status
        "#,
    )
    .bind(chunk.run_id)
    .bind(chunk.run_shard)
    .bind(chunk.id)
    .bind(lease_token)
    .bind(chunk.write_epoch)
    .fetch_optional(&mut **tx)
    .await?)
}

/// Extends the chunk lease for the initial processing window.
pub(crate) async fn extend_chunk_lease(
    db: &PgPool,
    chunk: &RunChunk,
    lease_seconds: i32,
) -> anyhow::Result<Option<RunChunk>> {
    let lease_token = require_chunk_lease_token(chunk)?;
    let mut tx = db.begin().await?;
    crate::db::scope::set_system(&mut tx, chunk.tenant_id, chunk.run_id).await?;
    let updated =
        extend_chunk_lease_in_transaction(&mut tx, chunk, lease_token, lease_seconds).await?;
    tx.commit().await?;
    Ok(updated)
}

/// Locks and extends a live chunk lease in a worker-scoped transaction.
///
/// An update requires the current claim token, an admitted write epoch, and a
/// local run snapshot. A successful update retains the chunk lock until commit
/// so the caller can renew its attempts in the same transaction.
pub(in crate::db::workflows) async fn extend_chunk_lease_in_transaction(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    chunk: &RunChunk,
    lease_token: Uuid,
    lease_seconds: i32,
) -> anyhow::Result<Option<RunChunk>> {
    let mut updated = sqlx::query_as::<_, RunChunk>(
        r#"
		UPDATE run_chunks
		SET leased_until = statement_timestamp() + ($4::int * interval '1 second'),
			updated_at = statement_timestamp()
		WHERE run_id = $1::uuid
          AND run_shard = $2
		  AND id = $3::uuid
		  AND status = 'leased'
		  AND lease_token = $5::uuid
		  AND leased_until >= statement_timestamp()
		  AND EXISTS (
			SELECT 1
			FROM local_shard_admissions admission
			WHERE admission.run_id = run_chunks.run_id
			  AND admission.run_shard = run_chunks.run_shard
			  AND admission.write_epoch = $6
			  AND admission.state IN ('open', 'draining')
		  )
		  AND EXISTS (
			SELECT 1
			FROM run_snapshots rs
			WHERE rs.run_id = run_chunks.run_id
			  AND rs.run_shard = run_chunks.run_shard
		  )
		RETURNING
            tenant_id,
            execution_control,
			id,
			run_id,
            run_shard,
			dataset_version_id,
			profile_group_id,
			ordinal_start,
			ordinal_end,
			status,
			lease_token,
			leased_until,
			created_at,
			updated_at
		"#,
    )
    .bind(chunk.run_id)
    .bind(chunk.run_shard)
    .bind(chunk.id)
    .bind(lease_seconds)
    .bind(lease_token)
    .bind(chunk.write_epoch)
    .fetch_optional(&mut **tx)
    .await?;

    if let Some(updated) = &mut updated {
        updated.write_epoch = chunk.write_epoch;
    }
    Ok(updated)
}

/// Releases a leased chunk back to pending if the caller still owns the lease.
///
/// Query behavior: clears the lease and returns the chunk to `pending` only for
/// the current lease token. Workers use this for recoverable processing
/// failures and planned execution retry waits.
pub(crate) async fn release_chunk_as_pending(db: &PgPool, chunk: &RunChunk) -> anyhow::Result<u64> {
    let lease_token = require_chunk_lease_token(chunk)?;
    let mut tx = db.begin().await?;
    crate::db::scope::set_system(&mut tx, chunk.tenant_id, chunk.run_id).await?;
    let result = sqlx::query(
        r#"
		UPDATE run_chunks
		SET status = 'pending',
			lease_token = NULL,
			leased_until = NULL,
			updated_at = statement_timestamp()
		WHERE run_id = $1::uuid
          AND run_shard = $2
		  AND id = $3::uuid
		  AND status = 'leased'
		  AND lease_token = $4::uuid
		  AND leased_until >= statement_timestamp()
		  AND EXISTS (
			SELECT 1
			FROM local_shard_admissions admission
			WHERE admission.run_id = run_chunks.run_id
			  AND admission.run_shard = run_chunks.run_shard
			  AND admission.write_epoch = $5
			  AND admission.state IN ('open', 'draining')
		  )
		"#,
    )
    .bind(chunk.run_id)
    .bind(chunk.run_shard)
    .bind(chunk.id)
    .bind(lease_token)
    .bind(chunk.write_epoch)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(result.rows_affected())
}
