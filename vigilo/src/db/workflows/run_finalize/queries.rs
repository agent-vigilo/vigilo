//! PostgreSQL discovery, scheduling and atomic finalization of a run.
//!
//! Restricted functions return authoritative ownership. Follow-up transactions
//! bind that identity before protected SQL; scheduling leaves lifecycle state
//! unchanged, while the terminal CTE rechecks the lease and frozen membership and
//! commits root counters, owned scorecard and completion event together.

use super::*;

/// Selects the next run whose dispatch cursors are drained.
///
/// Query behavior:
/// - Does not inspect execution-owned rows.
/// - Requires all control dispatch cursors for the run to be drained.
/// - Returns `finalizing` runs only when their coordinator lease has expired.
/// - Excludes candidates already inspected by the current coordinator cycle.
/// - Orders candidates by their last coordinator heartbeat for bounded fairness.
pub(crate) async fn select_next_finalization_candidate(
    db: &PgPool,
    excluded_run_ids: &[Uuid],
) -> anyhow::Result<Option<ClaimedRunForFinalization>> {
    let candidate = sqlx::query_as::<_, ClaimedRunForFinalization>(
        "SELECT id, run_key, aggregation_policy_hash, tenant_id FROM vigilo_next_finalization_candidate($1)",
    )
    .bind(excluded_run_ids)
    .fetch_optional(db)
    .await?;

    Ok(candidate)
}

/// Records that a coordinator inspected a candidate that is not ready yet.
///
/// Candidate selection orders by this heartbeat so bounded coordinator cycles
/// rotate past nonterminal runs instead of repeatedly selecting the oldest one.
/// The run lifecycle and user-visible `updated_at` timestamp are unchanged.
pub(crate) async fn mark_finalization_candidate_checked(
    db: &PgPool,
    tenant_id: Uuid,
    run_id: Uuid,
) -> anyhow::Result<bool> {
    let mut tx = db.begin().await?;
    // Fixed SQL contains only canonical UUIDs. Scope commands finish before
    // the protected scheduling UPDATE, sharing its existing submission.
    let sql = format!(
        "{}UPDATE runs SET coordinator_heartbeat_at=now() WHERE id='{run_id}'::uuid AND status IN ('running'::run_status,'finalizing'::run_status)",
        crate::db::scope::system_settings(tenant_id, run_id)
    );
    let result = sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;

    Ok(result.rows_affected() == 1)
}

/// Measures control-database runs that are eligible for finalization consideration.
///
/// This intentionally checks only control-owned dispatch cursor state. The
/// coordinator still reads routed shard summaries before claiming and
/// finalizing a candidate.
pub(crate) async fn select_finalization_candidate_backlog(
    db: &PgPool,
) -> anyhow::Result<FinalizationCandidateBacklog> {
    let backlog = sqlx::query_as::<_, FinalizationCandidateBacklog>(
        "SELECT * FROM vigilo_finalization_backlog()",
    )
    .fetch_one(db)
    .await?;

    Ok(backlog)
}

/// Claims a finalization candidate in the control database.
///
/// The coordinator reads shard summaries before calling this. Claiming only
/// serializes the final control write and protects retries if the process dies
/// after the claim but before completion. A dispatch lifecycle share lock makes
/// the candidate temporarily ineligible instead of blocking this coordinator.
pub(crate) async fn claim_finalization_candidate(
    db: &PgPool,
    run_id: Uuid,
    coordinator_id: Uuid,
    lease_seconds: i32,
) -> anyhow::Result<Option<ClaimedRunForFinalization>> {
    let claimed = sqlx::query_as::<_, ClaimedRunForFinalization>(
        "SELECT id, run_key, aggregation_policy_hash, tenant_id FROM vigilo_claim_finalization($1,$2,$3)",
    )
    .bind(run_id)
    .bind(coordinator_id)
    .bind(lease_seconds)
    .fetch_optional(db)
    .await?;

    Ok(claimed)
}

pub(super) async fn finalize_claimed_run(
    db: &PgPool,
    tenant_id: Uuid,
    run_id: Uuid,
    coordinator_id: Uuid,
    summary: &FinalizationSummary,
    shards: &[i16],
    shard_plans: serde_json::Value,
) -> anyhow::Result<Option<FinalizedRun>> {
    let scorecard = serde_json::to_value(&summary.scorecard)?;
    let mut tx = db.begin().await?;
    crate::db::scope::set_system(&mut tx, tenant_id, run_id).await?;
    // Reject leases that have already expired, then recheck the wall clock
    // after the row lock. Waiting for the lock can consume the remaining lease.
    let finalized = sqlx::query_as::<_, FinalizedRun>(
        r#"
        WITH locked_run AS MATERIALIZED (
            SELECT
                id,
                tenant_id,
                run_key,
                expected_execution_count,
                aggregation_policy_hash,
                coordinator_leased_until
            FROM runs
            WHERE id = $1::uuid
              AND status = 'finalizing'::run_status
              AND execution_control = 'enabled'
              AND coordinator_id = $14::uuid
              AND coordinator_leased_until >= statement_timestamp()
              AND aggregation_policy_hash = $16::text
              AND expected_execution_count = $3
              AND config_snapshot #>> '{settlement_plan,version}' = '1'
              AND $20::smallint[] = ARRAY(SELECT run_shard FROM shard_placements WHERE run_id = $1 ORDER BY run_shard)
              AND NOT EXISTS (SELECT 1 FROM run_shard_dispatch_cursors WHERE run_id = $1 AND status <> 'drained')
              AND NOT EXISTS (
                  SELECT 1 FROM jsonb_array_elements($23::jsonb) s
                  WHERE (
                      config_snapshot #>> ARRAY['settlement_plan','shards',s->>'shard','hash'] IS DISTINCT FROM s->>'hash'
                      OR (config_snapshot #>> ARRAY['settlement_plan','shards',s->>'shard','case_count'])::int IS DISTINCT FROM (s->>'cases')::int
                      OR (config_snapshot #>> ARRAY['settlement_plan','shards',s->>'shard','chunk_count'])::int IS DISTINCT FROM (s->>'chunks')::int
                  )
              )
            FOR UPDATE
        ),
        run_row AS (
            SELECT * FROM locked_run
            WHERE coordinator_leased_until > clock_timestamp()
        ),
        inserted_scorecard AS (
            INSERT INTO run_scorecards (
                tenant_id,
                run_id,
                schema_version,
                aggregation_policy_hash,
                shard_count,
                passed,
                scorecard
            )
            SELECT
                rr.tenant_id,
                rr.id,
                $15::smallint,
                $16::text,
                $17::int,
                $18::bool,
                $19::jsonb
            FROM run_row rr
            ON CONFLICT (run_id) DO NOTHING
            RETURNING run_id
        ),
        finalized AS (
            UPDATE runs r
            SET status = 'completed'::run_status,
                gate_status = $2::gate_status,
                terminal_execution_count = $4,
                passed_execution_count = $5,
                failed_execution_count = $6,
                errored_execution_count = $7,
                summary = jsonb_build_object(
                    'expected_execution_count', $3::int,
                    'terminal_execution_count', $4::int,
                    'passed_execution_count', $5::int,
                    'failed_execution_count', $6::int,
                    'errored_execution_count', $7::int,
                    'missing_aggregate_count', $8::int,
                    'failed_chunk_count', $9::int,
                    'cancelled_chunk_count', $10::int,
                    'coverage_complete', $11::bool,
                    'settled', true,
                    'planned_chunk_count', (SELECT SUM((p->>'chunks')::int) FROM jsonb_array_elements($23::jsonb) p),
                    'settled_chunk_count', (SELECT SUM((p->>'chunks')::int) FROM jsonb_array_elements($23::jsonb) p),
                    'sealed_shard_count', $13::int,
                    'missing_execution_count', $21::int,
                    'unresolved_execution_count', $22::int,
                    'has_terminal_chunk_failure', $12::bool,
                    'shard_summary_count', $13::int
                ),
                finalized_at = COALESCE(r.finalized_at, statement_timestamp()),
                completed_at = COALESCE(r.completed_at, statement_timestamp()),
                coordinator_leased_until = NULL,
                coordinator_heartbeat_at = statement_timestamp(),
                updated_at = statement_timestamp()
            FROM run_row rr
            JOIN inserted_scorecard scorecard ON scorecard.run_id = rr.id
            WHERE r.id = rr.id
            RETURNING
                r.id,
                r.tenant_id,
                r.run_key,
                r.gate_status::text as gate_status,
                r.terminal_execution_count,
                r.passed_execution_count,
                r.failed_execution_count,
                r.errored_execution_count
        ),
        drained_cursors AS (
            UPDATE run_shard_dispatch_cursors c
            SET status = 'drained',
                updated_at = statement_timestamp()
            FROM finalized f
            WHERE c.run_id = f.id
            RETURNING 1
        ),
        inserted_event AS (
            INSERT INTO outbox_events (tenant_id, event_type, aggregate_type, aggregate_id, dedupe_key, payload)
            SELECT
                f.tenant_id,
                'run.completed',
                'run',
                f.id,
                format('run:%s:completed', f.id),
                jsonb_build_object(
                    'schema_version', 1,
                    'tenant_id', f.tenant_id,
                    'run_id', f.id,
                    'run_key', f.run_key,
                    'gate_status', f.gate_status,
                    'terminal_execution_count', f.terminal_execution_count,
                    'passed_execution_count', f.passed_execution_count,
                    'failed_execution_count', f.failed_execution_count,
                    'errored_execution_count', f.errored_execution_count
                )
            FROM finalized f
            ON CONFLICT (tenant_id, dedupe_key) DO NOTHING
            RETURNING id
        )
        SELECT
            f.id,
            f.run_key,
            f.gate_status,
            f.terminal_execution_count,
            f.passed_execution_count,
            f.failed_execution_count,
            f.errored_execution_count
        FROM finalized f
        "#,
    )
    .bind(run_id)
    .bind(summary.gate_status)
    .bind(summary.expected_execution_count)
    .bind(summary.terminal_execution_count)
    .bind(summary.passed_execution_count)
    .bind(summary.failed_execution_count)
    .bind(summary.errored_execution_count)
    .bind(summary.missing_aggregate_count)
    .bind(summary.failed_chunk_count)
    .bind(summary.cancelled_chunk_count)
    .bind(summary.coverage_complete)
    .bind(summary.has_terminal_chunk_failure)
    .bind(summary.shard_summary_count)
    .bind(coordinator_id)
    .bind(i16::try_from(summary.scorecard.version)?)
    .bind(&summary.scorecard.policy_hash)
    .bind(i32::try_from(summary.scorecard.shard_count)?)
    .bind(summary.scorecard.passed)
    .bind(scorecard)
    .bind(shards)
    .bind(summary.missing_execution_count)
    .bind(summary.unresolved_execution_count)
    .bind(shard_plans)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;

    Ok(finalized)
}
