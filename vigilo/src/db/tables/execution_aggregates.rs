//! Execution aggregate table access.
//!
//! Aggregate rows summarize the evaluator results for the current authoritative
//! attempt of an execution. Finalization uses these rows to materialize run
//! counters and decide final gate status without rescanning raw results.

use sqlx::PgPool;
use uuid::Uuid;

use crate::models::execution_aggregate::{
    ExecutionAggregate,
    ExecutionAggregateDraft,
};

/// Inserts the aggregate summary for an execution.
pub(crate) async fn insert_execution_aggregate(
    db: &PgPool,
    draft: &ExecutionAggregateDraft,
) -> anyhow::Result<ExecutionAggregate> {
    let aggregate = sqlx::query_as::<_, ExecutionAggregate>(
        r#"
        INSERT INTO execution_aggregates (
            execution_id, run_id, run_shard, attempt_id,
            overall_status, aggregate_score, evaluator_result_count
        )
        VALUES ($1::uuid, $2::uuid, $3, $4::uuid, $5::evaluation_status, $6, $7)
        RETURNING
            execution_id,
            run_id,
            run_shard,
            attempt_id,
            overall_status::text as overall_status,
            aggregate_score,
            evaluator_result_count,
            dimension_scores,
            blocking_failures,
            summary,
            created_at,
            updated_at
        "#,
    )
    .bind(draft.execution_id)
    .bind(draft.run_id)
    .bind(draft.run_shard)
    .bind(draft.attempt_id)
    .bind(&draft.overall_status)
    .bind(draft.aggregate_score)
    .bind(draft.evaluator_result_count)
    .fetch_one(db)
    .await?;

    Ok(aggregate)
}

/// Finds an aggregate by run-local execution id.
pub(crate) async fn select_execution_aggregate_by_execution_id(
    db: &PgPool,
    run_id: Uuid,
    run_shard: i16,
    execution_id: Uuid,
) -> anyhow::Result<Option<ExecutionAggregate>> {
    let aggregate = sqlx::query_as::<_, ExecutionAggregate>(
        r#"
        SELECT
            execution_id,
            run_id,
            run_shard,
            attempt_id,
            overall_status::text as overall_status,
            aggregate_score,
            evaluator_result_count,
            dimension_scores,
            blocking_failures,
            summary,
            created_at,
            updated_at
        FROM execution_aggregates
        WHERE run_id = $1::uuid
          AND run_shard = $2
          AND execution_id = $3::uuid
        "#,
    )
    .bind(run_id)
    .bind(run_shard)
    .bind(execution_id)
    .fetch_optional(db)
    .await?;

    Ok(aggregate)
}

/// Lists aggregate summaries for a run.
pub(crate) async fn list_execution_aggregates_by_run_id(
    db: &PgPool,
    run_id: Uuid,
) -> anyhow::Result<Vec<ExecutionAggregate>> {
    let aggregates = sqlx::query_as::<_, ExecutionAggregate>(
        r#"
        SELECT
            execution_id,
            run_id,
            run_shard,
            attempt_id,
            overall_status::text as overall_status,
            aggregate_score,
            evaluator_result_count,
            dimension_scores,
            blocking_failures,
            summary,
            created_at,
            updated_at
        FROM execution_aggregates
        WHERE run_id = $1::uuid
        ORDER BY updated_at DESC
        "#,
    )
    .bind(run_id)
    .fetch_all(db)
    .await?;

    Ok(aggregates)
}
