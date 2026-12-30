//! Explicit, collection-specific projections read in key order.
//!
//! Size admission and record retrieval share one short database snapshot. Only
//! admitted bodies cross the connection; candidate metadata has its own row bound.
//! No projection selects a whole persistence record or an unbounded child set.
use super::ExportCollection;

// The point read and collection exports share their metadata and attempt authority rules.
macro_rules! execution_metadata {
    () => { "json_build_object('id',t.id,'run_id',t.run_id,'run_shard',t.run_shard,'chunk_id',t.chunk_id,'case_id',t.case_id,'task_type',t.task_type,'evaluation_profile_id',t.evaluation_profile_id,'evaluation_profile_version',t.evaluation_profile_version,'expected_evaluator_count',t.expected_evaluator_count,'status',t.status,'current_attempt_no',t.current_attempt_no,'current_attempt_id',t.current_attempt_id,'retry_after',t.retry_after,'retry_count',t.retry_count,'last_attempt_completed_at',t.last_attempt_completed_at,'created_at',t.created_at,'started_at',t.started_at,'completed_at',t.completed_at,'updated_at',t.updated_at)" };
}

macro_rules! evidence_state {
    ($execution:literal, $attempt:literal) => {
        concat!(
            "CASE WHEN ",
            $execution,
            ".current_attempt_id IS DISTINCT FROM ",
            $attempt,
            ".id OR ",
            $attempt,
            ".status::text='stale' THEN 'stale' ",
            "WHEN ",
            $execution,
            ".status::text IN ('completed','failed','timed_out','cancelled') ",
            "AND ",
            $attempt,
            ".status::text IN ('completed','failed_agent_call','failed_evaluation','timed_out') ",
            "AND g.attempt_id=",
            $attempt,
            ".id THEN 'authoritative' ELSE 'partial' END"
        )
    };
}

macro_rules! exact_shard_admission {
    () => {
        "SELECT EXISTS (
            SELECT 1 FROM local_shard_admissions
            WHERE run_id=$1 AND run_shard=$2 AND database_alias=$4
              AND state IN ('open','draining')
        ) AS valid"
    };
}

macro_rules! attempt_metadata {
    ($attempt:literal) => {
        concat!(
            "json_build_object('id',t.id,'run_id',t.run_id,'run_shard',t.run_shard,'execution_id',t.execution_id,'attempt_no',t.attempt_no,'status',t.status,'agent_latency_ms',t.agent_latency_ms,'evaluator_latency_ms',t.evaluator_latency_ms,'total_latency_ms',t.total_latency_ms,'created_at',t.created_at,'started_at',t.started_at,'completed_at',t.completed_at,'updated_at',t.updated_at,'evidence_state',",
            evidence_state!("e", $attempt),
            ")"
        )
    };
}

macro_rules! visible_execution {
    () => {
        "SELECT id, current_attempt_id, status FROM executions
         WHERE run_id=$1 AND run_shard=$2 AND id=$3 AND (SELECT valid FROM admission)"
    };
}

macro_rules! evaluator_result_metadata {
    () => {
        concat!(
            "json_build_object('id',t.id,'run_id',t.run_id,'run_shard',t.run_shard,'execution_id',t.execution_id,'attempt_id',t.attempt_id,'binding_id',t.binding_id,'evaluator_id',t.evaluator_id,'evaluator_ref',t.evaluator_ref,'publication_id',t.publication_id,'evaluator_version',t.evaluator_version,'evaluator_profile_id',t.evaluator_profile_id,'evaluator_profile_version',t.evaluator_profile_version,'evaluator_interface_version',t.evaluator_interface_version,'evaluator_runtime_version',t.evaluator_runtime_version,'dimension',t.dimension,'outcome',t.outcome,'judgment',t.judgment,'blocking',t.blocking,'measurement_kind',t.measurement_kind,'raw_boolean',t.raw_boolean,'raw_numeric',t.raw_numeric,'normalized_score',t.normalized_score,'normalization_policy_hash',t.normalization_policy_hash,'pass_threshold',t.pass_threshold,'weight',t.weight,'created_at',t.created_at,'evidence_state',",
            evidence_state!("e", "a"),
            ")"
        )
    };
}

macro_rules! visible_result_parents {
    () => {
        concat!(
            "admission AS (",
            exact_shard_admission!(),
            "),
             parent AS MATERIALIZED (",
            visible_execution!(),
            "),
             attempt AS MATERIALIZED (
                 SELECT a.id, a.status FROM parent e
                 JOIN execution_attempts a ON a.run_id=$1 AND a.run_shard=$2
                     AND a.id=$5 AND a.execution_id=e.id
             )"
        )
    };
}

/// Reads one exact result under the same visible parent chain as the page.
/// The result's size and metadata are evaluated in the same local snapshot.
pub(super) const EVALUATOR_RESULT_DETAIL: &str = concat!(
    "WITH ",
    visible_result_parents!(),
    ", detail AS MATERIALIZED (
        SELECT ",
    evaluator_result_metadata!(),
    "::text AS body
        FROM evaluator_results t
        JOIN parent e ON e.id=t.execution_id
        JOIN attempt a ON a.id=t.attempt_id
        LEFT JOIN execution_aggregates g ON g.run_id=$1 AND g.run_shard=$2 AND g.execution_id=e.id
        WHERE t.run_id=$1 AND t.run_shard=$2 AND t.id=$6
    )
    SELECT admission.valid, EXISTS (SELECT 1 FROM parent), EXISTS (SELECT 1 FROM attempt),
        body IS NOT NULL, CASE WHEN octet_length(body)<=$7 THEN body END
    FROM admission LEFT JOIN detail ON true"
);

/// The same joins size and load only candidates belonging to the visible parent chain.
macro_rules! evaluator_result_page_rows {
    () => {
        " JOIN evaluator_results t ON t.run_id=$1 AND t.run_shard=$2 AND t.id=c.id
          JOIN parent e ON e.id=t.execution_id
          JOIN attempt a ON a.id=t.attempt_id
          LEFT JOIN execution_aggregates g ON g.run_id=$1 AND g.run_shard=$2 AND g.execution_id=e.id"
    };
}

/// Seeks within one attempt, sizes a bounded prefix, and transfers just the
/// admitted result metadata. The local route and parent checks share its snapshot.
pub(super) const EVALUATOR_RESULT_PAGE: &str = concat!(
    "WITH ",
    visible_result_parents!(),
    ", candidates AS MATERIALIZED (
        SELECT t.id FROM evaluator_results t
        WHERE t.run_id=$1 AND t.run_shard=$2 AND t.attempt_id=$5 AND t.execution_id=$3
            AND EXISTS (SELECT 1 FROM attempt)
            AND ($9::text IS NULL OR t.evaluator_ref=$9)
            AND t.id>=COALESCE($6, '00000000-0000-0000-0000-000000000000'::uuid)
            AND t.id IS DISTINCT FROM $6
        ORDER BY t.id LIMIT ($7::bigint + 1)
    ), sizes AS MATERIALIZED (
        SELECT t.id, octet_length(",
    evaluator_result_metadata!(),
    "::text) AS bytes
        FROM candidates c",
    evaluator_result_page_rows!(),
    "
    ), budget AS MATERIALIZED (
        SELECT id, row_number() OVER (ORDER BY id) AS ordinal,
            sum(bytes + 1) OVER (ORDER BY id) AS used FROM sizes
    ), selected AS MATERIALIZED (
        SELECT id FROM budget WHERE ordinal<=$7 AND used<=$8
    ), bodies AS MATERIALIZED (
        SELECT t.id, ",
    evaluator_result_metadata!(),
    "::text AS body
        FROM selected c",
    evaluator_result_page_rows!(),
    "
    )
    SELECT admission.valid, EXISTS (SELECT 1 FROM parent), EXISTS (SELECT 1 FROM attempt),
        budget.id, bodies.body
    FROM admission LEFT JOIN budget ON true LEFT JOIN bodies ON bodies.id=budget.id
    ORDER BY budget.id"
);

/// Projects one exact execution and its current authoritative outcome in the
/// same snapshot as local shard admission. Oversized bodies stay on the server.
pub(super) const EXECUTION_DETAIL: &str = concat!(
    "WITH admission AS (
        ", exact_shard_admission!(), "
    ), detail AS MATERIALIZED (
        SELECT json_build_object(
            'execution', ", execution_metadata!(), ",
            'outcome', CASE WHEN (", evidence_state!("t", "a"), ")='authoritative'
                THEN json_build_object(
                    'overall_status', g.overall_status, 'aggregate_score', g.aggregate_score
                )
            END
        )::text AS body
        FROM executions t
        LEFT JOIN execution_attempts a ON (a.run_id,a.run_shard,a.id)=(t.run_id,t.run_shard,t.current_attempt_id)
            AND a.run_shard=$2 AND a.execution_id=t.id
        LEFT JOIN execution_aggregates g ON (g.run_id,g.run_shard,g.execution_id)=(t.run_id,t.run_shard,t.id)
            AND g.run_shard=$2
        WHERE t.run_id=$1 AND t.run_shard=$2 AND t.id=$3 AND (SELECT valid FROM admission)
    )
    SELECT valid, body IS NOT NULL, CASE WHEN octet_length(body)<=$5 THEN body END
    FROM admission LEFT JOIN detail ON true"
);

/// Reads one visible attempt under its exact parent. The score join also matches
/// the attempt ID so an aggregate held by another retry cannot supply a score.
pub(super) const ATTEMPT_DETAIL: &str = concat!(
    "WITH admission AS (", exact_shard_admission!(), "),
    parent AS MATERIALIZED (", visible_execution!(), "),
    detail AS MATERIALIZED (
        SELECT json_build_object('attempt', ", attempt_metadata!("t"), ",
            'aggregate_score', g.aggregate_score)::text AS body
        FROM parent e
        JOIN execution_attempts t ON t.run_id=$1 AND t.run_shard=$2 AND t.id=$5 AND t.execution_id=e.id
        LEFT JOIN execution_aggregates g ON g.run_id=$1 AND g.run_shard=$2
            AND g.execution_id=e.id AND g.attempt_id=t.id
    )
    SELECT admission.valid, EXISTS (SELECT 1 FROM parent), body IS NOT NULL,
        CASE WHEN octet_length(body)<=$6 THEN body END
    FROM admission LEFT JOIN detail ON true"
);

/// Pages visible attempts by number using the execution's unique attempt index.
/// Only one bounded prefix plus lookahead is projected in the local snapshot.
pub(super) const ATTEMPT_PAGE: &str = concat!(
    "WITH admission AS (",
    exact_shard_admission!(),
    "), parent AS MATERIALIZED (",
    visible_execution!(),
    "), encoded AS MATERIALIZED (
        SELECT page.attempt_no, page.body
        FROM parent e
        LEFT JOIN execution_aggregates g ON g.run_id=$1 AND g.run_shard=$2 AND g.execution_id=e.id
        CROSS JOIN LATERAL (
            SELECT t.attempt_no, ",
    attempt_metadata!("t"),
    "::text AS body
            FROM execution_attempts t
            WHERE t.run_id=$1 AND t.run_shard=$2 AND t.execution_id=e.id AND t.attempt_no>$5
            ORDER BY t.attempt_no LIMIT ($6::bigint + 1)
        ) page
    ), budget AS (
        SELECT attempt_no, body,
            row_number() OVER (ORDER BY attempt_no) AS ordinal,
            sum(octet_length(body) + 1) OVER (ORDER BY attempt_no) AS used
        FROM encoded
    )
    SELECT admission.valid, EXISTS (SELECT 1 FROM parent), attempt_no,
        CASE WHEN ordinal<=$6 AND used<=$7 THEN body END
    FROM admission LEFT JOIN budget ON true
    ORDER BY attempt_no"
);

pub(super) struct Projection {
    pub table: &'static str,
    pub key: &'static str,
    pub joins: &'static str,
    pub body: &'static str,
}

pub(super) fn projection(collection: ExportCollection) -> Projection {
    match collection {
        ExportCollection::Executions => Projection {
            table: "executions",
            key: "id",
            joins: "",
            body: concat!(
                "json_build_object('type','execution_metadata','data',",
                execution_metadata!(),
                ")::text"
            ),
        },
        ExportCollection::Attempts => Projection {
            table: "execution_attempts",
            key: "id",
            joins: " LEFT JOIN executions e ON (e.run_id,e.run_shard,e.id)=(t.run_id,t.run_shard,t.execution_id) AND e.run_shard=ANY($2::smallint[]) LEFT JOIN execution_attempts a ON (a.run_id,a.run_shard,a.id)=(t.run_id,t.run_shard,t.id) AND a.run_shard=ANY($2::smallint[]) LEFT JOIN execution_aggregates g ON (g.run_id,g.run_shard,g.execution_id)=(t.run_id,t.run_shard,t.execution_id) AND g.run_shard=ANY($2::smallint[])",
            body: concat!(
                "json_build_object('type','attempt_metadata','data',",
                attempt_metadata!("a"),
                ")::text"
            ),
        },
        ExportCollection::Aggregates => Projection {
            table: "execution_aggregates",
            key: "execution_id",
            joins: " LEFT JOIN executions e ON (e.run_id,e.run_shard,e.id)=(t.run_id,t.run_shard,t.execution_id) AND e.run_shard=ANY($2::smallint[]) LEFT JOIN execution_attempts a ON (a.run_id,a.run_shard,a.id)=(t.run_id,t.run_shard,t.attempt_id) AND a.run_shard=ANY($2::smallint[]) LEFT JOIN execution_aggregates g ON (g.run_id,g.run_shard,g.execution_id)=(t.run_id,t.run_shard,t.execution_id) AND g.run_shard=ANY($2::smallint[])",
            body: concat!(
                "json_build_object('type','aggregate_metadata','data',json_build_object('run_id',t.run_id,'run_shard',t.run_shard,'execution_id',t.execution_id,'attempt_id',t.attempt_id,'overall_status',t.overall_status,'aggregate_score',t.aggregate_score,'evaluator_result_count',t.evaluator_result_count,'created_at',t.created_at,'updated_at',t.updated_at,'authoritative',COALESCE((",
                evidence_state!("e", "a"),
                ")='authoritative',false)))::text"
            ),
        },
        ExportCollection::EvaluatorResults => Projection {
            table: "evaluator_results",
            key: "id",
            joins: " LEFT JOIN executions e ON (e.run_id,e.run_shard,e.id)=(t.run_id,t.run_shard,t.execution_id) AND e.run_shard=ANY($2::smallint[]) LEFT JOIN execution_attempts a ON (a.run_id,a.run_shard,a.id)=(t.run_id,t.run_shard,t.attempt_id) AND a.run_shard=ANY($2::smallint[]) LEFT JOIN execution_aggregates g ON (g.run_id,g.run_shard,g.execution_id)=(t.run_id,t.run_shard,t.execution_id) AND g.run_shard=ANY($2::smallint[])",
            body: concat!(
                "json_build_object('type','evaluator_result_metadata','data',",
                evaluator_result_metadata!(),
                ")::text"
            ),
        },
        ExportCollection::ExecutionContent => Projection {
            table: "executions",
            key: "id",
            joins: "",
            body: "json_build_object('type','execution_content','data',json_build_object('id',t.id,'run_id',t.run_id,'run_shard',t.run_shard,'tags',t.tags,'input_payload',t.input_payload,'expected_output',t.expected_output,'case_metadata',t.case_metadata,'last_error_message',t.last_error_message))::text",
        },
        ExportCollection::AttemptContent => Projection {
            table: "execution_attempts",
            key: "id",
            joins: "",
            body: "json_build_object('type','attempt_content','data',json_build_object('id',t.id,'run_id',t.run_id,'run_shard',t.run_shard,'execution_id',t.execution_id,'token_usage',t.token_usage,'outcome_summary',t.outcome_summary,'error_message',t.error_message))::text",
        },
        ExportCollection::AggregateContent => Projection {
            table: "execution_aggregates",
            key: "execution_id",
            joins: "",
            body: "json_build_object('type','aggregate_content','data',json_build_object('run_id',t.run_id,'run_shard',t.run_shard,'execution_id',t.execution_id,'attempt_id',t.attempt_id,'dimension_scores',t.dimension_scores,'blocking_failures',t.blocking_failures,'summary',t.summary))::text",
        },
        ExportCollection::EvaluatorResultContent => Projection {
            table: "evaluator_results",
            key: "id",
            joins: "",
            body: "json_build_object('type','evaluator_result_content','data',json_build_object('id',t.id,'run_id',t.run_id,'run_shard',t.run_shard,'execution_id',t.execution_id,'attempt_id',t.attempt_id,'publication_id',t.publication_id,'raw_ordinal',t.raw_ordinal,'raw_unit',t.raw_unit,'error_code',t.error_code,'error_message',t.error_message,'abstention_category',t.abstention_category,'abstention_reason',t.abstention_reason,'raw_evaluator_output',t.raw_evaluator_output))::text",
        },
        ExportCollection::Diagnostics => Projection {
            table: "evaluator_diagnostics",
            key: "id",
            joins: "",
            body: "json_build_object('type','export_diagnostic','data',json_build_object('id',t.id,'run_id',t.run_id,'run_shard',t.run_shard,'evaluator_result_id',t.evaluator_result_id,'diagnostic_index',t.diagnostic_index,'severity',t.severity,'category',t.category,'reason',t.reason,'evidence',t.evidence,'tags',t.tags,'created_at',t.created_at))::text",
        },
    }
}

/// Exact effective SELECT allowlists, including authority joins and routing.
pub(super) fn readable_columns(sensitive: bool) -> serde_json::Value {
    if sensitive {
        serde_json::json!({"executions": ["case_id", "case_metadata", "chunk_id", "completed_at", "created_at", "current_attempt_id", "current_attempt_no", "evaluation_profile_id", "evaluation_profile_version", "expected_evaluator_count", "expected_output", "id", "input_payload", "last_attempt_completed_at", "last_error_message", "retry_after", "retry_count", "run_id", "run_shard", "started_at", "status", "tags", "task_type", "updated_at"], "execution_attempts": ["agent_latency_ms", "attempt_no", "completed_at", "created_at", "error_message", "evaluator_latency_ms", "execution_id", "id", "outcome_summary", "run_id", "run_shard", "started_at", "status", "token_usage", "total_latency_ms", "updated_at"], "execution_aggregates": ["aggregate_score", "attempt_id", "blocking_failures", "created_at", "dimension_scores", "evaluator_result_count", "execution_id", "overall_status", "run_id", "run_shard", "summary", "updated_at"], "evaluator_results": ["abstention_category", "abstention_reason", "attempt_id", "binding_id", "blocking", "created_at", "dimension", "error_code", "error_message", "evaluator_id", "evaluator_interface_version", "evaluator_profile_id", "evaluator_profile_version", "evaluator_ref", "evaluator_runtime_version", "evaluator_version", "execution_id", "id", "judgment", "measurement_kind", "normalization_policy_hash", "normalized_score", "outcome", "pass_threshold", "publication_id", "raw_boolean", "raw_evaluator_output", "raw_numeric", "raw_ordinal", "raw_unit", "run_id", "run_shard", "weight"], "evaluator_diagnostics": ["category", "created_at", "diagnostic_index", "evaluator_result_id", "evidence", "id", "reason", "run_id", "run_shard", "severity", "tags"], "runs": ["id"], "shard_placements": ["database_alias", "run_id", "run_shard"], "local_shard_admissions":["run_id","run_shard","database_alias","state"],"database_placements": ["alias", "role", "status"]})
    } else {
        serde_json::json!({"executions": ["case_id", "chunk_id", "completed_at", "created_at", "current_attempt_id", "current_attempt_no", "evaluation_profile_id", "evaluation_profile_version", "expected_evaluator_count", "id", "last_attempt_completed_at", "retry_after", "retry_count", "run_id", "run_shard", "started_at", "status", "task_type", "updated_at"], "execution_attempts": ["agent_latency_ms", "attempt_no", "completed_at", "created_at", "evaluator_latency_ms", "execution_id", "id", "run_id", "run_shard", "started_at", "status", "total_latency_ms", "updated_at"], "execution_aggregates": ["aggregate_score", "attempt_id", "created_at", "evaluator_result_count", "execution_id", "overall_status", "run_id", "run_shard", "updated_at"], "evaluator_results": ["attempt_id", "binding_id", "blocking", "created_at", "dimension", "evaluator_id", "evaluator_interface_version", "evaluator_profile_id", "evaluator_profile_version", "evaluator_ref", "evaluator_runtime_version", "evaluator_version", "execution_id", "id", "judgment", "measurement_kind", "normalization_policy_hash", "normalized_score", "outcome", "pass_threshold", "publication_id", "raw_boolean", "raw_numeric", "run_id", "run_shard", "weight"], "runs": ["id"], "shard_placements": ["database_alias", "run_id", "run_shard"], "local_shard_admissions":["run_id","run_shard","database_alias","state"],"database_placements": ["alias", "role", "status"]})
    }
}
