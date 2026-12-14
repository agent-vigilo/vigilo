//! Bounded evaluator result reads for one visible attempt. Each read resolves
//! current placement and checks the whole parent chain in the data snapshot.
//! A cursor carries the caller, parent reference, evaluator filter digest and last result ID.

use serde::{
    Deserialize,
    Serialize,
};
use uuid::Uuid;

use super::{
    EvaluatorResultMetadata,
    ExecutionRef,
    ExportClient,
    ExportLimits,
    MAX_EXPORT_BYTES,
    append_page_record,
    decode_bounded_detail,
    reader::{
        check_execution_access,
        execution_route,
    },
    sql,
};
use crate::{
    db::scope,
    models::run_chunk::RUN_SHARD_COUNT,
    operations::{
        Error,
        UserContext,
    },
};

/// Opaque continuation for one caller's evaluator results on one attempt.
#[derive(Clone, Debug, Serialize)]
#[serde(transparent)]
pub struct EvaluatorResultCursor(String);

impl EvaluatorResultCursor {
    /// Parses a continuation of at most 1,024 bytes. The operation verifies its
    /// caller and complete parent reference before opening any connection.
    pub fn parse(token: &str) -> Result<Self, Error> {
        if token.len() > 1024 {
            return Err(Error::InvalidInput(
                "evaluator result cursor exceeds 1024 bytes",
            ));
        }
        let position = Self::position(token)?;
        if position.version != 1
            || !(0..RUN_SHARD_COUNT).contains(&position.reference.run_shard)
            || position.tenant_id.is_nil()
            || position.actor_id.is_nil()
        {
            return Err(Error::InvalidInput(
                "invalid evaluator result cursor position",
            ));
        }
        Ok(Self(token.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn position(token: &str) -> Result<EvaluatorResultPosition, Error> {
        serde_json::from_str(token)
            .map_err(|_| Error::InvalidInput("invalid evaluator result cursor"))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EvaluatorResultPosition {
    version: u8,
    reference: ExecutionRef,
    attempt_id: Uuid,
    tenant_id: Uuid,
    actor_id: Uuid,
    filter: Option<String>,
    after: Uuid,
}

/// Visible result metadata in ascending result ID order, with a continuation
/// when another record is available. Encoded bytes include the array framing.
#[derive(Debug, Serialize)]
pub struct EvaluatorResultPage {
    pub items: Vec<EvaluatorResultMetadata>,
    pub next: Option<EvaluatorResultCursor>,
    pub encoded_bytes: usize,
}

/// Keep even a 4 KiB identifier within the cursor budget. The query always
/// compares the exact text, never the digest or the current registry state.
fn filter_digest(value: &str) -> Result<String, Error> {
    let id = crate::operations::evaluators::EvaluatorId::parse(value)?;
    if id.to_string() != value
        || [id.namespace(), id.name(), id.version()]
            .iter()
            .any(|part| {
                part.contains(['/', ':'])
                    || part.chars().any(|c| c.is_whitespace() || c.is_control())
            })
    {
        return Err(Error::InvalidInput("expected <namespace>/<name>:<version>"));
    }
    Ok(blake3::hash(value.as_bytes()).to_hex().to_string())
}

impl ExportClient {
    /// Reads one result under its exact execution and attempt. The byte budget
    /// is 1 byte through 16 MiB. Missing or invisible records return the
    /// corresponding execution, attempt, or evaluator result not-found error.
    pub async fn read_evaluator_result(
        &self,
        context: UserContext,
        reference: ExecutionRef,
        attempt_id: Uuid,
        result_id: Uuid,
        max_bytes: u32,
    ) -> Result<EvaluatorResultMetadata, Error> {
        if !(1..=MAX_EXPORT_BYTES).contains(&max_bytes) {
            return Err(Error::InvalidInput("invalid evaluator result byte budget"));
        }
        let (alias, pool) = execution_route(&self.client, context, reference).await?;
        let mut tx = scope::begin_read(&pool, context, reference.run_id)
            .await
            .map_err(|error| Error::Dependency(error.into()))?;
        let (admitted, execution_found, attempt_found, result_found, body): (
            bool,
            bool,
            bool,
            bool,
            Option<String>,
        ) = sqlx::query_as(sql::EVALUATOR_RESULT_DETAIL)
            .bind(reference.run_id)
            .bind(reference.run_shard)
            .bind(reference.execution_id)
            .bind(alias)
            .bind(attempt_id)
            .bind(result_id)
            .bind(max_bytes as i32)
            .fetch_one(&mut *tx)
            .await
            .map_err(|error| Error::Dependency(error.into()))?;
        tx.commit()
            .await
            .map_err(|error| Error::Dependency(error.into()))?;
        check_execution_access(reference, admitted, execution_found)?;
        if !attempt_found {
            return Err(Error::AttemptNotFound(attempt_id));
        }
        if !result_found {
            return Err(Error::EvaluatorResultNotFound(result_id));
        }
        decode_bounded_detail(body, max_bytes, "evaluator result exceeds byte budget")
    }

    /// Lists one attempt's evaluator outcomes and scores within row and byte
    /// limits. Each page checks the run, execution, attempt and result policies.
    /// Pass an exact `<namespace>/<name>:<version>` or `None` for all evaluators.
    /// Keep the same filter when continuing. Filtering precedes both limits.
    /// A visible attempt can return an empty page. A missing or hidden execution
    /// or attempt returns [`Error::ExecutionNotFound`] or [`Error::AttemptNotFound`].
    pub async fn list_evaluator_results(
        &self,
        context: UserContext,
        reference: ExecutionRef,
        attempt_id: Uuid,
        evaluator: Option<&str>,
        limits: ExportLimits,
        cursor: Option<&EvaluatorResultCursor>,
    ) -> Result<EvaluatorResultPage, Error> {
        let filter = evaluator.map(filter_digest).transpose()?;
        let after = match cursor {
            Some(cursor) => {
                let position = EvaluatorResultCursor::position(cursor.as_str())?;
                if position.reference != reference
                    || position.attempt_id != attempt_id
                    || position.filter != filter
                    || position.tenant_id != context.tenant_id()
                    || position.actor_id != context.actor_id()
                {
                    return Err(Error::InvalidInput(
                        "evaluator result cursor does not match this read",
                    ));
                }
                Some(position.after)
            }
            None => None,
        };
        let (alias, pool) = execution_route(&self.client, context, reference).await?;
        let mut tx = scope::begin_read(&pool, context, reference.run_id)
            .await
            .map_err(|error| Error::Dependency(error.into()))?;
        type ResultRow = (bool, bool, bool, Option<Uuid>, Option<String>);
        let rows: Vec<ResultRow> = sqlx::query_as(sql::EVALUATOR_RESULT_PAGE)
            .bind(reference.run_id)
            .bind(reference.run_shard)
            .bind(reference.execution_id)
            .bind(alias)
            .bind(attempt_id)
            .bind(after)
            .bind(i64::from(limits.rows()))
            .bind(i64::from(limits.bytes()) - 1)
            .bind(evaluator)
            .fetch_all(&mut *tx)
            .await
            .map_err(|error| Error::Dependency(error.into()))?;
        tx.commit()
            .await
            .map_err(|error| Error::Dependency(error.into()))?;

        let mut page = EvaluatorResultPage {
            items: Vec::new(),
            next: None,
            encoded_bytes: 2,
        };
        for (admitted, execution_found, attempt_found, result_id, body) in rows {
            check_execution_access(reference, admitted, execution_found)?;
            if !attempt_found {
                return Err(Error::AttemptNotFound(attempt_id));
            }
            if result_id.is_none() {
                break;
            }
            if append_page_record(body, &mut page.items, &mut page.encoded_bytes, limits)? {
                continue;
            }
            let last = page.items.last().ok_or(Error::InvalidInput(
                "evaluator result exceeds page byte budget",
            ))?;
            let position = EvaluatorResultPosition {
                version: 1,
                reference,
                attempt_id,
                tenant_id: context.tenant_id(),
                actor_id: context.actor_id(),
                filter,
                after: last.id,
            };
            let token = serde_json::to_string(&position)
                .map_err(|error| Error::Dependency(error.into()))?;
            page.next = Some(EvaluatorResultCursor(token));
            break;
        }
        Ok(page)
    }
}
