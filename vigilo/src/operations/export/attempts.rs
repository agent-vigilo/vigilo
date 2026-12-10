//! Bounded attempt history for a visible execution. A continuation holds only
//! the caller, execution, and last delivered attempt number. Every page resolves
//! placement again and checks local admission and row visibility.

use serde::{
    Deserialize,
    Serialize,
};
use uuid::Uuid;

use super::{
    AttemptMetadata,
    ExecutionRef,
    ExportClient,
    ExportLimits,
    encoded_size,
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

/// Opaque continuation for one caller's attempt history. Current access is
/// checked on every page, including when reusing a previously issued cursor.
#[derive(Clone, Debug, Serialize)]
#[serde(transparent)]
pub struct AttemptCursor(String);

impl AttemptCursor {
    /// Accepts a well-formed continuation of at most 1,024 bytes. The operation
    /// verifies its caller and execution before opening any connection.
    pub fn parse(token: &str) -> Result<Self, Error> {
        if token.len() > 1024 {
            return Err(Error::InvalidInput("attempt cursor exceeds 1024 bytes"));
        }
        let position = Self::position(token)?;
        if position.version != 1
            || !(0..RUN_SHARD_COUNT).contains(&position.reference.run_shard)
            || position.tenant_id.is_nil()
            || position.actor_id.is_nil()
            || position.after <= 0
        {
            return Err(Error::InvalidInput("invalid attempt cursor position"));
        }
        Ok(Self(token.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn position(token: &str) -> Result<AttemptPosition, Error> {
        serde_json::from_str(token).map_err(|_| Error::InvalidInput("invalid attempt cursor"))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AttemptPosition {
    version: u8,
    reference: ExecutionRef,
    tenant_id: Uuid,
    actor_id: Uuid,
    after: i32,
}

/// Visible attempts in ascending attempt number, with an optional continuation.
/// Encoded bytes include the attempt array framing and its separators.
#[derive(Debug, Serialize)]
pub struct AttemptPage {
    pub items: Vec<AttemptMetadata>,
    pub next: Option<AttemptCursor>,
    pub encoded_bytes: usize,
}

impl ExportClient {
    /// Reads one bounded page of attempts for an execution. Retry history stays
    /// in attempt order. Each page requires current access to the execution and
    /// its returned attempts. An absent or hidden execution returns
    /// [`Error::ExecutionNotFound`], and a visible execution can return an empty page.
    pub async fn list_attempts(
        &self,
        context: UserContext,
        reference: ExecutionRef,
        limits: ExportLimits,
        cursor: Option<&AttemptCursor>,
    ) -> Result<AttemptPage, Error> {
        let after = match cursor {
            Some(cursor) => {
                let position = AttemptCursor::position(cursor.as_str())?;
                if position.reference != reference
                    || position.tenant_id != context.tenant_id()
                    || position.actor_id != context.actor_id()
                {
                    return Err(Error::InvalidInput(
                        "attempt cursor does not match this read",
                    ));
                }
                position.after
            }
            None => 0,
        };
        let (alias, pool) = execution_route(&self.client, context, reference).await?;
        let mut tx = scope::begin_read(&pool, context, reference.run_id)
            .await
            .map_err(|error| Error::Dependency(error.into()))?;
        let rows: Vec<(bool, bool, Option<i32>, Option<String>)> =
            sqlx::query_as(sql::ATTEMPT_PAGE)
                .bind(reference.run_id)
                .bind(reference.run_shard)
                .bind(reference.execution_id)
                .bind(alias)
                .bind(after)
                .bind(i64::from(limits.rows()))
                .bind(i64::from(limits.bytes()) - 1)
                .fetch_all(&mut *tx)
                .await
                .map_err(|error| Error::Dependency(error.into()))?;
        tx.commit()
            .await
            .map_err(|error| Error::Dependency(error.into()))?;

        let mut page = AttemptPage {
            items: Vec::new(),
            next: None,
            encoded_bytes: 2,
        };
        for (admitted, found, attempt_no, body) in rows {
            check_execution_access(reference, admitted, found)?;
            if attempt_no.is_none() {
                break;
            }
            if let Some(body) = body {
                let item =
                    serde_json::from_str(&body).map_err(|error| Error::Dependency(error.into()))?;
                let compact =
                    encoded_size(&item).map_err(|error| Error::Dependency(error.into()))?;
                let cost = body.len().max(compact) + usize::from(!page.items.is_empty());
                if page.encoded_bytes + cost <= limits.bytes() as usize {
                    page.items.push(item);
                    page.encoded_bytes += cost;
                    continue;
                }
            }
            let last = page.items.last().ok_or(Error::InvalidInput(
                "attempt record exceeds page byte budget",
            ))?;
            let position = AttemptPosition {
                version: 1,
                reference,
                tenant_id: context.tenant_id(),
                actor_id: context.actor_id(),
                after: last.attempt_no,
            };
            let token = serde_json::to_string(&position)
                .map_err(|error| Error::Dependency(error.into()))?;
            page.next = Some(AttemptCursor(token));
            break;
        }
        Ok(page)
    }
}
