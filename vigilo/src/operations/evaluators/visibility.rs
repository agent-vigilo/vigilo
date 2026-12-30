//! Reversible removal of a single registry version. Publication identity and
//! stored bytes stay pinned. The database serializes visibility changes with
//! lifecycle updates and records each change in the same transaction.
//! History uses the current caller's evaluator and audit policies on every page.

use chrono::{
    DateTime,
    Utc,
};
use serde::{
    Deserialize,
    Serialize,
};
use sqlx::types::Json;

use super::{
    Error,
    EvaluatorClient,
    EvaluatorId,
    State,
    Uuid,
    bounded,
    db,
};

/// One committed visibility change. Standalone operators are attributed to
/// their database login. Caller-bound operations also record tenant and actor.
#[derive(Debug, Serialize, Deserialize)]
pub struct VisibilityEvent {
    pub evaluator_id: Uuid,
    pub revision: i64,
    pub previous_state: State,
    pub resulting_state: State,
    pub tenant_id: Option<Uuid>,
    pub actor_id: Option<Uuid>,
    pub database_user: String,
    pub changed_at: DateTime<Utc>,
    pub reason: String,
}

/// Newest changes first. Pass the opaque next cursor to the same caller and version.
#[derive(Debug, Serialize)]
pub struct VisibilityPage {
    pub items: Vec<VisibilityEvent>,
    pub next: Option<String>,
}

impl EvaluatorClient {
    pub(super) fn check_namespace(&self, id: &EvaluatorId) -> Result<(), Error> {
        if id.namespace() != self.namespace {
            return Err(Error::InvalidInput(
                "evaluator is outside the bound namespace",
            ));
        }
        Ok(())
    }

    /// Unhide a removed version in its previous state. Compromised versions
    /// always return disabled. The reason must contain 1–4096 bytes of text.
    pub async fn restore(&self, id: &EvaluatorId, reason: &str) -> Result<(), Error> {
        self.check_namespace(id)?;
        self.change_visibility(id, true, reason).await
    }

    pub(super) async fn change_visibility(
        &self,
        id: &EvaluatorId,
        restore: bool,
        reason: &str,
    ) -> Result<(), Error> {
        if reason.len() > 4096 || reason.trim().is_empty() || reason.contains('\0') {
            return Err(Error::InvalidInput(
                "visibility changes require a nonblank reason of at most 4096 bytes",
            ));
        }
        bounded(async {
            let mut tx =
                db::Connection::transaction(self.database.pool().await?, self.caller).await?;
            sqlx::query("SELECT set_config('vigilo.visibility_reason',$1,true)")
                .bind(reason)
                .execute(&mut *tx)
                .await?;
            // The predicate is rechecked after any competing row lock. A repeated
            // request can never toggle visibility back or append a second event.
            let changed = sqlx::query(
                "UPDATE evaluators SET visibility_revision=visibility_revision+1,
                     state='removed',updated_at=clock_timestamp()
                 WHERE registry_ref=vigilo_evaluator_reference($1,$2,$3) AND (state='removed')=$4",
            )
            .bind(id.namespace())
            .bind(id.name())
            .bind(id.version())
            .bind(restore)
            .execute(&mut *tx)
            .await?;
            if changed.rows_affected() != 1 {
                return Err(Error::Conflict("evaluator visibility change unavailable").into());
            }
            tx.finish().await?;
            Ok(())
        })
        .await
    }

    /// Read up to 100 events under the current registry and audit policies.
    /// Retaining an old cursor or having authored an event grants no access.
    pub async fn visibility_history(
        &self,
        id: &EvaluatorId,
        limit: u16,
        cursor: Option<&str>,
    ) -> Result<VisibilityPage, Error> {
        self.check_namespace(id)?;
        if !(1..=100).contains(&limit) {
            return Err(Error::InvalidInput(
                "visibility history limit must be 1–100",
            ));
        }
        let caller = self.caller.map(|c| (c.tenant_id(), c.actor_id()));
        let scope = blake3::hash(
            &serde_json::to_vec(&("evaluator-visibility", caller, id.to_string()))
                .expect("strings serialize"),
        )
        .to_hex();
        let before = if let Some(value) = cursor {
            let invalid = Error::InvalidInput("invalid evaluator visibility cursor");
            if value.len() > 96 {
                return Err(invalid);
            }
            let Some((digest, revision)) = value.split_once('.') else {
                return Err(invalid);
            };
            if digest != scope.as_str() {
                return Err(invalid);
            }
            Some(
                revision
                    .parse::<i64>()
                    .ok()
                    .filter(|n| *n > 0 && n.to_string() == revision)
                    .ok_or(invalid)?,
            )
        } else {
            None
        };
        bounded(async {
            if self.caller.is_some() {
                db::validate_table(self.database.pool().await?, "evaluator_visibility_events")
                    .await?;
            }
            let mut c = self.connection().await?;
            let rows: Vec<Json<VisibilityEvent>> = sqlx::query_scalar(
                "SELECT to_jsonb(v) FROM evaluators e
                 JOIN evaluator_visibility_events v ON v.evaluator_id=e.id
                 WHERE e.registry_ref=vigilo_evaluator_reference($1,$2,$3)
                   AND v.revision <= COALESCE($4::bigint-1,9223372036854775807)
                 ORDER BY v.revision DESC LIMIT $5",
            )
            .bind(id.namespace())
            .bind(id.name())
            .bind(id.version())
            .bind(before)
            .bind(i64::from(limit) + 1)
            .fetch_all(&mut *c)
            .await?;
            c.finish().await?;
            let mut items: Vec<_> = rows.into_iter().map(|v| v.0).collect();
            let next = if items.len() > usize::from(limit) {
                items.pop();
                items.last().map(|v| format!("{scope}.{}", v.revision))
            } else {
                None
            };
            Ok(VisibilityPage { items, next })
        })
        .await
    }
}
