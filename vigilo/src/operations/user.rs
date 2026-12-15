//! Restricted status and results-summary reads with shared pools and transaction-owned identity.
//!
//! The embedding host supplies credentials and identities. Pools are bound to a
//! fixed database role, reused across callers, and never fall back to standalone
//! credentials or environment lookup. Local policy installation is checked when
//! connections open; policy administration remains outside these operations.
use std::{
    collections::BTreeMap,
    sync::Arc,
};

use sqlx::{
    PgPool,
    postgres::{
        PgConnectOptions,
        PgPoolOptions,
    },
};
use uuid::Uuid;

use super::{
    Config,
    Error,
    RunStatus,
    ScorecardRead,
};
pub use crate::db::scope::UserContext;
use crate::db::{
    scope,
    tables::runs,
    workflows::{
        run_creation,
        run_results,
        run_shard_summary,
        run_status,
    },
};

mod list_runs;
pub use list_runs::{
    ListRunsRequest,
    RunListItem,
    RunPage,
};

/// Fixed credential bindings supplied by the trusted embedding host.
#[derive(Clone)]
pub struct UserConfig {
    pub control: Config,
    /// Expected login role on every bound database; never selected by a request.
    pub database_role: String,
    /// Execution placement alias to connection string. No environment fallback.
    pub execution_databases: BTreeMap<String, String>,
}

/// Shared restricted-operation pools. This does not authenticate requests or
/// install authorization policy. Each connection must satisfy the role/policy guard.
#[derive(Clone)]
pub struct UserClient {
    pub(super) control: PgPool,
    pub(super) control_alias: String,
    pub(super) execution: Arc<BTreeMap<String, PgPool>>,
}
type ReadRoute = (i16, String, Option<String>, Option<String>);

impl UserClient {
    pub(super) fn from_fixed_pools(
        control: PgPool,
        control_alias: String,
        execution: BTreeMap<String, PgPool>,
    ) -> Self {
        Self {
            control,
            control_alias,
            execution: Arc::new(execution),
        }
    }

    /// Creates lazy fixed-role pools inside the host's Tokio runtime. Deployment
    /// validation occurs before the first protected query on each connection.
    pub fn new(config: UserConfig) -> Result<Self, Error> {
        Self::configured(config, None, BTreeMap::new())
    }

    pub(super) fn new_export(
        config: UserConfig,
        domain: super::export::Domain,
        functions: BTreeMap<String, Vec<String>>,
    ) -> Result<Self, Error> {
        Self::configured(config, Some(domain), functions)
    }

    /// Copies export trust per fixed alias into connection guards. Ordinary
    /// status/summary construction supplies no export trust and keeps its guards.
    fn configured(
        config: UserConfig,
        export: Option<super::export::Domain>,
        functions: BTreeMap<String, Vec<String>>,
    ) -> Result<Self, Error> {
        // Reuse the standalone configuration validation without opening its pools.
        super::Client::new(config.control.clone())?;
        if config.database_role.trim().is_empty()
            || config.database_role.trim() != config.database_role
            || config.control.control_database_alias.trim() != config.control.control_database_alias
            || config.execution_databases.len() > 128
            || config
                .execution_databases
                .contains_key(&config.control.control_database_alias)
        {
            return Err(Error::InvalidConfiguration(
                "invalid fixed database bindings",
            ));
        }
        if functions.iter().any(|(alias, functions)| {
            (alias != &config.control.control_database_alias
                && !config.execution_databases.contains_key(alias))
                || functions.len() > 64
                || functions.iter().any(|f| {
                    f.is_empty()
                        || f.len() > 1024
                        || f.trim() != f
                        || f.chars().any(char::is_control)
                })
                || functions
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    != functions.len()
        }) {
            return Err(Error::InvalidConfiguration(
                "invalid trusted policy function bindings",
            ));
        }
        let pool = |alias: &str, uri: &str| -> Result<PgPool, Error> {
            let options: PgConnectOptions = uri
                .parse()
                .map_err(|_| Error::InvalidConfiguration("invalid PostgreSQL connection string"))?;
            let role = config.database_role.clone();
            let functions = Arc::new(functions.get(alias).cloned().unwrap_or_default());
            Ok(PgPoolOptions::new()
                .max_connections(config.control.max_connections)
                .acquire_timeout(config.control.acquire_timeout)
                .after_connect(move |connection, _| {
                    let role = role.clone();
                    let functions = functions.clone();
                    Box::pin(async move {
                        scope::validate_connection(connection, &role).await?;
                        if let Some(domain) = export {
                            super::export::validate_connection(connection, domain, &functions)
                                .await?;
                        }
                        Ok(())
                    })
                })
                .connect_lazy_with(options))
        };
        let control = pool(
            &config.control.control_database_alias,
            &config.control.database_url,
        )?;
        let mut execution = BTreeMap::new();
        for (alias, uri) in &config.execution_databases {
            if alias.is_empty() || alias.trim() != alias {
                return Err(Error::InvalidConfiguration("invalid placement alias"));
            }
            execution.insert(alias.clone(), pool(alias, uri)?);
        }
        Ok(Self {
            control,
            control_alias: config.control.control_database_alias,
            execution: Arc::new(execution),
        })
    }

    /// Reads one run with current caller context. The host authorizes this bounded
    /// operation; database policies enforce the configured row restrictions.
    pub async fn run_status(&self, context: UserContext, run_id: Uuid) -> Result<RunStatus, Error> {
        self.read(context, run_id)
            .await
            .map_err(|error| match error.downcast::<Error>() {
                Ok(error) => error,
                Err(error) => Error::Dependency(error),
            })
    }

    async fn read(&self, context: UserContext, run_id: Uuid) -> anyhow::Result<RunStatus> {
        let mut tx = scope::begin(&self.control, context, run_id).await?;
        let run = runs::select_run_by_id(&mut *tx, run_id)
            .await?
            .ok_or(Error::NotFound(run_id))?;
        if run.status == run_creation::RUN_STATUS_CREATING
            || (run.status == "failed" && run.started_at.is_none() && run.dispatched_at.is_none())
        {
            let creation = run_creation::select_creation_progress(&mut *tx, run_id).await?;
            tx.commit().await?;
            let mut projection = run_status::RunStatusProjection::from_control_run(run);
            projection.creation_progress = Some(creation);
            return Ok(RunStatus::from(&projection));
        }
        let routes = Self::read_routes(&mut tx, run_id).await?;
        tx.commit().await?;
        let summaries = self.read_summaries(context, run_id, &routes).await?;
        let mut projection = run_status::RunStatusProjection::from_control_run(run);
        projection.execution_route_count = routes.len();
        projection.shard_summary_count = summaries.len();
        if !summaries.is_empty() {
            projection.live_progress = run_status::combine_run_shard_progress(&summaries);
        }
        Ok(RunStatus::from(&projection))
    }
    /// Reads only the published scorecard under current caller authority on the
    /// control database. An invisible or unknown run returns [Error::NotFound].
    /// The byte budget applies to the database JSON encoding and must be between
    /// 1 byte and 16 MiB. No execution placements or summaries are read.
    pub async fn run_scorecard(
        &self,
        context: UserContext,
        run_id: Uuid,
        max_bytes: u32,
    ) -> Result<ScorecardRead, Error> {
        if !(1..=16 * 1024 * 1024).contains(&max_bytes) {
            return Err(Error::InvalidInput("invalid scorecard byte budget"));
        }
        let mut tx = scope::begin_read(&self.control, context, run_id)
            .await
            .map_err(|error| Error::Dependency(error.into()))?;
        let (published, document) =
            run_results::select_bounded_run_scorecard(&mut *tx, run_id, max_bytes as i32)
                .await
                .map_err(Error::Dependency)?
                .ok_or(Error::NotFound(run_id))?;
        tx.commit()
            .await
            .map_err(|error| Error::Dependency(error.into()))?;
        match (published, document) {
            (_, Some(document)) => Ok(ScorecardRead::Published(document)),
            (true, None) => Ok(ScorecardRead::TooLarge),
            (false, None) => Ok(ScorecardRead::Absent),
        }
    }

    /// Summary inspection rechecks current caller authority; no cached status or
    /// system resource handle can bypass these protected reads.
    pub async fn run_results(
        &self,
        context: UserContext,
        run_id: Uuid,
    ) -> Result<super::RunResults, Error> {
        self.read_results(context, run_id)
            .await
            .map_err(|error| match error.downcast::<Error>() {
                Ok(error) => error,
                Err(error) => Error::Dependency(error),
            })
    }

    async fn read_results(
        &self,
        context: UserContext,
        run_id: Uuid,
    ) -> anyhow::Result<super::RunResults> {
        let mut tx = scope::begin(&self.control, context, run_id).await?;
        let run = runs::select_run_by_id(&mut *tx, run_id)
            .await?
            .ok_or(Error::NotFound(run_id))?;
        let routes = Self::read_routes(&mut tx, run_id).await?;
        let scorecard = run_results::select_run_scorecard(&mut *tx, run_id).await?;
        tx.commit().await?;
        let summaries = self.read_summaries(context, run_id, &routes).await?;
        let projection =
            crate::db::workflows::run_results::project_results(routes.len(), summaries);
        Ok(super::RunResults::from_projection(
            &run, projection, scorecard,
        ))
    }

    async fn read_routes(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        run_id: Uuid,
    ) -> anyhow::Result<Vec<ReadRoute>> {
        Ok(sqlx::query_as("SELECT s.run_shard,s.database_alias,d.role,d.status FROM shard_placements s LEFT JOIN database_placements d ON d.alias=s.database_alias WHERE s.run_id=$1 ORDER BY s.run_shard")
            .bind(run_id).fetch_all(&mut **tx).await?)
    }

    /// Commit control reads before remote I/O. The exact fixed pool and current
    /// caller context are reused once per physical placement, never per shard.
    async fn read_summaries(
        &self,
        context: UserContext,
        run_id: Uuid,
        routes: &[ReadRoute],
    ) -> anyhow::Result<Vec<run_shard_summary::RunShardSummary>> {
        let mut grouped: BTreeMap<String, Vec<i16>> = BTreeMap::new();
        for (shard, alias, role, status) in routes {
            anyhow::ensure!(
                matches!(role.as_deref(), Some("shard" | "control_and_shard"))
                    && matches!(status.as_deref(), Some("active" | "draining")),
                "execution placement is unavailable"
            );
            grouped.entry(alias.clone()).or_default().push(*shard);
        }
        let mut summaries = Vec::with_capacity(routes.len());
        for (alias, shards) in grouped {
            let pool = if alias == self.control_alias {
                &self.control
            } else {
                self.execution
                    .get(&alias)
                    .ok_or(Error::InvalidConfiguration(
                        "execution placement has no credential binding",
                    ))?
            };
            let mut tx = scope::begin(pool, context, run_id).await?;
            summaries.extend(
                run_shard_summary::select_run_shard_summaries(&mut *tx, run_id, &shards).await?,
            );
            tx.commit().await?;
        }
        Ok(summaries)
    }
}

#[cfg(test)]
#[path = "user_postgres_tests.rs"]
mod postgres_tests;
