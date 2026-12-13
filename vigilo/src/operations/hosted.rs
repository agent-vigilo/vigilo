//! Validated hosting construction with fixed database authority and shared services.
//!
//! Composite startup validates all fixed bindings. Narrow construction opens
//! only its role’s pools and defers execution-placement connections to use.
//! Caller handles expose only scoped operations; scheduler and worker handles are
//! obtained separately by the trusted host. No CLI parsing, process signals,
//! tracing subscriber, credential environment lookup or policy installation occurs.
use std::{
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    ControlOutcome,
    DatabasePools,
    Error,
    ExecutionControl,
    RoleDatabaseBindings,
    RunClient,
    RunStatus,
    UserClient,
    UserContext,
    database_bindings::Authority,
};
pub use crate::{
    agent_client::limits::Limits as AgentHttpLimits,
    cli::commands::coordinator::CoordinatorRuntimeConfig as CoordinatorOptions,
    context::wasm::Config as WasmOptions,
    db::workflows::{
        run_creation::Config as CreationOptions,
        run_shard_summary::AggregationConfig as AggregationOptions,
    },
    mq::{
        BrokerTlsException,
        BrokerTlsProfile,
    },
};
use crate::{
    cli::commands::{
        coordinator,
        worker,
    },
    context::Context,
};

mod scheduled;
pub use scheduled::{
    AdmissionProgress,
    AggregationProgress,
    DispatchProgress,
    RunTarget,
    ShardTarget,
};

/// Broker settings are deployment input, never ordinary operation parameters.
/// None selects the standard topology explicitly; no environment namespace is read.
#[derive(Clone)]
pub struct BrokerConfig {
    pub uri: String,
    pub namespace: Option<String>,
    /// Algorithm policy for AMQPS.
    pub tls_profile: BrokerTlsProfile,
    /// PEM CA bundle to trust for AMQPS in place of platform roots.
    pub tls_ca_file: Option<PathBuf>,
    /// Explicit permission for a weaker TLS profile on this broker binding.
    pub tls_exception: Option<BrokerTlsException>,
}
impl BrokerConfig {
    pub fn new(uri: String) -> Self {
        Self {
            uri,
            namespace: None,
            tls_profile: BrokerTlsProfile::default(),
            tls_ca_file: None,
            tls_exception: None,
        }
    }
    fn config(&self) -> Result<crate::mq::Config, Error> {
        let invalid = || Error::InvalidConfiguration("invalid explicit broker configuration");
        let uri = reqwest::Url::parse(&self.uri).map_err(|_| invalid())?;
        if !matches!(uri.scheme(), "amqp" | "amqps")
            || uri.host_str().is_none()
            || uri.username().is_empty()
            || uri.password().is_none_or(str::is_empty)
            || uri.fragment().is_some()
        {
            return Err(invalid());
        }
        if self.namespace.as_ref().is_some_and(|s| {
            s.is_empty()
                || s.len() > 128
                || !s
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        }) {
            return Err(invalid());
        }
        crate::mq::Config::explicit(self.uri.clone(), self.namespace.as_deref())
            .with_tls(
                self.tls_profile,
                self.tls_ca_file.clone(),
                self.tls_exception.clone(),
                None,
            )
            .map_err(|_| invalid())
    }
}

/// Trusted runtime configuration. Resources are required: omission cannot select
/// standalone mode. Credentials intentionally have no Debug implementation.
pub struct HostedConfig {
    pub databases: DatabasePools,
    pub resources: Arc<dyn super::resources::Resolver>,
    /// Registry read authority for user-side preparation of cold cell artifacts.
    pub evaluator_registry: Option<super::evaluators::RegistryBinding>,
    pub broker: BrokerConfig,
    pub default_execution_alias: String,
    pub shard_assignment_policy: String,
    pub coordinator: CoordinatorOptions,
    pub wasm: WasmOptions,
    pub agent_http: AgentHttpLimits,
    /// Minimum TLS protection for agent and evaluator HTTP.
    pub agent_tls_minimum: crate::tls::Minimum,
    /// Operator PEM bundle that defines trust for agent and evaluator HTTPS.
    pub agent_tls_ca_file: Option<std::path::PathBuf>,
    /// Supplies HTTPS callback addresses and per-invocation completion credentials.
    pub callback_issuer: Option<Arc<dyn super::invocations::CallbackIssuer>>,
    /// Local development only; HTTPS remains required unless explicitly enabled.
    /// The exception accepts literal loopback addresses, never arbitrary HTTP hosts.
    pub agent_credentials_allow_http_loopback: bool,
    pub evaluator_http: crate::evaluator_http::transport::Limits,
    pub evaluator_http_concurrency: usize,
    pub policy_max_age_seconds: u64,
    pub worker_max_inflight_chunks: u16,
    pub worker_host: Option<String>,
}
impl HostedConfig {
    pub fn new(
        databases: DatabasePools,
        resources: Arc<dyn super::resources::Resolver>,
        broker: BrokerConfig,
        default_execution_alias: String,
        shard_assignment_policy: String,
    ) -> Self {
        Self {
            databases,
            resources,
            evaluator_registry: None,
            broker,
            default_execution_alias,
            shard_assignment_policy,
            coordinator: Default::default(),
            wasm: Default::default(),
            agent_http: Default::default(),
            agent_tls_minimum: Default::default(),
            agent_tls_ca_file: None,
            callback_issuer: None,
            agent_credentials_allow_http_loopback: false,
            evaluator_http: Default::default(),
            evaluator_http_concurrency: 64,
            policy_max_age_seconds: 30,
            worker_max_inflight_chunks: 1,
            worker_host: None,
        }
    }
}

struct Inner {
    databases: DatabasePools,
    user: Context,
    scheduler: Context,
    execution: Context,
    coordinator: CoordinatorOptions,
    max_inflight: u16,
    worker_host: Option<String>,
}
/// Trusted host root. Do not hand this service-construction authority to a user
/// request; derive a caller handle after authenticating that request instead.
#[derive(Clone)]
pub struct HostedRuntime(Arc<Inner>);
impl HostedRuntime {
    /// Bind registry operations at the trusted root; derive a caller handle only
    /// after host authentication. Registry policy and HTTP credentials stay external.
    pub async fn evaluators(
        &self,
        namespace: &str,
        mut options: super::evaluators::Options,
    ) -> Result<super::evaluators::EvaluatorService, Error> {
        if options.test_authority.is_some() && options.http_tls.is_none() {
            options.http_tls = Some(
                self.0
                    .user
                    .outbound_tls()
                    .await
                    .map_err(Error::Dependency)?,
            );
        }
        self.0
            .databases
            .user_client()
            .evaluators(namespace, options)
            .await
    }

    /// Bind nonsecret upload storage at the trusted host root, then derive a
    /// caller handle from the returned service after authenticating each request.
    pub fn datasets(&self, storage_toml: &str) -> Result<super::datasets::DatasetService, Error> {
        let resolver = self.0.user.dataset_resolver().map_err(Error::Dependency)?;
        Ok(self
            .0
            .databases
            .user_client()
            .datasets(storage_toml, resolver)?
            .with_permits(self.0.user.dataset_permits()))
    }
    /// Validate nonsecret limits first, then open/revalidate every fixed pool.
    /// Broker connections and Wasm compilation stay lazy. Failure returns no
    /// usable runtime and does not close independently held pool clones.
    pub async fn new(config: HostedConfig) -> Result<Self, Error> {
        config.coordinator.validate()?;
        validate_worker_options(
            config.worker_max_inflight_chunks,
            config.policy_max_age_seconds,
            config.agent_http,
            config.worker_host.as_deref(),
            &config.wasm,
        )?;
        let messaging = config.broker.config()?;
        let http = crate::evaluator_requests::Service::with_limits(
            config.evaluator_http,
            config.evaluator_http_concurrency,
        )
        .map_err(|_| Error::InvalidConfiguration("invalid evaluator HTTP limits"))?;
        let router = |authority| {
            config.databases.router(
                authority,
                config.default_execution_alias.clone(),
                config.shard_assignment_policy.clone(),
            )
        };
        let mut user = Context::for_operations(router(Authority::User)?)
            .with_agent_credentials(
                crate::agent_client::credentials::Provider::default()
                    .with_http_loopback(config.agent_credentials_allow_http_loopback),
            )
            .with_resource_resolver(config.resources)
            .with_runtime_dependencies(messaging, config.wasm)
            .with_callback_issuer(config.callback_issuer)
            .with_agent_http_limits(config.agent_http)
            .with_agent_tls(config.agent_tls_minimum, config.agent_tls_ca_file, None)
            .with_evaluator_http(http)
            .with_http_policy_max_age(config.policy_max_age_seconds)
            .map_err(|_| Error::InvalidConfiguration("invalid policy freshness"))?;
        if let Some(registry) = config.evaluator_registry {
            user = user.with_evaluator_registry(registry);
        }
        let scheduler = user
            .authority_view(router(Authority::Scheduler)?, config.policy_max_age_seconds)
            .map_err(Error::Dependency)?;
        let execution = user
            .authority_view(router(Authority::Execution)?, config.policy_max_age_seconds)
            .map_err(Error::Dependency)?;
        config.databases.validate().await?;
        Ok(Self(Arc::new(Inner {
            databases: config.databases,
            user,
            scheduler,
            execution,
            coordinator: config.coordinator,
            max_inflight: config.worker_max_inflight_chunks,
            worker_host: config.worker_host,
        })))
    }
    /// Caller identity is fixed for this handle. Keep it with its prepared values
    /// until acceptance; clones share that proof identity and all runtime budgets.
    pub fn user(&self, caller: UserContext) -> HostedUser {
        HostedUser {
            status: self.0.databases.user_client(),
            runs: RunClient::from_hosted(
                self.0.user.clone(),
                self.0.coordinator.run_creation,
                caller,
            ),
            context: caller,
            control: self.0.user.clone(),
        }
    }
    pub fn coordinator(&self) -> Coordinator {
        Coordinator::from_context(self.0.scheduler.clone(), self.0.coordinator.clone())
    }

    pub fn worker(&self) -> Worker {
        Worker::from_context(
            self.0.execution.clone(),
            self.0.max_inflight,
            self.0.worker_host.clone(),
        )
    }
    /// Returns the invocation service for the trusted host's authenticated ingress
    /// and scheduling code. Issuing a completion credential grants no other operation.
    pub fn invocations(&self) -> Option<super::invocations::Service> {
        super::invocations::Service::new(&self.0.execution)
    }

    /// Closes the supplied shared pools, including external clones. Stop and join
    /// services before closing; in-flight borrowers are allowed to return first.
    pub async fn close(&self) {
        self.0.databases.close().await;
    }
}

/// Scoped request operations. This handle contains no service authority.
#[derive(Clone)]
pub struct HostedUser {
    status: UserClient,
    runs: RunClient,
    context: UserContext,
    control: Context,
}
impl HostedUser {
    pub async fn dataset_status(&self, id: Uuid) -> Result<super::datasets::DatasetStatus, Error> {
        self.status.dataset_status(self.context, id).await
    }
    pub async fn abort_dataset_upload(&self, id: Uuid) -> Result<super::datasets::Aborted, Error> {
        self.status.abort_dataset_upload(self.context, id).await
    }
    pub fn runs(&self) -> &RunClient {
        &self.runs
    }
    pub async fn run_status(&self, id: Uuid) -> Result<RunStatus, Error> {
        self.status.run_status(self.context, id).await
    }
    /// Reads bounded summary metadata under current caller authority on every
    /// participating database. No execution bodies or diagnostics are returned.
    pub async fn run_results(&self, id: Uuid) -> Result<super::RunResults, Error> {
        self.status.run_results(self.context, id).await
    }
    /// Reads the published scorecard with the caller's current authority and
    /// a byte budget. Only the control database participates in this read.
    pub async fn run_scorecard(
        &self,
        id: Uuid,
        max_bytes: u32,
    ) -> Result<super::ScorecardRead, Error> {
        self.status.run_scorecard(self.context, id, max_bytes).await
    }
    /// Durable intent only; scheduler delivery and quiescence are asynchronous.
    pub async fn control_run(
        &self,
        id: Uuid,
        next: ExecutionControl,
    ) -> Result<ControlOutcome, Error> {
        let pool = self
            .control
            .dbr()
            .await
            .map_err(Error::Dependency)?
            .control()
            .await
            .map_err(Error::Dependency)?;
        crate::db::workflows::run_control::request_as(pool, self.context, id, next)
            .await
            .map_err(Error::Dependency)
    }
    pub async fn run_control_status(&self, id: Uuid) -> Result<ControlOutcome, Error> {
        let pool = self
            .control
            .dbr()
            .await
            .map_err(Error::Dependency)?
            .control()
            .await
            .map_err(Error::Dependency)?;
        crate::db::workflows::run_control::progress_as(pool, self.context, id)
            .await
            .map_err(Error::Dependency)
    }
}

/// Scheduler authority held by the trusted host, never derived from a user handle.
/// Clones share one service; concurrent invocations return a conflict.
#[derive(Clone)]
pub struct Coordinator {
    context: Context,
    id: Uuid,
    options: CoordinatorOptions,
    active: Arc<tokio::sync::Mutex<()>>,
}

impl Coordinator {
    /// Constructs the scheduler with only scheduler credentials. Validates the
    /// owning control binding. Each execution placement validates its own
    /// connection when used, so a remote outage does not prevent startup.
    pub async fn new(
        databases: RoleDatabaseBindings,
        resources: Arc<dyn super::resources::Resolver>,
        broker: BrokerConfig,
        options: CoordinatorOptions,
    ) -> Result<Self, Error> {
        options.validate()?;
        let messaging = broker.config()?;
        let router = databases.router(Authority::Scheduler)?;
        let control = router.control().await.map_err(Error::Dependency)?;
        control
            .acquire()
            .await
            .map_err(|error| Error::Dependency(error.into()))?;
        let context = Context::for_operations(router)
            .with_resource_resolver(resources)
            .with_runtime_dependencies(messaging, Default::default());
        Ok(Self::from_context(context, options))
    }

    fn from_context(context: Context, options: CoordinatorOptions) -> Self {
        Self {
            context,
            id: Uuid::now_v7(),
            options,
            active: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// Publishes one configured outbox batch from a known execution placement.
    /// Call once per wakeup batch and reconcile periodically after missed wakeups.
    /// This operation does not scan control-plane placement or run metadata.
    pub async fn publish_execution_outbox(&self, database_alias: &str) -> Result<usize, Error> {
        let _active = self
            .active
            .try_lock()
            .map_err(|_| Error::Conflict("coordinator is already running"))?;
        let context = &self.context;
        let db = context
            .dbr()
            .await
            .map_err(Error::Dependency)?
            .execution_database_from_hint(database_alias)
            .await
            .map_err(Error::Dependency)?;
        self.publish_outbox(&db).await
    }

    /// Publishes one bounded batch of durable events from the control store.
    pub async fn publish_control_outbox(&self) -> Result<usize, Error> {
        let _active = self
            .active
            .try_lock()
            .map_err(|_| Error::Conflict("coordinator is already running"))?;
        let router = self.context.dbr().await.map_err(Error::Dependency)?;
        self.publish_outbox(router.control().await.map_err(Error::Dependency)?)
            .await
    }

    async fn publish_outbox(&self, db: &sqlx::PgPool) -> Result<usize, Error> {
        let publisher = crate::outbox::MqEventPublisher::new(
            self.context.mq().await.map_err(Error::Dependency)?,
        );
        let stats = crate::outbox::publish_pending_events(
            db,
            &publisher,
            &crate::outbox::OutboxPublisherConfig {
                batch_size: self.options.outbox_batch_size,
                publish_parallelism: self.options.outbox_publish_parallelism,
                lease_seconds: self.options.outbox_lease_seconds,
                retry_delay_seconds: self.options.outbox_retry_delay_seconds,
            },
        )
        .await
        .map_err(Error::Dependency)?;
        Ok(stats.published_events)
    }

    /// One bounded existing orchestration pass. Placement failures retain the
    /// existing containment/logging behavior; success is not an all-runs-complete claim.
    pub async fn once(&self) -> Result<(), Error> {
        let _active = self
            .active
            .try_lock()
            .map_err(|_| Error::Conflict("coordinator is already running"))?;
        coordinator::cycle(self.context.clone(), self.id, &self.options)
            .await
            .map_err(Error::Dependency)
    }
    /// The host owns cancellation and task joining. Stop admits no new cycles;
    /// an active bounded cycle drains before returning. No signal handlers install.
    pub async fn run(&self, cancel: CancellationToken) -> Result<(), Error> {
        let _active = self
            .active
            .try_lock()
            .map_err(|_| Error::Conflict("coordinator is already running"))?;
        let mut interval = tokio::time::interval(Duration::from_secs(self.options.tick_seconds));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! { biased;
                _ = cancel.cancelled() => return Ok(()),
                _ = interval.tick() => {
                    coordinator::cycle(self.context.clone(), self.id, &self.options)
                        .await.map_err(Error::Dependency)?;
                }
            }
        }
    }
}
/// Trusted configuration for one execution runtime. Database and broker
/// connections are lazy. Each database connection verifies its assigned role.
pub struct WorkerConfig {
    pub databases: RoleDatabaseBindings,
    pub resources: Arc<dyn super::resources::Resolver>,
    pub broker: BrokerConfig,
    pub wasm: WasmOptions,
    pub agent_http: AgentHttpLimits,
    /// Minimum TLS protection for agent and evaluator HTTP.
    pub agent_tls_minimum: crate::tls::Minimum,
    /// Operator PEM bundle that defines trust for agent and evaluator HTTPS.
    pub agent_tls_ca_file: Option<std::path::PathBuf>,
    /// Supplies callback addresses and per-invocation completion credentials.
    pub callback_issuer: Option<Arc<dyn super::invocations::CallbackIssuer>>,
    /// Allows HTTP credentials only on literal loopback origins for local use.
    pub agent_credentials_allow_http_loopback: bool,
    pub evaluator_http: crate::evaluator_http::transport::Limits,
    pub evaluator_http_concurrency: usize,
    pub policy_max_age_seconds: u64,
    pub max_inflight_chunks: u16,
    pub host: Option<String>,
}
impl WorkerConfig {
    /// Uses the same execution defaults as the composite runtime.
    pub fn new(
        databases: RoleDatabaseBindings,
        resources: Arc<dyn super::resources::Resolver>,
        broker: BrokerConfig,
    ) -> Self {
        Self {
            databases,
            resources,
            broker,
            wasm: Default::default(),
            agent_http: Default::default(),
            agent_tls_minimum: Default::default(),
            agent_tls_ca_file: None,
            callback_issuer: None,
            agent_credentials_allow_http_loopback: false,
            evaluator_http: Default::default(),
            evaluator_http_concurrency: 64,
            policy_max_age_seconds: 30,
            max_inflight_chunks: 1,
            host: None,
        }
    }
}

fn validate_worker_options(
    max_inflight: u16,
    policy_age: u64,
    agent: AgentHttpLimits,
    host: Option<&str>,
    wasm: &WasmOptions,
) -> Result<(), Error> {
    if agent.max_response_bytes == 0 {
        return Err(Error::InvalidConfiguration(
            "agent_http.max_response_bytes=0 must be positive",
        ));
    }
    agent
        .validate()
        .map_err(|error| Error::AgentHttpLimit(error.to_string()))?;
    if !(1..=1024).contains(&max_inflight)
        || !(1..=3600).contains(&policy_age)
        || agent.max_request_bytes > 64 * 1024 * 1024
        || host.is_some_and(|s| s.is_empty() || s.len() > 255 || s.chars().any(char::is_control))
    {
        return Err(Error::InvalidConfiguration(
            "invalid runtime limits or worker identity",
        ));
    }
    wasm.validate()
        .map_err(|_| Error::InvalidConfiguration("invalid Wasm runtime limits"))
}

/// Execution authority with persistent per-service caches and worker identity.
/// Clones share one service; concurrent invocations return a conflict.
#[derive(Clone)]
pub struct Worker {
    service: Arc<worker::Service>,
    max_inflight: u16,
    active: Arc<tokio::sync::Mutex<()>>,
}
impl Worker {
    /// Constructs a worker with only execution credentials. Configuration is
    /// checked before returning. Database validation occurs on each connection,
    /// including before the worker claims work on that placement.
    pub async fn new(config: WorkerConfig) -> Result<Self, Error> {
        validate_worker_options(
            config.max_inflight_chunks,
            config.policy_max_age_seconds,
            config.agent_http,
            config.host.as_deref(),
            &config.wasm,
        )?;
        let http = crate::evaluator_requests::Service::with_limits(
            config.evaluator_http,
            config.evaluator_http_concurrency,
        )
        .map_err(|_| Error::InvalidConfiguration("invalid evaluator HTTP limits"))?;
        let messaging = config.broker.config()?;
        let context = Context::for_operations(config.databases.router(Authority::Execution)?)
            .with_agent_credentials(
                crate::agent_client::credentials::Provider::default()
                    .with_http_loopback(config.agent_credentials_allow_http_loopback),
            )
            .with_resource_resolver(config.resources)
            .with_runtime_dependencies(messaging, config.wasm)
            .with_callback_issuer(config.callback_issuer)
            .with_agent_http_limits(config.agent_http)
            .with_agent_tls(config.agent_tls_minimum, config.agent_tls_ca_file, None)
            .with_evaluator_http(http)
            .with_http_policy_max_age(config.policy_max_age_seconds)
            .map_err(|_| Error::InvalidConfiguration("invalid policy freshness"))?;
        Ok(Self::from_context(
            context,
            config.max_inflight_chunks,
            config.host,
        ))
    }

    fn from_context(context: Context, max_inflight: u16, host: Option<String>) -> Self {
        Self {
            service: Arc::new(worker::Service::new(context, Uuid::now_v7(), host)),
            max_inflight,
            active: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// Bind authenticated callback ingress and targeted invocation maintenance
    /// to this worker's execution role and outbound TLS policy. Requires a
    /// configured callback issuer. The host owns authentication and wakeups.
    pub fn invocations(&self) -> Option<super::invocations::Service> {
        super::invocations::Service::new(self.service.context())
    }

    /// Process at most one available broker delivery, including retry/quarantine
    /// settlement. Zero means no delivery was available. Dropping stops lease renewal.
    pub async fn once(&self) -> Result<usize, Error> {
        let _active = self
            .active
            .try_lock()
            .map_err(|_| Error::Conflict("worker is already running"))?;
        self.service.once().await.map_err(Error::Dependency)
    }
    /// Drain admitted chunks after cancellation; no new deliveries are admitted.
    /// The host must join this future before closing shared dependencies.
    pub async fn run(&self, cancel: CancellationToken) -> Result<(), Error> {
        let _active = self
            .active
            .try_lock()
            .map_err(|_| Error::Conflict("worker is already running"))?;
        self.service
            .run(self.max_inflight, cancel)
            .await
            .map_err(Error::Dependency)
    }
}

#[cfg(test)]
mod tests;
