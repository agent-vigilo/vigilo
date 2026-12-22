//! Lazily initialized process context.
//!
//! Commands receive a cloned [`Context`] and request configured services on demand:
//! database router, HTTP client, message queue client, output buffer,
//! evaluator registry cache, and Wasm runtime. Worker credentials remain in a
//! separate provider; per-run bindings share process transport and admission.
//! Trusted hosts inject request-bound resources; standalone adapters load operator
//! configuration without becoming a fallback for injected resolution. Service modules in `context::*`
//! should remain thin initialization boundaries; domain behavior belongs in
//! runtime, db, mq, or command modules. Message-queue configuration is present
//! only for coordinator and worker commands.

use std::{
    path::{
        Path,
        PathBuf,
    },
    sync::Arc,
};

use crate::blob_storage::config::OwnerConfig;

pub(crate) mod database;
pub(crate) mod http;
pub(crate) mod messaging;
pub(crate) mod output;
pub(crate) mod registry;
pub(crate) mod resources;
pub(crate) mod storage;
pub(crate) mod wasm;

struct ContextInner {
    callback_issuer: Option<Arc<dyn crate::operations::invocations::CallbackIssuer>>,
    deferred_health: crate::deferred_runtime::EndpointHealth,
    http_policies: vigilo::evaluator_http::cache::Cache,
    pub dbr: database::Context,
    pub http: http::Context,
    pub mq: messaging::Context,
    pub out: output::Context,
    pub reg: registry::Context,
    pub wasm: wasm::Context,
    pub storage: storage::Context,
    registry_owner_path: Option<PathBuf>,
    storage_tls_floor: Option<crate::tls::Minimum>,
    presigned_uploads: Option<crate::operations::evaluators::PresignedUploads>,
    standalone_evaluator_storage:
        Option<tokio::sync::OnceCell<crate::operations::evaluators::RegistryBinding>>,
}

#[derive(Clone)]
pub(crate) struct Context(
    Arc<ContextInner>,
    crate::agent_client::limits::Limits,
    Arc<crate::agent_client::credentials::Provider>,
    Arc<crate::evaluator_requests::Service>,
    resources::Configuration,
    Option<crate::operations::evaluators::RegistryBinding>,
    Arc<CaseConfig>,
);

#[derive(Clone, Default)]
struct CaseConfig {
    assets: crate::operations::datasets::AssetOverrides,
    limits: crate::operations::evaluators::CompanionLimits,
    directory: Option<PathBuf>,
}

impl Context {
    pub(crate) fn with_companions(
        mut self,
        limits: crate::operations::evaluators::CompanionLimits,
    ) -> Self {
        Arc::make_mut(&mut self.6).limits = limits;
        self
    }
    pub(crate) fn with_case_directory(mut self, path: Option<PathBuf>) -> Self {
        Arc::make_mut(&mut self.6).directory = path;
        self
    }
    pub(crate) fn case_directory(&self) -> Option<PathBuf> {
        self.6.directory.clone()
    }
    pub(crate) fn companions(&self) -> crate::operations::evaluators::CompanionLimits {
        self.6.limits
    }
    pub(crate) fn with_asset_limits(
        mut self,
        limits: crate::operations::datasets::AssetOverrides,
    ) -> Self {
        Arc::make_mut(&mut self.6).assets = limits;
        self
    }
    pub(crate) fn asset_reader_limits(&self) -> crate::case_reader::media::Limits {
        self.6.assets.reader()
    }
    pub(crate) fn asset_report(&self) -> anyhow::Result<serde_json::Value> {
        self.6.assets.describe("System.toml")
    }

    pub(crate) fn dataset_limits(&self) -> crate::contracts::case_storage::FormatLimits {
        crate::contracts::case_storage::FormatLimits {
            assets: self.6.assets.values(),
            ..Default::default()
        }
    }
    pub fn new(
        database_config: database::Config,
        messaging_config: Option<crate::mq::Config>,
        wasm_config: wasm::Config,
        output_format: output::OutputFormat,
    ) -> Self {
        Self(
            Arc::new(ContextInner {
                callback_issuer: None,
                deferred_health: Default::default(),
                http_policies: Default::default(),
                storage: storage::Context::default(),
                registry_owner_path: None,
                storage_tls_floor: None,
                presigned_uploads: None,
                standalone_evaluator_storage: Some(Default::default()),
                dbr: database::Context {
                    config: database_config,
                    cell: Default::default(),
                },
                http: Default::default(),
                mq: messaging::Context {
                    config: messaging_config,
                    cell: Default::default(),
                },
                out: output::Context {
                    cell: Default::default(),
                    format: output_format,
                },
                reg: registry::Context {
                    cell: Default::default(),
                },
                wasm: wasm::Context {
                    cell: Default::default(),
                    config: wasm_config,
                },
            }),
            crate::agent_client::limits::Limits::default(),
            Arc::new(crate::agent_client::credentials::Provider::default()),
            Arc::new(crate::evaluator_requests::Service::default()),
            resources::Configuration::default(),
            None,
            Default::default(),
        )
    }

    /// Reuses the application's shared router without initializing presentation or process state.
    pub(crate) fn for_operations(router: Arc<database::DatabaseRouter>) -> Self {
        let config = database::Config::new(
            router.uri.clone(),
            router.max_connections_per_pool,
            router.acquire_timeout,
            Default::default(),
            router.placement_config.clone(),
        );
        let mut context = Self::new(config, None, Default::default(), output::OutputFormat::Json);
        let inner = Arc::get_mut(&mut context.0).expect("unshared context");
        inner.dbr.cell = tokio::sync::OnceCell::new_with(Some(router));
        inner.standalone_evaluator_storage = None;
        context
    }

    /// Fix host-owned dependencies before sharing; no environment lookup occurs.
    pub(crate) fn with_runtime_dependencies(
        mut self,
        messaging: crate::mq::Config,
        wasm: wasm::Config,
    ) -> Self {
        let inner = Arc::get_mut(&mut self.0).expect("unshared runtime construction");
        inner.mq.config = Some(messaging);
        inner.wasm.config = wasm;
        self
    }
    /// Share provider admission/transport across authority views, retaining a
    /// separate router, policy cache and lazy runtime services for each domain.
    pub(crate) fn authority_view(
        &self,
        router: Arc<database::DatabaseRouter>,
        policy_age: u64,
    ) -> anyhow::Result<Self> {
        let mut view = Self::for_operations(router).with_http_policy_max_age(policy_age)?;
        let inner = Arc::get_mut(&mut view.0).expect("unshared authority view");
        inner.mq.config = self.0.mq.config.clone();
        inner.wasm.config = self.0.wasm.config.clone();
        inner.callback_issuer = self.0.callback_issuer.clone();
        inner.http = self.0.http.authority_view();
        view.1 = self.1;
        view.2 = self.2.clone();
        view.3 = self.3.clone();
        view.4 = self.4.clone();
        Ok(view)
    }

    pub(crate) fn with_evaluator_http(
        mut self,
        service: crate::evaluator_requests::Service,
    ) -> Self {
        self.3 = Arc::new(service);
        self
    }
    pub(crate) async fn evaluator_http(
        &self,
        policy: Arc<vigilo::evaluator_http::Snapshot>,
        execution: crate::agent_client::credentials::Execution,
    ) -> anyhow::Result<(
        Arc<crate::evaluator_requests::Invocation>,
        crate::evaluator_requests::Cancellation,
    )> {
        self.3.invocation(
            policy,
            self.2.clone(),
            execution,
            Some(self.outbound_tls().await?),
        )
    }

    /// Configure freshness before sharing the process context.
    pub(crate) fn with_http_policy_max_age(mut self, seconds: u64) -> anyhow::Result<Self> {
        let cache = vigilo::evaluator_http::cache::Cache::new(
            std::time::Duration::from_secs(seconds),
            256,
        )?;
        Arc::get_mut(&mut self.0)
            .ok_or_else(|| {
                anyhow::anyhow!("policy cache must be configured before sharing context")
            })?
            .http_policies = cache;
        Ok(self)
    }

    /// Shared worker cache; callers freeze returned policies for one attempt.
    pub(crate) fn http_policies(&self) -> &vigilo::evaluator_http::cache::Cache {
        &self.0.http_policies
    }

    /// Set process-local agent HTTP ceilings before dispatching the command.
    pub(crate) fn with_agent_http_limits(
        mut self,
        limits: crate::agent_client::limits::Limits,
    ) -> Self {
        self.1 = limits;
        self
    }

    /// Set the operator-owned outbound TLS policy before sharing the runtime.
    pub(crate) fn with_agent_tls(
        mut self,
        minimum: crate::tls::Minimum,
        ca_file: Option<std::path::PathBuf>,
        certificate: Option<crate::tls::ServerCertificate>,
    ) -> Self {
        Arc::get_mut(&mut self.0)
            .expect("unshared runtime construction")
            .http = http::Context::new(minimum, ca_file, certificate);
        self
    }

    /// Attach operator-owned credential resolution without changing run profiles.
    pub(crate) fn with_agent_credentials(
        mut self,
        provider: crate::agent_client::credentials::Provider,
    ) -> Self {
        self.2 = Arc::new(provider);
        self
    }

    pub(crate) fn deferred_health(&self) -> &crate::deferred_runtime::EndpointHealth {
        &self.0.deferred_health
    }

    pub(crate) fn with_evaluator_registry(
        mut self,
        registry: crate::operations::evaluators::RegistryBinding,
    ) -> Self {
        self.5 = Some(registry);
        self
    }

    /// Install standalone storage bindings before the context is shared.
    pub(crate) fn with_storage_bindings(
        mut self,
        runs: Option<PathBuf>,
        registry: Option<PathBuf>,
        minimum: Option<crate::tls::Minimum>,
        presigned_uploads: Option<crate::operations::evaluators::PresignedUploads>,
    ) -> Self {
        let inner = Arc::get_mut(&mut self.0).expect("unshared runtime construction");
        inner.storage = storage::Context::configured(runs, minimum);
        inner.registry_owner_path = registry;
        inner.storage_tls_floor = minimum;
        inner.presigned_uploads = presigned_uploads;
        self
    }

    pub(crate) fn registry_transport_policy(
        &self,
    ) -> (
        Option<crate::tls::Minimum>,
        Option<crate::operations::evaluators::PresignedUploads>,
    ) {
        (self.0.storage_tls_floor, self.0.presigned_uploads)
    }

    /// Use a command's explicit owner or the shared run storage binding.
    pub(crate) async fn run_storage_owner(
        &self,
        path: Option<&Path>,
    ) -> anyhow::Result<OwnerConfig> {
        match path {
            Some(path) => Ok(OwnerConfig::load(path)?.with_tls_floor(self.0.storage_tls_floor)),
            None => Ok(self.0.storage.owner().await?.clone()),
        }
    }

    /// Resolve registry storage for both registry reads and maintenance.
    pub(crate) fn registry_storage_owner(
        &self,
        path: Option<&Path>,
    ) -> anyhow::Result<OwnerConfig> {
        use anyhow::Context as _;
        let fallback;
        let path = match path.or(self.0.registry_owner_path.as_deref()) {
            Some(path) => path,
            None => {
                fallback = std::env::var_os("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG")
                    .context("services.storage.registry or VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG is required for evaluator artifacts")?;
                Path::new(&fallback)
            }
        };
        Ok(OwnerConfig::load(path)?.with_tls_floor(self.0.storage_tls_floor))
    }

    pub(crate) async fn evaluator_registry_storage(
        &self,
    ) -> anyhow::Result<&crate::operations::evaluators::RegistryBinding> {
        use anyhow::Context as _;
        if let Some(registry) = &self.5 {
            return Ok(registry);
        }
        self.0
            .standalone_evaluator_storage
            .as_ref()
            .context("evaluator registry storage must be configured by the host")?
            .get_or_try_init(|| async {
                let context = self.clone();
                tokio::task::spawn_blocking(move || {
                    let owner = context.registry_storage_owner(None)?;
                    crate::operations::evaluators::RegistryBinding::standalone(owner)
                })
                .await?
            })
            .await
    }

    pub(crate) fn with_callback_issuer(
        mut self,
        issuer: Option<Arc<dyn crate::operations::invocations::CallbackIssuer>>,
    ) -> Self {
        Arc::get_mut(&mut self.0)
            .expect("unshared runtime construction")
            .callback_issuer = issuer;
        self
    }

    pub(crate) fn callback_issuer(
        &self,
    ) -> Option<&dyn crate::operations::invocations::CallbackIssuer> {
        self.0.callback_issuer.as_deref()
    }

    pub(crate) fn agent_credentials(&self) -> &crate::agent_client::credentials::Provider {
        &self.2
    }

    pub(crate) fn agent_http_limits(&self) -> crate::agent_client::limits::Limits {
        self.1
    }

    pub(crate) async fn dbr(&self) -> anyhow::Result<&database::DatabaseRouter> {
        self.0.dbr.get().await
    }

    pub(crate) async fn outbound_tls(&self) -> anyhow::Result<Arc<crate::tls::ClientPolicy>> {
        self.0.http.policy().await
    }

    pub(crate) async fn http(&self) -> anyhow::Result<&crate::agent_client::transport::Client> {
        self.0.http.get().await
    }

    pub async fn out(&self) -> anyhow::Result<&output::Buffer> {
        self.0.out.get().await
    }

    pub async fn mq(&self) -> anyhow::Result<&crate::mq::Client> {
        self.0.mq.get().await
    }

    pub async fn reg(
        &self,
    ) -> anyhow::Result<&Arc<registry::Registry<crate::evaluator_abi::PreparedEvaluator>>> {
        self.0.reg.get().await
    }

    pub async fn wasm(&self) -> anyhow::Result<&wasm::Wasm> {
        self.0.wasm.get().await
    }
}
