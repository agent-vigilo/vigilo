//! Operator-owned standalone runtime configuration.
//!
//! Read the deployment file once, reuse the CLI parsers for scalar limits,
//! and hand structured bindings to the existing runtime validators. Values
//! supplied in the file take precedence over legacy environment settings.
//! Credentials and storage identity remain owned by their existing adapters.
use std::{
    collections::BTreeMap,
    io::Read,
    path::{
        Path,
        PathBuf,
    },
};

use anyhow::{
    Context as _,
    ensure,
};
use clap::{
    Command,
    ValueEnum,
};
use serde::Deserialize;

use crate::{
    agent_client::{
        credentials,
        limits::Limits,
    },
    evaluator_requests,
    mq::{
        BrokerTlsException,
        BrokerTlsProfile,
    },
    operations::evaluators::PresignedUploads,
    tls::{
        Minimum,
        ServerCertificate,
    },
};

const MAX_BYTES: u64 = 1024 * 1024;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct SystemConfig {
    stack: Stack,
    pub(super) services: Services,
    pub(super) runtime: Runtime,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Stack {
    tls_minimum: Option<Minimum>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Services {
    database: Database,
    messaging: Messaging,
    pub(super) storage: Storage,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Storage {
    pub(super) runs: Option<StorageBinding>,
    pub(super) registry: Option<RegistryStorageBinding>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StorageBinding {
    pub(super) binding_file: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RegistryStorageBinding {
    pub(super) binding_file: PathBuf,
    pub(super) presigned_uploads: Option<PresignedUploads>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Database {
    url_env: Option<String>,
    max_connections: Option<u32>,
    acquire_timeout_seconds: Option<u64>,
    operation_timeout_seconds: Option<u64>,
    control_alias: Option<String>,
    default_shard_alias: Option<String>,
    shard_assignment_policy: Option<String>,
    circuit_breaker: CircuitBreaker,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Messaging {
    url_env: Option<String>,
    namespace: Option<String>,
    tls: MessagingTls,
    circuit_breaker: CircuitBreaker,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct MessagingTls {
    minimum: Option<Minimum>,
    endpoint: Option<String>,
    owner: Option<String>,
    reason: Option<String>,
    expires_at: Option<chrono::DateTime<chrono::Utc>>,
    ca_file: Option<PathBuf>,
    server_certificate: Option<ServerCertificate>,
}

impl MessagingTls {
    fn exception(&self) -> anyhow::Result<Option<BrokerTlsException>> {
        if self.endpoint.is_none()
            && self.owner.is_none()
            && self.reason.is_none()
            && self.expires_at.is_none()
        {
            return Ok(None);
        }
        ensure!(
            self.minimum.is_some(),
            "a broker TLS exception requires an explicit minimum"
        );
        let exception = BrokerTlsException {
            endpoint: self
                .endpoint
                .clone()
                .context("a broker TLS exception requires an endpoint")?,
            owner: self
                .owner
                .clone()
                .context("a broker TLS exception requires an owner")?,
            reason: self
                .reason
                .clone()
                .context("a broker TLS exception requires a reason")?,
            expires_at: self
                .expires_at
                .context("a broker TLS exception requires expires_at")?,
        };
        exception.remaining()?;
        Ok(Some(exception))
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct CircuitBreaker {
    enabled: Option<bool>,
    failure_threshold: Option<u32>,
    initial_open_seconds: Option<u64>,
    max_open_seconds: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Runtime {
    pub(super) assets: crate::operations::datasets::AssetOverrides,
    worker: Worker,
    coordinator: Coordinator,
    run_creation: RunCreation,
    pub(super) agent: Agent,
    pub(super) evaluator: Evaluator,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Worker {
    max_inflight_chunks: Option<u16>,
    wasm: Wasm,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Agent {
    http: AgentHttp,
    pub(super) credentials: Option<credentials::Config>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct AgentHttp {
    max_request_bytes: Option<u64>,
    max_response_bytes: Option<u64>,
    max_streamed_response_bytes: Option<u64>,
    ca_file: Option<PathBuf>,
    server_certificate: Option<ServerCertificate>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Evaluator {
    pub(super) official_case_directory: Option<PathBuf>,
    pub(super) companions: crate::operations::evaluators::CompanionLimits,
    pub(super) http: Option<evaluator_requests::Config>,
    http_policy_max_age_seconds: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RunCreation {
    case_batch_size: Option<u64>,
    case_page_budget: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Coordinator {
    tick_seconds: Option<u64>,
    lease_seconds: Option<u64>,
    max_create_recovery_per_cycle: Option<u64>,
    max_dispatch_per_cycle: Option<u64>,
    max_finalize_per_cycle: Option<u64>,
    max_aggregation_pages_per_cycle: Option<u64>,
    aggregation_time_budget_ms: Option<u64>,
    aggregation_parallelism: Option<u64>,
    aggregation_database_parallelism: Option<u64>,
    run_chunk_dispatch_window_size: Option<u64>,
    chunk_lease_recovery_batch_size: Option<u64>,
    chunk_lease_max_recoveries: Option<u64>,
    outbox_batch_size: Option<u64>,
    outbox_publish_parallelism: Option<u64>,
    outbox_lease_seconds: Option<u64>,
    outbox_retry_delay_seconds: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Wasm {
    max_memory_bytes: Option<u64>,
    max_table_elements: Option<u64>,
    max_instances: Option<u64>,
    max_memories: Option<u64>,
    max_tables: Option<u64>,
    fuel_per_evaluation: Option<u64>,
    timeout_ms: Option<u64>,
    epoch_tick_interval_ms: Option<u64>,
    max_concurrent_evaluations: Option<u64>,
    max_log_message_bytes: Option<u64>,
    max_log_messages: Option<u64>,
}

impl SystemConfig {
    /// Bound the deployment input and report parser locations without quoting values.
    pub(super) fn load(path: &Path) -> anyhow::Result<Self> {
        let mut bytes = Vec::new();
        std::fs::File::open(path)
            .with_context(|| format!("open system configuration {}", path.display()))?
            .take(MAX_BYTES + 1)
            .read_to_end(&mut bytes)
            .context("read system configuration")?;
        ensure!(
            bytes.len() as u64 <= MAX_BYTES,
            "system configuration exceeds 1 MiB"
        );
        let text = std::str::from_utf8(&bytes).context("system configuration must be UTF-8")?;
        let mut config: Self = toml::from_str(text).map_err(|error| {
            let line = error.span().map_or(1, |span| {
                text.as_bytes()
                    .iter()
                    .take(span.start)
                    .filter(|&&b| b == b'\n')
                    .count()
                    + 1
            });
            anyhow::anyhow!("invalid system configuration at line {line}")
        })?;
        if let Some(namespace) = &config.services.messaging.namespace {
            ensure!(
                !namespace.is_empty()
                    && namespace.len() <= 128
                    && namespace
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)),
                "invalid services.messaging.namespace"
            );
        }
        config
            .runtime
            .evaluator
            .companions
            .validate(config.runtime.assets.resolve()?)?;
        config.agent_http_limits().validate()?;
        let directory = path
            .parent()
            .context("System.toml directory is unavailable")?;
        if let Some(p) = &mut config.runtime.evaluator.official_case_directory {
            ensure!(!p.as_os_str().is_empty(), "empty official case directory");
            *p = directory.join(&*p);
        }
        for binding in [
            config
                .services
                .storage
                .runs
                .as_mut()
                .map(|binding| &mut binding.binding_file),
            config
                .services
                .storage
                .registry
                .as_mut()
                .map(|binding| &mut binding.binding_file),
        ]
        .into_iter()
        .flatten()
        {
            ensure!(
                !binding.as_os_str().is_empty(),
                "storage binding_file is empty"
            );
            *binding = directory.join(&*binding);
        }
        let stack = *config.stack.tls_minimum.get_or_insert(Minimum::PostQuantum);
        let tls = &config.services.messaging.tls;
        let exception = tls.exception()?;
        if let Some(minimum) = tls.minimum {
            ensure!(
                minimum >= stack.max(Minimum::PostQuantum) || exception.is_some(),
                "a weaker services.messaging.tls.minimum requires an explicit, expiring exception"
            );
        }
        Ok(config)
    }

    pub(super) fn messaging_namespace(&self) -> Option<&str> {
        self.services.messaging.namespace.as_deref()
    }

    fn messaging_tls_floor(&self) -> Option<Minimum> {
        self.services
            .messaging
            .tls
            .minimum
            .or(self.stack.tls_minimum.filter(|&floor| !floor.allows_http()))
    }

    pub(super) fn messaging_tls_exception(
        &self,
        profile: BrokerTlsProfile,
    ) -> anyhow::Result<Option<BrokerTlsException>> {
        let minimum = profile.minimum();
        if let Some(floor) = self.messaging_tls_floor() {
            ensure!(
                minimum.is_some_and(|mode| mode >= floor),
                "--messaging-tls-profile cannot lower the configured broker TLS minimum"
            );
        }
        if minimum.is_some_and(|mode| {
            mode < self
                .stack
                .tls_minimum
                .unwrap_or(Minimum::PostQuantum)
                .max(Minimum::PostQuantum)
        }) {
            return self.services.messaging.tls.exception();
        }
        Ok(None)
    }

    pub(super) fn validate_agent_tls(&self, minimum: Minimum) -> anyhow::Result<()> {
        ensure!(
            self.stack.tls_minimum.is_none_or(|floor| minimum >= floor),
            "--agent-tls-minimum cannot lower stack.tls_minimum"
        );
        Ok(())
    }

    pub(super) fn agent_http_limits(&self) -> Limits {
        let defaults = Limits::default();
        let http = &self.runtime.agent.http;
        Limits {
            max_request_bytes: http.max_request_bytes.unwrap_or(defaults.max_request_bytes),
            max_response_bytes: http
                .max_response_bytes
                .unwrap_or(defaults.max_response_bytes),
            max_streamed_response_bytes: http.max_streamed_response_bytes,
        }
    }

    pub(super) fn agent_tls(&self) -> (Minimum, Option<PathBuf>) {
        (
            self.stack.tls_minimum.unwrap_or_default(),
            self.runtime.agent.http.ca_file.clone(),
        )
    }

    pub(super) fn storage_tls_floor(&self) -> Option<Minimum> {
        self.stack.tls_minimum
    }

    pub(super) fn agent_server_certificate(&self) -> Option<ServerCertificate> {
        self.runtime.agent.http.server_certificate
    }

    pub(super) fn messaging_server_certificate(&self) -> Option<ServerCertificate> {
        self.services.messaging.tls.server_certificate
    }

    /// Share CLI range and enum validation with the deployment file.
    pub(super) fn configure(&self, command: Command) -> Command {
        let database = &self.services.database;
        let messaging = &self.services.messaging;
        let runtime = &self.runtime;
        let mut defaults = BTreeMap::new();
        macro_rules! default {
            ($id:literal, $value:expr) => {
                if let Some(value) = &$value {
                    defaults.insert($id, value.to_string());
                }
            };
        }
        default!(
            "database_pool_max_connections_per_target",
            database.max_connections
        );
        default!(
            "database_acquire_timeout_seconds",
            database.acquire_timeout_seconds
        );
        default!(
            "operation_timeout_seconds",
            database.operation_timeout_seconds
        );
        default!("control_database_alias", database.control_alias);
        default!("default_shard_database_alias", database.default_shard_alias);
        default!("shard_assignment_policy", database.shard_assignment_policy);
        default!("enabled", database.circuit_breaker.enabled);
        default!(
            "failure_threshold",
            database.circuit_breaker.failure_threshold
        );
        default!(
            "initial_open_seconds",
            database.circuit_breaker.initial_open_seconds
        );
        default!(
            "max_open_seconds",
            database.circuit_breaker.max_open_seconds
        );
        default!(
            "messaging_circuit_breaker_enabled",
            messaging.circuit_breaker.enabled
        );
        default!(
            "messaging_circuit_failure_threshold",
            messaging.circuit_breaker.failure_threshold
        );
        default!(
            "messaging_circuit_initial_open_seconds",
            messaging.circuit_breaker.initial_open_seconds
        );
        default!(
            "messaging_circuit_max_open_seconds",
            messaging.circuit_breaker.max_open_seconds
        );
        default!("max_inflight_chunks", runtime.worker.max_inflight_chunks);
        default!("case_batch_size", runtime.run_creation.case_batch_size);
        default!("case_page_budget", runtime.run_creation.case_page_budget);
        default!(
            "agent_max_request_bytes",
            runtime.agent.http.max_request_bytes
        );
        default!(
            "agent_max_streamed_response_bytes",
            runtime.agent.http.max_streamed_response_bytes
        );
        default!(
            "agent_max_response_bytes",
            runtime.agent.http.max_response_bytes
        );
        default!(
            "evaluator_http_policy_max_age_seconds",
            runtime.evaluator.http_policy_max_age_seconds
        );
        default!("tick_seconds", runtime.coordinator.tick_seconds);
        default!("lease_seconds", runtime.coordinator.lease_seconds);
        default!(
            "max_create_recovery_per_cycle",
            runtime.coordinator.max_create_recovery_per_cycle
        );
        default!(
            "max_dispatch_per_cycle",
            runtime.coordinator.max_dispatch_per_cycle
        );
        default!(
            "max_finalize_per_cycle",
            runtime.coordinator.max_finalize_per_cycle
        );
        default!(
            "max_aggregation_pages_per_cycle",
            runtime.coordinator.max_aggregation_pages_per_cycle
        );
        default!(
            "aggregation_time_budget_ms",
            runtime.coordinator.aggregation_time_budget_ms
        );
        default!(
            "aggregation_parallelism",
            runtime.coordinator.aggregation_parallelism
        );
        default!(
            "aggregation_database_parallelism",
            runtime.coordinator.aggregation_database_parallelism
        );
        default!(
            "run_chunk_dispatch_window_size",
            runtime.coordinator.run_chunk_dispatch_window_size
        );
        default!(
            "chunk_lease_recovery_batch_size",
            runtime.coordinator.chunk_lease_recovery_batch_size
        );
        default!(
            "chunk_lease_max_recoveries",
            runtime.coordinator.chunk_lease_max_recoveries
        );
        default!("outbox_batch_size", runtime.coordinator.outbox_batch_size);
        default!(
            "outbox_publish_parallelism",
            runtime.coordinator.outbox_publish_parallelism
        );
        default!(
            "outbox_lease_seconds",
            runtime.coordinator.outbox_lease_seconds
        );
        default!(
            "outbox_retry_delay_seconds",
            runtime.coordinator.outbox_retry_delay_seconds
        );
        default!("max_memory_bytes", runtime.worker.wasm.max_memory_bytes);
        default!("max_table_elements", runtime.worker.wasm.max_table_elements);
        default!("max_instances", runtime.worker.wasm.max_instances);
        default!("max_memories", runtime.worker.wasm.max_memories);
        default!("max_tables", runtime.worker.wasm.max_tables);
        default!(
            "fuel_per_evaluation",
            runtime.worker.wasm.fuel_per_evaluation
        );
        default!("timeout_ms", runtime.worker.wasm.timeout_ms);
        default!(
            "epoch_tick_interval_ms",
            runtime.worker.wasm.epoch_tick_interval_ms
        );
        default!(
            "max_concurrent_evaluations",
            runtime.worker.wasm.max_concurrent_evaluations
        );
        default!(
            "max_log_message_bytes",
            runtime.worker.wasm.max_log_message_bytes
        );
        default!("max_log_messages", runtime.worker.wasm.max_log_messages);

        if let Some(minimum) = self.stack.tls_minimum {
            defaults.insert("agent_tls_minimum", cli_name(minimum));
        }
        if let Some(minimum) = self.messaging_tls_floor() {
            let profile = match minimum {
                Minimum::Classical12 => BrokerTlsProfile::Classical12,
                Minimum::Classical13 => BrokerTlsProfile::Classical13,
                Minimum::PostQuantum => BrokerTlsProfile::PostQuantum,
                Minimum::Cnsa2 => BrokerTlsProfile::Cnsa2,
            };
            defaults.insert("messaging_tls_profile", cli_name(profile));
        }
        self.configure_command(command, &defaults)
    }

    fn configure_command(&self, command: Command, defaults: &BTreeMap<&str, String>) -> Command {
        // Local evaluator operations keep their own Wasm settings.
        let evaluator = matches!(
            command.get_name(),
            "evaluator" | "evaluators" | "test" | "package" | "publish"
        );
        command
            .mut_args(|arg| {
                let id = arg.get_id().as_str();
                let env = match id {
                    "database_url" => self.services.database.url_env.as_ref(),
                    "messaging_url" => self.services.messaging.url_env.as_ref(),
                    _ => None,
                };
                if let Some(env) = env {
                    return arg.env(env.clone()).hide_env_values(true);
                }
                let path = match id {
                    "agent_tls_ca_file" => self.runtime.agent.http.ca_file.as_ref(),
                    "messaging_tls_ca_file" => self.services.messaging.tls.ca_file.as_ref(),
                    _ => None,
                };
                if let Some(path) = path {
                    return arg
                        .env(None::<&str>)
                        .default_value(path.clone().into_os_string());
                }
                if (id == "storage_config" && self.services.storage.runs.is_some())
                    || (id == "registry_storage_config" && self.services.storage.registry.is_some())
                {
                    return arg.required(false).env(None::<&str>);
                }
                match defaults.get(id) {
                    Some(value) if !evaluator => arg.env(None::<&str>).default_value(value.clone()),
                    _ => arg,
                }
            })
            .mut_subcommands(|child| self.configure_command(child, defaults))
    }
}

fn cli_name(value: impl ValueEnum) -> String {
    value
        .to_possible_value()
        .expect("runtime value has a CLI spelling")
        .get_name()
        .to_owned()
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        io::Write,
    };

    use clap::{
        CommandFactory,
        FromArgMatches,
    };

    use super::*;
    use crate::cli::App;

    fn load(text: &str) -> anyhow::Result<SystemConfig> {
        let mut file = tempfile::NamedTempFile::new()?;
        file.write_all(text.as_bytes())?;
        SystemConfig::load(file.path())
    }

    #[test]
    fn asset_overrides_track_sources_and_effective_limits() -> anyhow::Result<()> {
        let config = load("[runtime.assets]\nmax_per_role=4\nmax_per_case=2")?;
        let overrides = config.runtime.assets;
        let report = overrides.describe("System.toml")?;
        assert_eq!(report["max_per_role"]["source"], "System.toml");
        assert_eq!(report["max_per_role"]["effective"], 2);
        assert_eq!(report["max_paths"]["source"], "default");
        let runtime = load("[runtime.assets]\nmax_media_attempts=2\npreparation_seconds=45")?
            .runtime
            .assets;
        assert_eq!(runtime.reader().max_media_attempts, 2);
        assert_eq!(
            runtime.describe("System.toml")?["preparation_seconds"]["effective"],
            45
        );
        assert_eq!(report["memory_bytes"]["default"], 128 << 20);
        assert_eq!(overrides.report()?["max_per_role"]["source"], "caller");
        assert_eq!(overrides.report()?["max_per_role"]["effective"], 2);
        for bad in [
            "max_paths='1'",
            "max_per_case=49",
            "max_media_attempts=17",
            "memory_bytes=1024",
            "spool_bytes=1",
            "preparation_seconds=601",
            "max_file_bytes=0",
            "max_case_bytes=1",
            "unknown=5",
        ] {
            assert!(load(&format!("[runtime.assets]\n{bad}")).is_err());
        }
        Ok(())
    }

    #[test]
    fn system_response_limit_matches_evidence_capacity() {
        let config =
            load("[runtime.agent.http]\nmax_request_bytes=1073741824\nmax_response_bytes=4194304")
                .unwrap();
        assert_eq!(config.agent_http_limits().max_request_bytes, 1 << 30);
        assert_eq!(config.agent_http_limits().max_response_bytes, 4_194_304);
        for value in ["4194305", "0", "18446744073709551616"] {
            let result = load(&format!("[runtime.agent.http]\nmax_response_bytes={value}"));
            let error = result.err().expect("invalid response ceiling accepted");
            if value == "4194305" {
                let message = error.to_string();
                for part in [
                    "runtime.agent.http.max_response_bytes",
                    "4194305",
                    "4194304",
                    "evidence",
                ] {
                    assert!(message.contains(part), "{message}");
                }
            }
        }
    }

    #[test]
    fn streamed_response_limit_requires_explicit_bounded_bytes() {
        assert!(
            load("")
                .unwrap()
                .agent_http_limits()
                .max_streamed_response_bytes
                .is_none()
        );
        for n in [1, 16_777_216] {
            let cfg = load(&format!(
                "[runtime.agent.http]\nmax_streamed_response_bytes={n}"
            ))
            .unwrap();
            assert_eq!(cfg.agent_http_limits().max_streamed_response_bytes, Some(n));
        }
        for invalid in ["0", "16777217", "'16MiB'"] {
            assert!(
                load(&format!(
                    "[runtime.agent.http]\nmax_streamed_response_bytes={invalid}"
                ))
                .is_err()
            );
        }
    }

    #[test]
    fn worker_response_limit_is_independent_of_request_limit() {
        let parse = |value: &str| {
            App::command().try_get_matches_from([
                "vigilo",
                "worker",
                "--messaging-url",
                "amqps://broker.example",
                "--agent-max-request-bytes",
                "1073741824",
                "--agent-max-response-bytes",
                value,
                "start",
            ])
        };
        for value in ["1", "4194304"] {
            parse(value).unwrap();
        }
        for value in ["4194305", "0", "18446744073709551616"] {
            let error = parse(value).unwrap_err();
            // The CLI logs clap context fields, not its formatted source chain.
            let message = error
                .context()
                .map(|(_, value)| value.to_string())
                .collect::<Vec<_>>()
                .join(" ");
            for part in [
                "--agent-max-response-bytes",
                value,
                "EVIDENCE_BYTES",
                "4194304",
            ] {
                assert!(message.contains(part), "{message}");
            }
        }
    }

    #[test]
    fn separate_storage_owners_and_worker_settings_use_existing_validators() -> anyhow::Result<()> {
        let config = load(
            r#"
[stack]
tls_minimum = "post-quantum"
[services.database]
max_connections = 7
[services.messaging.tls]
minimum = "classical12"
endpoint = "amqps://broker.example"
owner = "runtime tests"
reason = "fixture has a classical broker"
expires_at = "2999-01-01T00:00:00Z"
[runtime.worker]
max_inflight_chunks = 8
[runtime.worker.wasm]
max_instances = 12
[runtime.agent.http]
max_request_bytes = 12345
max_response_bytes = 2048
[runtime.evaluator.http]
requests = 3
[services.storage.runs]
binding_file = "runs.toml"
[services.storage.registry]
binding_file = "registry.toml"
presigned_uploads = "disabled"
"#,
        )?;
        let matches = config.configure(App::command()).try_get_matches_from([
            "vigilo",
            "worker",
            "--messaging-url",
            "amqps://broker.example",
            "start",
        ])?;
        let worker = matches.subcommand_matches("worker").unwrap();
        assert_eq!(worker.get_one::<u64>("max_instances"), Some(&12));
        assert_eq!(
            worker
                .subcommand_matches("start")
                .unwrap()
                .get_one::<u16>("max_inflight_chunks"),
            Some(&8)
        );
        assert_eq!(
            worker.get_one::<BrokerTlsProfile>("messaging_tls_profile"),
            Some(&BrokerTlsProfile::Classical12)
        );
        let app = App::from_arg_matches(&matches)?;
        assert_eq!(app.database_pool_max_connections_per_target, 7);
        let runtime = app.command.context_config("primary", &config)?;
        assert_eq!(runtime.agent_tls_minimum, Minimum::PostQuantum);
        assert_eq!(runtime.agent_http.max_request_bytes, 12345);
        assert_eq!(runtime.agent_http.max_response_bytes, 2048);
        let coordinator = config.configure(App::command()).try_get_matches_from([
            "vigilo",
            "coordinator",
            "--messaging-url",
            "amqps://broker.example",
            "once",
        ])?;
        let coordinator = App::from_arg_matches(&coordinator)?;
        assert_eq!(
            coordinator
                .command
                .context_config("primary", &config)?
                .agent_http
                .max_request_bytes,
            12345
        );
        assert_eq!(
            config.services.storage.runs.as_ref().unwrap().binding_file,
            std::env::temp_dir().join("runs.toml")
        );
        assert_eq!(config.storage_tls_floor(), Some(Minimum::PostQuantum));
        let registry = config.services.storage.registry.as_ref().unwrap();
        assert_eq!(
            registry.binding_file,
            std::env::temp_dir().join("registry.toml")
        );
        assert_eq!(registry.presigned_uploads, Some(PresignedUploads::Disabled));
        evaluator_requests::Service::configured(config.runtime.evaluator.http.unwrap())?;
        Ok(())
    }

    #[test]
    fn stack_minimum_applies_to_messaging_without_an_exception() -> anyhow::Result<()> {
        let config = load("[stack]\ntls_minimum = 'post-quantum'")?;
        let matches = config.configure(App::command()).try_get_matches_from([
            "vigilo",
            "coordinator",
            "--messaging-url",
            "amqp://broker.example",
            "once",
        ])?;
        let app = App::from_arg_matches(&matches)?;
        assert!(app.command.context_config("primary", &config).is_err());
        Ok(())
    }

    #[test]
    fn cli_tls_options_cannot_weaken_a_selected_stack_floor() -> anyhow::Result<()> {
        let config = load("[stack]\ntls_minimum = 'post-quantum'")?;
        for flag in ["--agent-tls-minimum", "--messaging-tls-profile"] {
            let args = config.configure(App::command()).try_get_matches_from([
                "vigilo",
                "coordinator",
                "--messaging-url",
                "amqps://broker.example",
                flag,
                "classical12",
                "once",
            ])?;
            let app = App::from_arg_matches(&args)?;
            assert!(
                app.command.context_config("primary", &config).is_err(),
                "{flag} weakened the configured floor"
            );
        }
        Ok(())
    }

    #[test]
    fn rejects_unknown_settings_and_weaker_tls_without_a_reason() {
        assert!(load("[stack]\ntls_minium = 'post-quantum'").is_err());
        assert!(load("[services.storage.runs]\nadapter = 's3'").is_err());
        assert!(load("[stack]\ntls_minimum = 'post-quantum'\n[services.messaging.tls]\nminimum = 'classical12'").is_err());
        let exception = "[services.messaging.tls]\nminimum = 'classical12'\nendpoint = 'amqps://broker.example'\nowner = 'fixture'\nreason = 'TLS 1.2 broker'";
        assert!(load(exception).is_err());
        assert!(load(&format!("{exception}\nexpires_at = '2000-01-01T00:00:00Z'")).is_err());
        let config = load("[runtime.worker]\nmax_inflight_chunks = 0").unwrap();
        assert!(
            config
                .configure(App::command())
                .try_get_matches_from([
                    "vigilo",
                    "worker",
                    "--messaging-url",
                    "amqp://broker.example",
                    "start"
                ])
                .is_err()
        );
    }

    #[test]
    fn system_config_resolves_distinct_storage_bindings() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let root = directory.path();
        let bindings = root.join("bindings");
        fs::create_dir(&bindings)?;
        fs::write(
            root.join("System.toml"),
            r#"
[services.storage.runs]
binding_file = "bindings/runs.toml"
[services.storage.registry]
binding_file = "bindings/registry.toml"
"#,
        )?;
        for name in ["runs", "registry"] {
            fs::write(
                bindings.join(format!("{name}.toml")),
                format!(
                    r#"
adapter = "s3"
alias = "fixture-storage"
bucket = "fixture-bucket"
prefix = "{name}"
region = "us-east-1"
"#,
                ),
            )?;
        }

        let config = SystemConfig::load(&root.join("System.toml"))?;
        let runs = config.services.storage.runs.unwrap().binding_file;
        let registry = config.services.storage.registry.unwrap().binding_file;
        assert_eq!(runs, bindings.join("runs.toml"));
        assert_eq!(registry, bindings.join("registry.toml"));
        let runs = crate::blob_storage::config::OwnerConfig::load(&runs)?;
        let registry = crate::blob_storage::config::OwnerConfig::load(&registry)?;
        assert_ne!(runs.binding_hash()?, registry.binding_hash()?);
        Ok(())
    }
}
