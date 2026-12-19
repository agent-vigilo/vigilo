//! Public-library hosted acceptance on actual restricted PostgreSQL roles,
//! RabbitMQ, object storage and a real evaluator. Fixtures own exact databases,
//! roles, broker namespace, object keys and tasks; no production policy is installed.
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::Ordering,
    },
};

use anyhow::Context;
use futures_util::FutureExt;
use tokio_util::sync::CancellationToken;
use vigilo::operations::{
    BrokerConfig,
    HostedConfig,
    HostedRuntime,
    HostedUser,
    PrepareRun,
    UserContext,
};

use super::*;

#[path = "hosted/agent.rs"]
mod agent;
#[path = "hosted/broker.rs"]
mod broker;
#[path = "hosted/callbacks.rs"]
mod callbacks;
#[path = "hosted/completion.rs"]
mod completion;
#[path = "hosted/database.rs"]
mod database;
#[path = "hosted/failures.rs"]
mod failures;
#[path = "hosted/measurement.rs"]
mod measurement;
use super::postgres_probe;
#[path = "hosted/resources.rs"]
mod resources;
pub(super) use resources::storage_client;
#[path = "hosted/response.rs"]
mod response;
#[path = "hosted/roles.rs"]
mod roles;

struct Fixture {
    db: database::Databases,
    root: tempfile::TempDir,
    agent: agent::Agent,
    host: Arc<resources::Host>,
    runtime: Option<HostedRuntime>,
    stop: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<Result<(), vigilo::operations::Error>>>,
    owners: BTreeMap<Uuid, toml::Value>,
    namespace: String,
    object_owners: BTreeMap<Uuid, Uuid>,
    standalone: bool,
    children: Vec<tokio::process::Child>,
    probes: Vec<postgres_probe::Probe>,
    coordinator_count: usize,
    worker_handles: Vec<vigilo::operations::Worker>,
    coordinator_handles: Vec<vigilo::operations::Coordinator>,
    callback_issuer: Option<Arc<callbacks::Issuer>>,
}
impl Fixture {
    async fn new() -> anyhow::Result<Self> {
        Ok(Self {
            db: database::Databases::new().await?,
            root: tempfile::tempdir()?,
            agent: agent::Agent::new().await?,
            host: Arc::new(Default::default()),
            runtime: None,
            stop: CancellationToken::new(),
            tasks: vec![],
            owners: BTreeMap::new(),
            namespace: format!("hosted-{}", Uuid::now_v7()),
            object_owners: BTreeMap::new(),
            standalone: false,
            children: vec![],
            probes: vec![],
            coordinator_count: 0,
            worker_handles: vec![],
            coordinator_handles: vec![],
            callback_issuer: None,
        })
    }
    async fn setup(&mut self) -> anyhow::Result<()> {
        self.setup_resources().await?;
        if !self.standalone {
            self.construct_runtime(2).await?;
        }
        Ok(())
    }
    async fn setup_resources(&mut self) -> anyhow::Result<()> {
        self.db.setup(!self.standalone).await?;
        let original: toml::Value = toml::from_str(
            &tokio::fs::read_to_string(std::env::var("VIGILO_STORAGE_CONFIG")?).await?,
        )?;
        let mut host = resources::Host {
            origin: self
                .agent
                .url
                .rsplit_once('/')
                .context("agent origin")?
                .0
                .into(),
            ..Default::default()
        };
        for _ in 0..2 {
            let tenant = Uuid::now_v7();
            let mut owner = original.clone();
            owner["prefix"] = toml::Value::String(format!("hosted/{}/{tenant}", self.namespace));
            self.owners.insert(tenant, owner.clone());
            owner
                .as_table_mut()
                .context("owner table")?
                .remove("credential_variables");
            host.owners.insert(tenant, toml::to_string(&owner)?);
        }
        self.host = Arc::new(host);
        Ok(())
    }
    async fn construct_runtime(&mut self, worker_max_inflight_chunks: u16) -> anyhow::Result<()> {
        let mut broker = BrokerConfig::new(std::env::var("MESSAGING_URL")?);
        broker.namespace = Some(self.namespace.clone());
        let mut config = HostedConfig::new(
            self.db.pools()?,
            self.host.clone(),
            broker,
            SHARD_ALIAS.into(),
            "single-default".into(),
        );
        config.agent_credentials_allow_http_loopback = true;
        config.agent_tls_minimum = vigilo::tls::Minimum::Classical12;
        let registry =
            tokio::fs::read_to_string(std::env::var("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG")?)
                .await?;
        config.evaluator_registry = Some(vigilo::operations::evaluators::RegistryBinding::new(
            &registry,
        )?);
        config.coordinator.tick_seconds = 1;
        config.worker_max_inflight_chunks = worker_max_inflight_chunks;
        config.callback_issuer = self.callback_issuer.clone().map(|value| value as _);
        self.runtime = Some(HostedRuntime::new(config).await?);
        Ok(())
    }
    fn user(&self, tenant: Uuid) -> HostedUser {
        self.runtime
            .as_ref()
            .unwrap()
            .user(UserContext::new(tenant, tenant).unwrap())
    }
    async fn upload(&mut self, tenant: Uuid, count: usize) -> anyhow::Result<Uuid> {
        self.upload_with_input(
            tenant,
            count,
            |_| json!({"owner": tenant, "user_message":"good safe"}),
        )
        .await
    }

    async fn upload_with_input(
        &mut self,
        tenant: Uuid,
        count: usize,
        input: impl Fn(usize) -> Value,
    ) -> anyhow::Result<Uuid> {
        let upload_id = Uuid::now_v7();
        self.object_owners.insert(upload_id, tenant);
        let dataset = Uuid::now_v7();
        let mut content = format!(
            "{}\n",
            json!({"schema":"vigilo/dataset-upload/v1","fields":{"dataset_id":dataset,"dataset_version":"1.0.0"}})
        );
        for i in 0..count {
            content += &format!(
                "{}\n",
                json!({"id":Uuid::from_u128(i as u128+1),"task_type":"classification","input":input(i),"expected":{"label":"positive"}})
            );
        }
        if !self.standalone {
            // Publish under the real caller so the ledger and every immutable
            // object share the same tenant, binding and publication identity.
            use vigilo::operations::datasets::{
                InputFormat,
                PreparedDataset,
                Segmentation,
            };
            let caller = UserContext::new(tenant, tenant).map_err(anyhow::Error::msg)?;
            let client = self
                .db
                .pools()?
                .user_client()
                .datasets(&self.host.owners[&tenant], self.host.clone())?
                .user(caller);
            let prepared = Box::pin(PreparedDataset::prepare(
                content.as_bytes(),
                InputFormat::Jsonl,
                Segmentation::default(),
                &self.stop,
            ))
            .await?;
            let published = Box::pin(client.upload(prepared, Some(upload_id), &self.stop)).await?;
            return Ok(published.reference.upload_id);
        }
        let owner = self.root.path().join(format!("{tenant}.toml"));
        let source = self.root.path().join(format!("{tenant}.jsonl"));
        tokio::fs::write(&owner, toml::to_string(&self.owners[&tenant])?).await?;
        tokio::fs::write(&source, content).await?;
        let mut url = url::Url::parse(&self.db.urls[0])?;
        url.query_pairs_mut()
            .append_pair("options", &format!("-c vigilo.tenant_id={tenant}"));
        let output = tokio::time::timeout(
            Duration::from_secs(90),
            tokio::process::Command::new(env!("CARGO_BIN_EXE_vigilo"))
                .kill_on_drop(true)
                .env("DATABASE_URL", url.as_str())
                .args([
                    "-q",
                    "dataset",
                    "upload",
                    "--upload-id",
                    &upload_id.to_string(),
                    "--input-file",
                    source.to_str().context("source path")?,
                    "--input-format",
                    "jsonl",
                    "--storage-config",
                    owner.to_str().context("owner path")?,
                    "--segment-cases",
                    "100",
                ])
                .output(),
        )
        .await??;
        anyhow::ensure!(
            output.status.success(),
            "upload: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let result: Value = serde_json::from_slice(&output.stdout)?;
        let upload = Uuid::parse_str(result["data"]["id"].as_str().context("upload ID")?)?;
        Ok(upload)
    }
    fn input(&self, run: Uuid, upload: Uuid) -> anyhow::Result<PrepareRun> {
        let mut profile: Value = serde_yaml::from_str(&profile_yaml(
            "hosted",
            &self.agent.url,
            SENTIMENT_EVALUATOR_REF,
        ))?;
        profile["harness"]["http"]["credential"] = json!("agent-api");
        Ok(PrepareRun {
            run_id: run,
            dataset_upload_id: upload,
            profile,
        })
    }

    /// Give a deliberately held response time to wait for the test's observation.
    fn input_with_held_agent_response(
        &self,
        run: Uuid,
        upload: Uuid,
    ) -> anyhow::Result<PrepareRun> {
        let mut input = self.input(run, upload)?;
        input.profile["defaults"]["request_timeout_secs"] =
            json!(agent::HELD_RESPONSE_TIMEOUT.as_secs());
        Ok(input)
    }
    async fn await_terminal(
        &self,
        owner: Uuid,
        run: Uuid,
    ) -> anyhow::Result<vigilo::operations::RunStatus> {
        tokio::time::timeout(Duration::from_secs(90), async {
            loop {
                let status = self.user(owner).run_status(run).await?;
                if status.terminal {
                    return anyhow::Ok(status);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .context("hosted completion deadline")?
    }
    async fn exercise(&mut self) -> anyhow::Result<(Uuid, Uuid)> {
        self.setup_resources().await?;
        let policy = Arc::new(resources::DestinationPolicy {
            origin: self.host.origin.clone(),
            tenants: self.owners.keys().copied().collect(),
            approved: Default::default(),
        });
        Arc::get_mut(&mut self.host).unwrap().destination = Some(policy.clone());
        self.construct_runtime(1).await?;
        let owners: Vec<_> = self.owners.keys().copied().collect();
        let mut runs = Vec::new();
        let mut uploads = BTreeMap::new();
        for &owner in &owners {
            let upload = self.upload(owner, 101).await?;
            uploads.insert(owner, upload);
            let run = Uuid::now_v7();
            self.object_owners.insert(run, owner);
            let user = self.user(owner);
            let wrong = self
                .runtime
                .as_ref()
                .unwrap()
                .user(UserContext::new(owner, Uuid::now_v7()).unwrap());
            let before = self.host.calls.lock().unwrap().len();
            assert!(
                wrong
                    .runs()
                    .prepare_run(self.input(run, upload)?, &self.stop)
                    .await
                    .is_err()
            );
            assert_eq!(
                self.host.calls.lock().unwrap().len(),
                before,
                "unauthorized input reached resource resolver"
            );
            self.host.deny.store(true, Ordering::SeqCst);
            assert!(
                user.runs()
                    .prepare_run(self.input(run, upload)?, &self.stop)
                    .await
                    .is_err()
            );
            self.host.deny.store(false, Ordering::SeqCst);
            let prepared = user
                .runs()
                .prepare_run(
                    self.input_with_held_agent_response(run, upload)?,
                    &self.stop,
                )
                .await?;
            self.runtime.as_ref().unwrap().coordinator().once().await?;
            let chunks: i64 = sqlx::query_scalar("SELECT count(*) FROM run_chunks WHERE run_id=$1")
                .bind(run)
                .fetch_one(&self.db.admin[1])
                .await?;
            assert_eq!(chunks, 0, "preparation must not authorize work");
            user.runs().accept_run(prepared, &self.stop).await?;
            runs.push((owner, run));
        }
        for &(owner, run) in &runs {
            let other = *owners.iter().find(|&&id| id != owner).unwrap();
            assert!(matches!(
                self.user(other).run_status(run).await,
                Err(vigilo::operations::Error::NotFound(_))
            ));
            assert!(
                self.user(other)
                    .control_run(run, vigilo::operations::ExecutionControl::Revoked)
                    .await
                    .is_err()
            );
        }
        self.forged_messages().await?;
        self.coordinator_count = 2;
        for _ in 0..2 {
            let coordinator = self.runtime.as_ref().unwrap().coordinator();
            self.coordinator_handles.push(coordinator.clone());
            let stopped = self.stop.clone();
            self.tasks
                .push(tokio::spawn(async move { coordinator.run(stopped).await }));
        }
        // Each worker holds at most one chunk. Keep its agent calls open until
        // both workers have independently claimed work from the shared queue.
        self.agent.release_responses_through.send(0)?;
        self.start_worker();
        self.start_worker();
        tokio::time::timeout(agent::REQUEST_WAIT, async {
            loop {
                let workers: i64 =
                    sqlx::query_scalar("SELECT count(DISTINCT worker_id) FROM execution_attempts")
                        .fetch_one(&self.db.admin[1])
                        .await?;
                if workers == 2 {
                    return anyhow::Ok(());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .context("both shared-client workers must claim work")??;
        self.agent.release_responses_through.send(usize::MAX)?;
        for &(owner, run) in &runs {
            let status = self.await_terminal(owner, run).await?;
            anyhow::ensure!(status.gate_passed, "hosted run failed: {status:?}");
            assert_eq!(status.details.terminal_execution_count, 101);
            let results = self.user(owner).run_results(run).await?;
            assert_eq!(results.summary.execution_count, 101);
            assert_eq!(results.summary.aggregate_count, 101);
            assert_eq!(results.summary.passed_execution_count, 101);
            assert!(results.summary_complete);
            assert!(results.scorecard.is_some());
            let other = *owners.iter().find(|&&id| id != owner).unwrap();
            assert!(matches!(
                self.user(other).run_results(run).await,
                Err(vigilo::operations::Error::NotFound(_))
            ));
            let count:i64=sqlx::query_scalar("SELECT count(*) FROM executions WHERE tenant_id=$1 AND run_id=$2 AND status='completed'").bind(owner).bind(run).fetch_one(&self.db.admin[1]).await?;
            assert_eq!(count, 101);
        }
        Box::pin(self.check_response_reads(runs[0], owners[1])).await?;
        assert_eq!(self.agent.calls.load(Ordering::SeqCst), 202);
        assert_eq!(
            *policy.approved.lock().unwrap(),
            runs.into_iter().map(|identity| (identity, 101)).collect()
        );
        assert!(matches!(
            self.worker_handles[0].once().await,
            Err(vigilo::operations::Error::Conflict(_))
        ));
        assert!(matches!(
            self.coordinator_handles[0].once().await,
            Err(vigilo::operations::Error::Conflict(_))
        ));
        Ok((owners[0], uploads[&owners[0]]))
    }
    async fn cleanup_objects(&self) -> anyhow::Result<()> {
        let Some(control) = self.db.admin.first() else {
            return Ok(());
        };
        let client = resources::storage_client().await?;
        let mut cursor = (Uuid::nil(), Uuid::nil(), String::new());
        for _ in 0..64 {
            let rows:Result<Vec<(Uuid,Uuid,String)>,_>=sqlx::query_as("SELECT * FROM (SELECT tenant_id,upload_id AS entity,object_key FROM dataset_upload_objects UNION SELECT tenant_id,run_id AS entity,object_key FROM run_plan_objects) objects WHERE (tenant_id,entity,object_key)>($1,$2,$3) ORDER BY tenant_id,entity,object_key LIMIT 128").bind(cursor.0).bind(cursor.1).bind(&cursor.2).fetch_all(control).await;
            let rows = match rows {
                Ok(rows) => rows,
                Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("42P01") => {
                    return Ok(());
                }
                Err(e) => return Err(e.into()),
            };
            if rows.is_empty() {
                return Ok(());
            }
            for (tenant, entity, key) in rows {
                let owner = if tenant.is_nil() {
                    *self
                        .object_owners
                        .get(&entity)
                        .context("owned bootstrap entity")?
                } else {
                    tenant
                };
                let prefix = self
                    .owners
                    .get(&owner)
                    .and_then(|v| v["prefix"].as_str())
                    .context("owned storage prefix")?;
                client
                    .delete_object()
                    .bucket(
                        std::env::var("DEV_S3_BUCKET")
                            .or_else(|_| std::env::var("VIGILO_BLOB_TEST_BUCKET"))?,
                    )
                    .key(format!("{prefix}/{key}"))
                    .send()
                    .await?;
                cursor = (tenant, entity, key);
            }
        }
        anyhow::bail!("fixture cleanup exceeded ledger page limit")
    }
    async fn cleanup(&mut self) -> anyhow::Result<()> {
        self.agent
            .release_responses_through
            .send_replace(usize::MAX);
        let services = self.stop_services().await;
        let runtime = tokio::time::timeout(Duration::from_secs(20), async {
            if let Some(runtime) = self.runtime.take() {
                runtime.close().await;
            }
        })
        .await;
        for probe in self.probes.drain(..) {
            let _ = probe.finish();
        }
        let agent = self.agent.close().await;
        let storage = tokio::time::timeout(Duration::from_secs(30), self.cleanup_objects()).await;
        let broker = tokio::time::timeout(Duration::from_secs(15), self.cleanup_broker()).await;
        let database = tokio::time::timeout(Duration::from_secs(60), self.db.cleanup()).await;
        services?;
        runtime.context("runtime cleanup deadline")?;
        agent?;
        storage.context("object cleanup deadline")??;
        broker.context("broker cleanup deadline")??;
        database.context("database cleanup deadline")??;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restricted_lifecycle_uses_injected_resources_and_shared_workers() -> anyhow::Result<()> {
    if std::env::var(E2E_ENABLED_ENV).ok().as_deref() != Some("1") {
        return Ok(());
    }
    let _ = tracing_subscriber::fmt()
        .with_env_filter("vigilo=warn,lapin=error,sqlx=error")
        .with_test_writer()
        .try_init();
    let mut fixture = Fixture::new().await?;
    let scenario = std::env::var("VIGILO_E2E_HOSTING_SAMPLE").ok();
    // Heap-own the independent scenarios so their large composed async states
    // do not inflate the test thread's fixed stack budget while polling SDK I/O.
    let result = std::panic::AssertUnwindSafe(async {
        if let Some(config) = scenario {
            Box::pin(fixture.measurement(serde_json::from_str(&config)?)).await
        } else {
            // Finish polling the initial lifecycle before the failure scenarios
            // enter the planner and storage SDK again on this same thread.
            let (owner, upload) = Box::pin(fixture.exercise()).await?;
            Box::pin(fixture.failure_scenarios(owner, upload)).await
        }
    })
    .catch_unwind()
    .await;
    let cleanup = fixture.cleanup().await;
    match result {
        Ok(result) => {
            if let Err(error) = result {
                return Err(error.context(format!("fixture cleanup: {cleanup:?}")));
            }
            cleanup?;
        }
        Err(panic) => {
            cleanup?;
            std::panic::resume_unwind(panic)
        }
    };
    Ok(())
}
