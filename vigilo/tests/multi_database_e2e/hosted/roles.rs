//! The three independently configured library roles share the normal distributed
//! workflows. An unavailable execution binding must leave healthy work usable.

use vigilo::operations::{
    Coordinator,
    DatabaseCredential,
    DatabasePurpose,
    RoleDatabaseBinding,
    RoleDatabaseBindings,
    RunClient,
    Worker,
    WorkerConfig,
};

use super::*;
use crate::deferred::HarnessServer;

const UNAVAILABLE: &str = "unavailable";

impl Fixture {
    fn role_bindings(
        &self,
        role: usize,
        unavailable: &str,
    ) -> anyhow::Result<RoleDatabaseBindings> {
        let mut databases = BTreeMap::new();
        let mut placements = vec![(PRIMARY_ALIAS, DatabasePurpose::Control, &*self.db.urls[0])];
        if role != 2 {
            placements.extend([
                (SHARD_ALIAS, DatabasePurpose::Execution, &*self.db.urls[1]),
                (UNAVAILABLE, DatabasePurpose::Execution, unavailable),
            ]);
        }
        for (alias, purpose, source) in placements {
            let mut url = url::Url::parse(source)?;
            url.set_username(&self.db.roles[role])
                .map_err(|_| anyhow::anyhow!("fixture username"))?;
            url.set_password(Some("fixture"))
                .map_err(|_| anyhow::anyhow!("fixture password"))?;
            let other_roles = (0..3)
                .filter(|&index| index != role)
                .map(|index| self.db.roles[index].clone())
                .collect::<Vec<_>>()
                .try_into()
                .unwrap();
            databases.insert(
                alias.into(),
                RoleDatabaseBinding {
                    purpose,
                    schema: "public".into(),
                    function_owner: self.db.roles[3].clone(),
                    credential: DatabaseCredential {
                        database_role: self.db.roles[role].clone(),
                        database_url: url.to_string(),
                    },
                    other_roles,
                },
            );
        }
        let mut config = RoleDatabaseBindings::new(
            PRIMARY_ALIAS.into(),
            SHARD_ALIAS.into(),
            "single-default".into(),
            databases,
        );
        config.acquire_timeout = Duration::from_secs(2);
        config.operation_timeout = Duration::from_secs(3);
        Ok(config)
    }

    async fn exercise_roles(&mut self) -> anyhow::Result<()> {
        self.setup_resources().await?;
        sqlx::query("INSERT INTO database_placements(alias,database_url_env,role,status) VALUES($1,'UNAVAILABLE_DATABASE_URL','shard','active')")
            .bind(UNAVAILABLE).execute(&self.db.admin[0]).await?;
        let unavailable = unavailable_postgres_url()?;
        let mut broker = BrokerConfig::new(std::env::var("MESSAGING_URL")?);
        broker.namespace = Some(self.namespace.clone());
        let owner = *self.owners.keys().next().unwrap();
        let caller = UserContext::new(owner, owner).map_err(anyhow::Error::msg)?;
        let registry =
            tokio::fs::read_to_string(std::env::var("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG")?)
                .await?;
        let user = RunClient::new_for_user(
            self.role_bindings(2, &unavailable)?,
            self.host.clone(),
            caller,
            None,
        )
        .await?
        .with_evaluator_registry(vigilo::operations::evaluators::RegistryBinding::new(
            &registry,
        )?);
        let coordinator = Coordinator::new(
            self.role_bindings(0, &unavailable)?,
            self.host.clone(),
            broker.clone(),
            vigilo::operations::CoordinatorOptions {
                tick_seconds: 1,
                ..Default::default()
            },
        )
        .await?;
        let bindings = self.role_bindings(1, &unavailable)?;
        let mut invalid = WorkerConfig::new(bindings.clone(), self.host.clone(), broker.clone());
        invalid.agent_http.max_response_bytes = 0;
        assert!(matches!(
            Worker::new(invalid).await,
            Err(vigilo::operations::Error::InvalidConfiguration(_))
        ));

        let mut config = WorkerConfig::new(bindings, self.host.clone(), broker);
        config.agent_http.max_response_bytes = 4 * 1024;
        config.agent_credentials_allow_http_loopback = true;
        config.agent_tls_minimum = vigilo::tls::Minimum::Classical12;
        let worker = Worker::new(config).await?;
        assert!(worker.invocations().is_none());

        let upload = self.upload(owner, 101).await?;
        let run = Uuid::now_v7();
        self.object_owners.insert(run, owner);
        let prepared = user
            .prepare_run(self.input(run, upload)?, &self.stop)
            .await?;
        let other =
            user.for_caller(UserContext::new(owner, Uuid::now_v7()).map_err(anyhow::Error::msg)?)?;
        assert!(matches!(
            other.describe(&prepared).await,
            Err(vigilo::operations::Error::Conflict(_))
        ));
        let accepted = user.accept_run(prepared, &self.stop).await?;
        assert_eq!(accepted.data.run_id, run);
        let cancel = self.stop.clone();
        self.tasks
            .push(tokio::spawn(async move { coordinator.run(cancel).await }));
        let cancel = self.stop.clone();
        self.tasks
            .push(tokio::spawn(async move { worker.run(cancel).await }));
        self.sample_oracle(run, 101).await?;
        assert_eq!(self.agent.calls.load(Ordering::SeqCst), 101);
        let published: i64 = sqlx::query_scalar("SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='run.completed'")
            .bind(run).fetch_one(&self.db.admin[0]).await?;
        assert_eq!(published, 1);
        Ok(())
    }

    async fn exercise_invocation_tls(&mut self) -> anyhow::Result<()> {
        use rustls::crypto::aws_lc_rs::kx_group::{
            X25519,
            X25519MLKEM768,
        };
        use vigilo::{
            operations::ExecutionControl,
            tls::Minimum,
        };

        let issuer = Arc::new(callbacks::Issuer::default());
        self.callback_issuer = Some(issuer.clone());
        self.setup().await?;
        let owner = *self.owners.keys().next().unwrap();
        let user = self.user(owner);
        let upload = self.upload(owner, 1).await?;
        let db = self.db.admin[1].clone();
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/evaluator-http-tls/test-root.pem");
        let unavailable = unavailable_postgres_url()?;
        let mut broker = BrokerConfig::new(std::env::var("MESSAGING_URL")?);
        broker.namespace = Some(self.namespace.clone());
        let coordinator = Coordinator::new(
            self.role_bindings(0, &unavailable)?,
            self.host.clone(),
            broker.clone(),
            Default::default(),
        )
        .await?;
        let mut worker_config = WorkerConfig::new(
            self.role_bindings(1, &unavailable)?,
            self.host.clone(),
            broker.clone(),
        );
        worker_config.agent_credentials_allow_http_loopback = true;
        worker_config.agent_tls_minimum = Minimum::Classical12;
        worker_config.callback_issuer = Some(issuer.clone());
        let worker = Worker::new(worker_config).await?;

        for (group, trust, correct_host) in [
            (X25519MLKEM768, true, true),
            (X25519, true, true),
            (X25519MLKEM768, false, true),
            (X25519MLKEM768, true, false),
        ] {
            let server = HarnessServer::start_tls(group)?;
            let mut config = WorkerConfig::new(
                self.role_bindings(1, &unavailable)?,
                self.host.clone(),
                broker.clone(),
            );
            config.agent_tls_minimum = Minimum::PostQuantum;
            config.agent_tls_ca_file = trust.then(|| root.clone());
            config.callback_issuer = Some(issuer.clone());
            let invocations = Worker::new(config)
                .await?
                .invocations()
                .context("callback service")?;
            let base = if correct_host {
                server.base.clone()
            } else {
                server.base.replace("127.0.0.1", "localhost")
            };
            let run = Uuid::now_v7();
            self.object_owners.insert(run, owner);
            let mut input = self.input(run, upload)?;
            input.profile["harness"]["completion"] = json!({"kind":"callback","deadline_secs":120});
            input.profile["harness"]["capabilities"] = json!({"idempotent_submission":false,"cancellation":{"url":format!("{base}/cancel")}});
            let prepared = user.runs().prepare_run(input, &self.stop).await?;
            user.runs().accept_run(prepared, &self.stop).await?;
            coordinator.once().await?;
            assert_eq!(worker.once().await?, 1);
            let status: String = sqlx::query_scalar(
                "SELECT invocation_status::text FROM execution_attempts WHERE run_id=$1",
            )
            .bind(run)
            .fetch_one(&db)
            .await?;
            assert_eq!(
                status, "waiting",
                "submission must be accepted before cancellation"
            );
            user.control_run(run, ExecutionControl::Revoked).await?;
            coordinator.once().await?;
            let target = issuer.last_target().context("issued callback target")?;
            assert_eq!(target.run_id, run);
            invocations.advance(&target).await?;
            let qualified =
                group.name() == rustls::NamedGroup::X25519MLKEM768 && trust && correct_host;
            let attempts: (i32, Option<String>) = sqlx::query_as("SELECT invocation_cancel_attempts,invocation_cancel_result FROM execution_attempts WHERE run_id=$1")
                .bind(run).fetch_one(&db).await?;
            assert!(
                attempts.0 > 0,
                "invocation service must attempt remote cancellation"
            );
            assert_eq!(attempts.1.as_deref() == Some("accepted"), qualified);
            assert_eq!(
                server.cancellations(),
                usize::from(qualified),
                "group {:?}, trust {trust}, correct host {correct_host}",
                group.name()
            );
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn role_specific_constructors_advance_healthy_work() -> anyhow::Result<()> {
    if std::env::var(E2E_ENABLED_ENV).ok().as_deref() != Some("1") {
        return Ok(());
    }
    let mut fixture = Fixture::new().await?;
    let run = std::panic::AssertUnwindSafe(Box::pin(fixture.exercise_roles()))
        .catch_unwind()
        .await;
    let cleanup = fixture.cleanup().await;
    match run {
        Ok(run) => run.and(cleanup),
        Err(panic) => {
            cleanup?;
            std::panic::resume_unwind(panic);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dedicated_worker_enforces_agent_tls_on_callback_cancellation() -> anyhow::Result<()> {
    if std::env::var(E2E_ENABLED_ENV).ok().as_deref() != Some("1") {
        return Ok(());
    }
    let mut fixture = Fixture::new().await?;
    let run = std::panic::AssertUnwindSafe(Box::pin(fixture.exercise_invocation_tls()))
        .catch_unwind()
        .await;
    let cleanup = fixture.cleanup().await;
    match run {
        Ok(run) => run.and(cleanup),
        Err(panic) => {
            cleanup?;
            std::panic::resume_unwind(panic);
        }
    }
}
