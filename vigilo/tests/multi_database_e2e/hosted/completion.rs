//! A durable RabbitMQ subscription observes completion through the library's
//! wire contract and reads it with independently authorized caller context.

use std::process::Stdio;

use lapin::{
    Connection,
    ConnectionProperties,
    ExchangeKind,
    message::BasicGetMessage,
    options::*,
    types::FieldTable,
};
use tokio::io::AsyncWriteExt as _;
use vigilo::operations::{
    AdmissionProgress,
    AggregationProgress,
    Error,
    RunCompletedEventV1,
    RunTarget,
    UserClient,
};

use super::*;

async fn next_delivery(channel: &lapin::Channel, queue: &str) -> anyhow::Result<BasicGetMessage> {
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            if let Some(message) = channel
                .basic_get(queue.into(), BasicGetOptions::default())
                .await?
            {
                return Ok(message);
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .context("completion delivery deadline")?
}

impl Fixture {
    async fn verify_independent_read(
        &self,
        owner: Uuid,
        body: &[u8],
        expected: &vigilo::operations::RunResults,
    ) -> anyhow::Result<()> {
        let Some(binary) = std::env::var_os("VIGILO_TEST_COMPLETION_CONSUMER") else {
            return Ok(());
        };
        let role = &self.db.roles[2];
        let url = |index: usize| -> anyhow::Result<url::Url> {
            let mut url = url::Url::parse(&self.db.urls[index])?;
            url.set_username(role)
                .map_err(|()| anyhow::anyhow!("fixture username"))?;
            url.set_password(Some("fixture"))
                .map_err(|()| anyhow::anyhow!("fixture password"))?;
            Ok(url)
        };
        let mut child = tokio::process::Command::new(binary)
            .arg("completion")
            .env("VIGILO_CONSUMER_TENANT", owner.to_string())
            .env("VIGILO_CONSUMER_ACTOR", owner.to_string())
            .env("VIGILO_CONSUMER_DATABASE_ROLE", role)
            .env("VIGILO_CONSUMER_DATABASE_URL", url(0)?.as_str())
            .env("VIGILO_CONSUMER_EXECUTION_ALIAS", SHARD_ALIAS)
            .env("VIGILO_CONSUMER_EXECUTION_URL", url(1)?.as_str())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let mut input = child.stdin.take().context("consumer stdin")?;
        input.write_all(body).await?;
        drop(input);
        let output = tokio::time::timeout(Duration::from_secs(20), child.wait_with_output())
            .await
            .context("independent completion consumer deadline")??;
        anyhow::ensure!(
            output.status.success(),
            "independent completion consumer: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout)?,
            serde_json::to_value(expected)?
        );
        Ok(())
    }

    async fn exercise_completion_subscription(&mut self, mixed: bool) -> anyhow::Result<()> {
        self.setup().await?;
        let runtime = self.runtime.as_ref().unwrap().clone();
        let coordinator = runtime.coordinator();
        let broker = std::env::var("MESSAGING_URL")?;
        let queue = format!("vigilo.{}.completion-test", self.namespace);
        let exchange = format!("vigilo.{}.events", self.namespace);
        let first_connection =
            Connection::connect(&broker, ConnectionProperties::default()).await?;
        let channel = first_connection.create_channel().await?;
        channel
            .exchange_declare(
                exchange.as_str().into(),
                ExchangeKind::Topic,
                ExchangeDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await?;
        channel
            .queue_declare(
                queue.as_str().into(),
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await?;
        channel
            .queue_bind(
                queue.as_str().into(),
                exchange.as_str().into(),
                RunCompletedEventV1::ROUTING_KEY.into(),
                QueueBindOptions::default(),
                FieldTable::default(),
            )
            .await?;

        let mut owners = self.owners.keys().copied();
        let owner = owners.next().context("run owner")?;
        let other = owners.next().context("other owner")?;
        let (upload, passed, failed, errored, gate) = if mixed {
            let upload = self
                .upload_with_input(owner, 6, |i| match i {
                    0 => json!({"owner": other, "user_message":"good safe"}),
                    1 | 2 => json!({"owner": owner, "user_message":"good safe", "fixture_response_text":"terrible"}),
                    _ => json!({"owner": owner, "user_message":"good safe"}),
                })
                .await?;
            (upload, 3, 2, 1, "fail")
        } else {
            (self.upload(owner, 101).await?, 101, 0, 0, "pass")
        };
        let run = Uuid::now_v7();
        self.object_owners.insert(run, owner);
        let user = self.user(owner);
        let prepared = user
            .runs()
            .prepare_run(self.input(run, upload)?, &self.stop)
            .await?;
        user.runs().accept_run(prepared, &self.stop).await?;
        if mixed {
            drive_targeted_completion(&runtime, &self.host, owner, other, run, &self.stop).await?;
        } else {
            let stop = self.stop.clone();
            self.tasks
                .push(tokio::spawn(async move { coordinator.run(stop).await }));
            self.start_worker();
            self.start_worker();
        }

        let first = next_delivery(&channel, &queue).await?;
        assert_eq!(first.routing_key.as_str(), RunCompletedEventV1::ROUTING_KEY);
        assert!(!first.redelivered);
        let event: RunCompletedEventV1 = serde_json::from_slice(&first.data)?;
        assert_eq!((event.tenant_id, event.run_id), (owner, run));
        assert_eq!(event.gate_status, gate);
        assert_eq!(event.terminal_execution_count, passed + failed + errored);
        assert_eq!(event.passed_execution_count, passed);
        assert_eq!(event.failed_execution_count, failed);
        assert_eq!(event.errored_execution_count, errored);
        let message_id = format!("run:{run}:completed");
        assert_eq!(
            first.properties.message_id().as_ref().unwrap().as_str(),
            message_id
        );
        assert_eq!(first.properties.delivery_mode(), &Some(2));
        assert_eq!(
            first.properties.content_type().as_ref().unwrap().as_str(),
            "application/json"
        );

        let pools = self.db.pools()?;
        let authorized = UserContext::new(owner, owner).map_err(anyhow::Error::msg)?;
        let client: UserClient = pools.user_client();
        let committed = client.run_results(authorized, event.run_id).await?;
        assert_eq!(committed.details.run_id, run);
        assert_eq!(committed.details.run_key, event.run_key);
        assert_eq!(committed.details.status, "completed");
        assert_eq!(committed.details.gate_status, event.gate_status);
        assert_eq!(committed.summary.passed_execution_count, i64::from(passed));
        assert_eq!(committed.summary.failed_execution_count, i64::from(failed));
        assert_eq!(committed.summary.error_execution_count, i64::from(errored));
        assert!(committed.summary_complete);
        assert!(committed.scorecard.is_some());
        for denied in [
            UserContext::new(other, other).map_err(anyhow::Error::msg)?,
            UserContext::new(owner, Uuid::now_v7()).map_err(anyhow::Error::msg)?,
        ] {
            assert!(matches!(
                client.run_results(denied, event.run_id).await,
                Err(vigilo::operations::Error::NotFound(_))
            ));
        }

        self.verify_independent_read(owner, &first.data, &committed)
            .await?;

        // Processing finished, but the consumer disconnected before its ack.
        first_connection
            .close(200, "restart before ack".into())
            .await?;
        let restarted = Connection::connect(&broker, ConnectionProperties::default()).await?;
        let channel = restarted.create_channel().await?;
        let repeated = next_delivery(&channel, &queue).await?;
        assert!(repeated.redelivered);
        assert_eq!(repeated.data, first.data);
        assert_eq!(
            repeated.properties.message_id(),
            first.properties.message_id()
        );
        let event: RunCompletedEventV1 = serde_json::from_slice(&repeated.data)?;
        assert_eq!(
            pools
                .user_client()
                .run_results(authorized, event.run_id)
                .await?,
            committed
        );
        self.verify_independent_read(owner, &repeated.data, &committed)
            .await?;
        assert!(repeated.ack(BasicAckOptions::default()).await?);
        assert!(
            channel
                .basic_get(queue.as_str().into(), BasicGetOptions::default())
                .await?
                .is_none()
        );
        restarted
            .close(200, "completion acknowledged".into())
            .await?;
        pools.close().await;
        if !mixed {
            self.sample_oracle(run, 101).await?;
        }
        Ok(())
    }
}

/// Drive one admitted shard through the public targeted scheduler API and
/// verify that stale or out-of-scope requests cannot advance its state.
async fn drive_targeted_completion(
    runtime: &HostedRuntime,
    host: &resources::Host,
    owner: Uuid,
    other: Uuid,
    run_id: Uuid,
    stop: &CancellationToken,
) -> anyhow::Result<()> {
    let coordinator = runtime.coordinator();
    let run = RunTarget {
        tenant_id: owner,
        run_id,
    };
    let foreign = RunTarget {
        tenant_id: other,
        ..run
    };
    let invalid = RunTarget {
        run_id: Uuid::nil(),
        ..run
    };
    assert!(matches!(
        coordinator.finalize_run(invalid).await,
        Err(Error::InvalidInput(_))
    ));
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(matches!(
        coordinator.admit_run(run, &cancelled).await,
        Err(Error::Cancelled)
    ));
    assert_eq!(
        coordinator.admit_run(foreign, stop).await?,
        AdmissionProgress::Deferred
    );
    assert!(!coordinator.finalize_run(foreign).await?);
    assert!(!coordinator.finalize_run(run).await?);

    let admission = coordinator.admit_run(run, stop).await?;
    let AdmissionProgress::Ready(shards) = admission else {
        anyhow::bail!("expected the small accepted run to be admitted");
    };
    let [shard] = shards.as_slice() else {
        anyhow::bail!("expected one routed shard, got {shards:?}");
    };
    assert_eq!(shard.run, run);
    assert_eq!(shard.database_alias, SHARD_ALIAS);
    assert_eq!(
        coordinator.admit_run(run, stop).await?,
        AdmissionProgress::Ready(shards.clone())
    );

    let mut invalid_shard = shard.clone();
    invalid_shard.run_shard = -1;
    assert!(matches!(
        coordinator.dispatch_run_shard(&invalid_shard).await,
        Err(Error::InvalidInput(_))
    ));
    let mut stale = shard.clone();
    stale.write_epoch += 1;
    assert!(coordinator.dispatch_run_shard(&stale).await?.is_none());
    let window = coordinator
        .dispatch_run_shard(shard)
        .await?
        .context("dispatch window")?;
    assert_eq!(window.chunks_dispatched, 1);
    assert!(!window.has_more);
    assert!(coordinator.dispatch_run_shard(shard).await?.is_none());
    assert!(!coordinator.finalize_run(run).await?);

    assert!(coordinator.publish_execution_outbox(SHARD_ALIAS).await? > 0);
    assert!(matches!(
        coordinator.aggregate_run_shard(shard).await?,
        AggregationProgress::CaughtUp | AggregationProgress::Deferred
    ));
    // Force the first delivery to need a retry before it can write a receipt.
    let worker = runtime.worker();
    host.deny.store(true, Ordering::SeqCst);
    let first_delivery = Box::pin(worker.once()).await;
    host.deny.store(false, Ordering::SeqCst);
    assert_eq!(first_delivery?, 1);
    assert!(matches!(
        coordinator.aggregate_run_shard(&stale).await,
        Err(Error::Dependency(_))
    ));
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            let progress = coordinator.aggregate_run_shard(shard).await?;
            if progress == AggregationProgress::Sealed {
                return Ok::<_, Error>(());
            }
            assert!(!coordinator.finalize_run(run).await?);
            // A processed delivery can leave work waiting for redelivery.
            if matches!(
                progress,
                AggregationProgress::Deferred | AggregationProgress::CaughtUp
            ) && Box::pin(worker.once()).await? == 0
            {
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
        }
    })
    .await
    .with_context(|| format!("run {run_id} shard {} did not seal", shard.run_shard))??;
    assert_eq!(
        coordinator.aggregate_run_shard(shard).await?,
        AggregationProgress::Sealed
    );
    assert!(coordinator.finalize_run(run).await?);
    assert!(!coordinator.finalize_run(run).await?);
    assert!(coordinator.publish_control_outbox().await? > 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn completion_subscription_recovers_and_reads_exact_results() -> anyhow::Result<()> {
    completion_scenario(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn completion_subscription_reports_mixed_outcomes() -> anyhow::Result<()> {
    completion_scenario(true).await
}

async fn completion_scenario(mixed: bool) -> anyhow::Result<()> {
    if std::env::var(E2E_ENABLED_ENV).as_deref() != Ok("1") {
        return Ok(());
    }
    let mut fixture = Fixture::new().await?;
    let result =
        std::panic::AssertUnwindSafe(Box::pin(fixture.exercise_completion_subscription(mixed)))
            .catch_unwind()
            .await;
    let cleanup = fixture.cleanup().await;
    match result {
        Ok(result) => result.and(cleanup),
        Err(panic) => {
            cleanup?;
            std::panic::resume_unwind(panic);
        }
    }
}
