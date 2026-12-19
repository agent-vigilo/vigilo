//! Standalone polling acceptance against real shard state and a bounded loopback harness.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        Mutex,
        atomic::{
            AtomicBool,
            AtomicUsize,
            Ordering,
        },
    },
    time::Instant,
};

use vigilo::invocation::wire::{
    Cancellation,
    Submission,
};

use super::*;

#[derive(Default)]
struct Calls {
    submissions: BTreeMap<Uuid, Vec<String>>,
    polls: BTreeMap<Uuid, usize>,
    cancellations: Vec<Uuid>,
}

pub(super) struct HarnessServer {
    pub(super) base: String,
    calls: Arc<Mutex<Calls>>,
    shutdown: Arc<AtomicBool>,
    stall_poll: Arc<AtomicBool>,
    task: Option<thread::JoinHandle<()>>,
}

impl HarnessServer {
    fn start(
        lost_receipt: bool,
        pending_first: bool,
        cancel_unreachable: bool,
    ) -> anyhow::Result<Self> {
        Self::listen(lost_receipt, pending_first, cancel_unreachable, None)
    }

    pub(super) fn start_tls(
        group: &'static dyn rustls::crypto::SupportedKxGroup,
    ) -> anyhow::Result<Self> {
        Self::listen(
            false,
            false,
            false,
            Some(tls_server(group, &rustls::version::TLS13)?),
        )
    }

    pub(super) fn cancellations(&self) -> usize {
        self.calls.lock().unwrap().cancellations.len()
    }

    fn listen(
        lost_receipt: bool,
        pending_first: bool,
        cancel_unreachable: bool,
        tls: Option<Arc<rustls::ServerConfig>>,
    ) -> anyhow::Result<Self> {
        let server = TcpListener::bind("127.0.0.1:0")?;
        let scheme = if tls.is_some() { "https" } else { "http" };
        let base = format!("{scheme}://{}", server.local_addr()?);
        server.set_nonblocking(true)?;
        let calls = Arc::new(Mutex::new(Calls::default()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let stall_poll = Arc::new(AtomicBool::new(false));
        let stall = stall_poll.clone();
        let observer = calls.clone();
        let stopped = shutdown.clone();
        let task = thread::spawn(move || {
            while !stopped.load(Ordering::Acquire) {
                match server.accept() {
                    Ok((stream, _)) => {
                        let result = (|| {
                            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                            stream.set_write_timeout(Some(Duration::from_secs(5)))?;
                            let mut socket: Box<dyn HttpStream> = if let Some(tls) = &tls {
                                Box::new(rustls::StreamOwned::new(
                                    rustls::ServerConnection::new(tls.clone())?,
                                    stream,
                                ))
                            } else {
                                Box::new(stream)
                            };
                            reply(
                                &mut socket,
                                &observer,
                                lost_receipt,
                                pending_first,
                                cancel_unreachable,
                                &stall,
                            )
                        })();
                        if let Err(error) = result {
                            eprintln!("deferred HTTP fixture: {error}");
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2))
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(Self {
            base,
            calls,
            shutdown,
            stall_poll,
            task: Some(task),
        })
    }
}

fn tls_fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/evaluator-http-tls")
}

fn tls_server(
    group: &'static dyn rustls::crypto::SupportedKxGroup,
    version: &'static rustls::SupportedProtocolVersion,
) -> anyhow::Result<Arc<rustls::ServerConfig>> {
    let fixtures = tls_fixtures();
    tls_server_with_identity(
        &fixtures.join("server.pem"),
        &fixtures.join("server-key.pem"),
        group,
        version,
    )
}

pub(super) fn tls_server_with_identity(
    certificate: &Path,
    key: &Path,
    group: &'static dyn rustls::crypto::SupportedKxGroup,
    version: &'static rustls::SupportedProtocolVersion,
) -> anyhow::Result<Arc<rustls::ServerConfig>> {
    use rustls::pki_types::{
        CertificateDer,
        PrivateKeyDer,
        pem::PemObject,
    };

    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.kx_groups = vec![group];
    let cert = CertificateDer::from_pem_file(certificate)?;
    let key = PrivateKeyDer::from_pem_file(key)?;
    Ok(Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[version])?
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)?,
    ))
}

struct ClassicalBroker {
    uri: String,
    endpoint: String,
    handshakes: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl ClassicalBroker {
    async fn start(upstream: &str) -> anyhow::Result<Self> {
        let mut uri = url::Url::parse(upstream)?;
        let host = uri
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("missing fixture broker host"))?;
        let upstream = format!("{host}:{}", uri.port().unwrap_or(5672));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        uri.set_scheme("amqps")
            .map_err(|()| anyhow::anyhow!("fixture broker scheme"))?;
        uri.set_host(Some("127.0.0.1"))?;
        uri.set_port(Some(port))
            .map_err(|()| anyhow::anyhow!("fixture broker port"))?;
        let acceptor = tokio_rustls::TlsAcceptor::from(tls_server(
            rustls::crypto::aws_lc_rs::kx_group::X25519,
            &rustls::version::TLS12,
        )?);
        let handshakes = Arc::new(AtomicUsize::new(0));
        let observed = handshakes.clone();
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    _ = connections.join_next(), if !connections.is_empty() => {},
                    stream = listener.accept(), if connections.len() < 8 => {
                        let Ok((stream, _)) = stream else { return; };
                        let (acceptor, upstream, observed) = (acceptor.clone(), upstream.clone(), observed.clone());
                        connections.spawn(async move {
                            let _ = tokio::time::timeout(Duration::from_secs(30), async {
                                let mut tls = acceptor.accept(stream).await?;
                                assert_eq!(tls.get_ref().1.protocol_version(), Some(rustls::ProtocolVersion::TLSv1_2));
                                let mut amqp = tokio::net::TcpStream::connect(upstream).await?;
                                observed.fetch_add(1, Ordering::Relaxed);
                                tokio::io::copy_bidirectional(&mut tls, &mut amqp).await
                            }).await;
                        });
                    }
                }
            }
        });
        Ok(Self {
            uri: uri.into(),
            endpoint: format!("amqps://127.0.0.1:{port}"),
            handshakes,
            task,
        })
    }
}

impl Drop for ClassicalBroker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

trait HttpStream: std::io::Read + std::io::Write {}
impl<T: std::io::Read + std::io::Write> HttpStream for T {}

impl Drop for HarnessServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}

fn reply(
    stream: &mut (impl std::io::Read + std::io::Write),
    calls: &Mutex<Calls>,
    lost: bool,
    pending_first: bool,
    unreachable: bool,
    stall: &AtomicBool,
) -> anyhow::Result<()> {
    let request = read_agent_request(stream)?;
    let (head, body) = request.split_once("\r\n\r\n").unwrap();
    let path = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap();
    let poll = path.starts_with("/status/");
    check_agent_headers(head, poll)?;
    anyhow::ensure!(!poll || body.is_empty(), "unexpected status body");
    let mut calls = calls.lock().unwrap();
    let (status, body) = if path == "/submit" {
        let submission = Submission::decode(body.as_bytes(), 16 * 1024, false)?;
        anyhow::ensure!(
            submission.case.input["user_message"].is_string()
                && submission
                    .case
                    .input
                    .as_object()
                    .is_some_and(|fields| fields.len() == 1)
                && submission.case.context.is_none()
        );
        let sends = calls
            .submissions
            .entry(submission.invocation_id)
            .or_default();
        sends.push(body.to_owned());
        if lost && sends.len() == 1 {
            return Ok(());
        }
        (
            "202 Accepted",
            json!({"schema_version":"1.0.0","invocation_id":submission.invocation_id,
            "status":"accepted","provider_reference":submission.invocation_id.to_string()})
            .to_string(),
        )
    } else if path == "/cancel" {
        let cancellation = Cancellation::decode(body.as_bytes(), 1024)?;
        calls.cancellations.push(cancellation.invocation_id);
        if unreachable {
            return Ok(());
        }
        ("202 Accepted", String::new())
    } else {
        let id: Uuid = path.strip_prefix("/status/").unwrap().parse()?;
        let submission =
            Submission::decode(calls.submissions[&id][0].as_bytes(), 16 * 1024, false)?;
        let delayed = submission.case.input["user_message"]
            .as_str()
            .unwrap()
            .starts_with("case 0:");
        let polls = calls.polls.entry(id).or_default();
        *polls += 1;
        if pending_first && delayed && *polls == 1 {
            (
                "200 OK",
                json!({"schema_version":"1.0.0","invocation_id":id,"status":"pending"}).to_string(),
            )
        } else {
            ("200 OK",json!({"schema_version":"1.0.0","invocation_id":id,"status":"completed",
                "executed_agent":submission.requested_agent,"evidence":{"content_type":"application/json",
                "encoding":"utf8","body":r#"{"text":"good reliable response"}"#}}).to_string())
        }
    };
    let hold = path.starts_with("/status/") && stall.load(Ordering::Acquire);
    drop(calls);
    if hold {
        let end = Instant::now() + Duration::from_secs(6);
        while stall.load(Ordering::Acquire) && Instant::now() < end {
            thread::sleep(Duration::from_millis(2));
        }
        return Ok(());
    }
    stream.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes())?;
    Ok(())
}

fn create(
    fixture: &E2eFixture,
    server: &HarnessServer,
    kind: &str,
    count: usize,
    dedup: bool,
) -> anyhow::Result<Uuid> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("profile.json");
    let dataset = dir.path().join("dataset.yaml");
    let mut profile: Value = serde_yaml::from_str(&profile_yaml(
        "polling_harness",
        &format!("{}/submit", server.base),
        SENTIMENT_EVALUATOR_REF,
    ))?;
    profile["harness"]["kind"] = json!(kind);
    profile["harness"]["completion"] = json!({"kind":"polling","status_url":format!("{}/status/{{provider_reference}}",server.base),"deadline_secs":180});
    profile["harness"]["capabilities"] = json!({"idempotent_submission":dedup,"cancellation":{"url":format!("{}/cancel",server.base)}});
    fs::write(&file, serde_json::to_vec(&profile)?)?;
    fs::write(&dataset, dataset_yaml(count, CaseMode::Passing))?;
    Ok(run_vigilo_json(
        &fixture.config,
        SHARD_ALIAS,
        "single-default",
        [
            "run",
            "create",
            "--profile-file",
            path_arg(&file)?,
            "--dataset-file",
            path_arg(&dataset)?,
        ],
    )?["data"]["run_id"]
        .as_str()
        .unwrap()
        .parse()?)
}

fn cycle(fixture: &E2eFixture, what: &str) -> anyhow::Result<()> {
    run_vigilo_ok(
        &fixture.config,
        SHARD_ALIAS,
        "single-default",
        [what, "once"],
    )?;
    Ok(())
}

async fn due(db: &PgPool, run: Uuid) -> anyhow::Result<()> {
    sqlx::query("UPDATE execution_attempts SET invocation_next_at=now()-interval '1 second' WHERE run_id=$1 AND invocation_status='waiting'")
        .bind(run).execute(db).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn post_quantum_polling_keeps_the_classical_broker_exception_scoped() -> anyhow::Result<()> {
    use rustls::crypto::aws_lc_rs::kx_group::{
        X25519,
        X25519MLKEM768,
    };

    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let broker = ClassicalBroker::start(&fixture.config.messaging_url).await?;
    let root = tls_fixtures().join("test-root.pem");
    let system_file = tempfile::NamedTempFile::new()?;
    fs::write(
        system_file.path(),
        toml::to_string(&json!({
            "stack": {"tls_minimum": "post-quantum"},
            "services": {
                "database": {"url_env": SYSTEM_DATABASE_URL_ENV},
                "messaging": {"url_env": SYSTEM_MESSAGING_URL_ENV, "namespace": fixture.config.mq_namespace,
                "tls": {"minimum": "classical12", "ca_file": root, "reason": "fixture TLS 1.2 listener", "endpoint": broker.endpoint,
                    "owner": "distributed test", "expires_at": (chrono::Utc::now() + chrono::TimeDelta::days(1)).to_rfc3339()}},
            },
            "runtime": {"agent": {"http": {"ca_file": root}}},
        }))?,
    )?;
    let protected = IntegrationConfig {
        messaging_url: broker.uri.clone(),
        system_file: Some(Arc::new(system_file)),
        ..fixture.config.clone()
    };
    let mut pending = Vec::with_capacity(2);
    for (group, expected) in [(X25519MLKEM768, 1), (X25519, 0)] {
        let provider = HarnessServer::start_tls(group)?;
        let run = create(&fixture, &provider, "direct_probe", 1, false)?;
        cycle(&fixture, "coordinator")?;
        let mut queued = None;
        for _ in 0..E2E_WORKER_PASSES_PER_CYCLE {
            run_vigilo_ok(
                &fixture.config,
                SHARD_ALIAS,
                "single-default",
                [
                    "worker",
                    "--agent-tls-minimum",
                    "classical12",
                    "--agent-tls-ca-file",
                    path_arg(&root)?,
                    "once",
                ],
            )?;
            queued = sqlx::query_scalar::<_, String>(
                "SELECT invocation_status::text FROM execution_attempts WHERE run_id=$1",
            )
            .bind(run)
            .fetch_optional(&fixture.shard)
            .await?;
            if queued.is_some() {
                break;
            }
        }
        assert_eq!(
            queued.as_deref(),
            Some("waiting"),
            "submission for {:?}",
            group.name()
        );
        // Prepare both waiting invocations before letting the protected cycle poll.
        sqlx::query(
            "UPDATE execution_attempts SET invocation_next_at=invocation_deadline WHERE run_id=$1",
        )
        .bind(run)
        .execute(&fixture.shard)
        .await?;
        pending.push((run, provider, expected));
    }
    for (run, _, _) in &pending {
        due(&fixture.shard, *run).await?;
    }
    run_vigilo_ok(
        &protected,
        SHARD_ALIAS,
        "single-default",
        ["coordinator", "once"],
    )?;
    assert!(broker.handshakes.load(Ordering::Relaxed) > 0);
    for (run, provider, expected) in pending {
        assert_eq!(
            provider.calls.lock().unwrap().polls.values().sum::<usize>(),
            expected
        );
        let attempted: bool = sqlx::query_scalar("SELECT invocation_poll_count > 0 OR invocation_status <> 'waiting' FROM execution_attempts WHERE run_id=$1")
            .bind(run).fetch_one(&fixture.shard).await?;
        assert!(attempted);
    }
    Ok(())
}

#[tokio::test]
async fn polling_harnesses_release_mixed_chunks_and_score_the_same_attempts() -> anyhow::Result<()>
{
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };
    for kind in ["direct_probe", "delegated_trial"] {
        let server = HarnessServer::start(false, true, false)?;
        let run = create(&fixture, &server, kind, 2, true)?;
        cycle(&fixture, "coordinator")?;
        cycle(&fixture, "worker")?;
        let parked: (String, bool) =
            sqlx::query_as("SELECT status,leased_until IS NULL FROM run_chunks WHERE run_id=$1")
                .bind(run)
                .fetch_one(&fixture.shard)
                .await?;
        assert_eq!(parked, ("pending".into(), true));
        let original:Vec<Uuid>=sqlx::query_scalar("SELECT id FROM execution_attempts WHERE run_id=$1 AND invocation_status='waiting' ORDER BY id")
            .bind(run).fetch_all(&fixture.shard).await?;
        assert_eq!(original.len(), 2);
        if kind == "direct_probe" {
            sqlx::query("UPDATE execution_attempts SET invocation_next_at=now()+interval '1 minute' WHERE run_id=$1")
                .bind(run).execute(&fixture.shard).await?;
            let unrelated = create_run(
                &fixture.config,
                RunCreateInput {
                    default_execution_alias: SHARD_ALIAS,
                    shard_assignment_policy: "single-default",
                    agent_url: &fixture.agent.url,
                    profile_id: "inline_while_trial_waits",
                    case_count: 1,
                    case_mode: CaseMode::Passing,
                    evaluator_ref: SENTIMENT_EVALUATOR_REF,
                },
            )?;
            let status = drive_run_to_status(
                &fixture,
                "other_chunk",
                SHARD_ALIAS,
                "single-default",
                unrelated,
                "completed",
            )
            .await?;
            assert_eq!(status["data"]["gate_status"], "pass");
            assert!(server.calls.lock().unwrap().polls.is_empty());
        }
        due(&fixture.shard, run).await?;
        cycle(&fixture, "coordinator")?;
        cycle(&fixture, "worker")?;
        let first: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM execution_attempts WHERE run_id=$1 AND status='completed'",
        )
        .bind(run)
        .fetch_one(&fixture.shard)
        .await?;
        assert_eq!(first, 1);
        due(&fixture.shard, run).await?;
        cycle(&fixture, "coordinator")?;
        cycle(&fixture, "worker")?;
        let result = drive_run_to_status(
            &fixture,
            kind,
            SHARD_ALIAS,
            "single-default",
            run,
            "completed",
        )
        .await?;
        assert_eq!(result["data"]["gate_status"], "pass");
        let persisted:Vec<(Uuid,Value,f64)>=sqlx::query_as("SELECT a.id,a.response_evidence,g.aggregate_score FROM execution_attempts a JOIN execution_aggregates g ON g.attempt_id=a.id AND g.run_id=a.run_id AND g.run_shard=a.run_shard WHERE a.run_id=$1 ORDER BY a.id")
            .bind(run).fetch_all(&fixture.shard).await?;
        assert_eq!(persisted.len(), 2);
        for ((id, bytes, score), expected) in persisted.into_iter().zip(original) {
            assert_eq!(id, expected);
            assert_eq!(
                retained_bytes(&bytes).await?,
                br#"{"text":"good reliable response"}good reliable response"#
            );
            assert_eq!(score, 1.0);
        }
        let calls = server.calls.lock().unwrap();
        assert!(calls.submissions.values().all(|sends| sends.len() == 1));
        assert_eq!(calls.polls.values().sum::<usize>(), 3);
    }
    Ok(())
}

#[tokio::test]
async fn polling_recovers_lost_receipts_and_settles_without_remote_cancellation()
-> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };
    for dedup in [true, false] {
        let server = HarnessServer::start(true, false, true)?;
        let run = create(&fixture, &server, "delegated_trial", 1, dedup)?;
        cycle(&fixture, "coordinator")?;
        cycle(&fixture, "worker")?;
        sqlx::query("UPDATE execution_attempts SET invocation_claim_until=now()-interval '1 second',invocation_next_at=now()-interval '1 second' WHERE run_id=$1")
            .bind(run).execute(&fixture.shard).await?;
        cycle(&fixture, "coordinator")?;
        let state: String = sqlx::query_scalar(
            "SELECT invocation_status::text FROM execution_attempts WHERE run_id=$1",
        )
        .bind(run)
        .fetch_one(&fixture.shard)
        .await?;
        assert_eq!(
            state,
            if dedup {
                "waiting"
            } else {
                "submission_unknown"
            }
        );
        {
            let calls = server.calls.lock().unwrap();
            assert_eq!(calls.submissions.len(), 1);
            let sends = calls.submissions.values().next().unwrap();
            assert_eq!(sends.len(), if dedup { 2 } else { 1 });
            assert!(sends.iter().all(|send| send == &sends[0]));
        }
        if dedup {
            due(&fixture.shard, run).await?;
            server.stall_poll.store(true, Ordering::Release);
            let mut command = tokio::process::Command::from(vigilo_command(
                &fixture.config,
                SHARD_ALIAS,
                "single-default",
            ));
            let mut process = command
                .args(["coordinator", "once"])
                .kill_on_drop(true)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()?;
            tokio::time::timeout(Duration::from_secs(15), async {
                while server.calls.lock().unwrap().polls.is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
            process.kill().await?;
            server.stall_poll.store(false, Ordering::Release);
            let claimed:bool=sqlx::query_scalar("SELECT invocation_claim IS NOT NULL FROM execution_attempts WHERE run_id=$1 AND invocation_status='waiting'")
                .bind(run).fetch_one(&fixture.shard).await?;
            assert!(claimed);
            sqlx::query("UPDATE execution_attempts SET invocation_claim_until=now()-interval '1 second' WHERE run_id=$1")
                .bind(run).execute(&fixture.shard).await?;
            due(&fixture.shard, run).await?;
            cycle(&fixture, "coordinator")?;
            cycle(&fixture, "worker")?;
            let result = drive_run_to_status(
                &fixture,
                "receipt_recovery",
                SHARD_ALIAS,
                "single-default",
                run,
                "completed",
            )
            .await?;
            assert_eq!(result["data"]["gate_status"], "pass");
        } else {
            sqlx::query("UPDATE execution_attempts SET invocation_deadline=now()-interval '1 second' WHERE run_id=$1")
                .bind(run).execute(&fixture.shard).await?;
            cycle(&fixture, "coordinator")?;
            cycle(&fixture, "worker")?;
            let result = drive_run_to_status(
                &fixture,
                "polling_deadline",
                SHARD_ALIAS,
                "single-default",
                run,
                "completed",
            )
            .await?;
            assert_eq!(result["data"]["gate_status"], "fail");
            let state:(String,String)=sqlx::query_as("SELECT status::text,invocation_status::text FROM execution_attempts WHERE run_id=$1")
                .bind(run).fetch_one(&fixture.shard).await?;
            assert_eq!(state, ("timed_out".into(), "timed_out".into()));
        }
    }
    // An accepted invocation that is cancelled locally also leaves durable remote work.
    let server = HarnessServer::start(false, false, true)?;
    let run = create(&fixture, &server, "direct_probe", 1, false)?;
    cycle(&fixture, "coordinator")?;
    cycle(&fixture, "worker")?;
    run_vigilo_ok(
        &fixture.config,
        SHARD_ALIAS,
        "single-default",
        ["run", "cancel", &run.to_string()],
    )?;
    assert_eq!(
        run_chunk_status_count(&fixture.shard, run, "cancelled").await?,
        1
    );
    for _ in 0..3 {
        sqlx::query("UPDATE execution_attempts SET invocation_cancel_at=now()-interval '1 second' WHERE run_id=$1 AND invocation_cancel_at IS NOT NULL")
            .bind(run).execute(&fixture.shard).await?;
        cycle(&fixture, "coordinator")?;
    }
    let state:(String,String,i32)=sqlx::query_as("SELECT invocation_status::text,invocation_cancel_result,invocation_cancel_attempts FROM execution_attempts WHERE run_id=$1")
        .bind(run).fetch_one(&fixture.shard).await?;
    assert_eq!(state, ("cancelled".into(), "unconfirmed".into(), 3));
    assert_eq!(server.calls.lock().unwrap().cancellations.len(), 3);
    Ok(())
}

async fn mutations(db: &PgPool) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar(
        "SELECT COALESCE(sum(n_tup_ins+n_tup_upd+n_tup_del),0)::bigint FROM pg_stat_user_tables",
    )
    .fetch_one(db)
    .await?)
}

fn observed_cycle(
    fixture: &E2eFixture,
) -> anyhow::Result<(postgres_probe::Observation, u64, Output)> {
    let control = postgres_probe::Probe::start(&fixture.config.primary_url)?;
    let execution = postgres_probe::Probe::start(&fixture.config.shard_url)?;
    let config = IntegrationConfig {
        primary_url: control.url.clone(),
        shard_url: execution.url.clone(),
        ..fixture.config.clone()
    };
    let output = vigilo_command(&config, SHARD_ALIAS, "single-default")
        .env("RUST_LOG", "vigilo=warn")
        .args(["coordinator", "once"])
        .output()?;
    anyhow::ensure!(
        output.status.success(),
        "observed coordinator cycle failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok((
        control.finish()?,
        execution.finish()?.query_sync_exchanges,
        output,
    ))
}

#[tokio::test]
async fn deferred_backlog_limits_polling_and_expires_work_independently() -> anyhow::Result<()> {
    let Some(fixture) = E2eFixture::setup().await? else {
        return Ok(());
    };
    let server = HarnessServer::start(false, false, false)?;
    let run = create(&fixture, &server, "direct_probe", 34, true)?;
    cycle(&fixture, "coordinator")?;
    cycle(&fixture, "worker")?;
    let submissions = server.calls.lock().unwrap().submissions.len();
    let ready: (i64, i64) = sqlx::query_as(
        "SELECT count(*),count(*) FILTER (WHERE invocation_status='waiting'
         AND invocation_reference IS NOT NULL AND invocation_claim IS NULL
         AND invocation_deadline>now())
         FROM execution_attempts WHERE run_id=$1",
    )
    .bind(run)
    .fetch_one(&fixture.shard)
    .await?;
    assert_eq!(
        (submissions, ready),
        (34, (34, 34)),
        "worker did not leave all invocations ready to poll"
    );
    sqlx::query("UPDATE execution_attempts SET invocation_next_at=now()+interval '1 minute' WHERE run_id=$1")
        .bind(run).execute(&fixture.shard).await?;
    // Server totals are database-wide. Only an isolated benchmark process may
    // compare them; the normal distributed suite isolates tests by schema.
    let tracks_sql = std::env::var("VIGILO_DEFERRED_QUERY_CAPTURE").as_deref() == Ok("1");
    let sql_before = if tracks_sql {
        Some(response_queries::counters(&fixture.primary).await?)
    } else {
        None
    };
    let (idle_control, _, _) = observed_cycle(&fixture)?;
    assert!(server.calls.lock().unwrap().polls.is_empty());
    let expired: Uuid =
        sqlx::query_scalar("SELECT min(id::text)::uuid FROM execution_attempts WHERE run_id=$1")
            .bind(run)
            .fetch_one(&fixture.shard)
            .await?;
    sqlx::query(
        "UPDATE execution_attempts SET invocation_deadline=now()-interval '1 second' WHERE id=$1",
    )
    .bind(expired)
    .execute(&fixture.shard)
    .await?;
    let due_at: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT now()-interval '1 second'")
            .fetch_one(&fixture.shard)
            .await?;
    sqlx::query("UPDATE execution_attempts SET invocation_next_at=$2 WHERE run_id=$1")
        .bind(run)
        .bind(due_at)
        .execute(&fixture.shard)
        .await?;
    let before_writes = mutations(&fixture.shard).await?;
    let sql_idle_end = if tracks_sql {
        Some(response_queries::counters(&fixture.primary).await?)
    } else {
        None
    };
    let started = Instant::now();
    let (control, execution, output) = observed_cycle(&fixture)?;
    // Count executions so pool checks and statement preparation on each cold
    // connection cannot obscure a change in control database work.
    assert!(
        control.workload_executions() <= idle_control.workload_executions(),
        "polling added control database query executions: idle={idle_control:?}, polling={control:?}"
    );
    if let (Some(before), Some(idle_end)) = (sql_before, sql_idle_end) {
        let after = response_queries::counters(&fixture.primary).await?;
        let idle = response_queries::delta(&before, &idle_end);
        let busy = response_queries::delta(&idle_end, &after);
        assert_eq!(idle, busy, "polling changed control stream SQL categories");
        println!("deferred backlog control SQL statement categories: {busy:?}");
    }
    println!("deferred control protocol: idle={idle_control:?}, polling={control:?}");
    let writes = mutations(&fixture.shard).await? - before_writes;
    let calls = server.calls.lock().unwrap().polls.values().sum::<usize>();
    let states:Vec<(String,i64)>=sqlx::query_as("SELECT invocation_status::text,count(*)::bigint FROM execution_attempts WHERE run_id=$1 GROUP BY invocation_status ORDER BY 1")
        .bind(run).fetch_all(&fixture.shard).await?;
    assert_eq!(
        calls,
        32,
        "poll count with attempt states {states:?}, control={control:?}, execution_exchanges={execution}. Coordinator stderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        states,
        vec![
            ("completed".into(), 32),
            ("timed_out".into(), 1),
            ("waiting".into(), 1)
        ]
    );
    let max_lag_ms:i64=sqlx::query_scalar("SELECT max(EXTRACT(EPOCH FROM updated_at-$2)*1000)::bigint FROM execution_attempts WHERE run_id=$1 AND invocation_status='completed'")
        .bind(run).bind(due_at).fetch_one(&fixture.shard).await?;
    println!(
        "deferred backlog: HTTP polls={calls} accepted=32 expired=1 waiting=1 control_exchanges={} execution_exchanges={execution} execution_row_mutations={writes} max_completion_lag_ms={max_lag_ms} cycle_ms={}",
        control.query_sync_exchanges,
        started.elapsed().as_millis()
    );
    cycle(&fixture, "worker")?;
    let settled: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM executions WHERE run_id=$1 AND status IN ('completed','timed_out')",
    )
    .bind(run)
    .fetch_one(&fixture.shard)
    .await?;
    assert_eq!(settled, 33);
    Ok(())
}
