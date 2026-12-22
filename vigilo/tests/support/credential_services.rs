//! Real loopback tests for the open credential protocol and standalone injection.
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::Duration,
};

use agent_client::credentials::{
    Binding,
    Config,
    Execution,
    Provider,
    ProviderConfig,
    Source,
};

use super::*;
use crate::tls::ClientPolicy;

#[derive(Clone)]
struct Capture(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
impl std::io::Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Server {
    url: String,
    task: Option<tokio::task::JoinHandle<String>>,
}
impl Drop for Server {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
impl Server {
    async fn new(status: u16, body: String, extra: &str, stall: bool) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let extra = extra.to_owned();
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_request(&mut socket)
                .await
                .expect("fixture read an HTTP request");
            if stall {
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            let response = format!(
                "HTTP/1.1 {status} Fixture\r\nContent-Length: {}\r\nConnection: close\r\n{extra}\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
            request
        });
        Self {
            url,
            task: Some(task),
        }
    }
    async fn request(&mut self) -> String {
        tokio::time::timeout(Duration::from_secs(5), self.task.as_mut().unwrap())
            .await
            .unwrap()
            .unwrap()
    }
}
async fn read_request(socket: &mut (impl tokio::io::AsyncRead + Unpin)) -> Option<String> {
    let mut bytes = Vec::new();
    loop {
        let mut block = [0; 4096];
        match socket.read(&mut block).await {
            Ok(0) | Err(_) if bytes.is_empty() => return None,
            Ok(0) => panic!("partial credential request"),
            Err(error) => panic!("failed to read partial credential request: {error}"),
            Ok(size) => bytes.extend_from_slice(&block[..size]),
        }
        assert!(bytes.len() <= 65_536);
        if let Some(end) = bytes.windows(4).position(|b| b == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&bytes[..end]).to_ascii_lowercase();
            let length = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length: "))
                .unwrap()
                .parse::<usize>()
                .unwrap();
            if bytes.len() >= end + 4 + length {
                return Some(String::from_utf8(bytes).unwrap());
            }
        }
    }
}

fn execution() -> Execution {
    Execution {
        resources: None,
        run_id: Uuid::nil(),
        execution_id: Uuid::from_u128(1),
        attempt_id: Uuid::from_u128(2),
    }
}
async fn service_provider(dir: &std::path::Path, endpoint: &str) -> Provider {
    load_service_provider(dir, endpoint, fixture_tls())
        .await
        .unwrap()
}

fn fixture_tls() -> Arc<ClientPolicy> {
    Arc::new(ClientPolicy::new(crate::tls::Minimum::Classical12, None).unwrap())
}

async fn load_service_provider(
    dir: &std::path::Path,
    endpoint: &str,
    tls: Arc<ClientPolicy>,
) -> Result<Provider, agent_client::failure::Failure> {
    tokio::fs::write(dir.join("token"), "workload-canary")
        .await
        .unwrap();
    tokio::fs::write(dir.join(Uuid::nil().to_string()), "grant-canary")
        .await
        .unwrap();
    let config = serde_json::json!({
        "version":1, "allow_http_loopback":true,
        "provider": { "type":"service", "endpoint":endpoint,
        "token":{"type":"file", "path":dir.join("token")}, "grants_directory":dir },
    });
    let path = dir.join("provider.json");
    tokio::fs::write(&path, serde_json::to_vec(&config).unwrap())
        .await
        .unwrap();
    Provider::load(&path, async { Ok(tls) }).await
}
fn response(origin: &str) -> serde_json::Value {
    serde_json::json!({"version":1, "authority":{"kind":"agent"}, "allowed_origin":origin, "header":"Authorization", "value":"Bearer agent-canary", "expires_at":chrono::Utc::now() + chrono::Duration::minutes(1)})
}
async fn invoke(
    provider: &Provider,
    p: &RunProfile,
) -> anyhow::Result<contracts::evaluator::AgentOutput> {
    agent_client::invoke(
        agent_client::Services {
            assets: None,
            destination: None,
            resources: None,
            client: &crate::agent_client::transport::Client::new(fixture_tls()),
            limits: Limits::default(),
            credentials: provider,
        },
        Uuid::nil(),
        Uuid::from_u128(1),
        Uuid::from_u128(2),
        p,
        &case(),
    )
    .await
    .map(|invocation| invocation.output)
}

#[tokio::test]
async fn service_protocol_resolves_for_runtime_scope_without_enterprise_dependencies() {
    let mut agent = Server::new(200, "hello".into(), "", false).await;
    let mut service = Server::new(200, response(&agent.url).to_string(), "", false).await;
    let dir = tempfile::tempdir().unwrap();
    let provider = service_provider(dir.path(), &service.url).await;
    let mut p = profile(&agent.url);
    p.harness.http_mut().credential = Some("agent-api".into());
    p.harness
        .http_mut()
        .headers
        .insert("X-Request-Label".into(), "ordinary".into());
    let before = serde_json::to_value(&p).unwrap();
    let capture = Capture(std::sync::Arc::new(std::sync::Mutex::new(Vec::new())));
    let writer = capture.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || writer.clone())
        .finish();
    use tracing::instrument::WithSubscriber;
    let output = invoke(&provider, &p)
        .with_subscriber(subscriber)
        .await
        .unwrap();
    let logs = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    assert!(output.text.is_none());
    assert_eq!(output.captured_body.as_ref().unwrap().bytes(), b"hello");
    assert_eq!(before, serde_json::to_value(&p).unwrap());
    for canary in ["agent-canary", "grant-canary", "workload-canary"] {
        assert!(!logs.contains(canary));
        assert!(!serde_json::to_string(&p).unwrap().contains(canary));
        assert!(!serde_json::to_string(&output).unwrap().contains(canary));
    }
    let request = service.request().await;
    assert!(request.contains("authorization: Bearer workload-canary"));
    let body: serde_json::Value =
        serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(
        body,
        serde_json::json!({"version":1,"authority":{"kind":"agent"},"credential":"agent-api","destination":format!("{}/", agent.url),"run_plan_digest":null,"run_id":Uuid::nil(),"execution_id":Uuid::from_u128(1),"attempt_id":Uuid::from_u128(2),"grant":"grant-canary"})
    );
    let sent = agent.request().await;
    assert_no_agent_trace(sent.split_once("\r\n\r\n").unwrap().0);
    assert!(sent.contains("authorization: Bearer agent-canary"));
    assert!(sent.contains("x-request-label: ordinary"));
    assert!(!sent.contains("grant-canary"));
    assert!(!sent.contains("workload-canary"));
    assert!(
        !sent
            .split_once("\r\n\r\n")
            .unwrap()
            .1
            .contains("agent-canary")
    );
}

#[tokio::test]
async fn standalone_injects_without_a_service_and_omits_authenticated_error_excerpts() {
    let mut agent = Server::new(401, "echo agent-canary".into(), "", false).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    tokio::fs::write(&path, "agent-canary").await.unwrap();
    let provider = Provider::new(Config {
        version: 1,
        allow_http_loopback: true,
        provider: ProviderConfig::Local {
            bindings: BTreeMap::from([(
                "agent-api".into(),
                Binding {
                    source: Source::File { path },
                    allowed_origin: agent.url.clone(),
                    header: "X-Api-Key".into(),
                    prefix: String::new(),
                },
            )]),
        },
    })
    .unwrap();
    let mut p = profile(&agent.url);
    p.harness.http_mut().credential = Some("agent-api".into());
    let err = invoke(&provider, &p).await.unwrap_err();
    assert!(!format!("{err:#?}").contains("agent-canary"));
    let failure = err
        .downcast_ref::<agent_client::failure::Failure>()
        .unwrap();
    assert_eq!(failure.kind, agent_client::failure::Kind::Authentication);
    assert!(
        !serde_json::to_string(failure)
            .unwrap()
            .contains("agent-canary")
    );
    assert!(agent.request().await.contains("x-api-key: agent-canary"));
}

#[tokio::test]
async fn denied_malformed_expired_wrong_destination_and_oversized_resolutions_fail_closed() {
    let mut expired = response("https://agent.example.com");
    expired["expires_at"] = serde_json::json!(chrono::Utc::now() - chrono::Duration::seconds(1));
    let mut version = response("https://agent.example.com");
    version["version"] = 2.into();
    let mut missing_authority = response("https://agent.example.com");
    missing_authority
        .as_object_mut()
        .unwrap()
        .remove("authority");
    let mut wrong_authority = response("https://agent.example.com");
    wrong_authority["authority"] = serde_json::json!({"kind":"evaluator","evaluator_id":Uuid::nil(),"policy_revision":"wrong-scope"});
    for (status, body, retryable) in [
        (403, "denied secret-canary".into(), false),
        (401, "secret-canary".into(), false),
        (503, "secret-canary".into(), true),
        (429, "secret-canary".into(), true),
        (200, "secret-canary".into(), false),
        (200, expired.to_string(), false),
        (200, version.to_string(), false),
        (200, missing_authority.to_string(), false),
        (200, wrong_authority.to_string(), false),
        (
            200,
            response("https://other-tenant.example.com").to_string(),
            false,
        ),
        (200, "x".repeat(65_537), false),
    ] {
        let mut service = Server::new(status, body, "", false).await;
        let dir = tempfile::tempdir().unwrap();
        let provider = service_provider(dir.path(), &service.url).await;
        let err = provider
            .resolve(
                "agent-api",
                "https://agent.example.com",
                &BTreeMap::new(),
                execution(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(err.retryable, retryable);
        assert!(!format!("{err:?}").contains("canary"));
        service.request().await;
    }
}

#[tokio::test]
async fn redirects_never_forward_workload_or_agent_credentials() {
    let sink = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let location = format!(
        "Location: http://{}/capture\r\n",
        sink.local_addr().unwrap()
    );
    let mut service = Server::new(307, String::new(), &location, false).await;
    let dir = tempfile::tempdir().unwrap();
    let provider = service_provider(dir.path(), &service.url).await;
    assert!(
        provider
            .resolve(
                "agent-api",
                "https://agent.example.com",
                &BTreeMap::new(),
                execution()
            )
            .await
            .is_err()
    );
    service.request().await;
    let mut agent = Server::new(307, String::new(), &location, false).await;
    let mut service = Server::new(200, response(&agent.url).to_string(), "", false).await;
    let provider = service_provider(dir.path(), &service.url).await;
    let mut p = profile(&agent.url);
    p.harness.http_mut().credential = Some("agent-api".into());
    assert!(invoke(&provider, &p).await.is_err());
    service.request().await;
    agent.request().await;
    assert!(
        tokio::time::timeout(Duration::from_millis(50), sink.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn grant_is_required_and_service_deadline_is_bounded() {
    let mut service = Server::new(200, String::new(), "", true).await;
    let dir = tempfile::tempdir().unwrap();
    let provider = service_provider(dir.path(), &service.url).await;
    let unauthorized = Execution {
        run_id: Uuid::from_u128(999),
        ..execution()
    };
    let err = provider
        .resolve(
            "agent-api",
            "https://agent.example.com",
            &BTreeMap::new(),
            unauthorized,
        )
        .await
        .err()
        .unwrap();
    assert!(!err.retryable);
    let err = tokio::time::timeout(
        Duration::from_secs(15),
        provider.resolve(
            "agent-api",
            "https://agent.example.com",
            &BTreeMap::new(),
            execution(),
        ),
    )
    .await
    .unwrap()
    .err()
    .unwrap();
    assert!(err.retryable);
    let task = service.task.take().unwrap();
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn service_resolution_bounds_concurrency_and_cancellation_releases_capacity() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let provider = std::sync::Arc::new(service_provider(dir.path(), &endpoint).await);
    let mut calls = tokio::task::JoinSet::new();
    for _ in 0..65 {
        let provider = provider.clone();
        calls.spawn(async move {
            provider
                .resolve(
                    "agent-api",
                    "https://agent.example.com",
                    &BTreeMap::new(),
                    execution(),
                )
                .await
                .is_ok()
        });
    }
    let mut sockets = Vec::new();
    for _ in 0..64 {
        sockets.push(
            tokio::time::timeout(Duration::from_secs(5), listener.accept())
                .await
                .unwrap()
                .unwrap()
                .0,
        );
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err()
    );
    calls.abort_all();
    while calls.join_next().await.is_some() {}
    drop(sockets);
    let next_provider = provider.clone();
    calls.spawn(async move {
        next_provider
            .resolve(
                "agent-api",
                "https://agent.example.com",
                &BTreeMap::new(),
                execution(),
            )
            .await
            .is_ok()
    });
    // A new transport request proves cancellation returned resolution capacity.
    let _socket = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap()
        .0;
    calls.abort_all();
    while calls.join_next().await.is_some() {}
}

fn assert_attempt_header(request: &str, expected: Uuid) {
    let headers = request.split_once("\r\n\r\n").unwrap().0;
    let values: Vec<_> = headers
        .lines()
        .filter_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("x-vigilo-attempt-id")
                .then(|| value.trim())
        })
        .collect();
    assert_eq!(values, [expected.to_string()]);
}

#[tokio::test]
async fn attempt_header_requires_opt_in_and_stops_at_redirects() {
    let mut target = Server::new(200, "ok".into(), "", false).await;
    let location = format!("Location: {}\r\n", target.url);
    let mut agent = Server::new(307, String::new(), &location, false).await;
    let mut config = serde_json::to_value(profile(&agent.url)).unwrap();
    config["harness"]["http"]["send_attempt_id"] = true.into();
    let p: RunProfile = serde_json::from_value(config).unwrap();
    invoke(&Provider::default(), &p).await.unwrap();
    assert_attempt_header(&agent.request().await, execution().attempt_id);
    assert_no_agent_trace(target.request().await.split_once("\r\n\r\n").unwrap().0);
}

#[tokio::test]
async fn native_submission_stays_at_the_participating_endpoint() {
    use serde_json::json;
    for delegated in [false, true] {
        let target = Server::new(400, String::new(), "", false).await;
        let mut endpoint = Server::new(
            307,
            String::new(),
            &format!("Location: {}\r\n", target.url),
            false,
        )
        .await;
        let mut config = serde_json::to_value(profile(&endpoint.url)).unwrap();
        if delegated {
            config["harness"] = json!({"kind":"delegated_trial","completion":{"kind":"inline"},"http":{"url":endpoint.url}});
        } else {
            config["harness"]["request"] = json!({"adapter":"native"});
        }
        let p: RunProfile = serde_json::from_value(config).unwrap();
        let before = chrono::Utc::now();
        let failure = invoke(&Provider::default(), &p).await.unwrap_err();
        let after = chrono::Utc::now();
        let request = endpoint.request().await;
        let (head, body) = request.split_once("\r\n\r\n").unwrap();
        assert_no_agent_trace(head);
        let submission =
            vigilo::invocation::wire::Submission::decode(body.as_bytes(), 4096, false).unwrap();
        assert_eq!(submission.invocation_id, execution().attempt_id);
        assert_eq!(
            submission.requested_agent,
            agent_client::requested_agent(&p).unwrap()
        );
        let timeout = chrono::TimeDelta::seconds(i64::from(p.defaults.request_timeout_secs));
        assert!(
            submission.deadline_at >= before + timeout && submission.deadline_at <= after + timeout
        );
        let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
        assert_eq!(parsed["case"], json!({"input":"hello"}));
        assert!(parsed.get("callback").is_none());
        let failure = failure
            .downcast_ref::<agent_client::failure::Failure>()
            .unwrap();
        assert_eq!(failure.http_status, Some(307));
        assert!(!failure.retryable);
        assert!(!target.task.as_ref().unwrap().is_finished());
    }
}

#[tokio::test]
async fn deferred_submission_sends_attempt_header_only_when_requested() {
    use agent_client::deferred;
    for enabled in [false, true] {
        let mut agent = Server::new(202, "ok".into(), "", false).await;
        let scope = execution();
        let attempt_id = scope.attempt_id;
        deferred::send(
            &client(),
            &Provider::default(),
            None,
            Uuid::nil(),
            scope,
            deferred::Message {
                method: reqwest::Method::POST,
                url: &agent.url,
                headers: &BTreeMap::new(),
                send_attempt_id: enabled,
                credential: None,
                body: Some(b"{}".to_vec()),
                timeout: Duration::from_secs(2),
                max_bytes: 2,
                expected_status: reqwest::StatusCode::ACCEPTED,
            },
        )
        .await
        .unwrap();
        let request = agent.request().await;
        if enabled {
            assert_attempt_header(&request, attempt_id);
        } else {
            assert_no_agent_trace(request.split_once("\r\n\r\n").unwrap().0);
        }
    }
}

#[tokio::test]
async fn usage_is_adapter_specific_and_attempt_ids_stay_internal_by_default() {
    let body = serde_json::json!({"choices":[{"message":{"content":"hello"}}],"usage":{"prompt_tokens":2,"completion_tokens":0,"total_tokens":2},"secret":"response-canary"}).to_string();
    for chat in [false, true] {
        let mut server = Server::new(
            200,
            body.clone(),
            "x-request-id: untrusted-canary\r\n",
            false,
        )
        .await;
        let mut p = profile(&server.url);
        if chat {
            let vigilo::invocation::profile::Harness::DirectProbe { request, .. } = &mut p.harness
            else {
                unreachable!()
            };
            *request=Some(serde_json::from_value(serde_json::json!({"adapter":"openai_compatible_chat_completions","model":"fixture","source":"input"})).unwrap());
        }
        let invocation = agent_client::invoke(
            agent_client::Services {
                assets: None,
                destination: None,
                resources: None,
                client: &crate::agent_client::transport::Client::new(fixture_tls()),
                limits: Limits::default(),
                credentials: &Provider::default(),
            },
            Uuid::nil(),
            Uuid::nil(),
            Uuid::nil(),
            &p,
            &case(),
        )
        .await
        .unwrap();
        assert_eq!(invocation.diagnostics.usage.is_some(), chat);
        if let Some(usage) = &invocation.diagnostics.usage {
            assert_eq!(usage.completion_tokens, Some(0));
        }
        let safe = serde_json::to_string(&invocation.diagnostics).unwrap();
        assert!(!safe.contains("canary"));
        assert!(safe.len() < 1024);
        assert_no_agent_trace(server.request().await.split_once("\r\n\r\n").unwrap().0);
    }
    let mut p = profile("http://127.0.0.1:1");
    p.harness
        .http_mut()
        .headers
        .insert("X-Vigilo-Attempt-Id".into(), "forged".into());
    let error = invoke(&Provider::default(), &p).await.unwrap_err();
    let failure = error
        .downcast_ref::<agent_client::failure::Failure>()
        .unwrap();
    assert_eq!(failure.kind, agent_client::failure::Kind::Configuration);
    assert!(failure.invocation.as_ref().unwrap().latency_ms.is_none());
}

#[tokio::test]
async fn credential_service_https_enforces_the_shared_minimum() {
    use rustls::{
        ServerConfig,
        crypto::aws_lc_rs,
        pki_types::{
            CertificateDer,
            PrivateKeyDer,
            pem::PemObject,
        },
        server::Acceptor,
    };
    use tokio_rustls::LazyConfigAcceptor;
    use tracing::instrument::WithSubscriber;

    use crate::tls::Minimum;

    let fixtures =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/evaluator-http-tls");
    let root = fixtures.join("test-root.pem");
    let hybrid = aws_lc_rs::kx_group::X25519MLKEM768;
    let classical = aws_lc_rs::kx_group::X25519;
    let destination = "https://agent.example.com";
    for (minimum, group, trusted, accepted) in [
        (Minimum::PostQuantum, hybrid, true, true),
        (Minimum::Classical12, classical, true, true),
        (Minimum::PostQuantum, classical, true, false),
        (Minimum::PostQuantum, hybrid, false, false),
    ] {
        let mut provider = aws_lc_rs::default_provider();
        provider.kx_groups = vec![group];
        let cert = CertificateDer::from_pem_file(fixtures.join("server.pem")).unwrap();
        let key = PrivateKeyDer::from_pem_file(fixtures.join("server-key.pem")).unwrap();
        let mut server = ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)
            .unwrap();
        server.alpn_protocols = vec![b"http/1.1".to_vec()];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("https://{}/resolve", listener.local_addr().unwrap());
        let dir = tempfile::tempdir().unwrap();
        let tls = Arc::new(ClientPolicy::new(minimum, trusted.then_some(&root)).unwrap());
        let provider = load_service_provider(dir.path(), &endpoint, tls)
            .await
            .unwrap();
        let capture = Capture(Arc::new(std::sync::Mutex::new(Vec::new())));
        let writer = capture.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .finish();
        let serve = async {
            let (socket, _) = listener.accept().await.unwrap();
            let hello = LazyConfigAcceptor::new(Acceptor::default(), socket)
                .await
                .unwrap();
            let client_hello = hello.client_hello();
            let groups = client_hello.named_groups().unwrap();
            assert!(groups.starts_with(&[
                rustls::NamedGroup::MLKEM1024,
                rustls::NamedGroup::X25519MLKEM768
            ]));
            assert!(
                client_hello
                    .alpn()
                    .unwrap()
                    .eq([b"h2".as_slice(), b"http/1.1"])
            );
            let Ok(mut socket) = hello.into_stream(Arc::new(server)).await else {
                return None;
            };
            let request = read_request(&mut socket).await?;
            let body = response(destination).to_string();
            let response = format!(
                "HTTP/1.1 200 Fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            Some(request)
        };
        let headers = BTreeMap::new();
        let resolve = provider
            .resolve("agent-api", destination, &headers, execution())
            .with_subscriber(subscriber);
        let (result, request) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(resolve, serve)
        })
        .await
        .unwrap();
        let log = capture.0.lock().unwrap();
        let log = String::from_utf8_lossy(&log);
        for canary in ["agent-canary", "grant-canary", "workload-canary"] {
            assert!(!log.contains(canary));
        }
        if accepted {
            assert_eq!(result.unwrap().value, "Bearer agent-canary");
            let request = request.unwrap();
            assert!(request.starts_with("POST /resolve HTTP/1.1\r\n"));
            assert!(request.contains("authorization: Bearer workload-canary"));
            let body = request.split_once("\r\n\r\n").unwrap().1;
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(body).unwrap()["grant"],
                "grant-canary"
            );
            assert!(log.contains("negotiated credential service TLS"));
            assert!(log.contains(group.name().as_str().unwrap()));
        } else {
            let failure = result.err().expect("failed TLS negotiation");
            assert_eq!(
                failure.kind,
                agent_client::failure::Kind::CredentialUnavailable
            );
            assert!(failure.retryable);
            assert!(request.is_none());
            assert!(!log.contains("negotiated credential service TLS"));
        }
    }
}

#[tokio::test]
async fn strict_tls_rejects_a_plaintext_credential_service_at_configuration() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/resolve", listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let tls = Arc::new(ClientPolicy::new(crate::tls::Minimum::PostQuantum, None).unwrap());
    let failure = load_service_provider(dir.path(), &endpoint, tls)
        .await
        .err()
        .unwrap();
    assert_eq!(failure.kind, agent_client::failure::Kind::Configuration);
    assert_eq!(
        failure.to_string(),
        "credential service TLS minimum requires HTTPS"
    );
    for command in ["worker", "coordinator"] {
        let config = dir.path().join("provider.json");
        let mut cli = tokio::process::Command::new(env!("CARGO_BIN_EXE_vigilo"));
        cli.kill_on_drop(true)
            .env_remove("RUST_LOG")
            .args([
                "--database-url",
                "postgresql://127.0.0.1:9/fixture",
                command,
            ])
            .args(["--messaging-url", "amqp://guest:guest@127.0.0.1:9/%2f"])
            .arg("--agent-credentials")
            .arg(config)
            .args(["--agent-tls-minimum", "post-quantum", "once"]);
        let output = tokio::time::timeout(Duration::from_secs(5), cli.output())
            .await
            .unwrap()
            .unwrap();
        assert!(!output.status.success());
        let log = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            log.contains("credential service TLS minimum requires HTTPS"),
            "{command}: {log}"
        );
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(25), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn direct_probe_encodes_only_selected_fields_and_checks_reply_type() {
    use serde_json::json;
    for (media, selection, expected) in [
        (
            "application/json",
            json!({"mapping":{"message.text":"input"}}),
            r#"{"message":{"text":"hello"}}"#,
        ),
        ("text/plain", json!({"source":"input"}), "hello"),
        (
            "application/x-www-form-urlencoded",
            json!({"mapping":{"q.text":"input"}}),
            "q.text=hello",
        ),
        (
            "multipart/form-data",
            json!({"mapping":{"q.text":"input"}}),
            "",
        ),
    ] {
        let mut server = Server::new(
            200,
            "answer".into(),
            "Content-Type: text/plain; charset=UTF-8\r\n",
            false,
        )
        .await;
        let mut p = serde_json::to_value(profile(&server.url)).unwrap();
        p["harness"]["request"] = selection;
        p["harness"]["request"]["media_type"] = json!(media);
        p["harness"]["response"] = json!({"media_type":"text/plain"});
        let p = serde_json::from_value(p).unwrap();
        let output = invoke(&Provider::default(), &p).await.unwrap();
        assert_eq!(output.captured_body.unwrap().bytes(), b"answer");
        let request = server.request().await;
        let (head, body) = request.split_once("\r\n\r\n").unwrap();
        assert_no_agent_trace(head);
        let content_type = head
            .lines()
            .find_map(|line| line.strip_prefix("content-type: "))
            .unwrap();
        if media == "multipart/form-data" {
            let boundary = content_type
                .strip_prefix("multipart/form-data; boundary=")
                .unwrap();
            assert_eq!(
                body,
                format!(
                    "--{boundary}\r\nContent-Disposition: form-data; name=\"q.text\"\r\nContent-Type: text/plain\r\n\r\nhello\r\n--{boundary}--\r\n"
                )
            );
        } else {
            assert_eq!(content_type, media);
            assert_eq!(body, expected);
        }
    }
    for header in [
        "",
        "Content-Type: application/json\r\n",
        "Content-Type: text/plain; charset=latin1\r\n",
    ] {
        let mut server = Server::new(200, "answer".into(), header, false).await;
        let mut p = serde_json::to_value(profile(&server.url)).unwrap();
        p["harness"]["response"] = json!({"media_type":"text/plain"});
        let failure = invoke(&Provider::default(), &serde_json::from_value(p).unwrap())
            .await
            .unwrap_err();
        let failure = failure
            .downcast_ref::<agent_client::failure::Failure>()
            .unwrap();
        assert_eq!(failure.kind, agent_client::failure::Kind::InvalidResponse);
        assert!(!failure.retryable);
        server.request().await;
    }
}

#[tokio::test]
async fn invalid_selection_and_oversized_framing_never_connect() {
    use serde_json::json;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    for request in [
        json!({"source":"input.missing"}),
        json!({"source":"context.locale"}),
        json!({"media_type":"text/plain","source":"input.missing"}),
        json!({"media_type":"application/x-www-form-urlencoded","mapping":{"q":"metadata"}}),
        json!({"media_type":"multipart/form-data","mapping":{"q":"expected"}}),
        json!({"adapter":"openai_compatible_chat_completions","model":"test","messages":"input"}),
        json!({"mapping":{"a":"expected"}}),
        json!({"mapping":{"a":"input","a.b":"input"}}),
        json!({"media_type":"multipart/form-data","mapping":{"name":"input"}}),
    ] {
        let mut p = serde_json::to_value(profile(&url)).unwrap();
        p["harness"]["request"] = request;
        p["harness"]["http"]["max_request_bytes"] = json!(64);
        let failure = invoke(&Provider::default(), &serde_json::from_value(p).unwrap())
            .await
            .unwrap_err();
        let failure = failure
            .downcast_ref::<agent_client::failure::Failure>()
            .unwrap();
        assert!(matches!(
            failure.kind,
            agent_client::failure::Kind::Configuration | agent_client::failure::Kind::BodyLimit
        ));
        assert!(!failure.retryable);
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn chat_routing_preserves_identity_provider_options_and_original_reply() {
    use serde_json::{
        Value,
        json,
    };
    let reply = json!({
        "executed":{"provider":"test","name":"test","version":"1.0.0"},
        "model":"reported-backend","choices":[{"message":{"content":"answer"}}],
        "usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}
    })
    .to_string();
    let mut server = Server::new(
        200,
        reply.clone(),
        "Content-Type: application/json\r\n",
        false,
    )
    .await;
    let mut config = serde_json::to_value(profile(&server.url)).unwrap();
    let options = json!({
        "temperature":0.0,"top_p":0.9,"min_p":0.02,"max_tokens":80,
        "stop":["END","STOP"],"seed":17,"response_format":{"type":"json_object"},
        "presence_penalty":0.1,"frequency_penalty":0.2,"repeat_penalty":1.1
    });
    let mut request = json!({
        "adapter":"openai_compatible_chat_completions","model":"requested-route",
        "messages":"input.history","system_prompt":"stay brief"
    });
    request
        .as_object_mut()
        .unwrap()
        .extend(options.as_object().unwrap().clone());
    config["harness"]["request"] = request;
    config["harness"]["response"] = json!({"source":"choices[0].message.content"});
    config["harness"]["executed_agent_source"] = json!("executed");
    config["harness"]["require_executed_agent"] = json!(true);
    let profile: RunProfile = serde_json::from_value(config).unwrap();
    let profile: RunProfile =
        serde_json::from_value(serde_json::to_value(profile).unwrap()).unwrap();
    let mut probe = case();
    let history = json!([
        {"role":"user","content":"first"},
        {"role":"assistant","content":"previous"},
        {"role":"user","content":" follow up\n"}
    ]);
    probe.input = json!({"history":history,"prompt":"canary"});
    probe.expected = Some(json!({"answer":"canary"}));
    probe.context = Some(json!({"secret":"canary"}));
    let invocation = agent_client::invoke(
        agent_client::Services {
            assets: None,
            client: &client(),
            destination: None,
            limits: Limits::default(),
            credentials: &Provider::default(),
            resources: None,
        },
        Uuid::nil(),
        Uuid::from_u128(1),
        execution().attempt_id,
        &profile,
        &probe,
    )
    .await
    .unwrap();
    let received = server.request().await;
    let (headers, body) = received.split_once("\r\n\r\n").unwrap();
    assert_no_agent_trace(headers);
    let mut expected = options;
    expected["model"] = json!("requested-route");
    expected["stream"] = json!(false);
    expected["messages"] = history;
    expected["messages"]
        .as_array_mut()
        .unwrap()
        .insert(0, json!({"role":"system","content":"stay brief"}));
    assert_eq!(serde_json::from_str::<Value>(body).unwrap(), expected);
    let original = invocation.output.captured_body.unwrap();
    assert_eq!(original.bytes(), reply.as_bytes());
    let mapped = vigilo::response_mapping::map_response(
        &original,
        profile.harness.configuration(),
        Default::default(),
    )
    .unwrap();
    let vigilo::response::OutputItem::Message { content, .. } = &mapped.items.unwrap()[0] else {
        panic!()
    };
    assert!(
        matches!(&content[0].source,vigilo::response_mapping::MappedSource::InlineText{text} if text=="answer")
    );
    assert_eq!(
        agent_client::requested_agent(&profile).unwrap().name,
        "test"
    );
    assert_eq!(
        invocation.diagnostics.usage.as_ref().unwrap().total_tokens,
        Some(7)
    );
    let diagnostics = serde_json::to_string(&invocation.diagnostics).unwrap();
    assert!(!diagnostics.contains("reported-backend") && !diagnostics.contains("requested-route"));
}

#[tokio::test]
async fn delegated_trial_requires_matching_identity_invocation_and_decoded_media() {
    use serde_json::json;
    let success = json!({
        "schema_version":"1.0.0","status":"completed","invocation_id":execution().attempt_id,
        "executed_agent":{"provider":"test","name":"test","version":"1.0.0"},
        "evidence":{"encoding":"utf8","content_type":"text/plain","body":"answer"}
    });
    for variant in ["valid", "missing", "wrong_agent", "wrong_id", "wrong_type"] {
        let mut reply = success.clone();
        match variant {
            "missing" => {
                reply.as_object_mut().unwrap().remove("executed_agent");
            }
            "wrong_agent" => reply["executed_agent"]["name"] = json!("different"),
            "wrong_id" => reply["invocation_id"] = json!(Uuid::from_u128(3)),
            "wrong_type" => reply["evidence"]["content_type"] = json!("application/json"),
            "valid" => {}
            _ => unreachable!(),
        }
        let server = Server::new(
            200,
            reply.to_string(),
            "Content-Type: application/json\r\n",
            false,
        )
        .await;
        let mut config = serde_json::to_value(profile(&server.url)).unwrap();
        config["harness"] = json!({"kind":"delegated_trial","http":{"url":server.url},"completion":{"kind":"inline"},"response":{"media_type":"text/plain"}});
        let p: RunProfile = serde_json::from_value(config).unwrap();
        let result = invoke(&Provider::default(), &p).await;
        if variant == "valid" {
            let evidence = result.unwrap().captured_body.unwrap();
            assert_eq!(evidence.bytes(), b"answer");
            assert_eq!(evidence.content_type(), Some("text/plain"));
        } else {
            let error = result.unwrap_err();
            let failure = error
                .downcast_ref::<agent_client::failure::Failure>()
                .unwrap();
            assert_eq!(
                failure.kind,
                agent_client::failure::Kind::InvalidResponse,
                "{variant}"
            );
            assert!(!failure.retryable);
        }
    }
}

#[path = "agent_examples.rs"]
mod agent_examples;
