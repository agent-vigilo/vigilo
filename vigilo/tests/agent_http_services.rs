//! Opt-in loopback HTTP tests for real agent invocation limits and wire behavior.
#![allow(dead_code)]
#[path = "../src/agent_client.rs"]
mod agent_client;
#[path = "support/storage_contracts.rs"]
mod contracts;
#[path = "../src/http_transport.rs"]
#[allow(dead_code)]
mod http_transport;
#[path = "../src/tls.rs"]
mod tls;

use agent_client::{
    limits::Limits,
    transport,
};

fn client() -> transport::Client {
    transport::Client::new(std::sync::Arc::new(
        tls::ClientPolicy::new(tls::Minimum::Classical12, None).unwrap(),
    ))
}
use contracts::{
    evaluator::TestCase,
    run::RunProfile,
};
use tokio::io::{
    AsyncReadExt,
    AsyncWriteExt,
};
use uuid::Uuid;

fn assert_no_agent_trace(headers: &str) {
    for line in headers.trim_end().lines().skip(1) {
        let name = line.split_once(':').unwrap().0.to_ascii_lowercase();
        assert!(
            !name.starts_with("x-vigilo-")
                && !matches!(name.as_str(), "traceparent" | "tracestate"),
            "unexpected tracing header {name}"
        );
    }
}

fn profile(url: &str) -> RunProfile {
    serde_json::from_value(serde_json::json!({
        "profile_id":"test", "profile_version":"1", "description":"",
        "defaults":{"max_attempts":1,"request_timeout_secs":2,"fail_on_any_blocking_failure":true,"min_execution_score":0.5},
        "agent":{"provider":"test","name":"test","version":"1.0.0"},
        "harness":{"kind":"direct_probe","http":{"url":url},"completion":{"kind":"inline"}},
        "persistence":{"mode":"full","persist_raw_outputs":"all","persist_evaluator_evidence":true},
        "case_groups":[]
    })).unwrap()
}
fn case() -> TestCase {
    serde_json::from_value(serde_json::json!({"id":"case", "task_type":"text", "input":"hello", "tags":[], "metadata":{}})).unwrap()
}

#[tokio::test]
async fn changed_dns_answer_is_checked_before_a_retry_or_credential_lookup() {
    use std::{
        collections::BTreeMap,
        sync::{
            Arc,
            atomic::{
                AtomicBool,
                Ordering,
            },
        },
        time::Duration,
    };

    use agent_client::{
        credentials,
        deferred,
        destination,
        failure::Kind,
    };
    use vigilo::operations::resources::{
        AgentDestination,
        AgentDestinationPolicy,
        Error,
        Resolution,
    };

    static CHANGED: AtomicBool = AtomicBool::new(false);
    const TENANT: Uuid = Uuid::from_u128(1);
    const RUN: Uuid = Uuid::from_u128(2);

    struct Policy(String);
    impl AgentDestinationPolicy for Policy {
        fn authorize<'a>(&'a self, candidate: AgentDestination<'a>) -> Resolution<'a, ()> {
            Box::pin(async move {
                assert_eq!(candidate.tenant_id, TENANT);
                assert_eq!(candidate.run_id, RUN);
                assert_eq!(candidate.origin, self.0);
                match candidate.address.ip().to_string().as_str() {
                    "127.0.0.1" => Ok(()),
                    "127.0.0.2" => Err(Error::Denied),
                    _ => panic!("unexpected DNS answer"),
                }
            })
        }
    }

    let listener = tokio::net::TcpListener::bind("0.0.0.0:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let origin = format!("http://agent.invalid:{port}");
    let url = format!("{origin}/invoke");
    let mut guard = destination::Guard::new(Arc::new(Policy(origin)));
    guard.lookup = |host, requested_port| {
        assert_eq!(host, "agent.invalid");
        let octet = if CHANGED.load(Ordering::SeqCst) { 2 } else { 1 };
        Ok(vec![([127, 0, 0, octet], requested_port).into()])
    };

    let provider = credentials::Provider::default();
    let client = client();
    let headers = BTreeMap::new();
    let send = |credential| {
        deferred::send(
            &client,
            &provider,
            Some(&guard),
            TENANT,
            credentials::Execution {
                resources: None,
                run_id: RUN,
                execution_id: Uuid::from_u128(3),
                attempt_id: Uuid::from_u128(4),
            },
            deferred::Message {
                method: reqwest::Method::GET,
                url: &url,
                headers: &headers,
                send_attempt_id: false,
                credential,
                body: None,
                timeout: Duration::from_secs(2),
                max_bytes: 2,
                expected_status: reqwest::StatusCode::OK,
            },
        )
    };

    let serve_first = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            assert!(request.len() < 4096);
            request.push(stream.read_u8().await.unwrap());
        }
        let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
        assert_no_agent_trace(&request);
        assert!(request.starts_with("get /invoke http/1.1\r\n"));
        assert!(request.contains(&format!("\r\nhost: agent.invalid:{port}\r\n")));
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .unwrap();
    };
    let (first, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(send(None), serve_first)
    })
    .await
    .unwrap();
    assert_eq!(first.unwrap(), b"ok");

    CHANGED.store(true, Ordering::SeqCst);
    for credential in [None, Some("unconfigured")] {
        let failure = send(credential).await.unwrap_err();
        assert_eq!(failure.kind, Kind::DestinationDenied);
        assert!(!failure.retryable);
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn pinned_https_prefers_http2_and_preserves_hostname_and_redirect_rules() {
    use std::{
        collections::BTreeMap,
        sync::Arc,
        time::Duration,
    };

    use agent_client::destination::Guard;
    use tokio_rustls::{
        LazyConfigAcceptor,
        rustls::{
            ServerConfig,
            pki_types::{
                CertificateDer,
                PrivateKeyDer,
                pem::PemObject,
            },
            server::Acceptor,
        },
    };
    use vigilo::operations::resources::{
        AgentDestination,
        AgentDestinationPolicy,
        Resolution,
    };

    struct AllowLoopback;
    impl AgentDestinationPolicy for AllowLoopback {
        fn authorize<'a>(&'a self, candidate: AgentDestination<'a>) -> Resolution<'a, ()> {
            Box::pin(async move {
                assert!(candidate.address.ip().is_loopback());
                Ok(())
            })
        }
    }
    let mut guard = Guard::new(Arc::new(AllowLoopback));
    guard.lookup = |_, port| Ok(vec![([127, 0, 0, 1], port).into()]);
    let trust = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/agent-http-tls/test-root.pem");
    let client = transport::Client::new(Arc::new(
        tls::ClientPolicy::new(tls::Minimum::Classical12, Some(&trust)).unwrap(),
    ));

    let certificate =
        CertificateDer::from_pem_slice(include_bytes!("fixtures/agent-http-tls/server.pem"))
            .unwrap();
    let key =
        PrivateKeyDer::from_pem_slice(include_bytes!("fixtures/agent-http-tls/server-key.pem"))
            .unwrap();
    let config = ServerConfig::builder_with_provider(Arc::new(
        tokio_rustls::rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![certificate], key)
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let http2 = b"h2".as_slice();
    let http1 = b"http/1.1".as_slice();
    for (host, protocols, expected_version) in [
        (
            "agent.invalid",
            &[http2, http1][..],
            Some(http::Version::HTTP_2),
        ),
        ("agent.invalid", &[http1][..], Some(http::Version::HTTP_11)),
        ("agent.invalid", &[][..], Some(http::Version::HTTP_11)),
        ("other.invalid", &[http2, http1][..], None),
    ] {
        let mut server = config.clone();
        server.alpn_protocols = protocols.iter().map(|protocol| protocol.to_vec()).collect();
        let url = format!("https://{host}:{port}/invoke");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let pin = guard
            .authorize(
                &url,
                &BTreeMap::new(),
                Some(Uuid::from_u128(1)),
                Uuid::from_u128(2),
                deadline,
            )
            .await
            .unwrap();
        let exchange = client.exchange(Some(pin), true);
        let request = client
            .request(http::Method::GET, &url)
            .unwrap()
            .body(transport::Body::default())
            .unwrap();
        let serve = async {
            let (socket, _) = listener.accept().await.unwrap();
            let handshake = LazyConfigAcceptor::new(Acceptor::default(), socket)
                .await
                .unwrap();
            let offered: Vec<_> = handshake
                .client_hello()
                .alpn()
                .into_iter()
                .flatten()
                .collect();
            assert_eq!(offered, [http2, http1]);
            let stream = handshake.into_stream(Arc::new(server)).await;
            if expected_version.is_none() {
                assert!(stream.is_err());
                return;
            }
            let mut stream = stream.unwrap();
            assert_eq!(stream.get_ref().1.server_name(), Some("agent.invalid"));
            assert_eq!(
                stream.get_ref().1.alpn_protocol(),
                protocols.first().copied()
            );
            if expected_version == Some(http::Version::HTTP_2) {
                let mut connection = h2::server::handshake(stream).await.unwrap();
                let (request, mut response) = connection.accept().await.unwrap().unwrap();
                assert_eq!(request.uri().path(), "/invoke");
                response
                    .send_response(
                        http::Response::builder()
                            .status(http::StatusCode::FOUND)
                            .header(http::header::LOCATION, "https://other.invalid/")
                            .body(())
                            .unwrap(),
                        true,
                    )
                    .unwrap();
                connection.graceful_shutdown();
                // Drive the response and shutdown. The client can close after the response.
                let _ = std::future::poll_fn(|cx| connection.poll_closed(cx)).await;
                return;
            }
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                assert!(request.len() < 4096);
                request.push(stream.read_u8().await.unwrap());
            }
            assert!(request.starts_with(b"GET /invoke HTTP/1.1\r\n"));
            stream.write_all(
                b"HTTP/1.1 302 Found\r\nLocation: https://other.invalid/\r\nContent-Length: 0\r\n\r\n",
            ).await.unwrap();
        };
        let (result, ()) = tokio::time::timeout_at(deadline, async {
            tokio::join!(exchange.execute(request, deadline), serve)
        })
        .await
        .unwrap();
        if let Some(version) = expected_version {
            let response = result.unwrap();
            assert_eq!(response.version(), version);
            assert_eq!(response.status(), reqwest::StatusCode::FOUND);
            assert!(response.extensions().get::<tls::Negotiation>().is_some());
        } else {
            assert_eq!(
                result.unwrap_err().kind,
                agent_client::failure::Kind::Transport
            );
        }
    }
}

async fn call(response: &str, limit: u64) -> anyhow::Result<contracts::evaluator::AgentOutput> {
    call_bytes(response.as_bytes(), limit).await
}

async fn call_bytes(
    response: &[u8],
    limit: u64,
) -> anyhow::Result<contracts::evaluator::AgentOutput> {
    invoke_bytes(response, limit)
        .await
        .map(|invocation| invocation.output)
}

async fn invoke_bytes(response: &[u8], limit: u64) -> anyhow::Result<agent_client::Invocation> {
    invoke_media(response, limit, None).await
}

async fn invoke_media(
    response: &[u8],
    limit: u64,
    media: Option<&str>,
) -> anyhow::Result<agent_client::Invocation> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let mut target = profile(&url);
    let mut probe = case();
    probe.input = serde_json::json!({"prompt":"hello","nested":[false,42,null]});
    probe.context = Some(serde_json::json!({"private":"context"}));
    probe.expected = Some(serde_json::json!({"answer":"private"}));
    probe
        .metadata
        .insert("private".into(), serde_json::json!("metadata"));
    let expected_body = probe.input.clone();
    if let Some(media) = media {
        let vigilo::invocation::profile::Harness::DirectProbe { response, .. } =
            &mut target.harness
        else {
            unreachable!()
        };
        *response = Some(
            serde_json::from_value(serde_json::json!({"capture":"streamed","media_type":media}))
                .unwrap(),
        );
        target.harness.http_mut().max_response_bytes = Some(limit);
    }
    let response = response.to_owned();
    let mut server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            let n = stream.read(&mut chunk).await.unwrap();
            if n == 0 {
                break;
            }
            request.extend_from_slice(&chunk[..n]);
            if let Some(end) = request.windows(4).position(|v| v == b"\r\n\r\n") {
                let header = String::from_utf8_lossy(&request[..end]).to_lowercase();
                let length: usize = header
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length: "))
                    .unwrap()
                    .parse()
                    .unwrap();
                if request.len() >= end + 4 + length {
                    assert!(header.contains("content-type: application/json"));
                    assert_no_agent_trace(&header);
                    let body: serde_json::Value =
                        serde_json::from_slice(&request[end + 4..]).unwrap();
                    assert_eq!(
                        body, expected_body,
                        "Direct Probe must send only the case input"
                    );
                    break;
                }
            }
            assert!(request.len() < 16_384);
        }
        let _ = stream.write_all(&response).await;
    });
    let result = agent_client::invoke(
        agent_client::Services {
            assets: None,
            destination: None,
            resources: None,
            client: &client(),
            credentials: &agent_client::credentials::Provider::default(),
            limits: Limits {
                max_request_bytes: 4096,
                max_response_bytes: if media.is_some() { 4_194_304 } else { limit },
                max_streamed_response_bytes: media.map(|_| limit),
            },
        },
        Uuid::nil(),
        Uuid::nil(),
        Uuid::nil(),
        &target,
        &probe,
    )
    .await;
    if result.is_err() && media.is_some() {
        server.abort();
        let _ = server.await;
        return result;
    }
    match tokio::time::timeout(std::time::Duration::from_secs(3), &mut server).await {
        Ok(joined) => joined.expect("HTTP fixture failed"),
        Err(_) => {
            server.abort();
            let _ = server.await;
            panic!("HTTP fixture did not finish within its deadline");
        }
    }
    result
}

#[tokio::test]
async fn default_direct_probe_sends_only_the_case_input() {
    call("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", 2)
        .await
        .unwrap();
}

#[tokio::test]
async fn response_bounds_cover_success_error_chunked_and_missing_length() {
    let output = call("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello", 5)
        .await
        .unwrap();
    assert!(output.text.is_none());
    assert_eq!(output.captured_body.unwrap().bytes(), b"hello");
    for response in [
        "HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nhello!",
        "HTTP/1.1 500 Error\r\nContent-Length: 6\r\n\r\nhello!",
        "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nhello!",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nhel\r\n3\r\nlo!\r\n0\r\n\r\n",
    ] {
        assert!(
            call(response, 5)
                .await
                .unwrap_err()
                .to_string()
                .contains("response limit exceeded")
        );
    }
    assert!(
        call("HTTP/1.1 500 Error\r\nContent-Length: 3\r\n\r\nbad", 5)
            .await
            .unwrap_err()
            .to_string()
            .contains("status 500")
    );
    assert!(
        call("HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nshort", 10)
            .await
            .unwrap_err()
            .to_string()
            .contains("read agent HTTP response")
    );
}

#[tokio::test]
async fn oversized_request_and_profile_fail_before_connection() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut p = profile(&format!("http://{}", listener.local_addr().unwrap()));
    let limits = Limits {
        max_request_bytes: 1,
        max_response_bytes: 10,
        ..Default::default()
    };
    let result = agent_client::invoke(
        agent_client::Services {
            assets: None,
            destination: None,
            resources: None,
            client: &client(),
            limits,
            credentials: &agent_client::credentials::Provider::default(),
        },
        Uuid::nil(),
        Uuid::nil(),
        Uuid::nil(),
        &p,
        &case(),
    )
    .await
    .map(|invocation| invocation.output);
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("request serialization")
    );
    for (limits, requested, reason) in [
        (limits, 11, "worker ceiling"),
        (
            Limits {
                max_response_bytes: 4_194_305,
                ..Default::default()
            },
            1,
            "buffered evidence",
        ),
    ] {
        p.harness.http_mut().max_response_bytes = Some(requested);
        let result = agent_client::invoke(
            agent_client::Services {
                assets: None,
                destination: None,
                resources: None,
                client: &client(),
                limits,
                credentials: &agent_client::credentials::Provider::default(),
            },
            Uuid::nil(),
            Uuid::nil(),
            Uuid::nil(),
            &p,
            &case(),
        )
        .await
        .map(|invocation| invocation.output);
        assert!(result.unwrap_err().to_string().contains(reason));
    }
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn response_timeout_remains_enforced_during_body_read() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut p = profile(&format!("http://{}", listener.local_addr().unwrap()));
    p.harness.http_mut().timeout_secs = Some(1);
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut bytes = [0; 4096];
        assert!(stream.read(&mut bytes).await.unwrap() > 0);
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nh")
            .await
            .unwrap();
        std::future::pending::<()>().await;
    });
    let result = agent_client::invoke(
        agent_client::Services {
            assets: None,
            destination: None,
            resources: None,
            client: &client(),
            limits: Limits::default(),
            credentials: &agent_client::credentials::Provider::default(),
        },
        Uuid::nil(),
        Uuid::nil(),
        Uuid::nil(),
        &p,
        &case(),
    )
    .await
    .map(|invocation| invocation.output);
    server.abort();
    let _ = server.await;
    let error = result.unwrap_err();
    assert!(error.to_string().contains("read agent HTTP response body"));
    let failure = error
        .downcast_ref::<agent_client::failure::Failure>()
        .unwrap();
    assert_eq!(failure.kind, agent_client::failure::Kind::Timeout);
    let diagnostics = failure.invocation.as_ref().unwrap();
    assert!(diagnostics.latency_ms.is_some());
    assert!(diagnostics.elapsed_ms >= diagnostics.latency_ms.unwrap());
    assert!(failure.retryable);
}

#[tokio::test]
async fn failures_preserve_type_and_retry_advice_without_client_retries() {
    use agent_client::failure::{
        Failure,
        Kind,
    };
    for (response, kind, retryable) in [
        (
            "HTTP/1.1 401 Unauthorized\r\nContent-Length: 3\r\n\r\nbad",
            Kind::Authentication,
            false,
        ),
        (
            "HTTP/1.1 429 Busy\r\nRetry-After: 60\r\nContent-Length: 3\r\n\r\nbad",
            Kind::RateLimited,
            true,
        ),
        (
            "HTTP/1.1 503 Busy\r\nRetry-After: 601\r\nContent-Length: 3\r\n\r\nbad",
            Kind::RetryDelayExceeded,
            false,
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nshort",
            Kind::Transport,
            true,
        ),
        (
            "HTTP/1.1 403 Forbidden\r\nContent-Length: 9\r\n\r\nshort",
            Kind::Authentication,
            false,
        ),
    ] {
        let before = chrono::Utc::now();
        let error = call(response, 10).await.unwrap_err();
        let failure = error
            .downcast_ref::<Failure>()
            .expect("typed invocation failure");
        assert_eq!(failure.kind, kind);
        assert_eq!(failure.retryable, retryable);
        if kind == Kind::RateLimited {
            assert!(failure.retry_not_before.unwrap() >= before + chrono::Duration::seconds(60));
        }
    }
}

#[tokio::test]
async fn credential_reference_without_provider_fails_closed() {
    let mut value = serde_json::to_value(profile("http://127.0.0.1:1")).unwrap();
    value["harness"]["http"]["credential"] = serde_json::json!("agent-api");
    let profile = serde_json::from_value(value).unwrap();
    let err = agent_client::invoke(
        agent_client::Services {
            assets: None,
            destination: None,
            resources: None,
            client: &client(),
            limits: Limits::default(),
            credentials: &agent_client::credentials::Provider::default(),
        },
        Uuid::nil(),
        Uuid::nil(),
        Uuid::nil(),
        &profile,
        &case(),
    )
    .await
    .unwrap_err();
    let failure = err
        .downcast_ref::<agent_client::failure::Failure>()
        .unwrap();
    assert_eq!(failure.kind, agent_client::failure::Kind::Configuration);
    assert!(!failure.retryable);
    let diagnostics = failure.invocation.as_ref().unwrap();
    assert!(diagnostics.latency_ms.is_none());
    assert!(diagnostics.http_status.is_none());
}

#[path = "support/credential_services.rs"]
mod credential_services;

#[tokio::test]
async fn invocation_diagnostics_identify_success_and_failure_consistently() {
    let invocation = invoke_bytes(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", 10)
        .await
        .unwrap();
    let data = serde_json::to_value(&invocation.diagnostics).unwrap();
    assert_eq!(data["attempt_id"], Uuid::nil().to_string());
    assert!(
        data["endpoint_ref"]
            .as_str()
            .unwrap()
            .starts_with("blake3:")
    );
    assert_eq!(data["http_status"], 200);
    assert!(invocation.output.metadata.as_object().unwrap().is_empty());
    let body =
        serde_json::json!({"text":"ok", "metadata":{"vigilo_invocation":{"attempt_id":"forged"}}})
            .to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let invocation = invoke_bytes(response.as_bytes(), 1024).await.unwrap();
    assert_eq!(invocation.diagnostics.attempt_id, Uuid::nil());
    assert!(invocation.output.metadata.as_object().unwrap().is_empty());
    assert_eq!(
        invocation.output.captured_body.unwrap().bytes(),
        body.as_bytes()
    );
}

#[tokio::test]
async fn failed_http_and_response_validation_retain_safe_timing_and_status() {
    for (response, limit, status, kind) in [
        (
            "HTTP/1.1 503 Busy\r\nContent-Length: 6\r\n\r\ncanary",
            10,
            503,
            agent_client::failure::Kind::HttpStatus,
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\ncanary",
            5,
            200,
            agent_client::failure::Kind::BodyLimit,
        ),
    ] {
        let err = call(response, limit).await.unwrap_err();
        let failure = err
            .downcast_ref::<agent_client::failure::Failure>()
            .unwrap();
        let diagnostics = failure.invocation.as_ref().unwrap();
        assert_eq!(failure.kind, kind);
        assert_eq!(diagnostics.failure_category, Some(kind));
        assert_eq!(diagnostics.http_status, Some(status));
        assert!(diagnostics.latency_ms.is_some());
        assert!(diagnostics.elapsed_ms >= diagnostics.latency_ms.unwrap());
        assert!(
            !serde_json::to_string(diagnostics)
                .unwrap()
                .contains("canary")
        );
    }
}

fn compressed_response(body: &[u8], encoding: &str) -> Vec<u8> {
    let mut response = format!("HTTP/1.1 200 OK\r\nContent-Encoding: {encoding}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
    response.extend_from_slice(body);
    response
}

fn gzip_bytes(bytes: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

#[tokio::test]
async fn compressed_response_limits_apply_to_decoded_bytes() {
    let encoded = gzip_bytes(b"hello");
    let response = compressed_response(&encoded, "gzip");
    let result = call_bytes(&response, 5).await.unwrap();
    assert!(result.text.is_none());
    assert_eq!(result.captured_body.unwrap().bytes(), b"hello");
    assert!(call_bytes(&response, 4).await.is_err());
}

async fn capture_bytes(
    response: Vec<u8>,
    limit: u64,
) -> Result<vigilo::response::CapturedBody, agent_client::failure::Failure> {
    capture_bytes_with_timeout(response, limit, std::time::Duration::from_secs(2)).await
}

async fn capture_bytes_with_timeout(
    response: Vec<u8>,
    limit: u64,
    timeout: std::time::Duration,
) -> Result<vigilo::response::CapturedBody, agent_client::failure::Failure> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let mut server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = [0; 4096];
        let _ = stream.read(&mut request).await;
        let _ = stream.write_all(&response).await;
    });
    let client = client();
    let request = client
        .request(http::Method::GET, &url)
        .unwrap()
        .body(transport::Body::default())
        .unwrap();
    let response = client
        .exchange(None, true)
        .execute(
            request,
            tokio::time::Instant::now() + std::time::Duration::from_secs(2),
        )
        .await
        .unwrap();
    let result =
        agent_client::capture::collect(response, limit, tokio::time::Instant::now() + timeout)
            .await;
    if tokio::time::timeout(std::time::Duration::from_secs(2), &mut server)
        .await
        .is_err()
    {
        server.abort();
        let _ = server.await;
        panic!("capture fixture did not complete");
    }
    result
}

#[tokio::test]
async fn capture_preserves_binary_empty_bom_and_invalid_json_without_interpreting() {
    for bytes in [
        vec![],
        vec![0, 255, 42],
        b"{invalid json".to_vec(),
        vec![239, 187, 191, b'a'],
    ] {
        let response = compressed_response(&bytes, "identity");
        let captured = capture_bytes(response, 64).await.unwrap();
        assert_eq!(captured.bytes(), bytes);
        assert_eq!(captured.content_type(), Some("text/plain"));
    }
    let captured = capture_bytes(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\na".to_vec(), 1)
        .await
        .unwrap();
    assert_eq!(captured.content_type(), None);
}

#[tokio::test]
async fn compressed_capture_validates_trailers_members_and_encoding() {
    use std::io::Write;

    use agent_client::failure::Kind;
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(b"hello").unwrap();
    let mut zlib = encoder.finish().unwrap();
    assert_eq!(
        capture_bytes(compressed_response(&zlib, "deflate"), 5)
            .await
            .unwrap()
            .bytes(),
        b"hello"
    );
    zlib.push(1);
    assert_eq!(
        capture_bytes(compressed_response(&zlib, "deflate"), 5)
            .await
            .unwrap_err()
            .kind,
        Kind::InvalidResponse
    );
    let mut concatenated = gzip_bytes(b"ab");
    concatenated.extend(gzip_bytes(b"cd"));
    assert_eq!(
        capture_bytes(compressed_response(&concatenated, "gzip"), 4)
            .await
            .unwrap()
            .bytes(),
        b"abcd"
    );
    concatenated.pop();
    assert_eq!(
        capture_bytes(compressed_response(&concatenated, "gzip"), 4)
            .await
            .unwrap_err()
            .kind,
        Kind::InvalidResponse
    );
    let mut corrupt = gzip_bytes(b"hello");
    let checksum = corrupt.len() - 8;
    corrupt[checksum] ^= 1;
    assert_eq!(
        capture_bytes(compressed_response(&corrupt, "gzip"), 5)
            .await
            .unwrap_err()
            .kind,
        Kind::InvalidResponse
    );
    for encoding in ["br", "gzip, deflate", "unknown"] {
        assert_eq!(
            capture_bytes(compressed_response(b"body", encoding), 16)
                .await
                .unwrap_err()
                .kind,
            Kind::InvalidResponse
        );
    }
}

#[tokio::test]
async fn expansion_and_encoded_overhead_are_both_bounded() {
    use agent_client::failure::Kind;
    let bomb = gzip_bytes(&vec![b'x'; 128 * 1024]);
    assert_eq!(
        capture_bytes(compressed_response(&bomb, "gzip"), 1024)
            .await
            .unwrap_err()
            .kind,
        Kind::BodyLimit
    );
    let empty = gzip_bytes(b"");
    let overhead = empty.repeat(4000);
    assert_eq!(
        capture_bytes(compressed_response(&overhead, "gzip"), 1)
            .await
            .unwrap_err()
            .kind,
        Kind::BodyLimit
    );
}

#[tokio::test]
async fn original_capture_is_shared_but_not_implicitly_serialized() {
    let output = call_bytes(
        b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n\xef\xbb\xbfX",
        4,
    )
    .await
    .unwrap();
    assert!(output.text.is_none());
    let captured = output.captured_body.as_ref().unwrap();
    assert_eq!(captured.bytes(), b"\xef\xbb\xbfX");
    let clone = output.clone();
    assert_eq!(
        captured.bytes().as_ptr(),
        clone.captured_body.as_ref().unwrap().bytes().as_ptr()
    );
    assert!(
        serde_json::to_value(&output)
            .unwrap()
            .get("captured_body")
            .is_none()
    );
}

#[tokio::test]
async fn capture_rejects_ambiguous_metadata_and_expired_deadlines() {
    use agent_client::failure::Kind;
    for response in [
        b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Type: image/png\r\nContent-Length: 0\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Encoding: deflate\r\nContent-Length: 0\r\n\r\n".to_vec(),
        format!("HTTP/1.1 200 OK\r\nContent-Type: {}\r\nContent-Length: 0\r\n\r\n", "x".repeat(1025)).into_bytes(),
    ] {
        assert_eq!(capture_bytes(response, 1).await.unwrap_err().kind, Kind::InvalidResponse);
    }
    let empty = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
    assert_eq!(
        capture_bytes(empty.to_vec(), 0).await.unwrap_err().kind,
        Kind::Configuration
    );
    let error = capture_bytes_with_timeout(empty.to_vec(), 1, std::time::Duration::ZERO)
        .await
        .unwrap_err();
    assert_eq!(error.kind, Kind::Timeout);
    assert!(error.retryable);
}

#[tokio::test]
async fn complete_arbitrary_bodies_remain_scoreable() {
    for body in [b"{invalid".as_slice(), b"", &[0xff, 0]] {
        let mut response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\n\r\n",
            body.len()
        )
        .into_bytes();
        response.extend_from_slice(body);
        let output = call_bytes(&response, 1024).await.unwrap();
        assert_eq!(output.captured_body.unwrap().bytes(), body);
        assert!(output.text.is_none());
    }
}

/// Remote acceptance is observable even when its response is lost. The second
/// invocation models a scheduled retry; this transport test does not run the DB
/// scheduler or claim that correlation identifiers deduplicate remote effects.
#[tokio::test]
async fn timeout_after_remote_acceptance_can_repeat_effects_with_distinct_attempts() {
    use std::time::Duration;

    use agent_client::failure::{
        Failure,
        Kind,
    };
    use serde_json::{
        Value,
        json,
    };

    for chat in [false, true] {
        tokio::time::timeout(Duration::from_secs(10), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut p = profile(&format!("http://{}", listener.local_addr().unwrap()));
            p.harness.http_mut().timeout_secs = Some(1);
            if chat {
                let vigilo::invocation::profile::Harness::DirectProbe{request,..}=&mut p.harness else{unreachable!()};
                *request=Some(serde_json::from_value(serde_json::json!({"adapter":"openai_compatible_chat_completions","model":"fixture","source":"input"})).unwrap());
            }
            let (release, wait_for_timeout) = tokio::sync::oneshot::channel();
            let mut release = Some(release);
            let mut servers = tokio::task::JoinSet::new();
            servers.spawn(async move {
                let mut wait_for_timeout = Some(wait_for_timeout);
                let mut accepted = Vec::new();
                for index in 0..2 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut request = Vec::new();
                    let mut chunk = [0; 1024];
                    loop {
                        let n = stream.read(&mut chunk).await.unwrap();
                        assert!(n > 0, "request ended before remote acceptance");
                        request.extend_from_slice(&chunk[..n]);
                        assert!(request.len() <= 65536, "fixture request exceeds bound");
                        if let Some(end) = request.windows(4).position(|v| v == b"\r\n\r\n") {
                            let header = String::from_utf8(request[..end].to_vec()).unwrap().to_lowercase();
                            let length: usize = header.lines().find_map(|line| line.strip_prefix("content-length: ")).unwrap().parse().unwrap();
                            if request.len() >= end + 4 + length {
                                let body: Value = serde_json::from_slice(&request[end+4..end+4+length]).unwrap();
                                assert_no_agent_trace(&header);
                                assert!(!header.contains("idempotency-key:"));
                                // Recording acceptance represents an irreversible remote effect.
                                accepted.push(body);
                                break;
                            }
                        }
                    }
                    if index == 0 {
                        // The request is fully accepted, but no response is sent.
                        // Keep the connection open until the caller observes timeout.
                        wait_for_timeout.take().unwrap().await.unwrap();
                    } else {
                        stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok").await.unwrap();
                    }
                }
                accepted
            });
            let run = Uuid::from_u128(1);
            let execution = Uuid::from_u128(2);
            let attempts = [Uuid::from_u128(3), Uuid::from_u128(4)];
            let client = client();
            let credentials = agent_client::credentials::Provider::default();
            for (index, attempt) in attempts.iter().enumerate() {
                let result = agent_client::invoke(
                    agent_client::Services {
assets:None,
            destination: None,
            resources: None,client: &client, limits: Limits::default(), credentials: &credentials},
                    run, execution, *attempt, &p, &case(),
                ).await;
                if index == 0 {
                    let error = result.unwrap_err();
                    let failure = error.downcast_ref::<Failure>().unwrap();
                    assert_eq!(failure.kind, Kind::Timeout);
                    assert!(failure.retryable);
                    let diagnostics = failure.invocation.as_ref().unwrap();
                    assert_eq!(diagnostics.run_id, run);
                    assert_eq!(diagnostics.execution_id, execution);
                    assert_eq!(diagnostics.attempt_id, *attempt);
                    assert!(diagnostics.http_status.is_none());
                } else {
                    let invocation = result.unwrap();
                    assert_eq!(invocation.diagnostics.run_id, run);
                    assert_eq!(invocation.diagnostics.execution_id, execution);
                    assert_eq!(invocation.diagnostics.attempt_id, *attempt);
                    assert_eq!(invocation.output.captured_body.unwrap().bytes(), b"ok");
                }
                if index == 0 {
                    release.take().unwrap().send(()).unwrap();
                }
            }
            let accepted = servers.join_next().await.unwrap().unwrap();
            assert_eq!(accepted.len(), 2);
            for body in &accepted {
                if chat {
                    assert_eq!(body, &json!({
                        "model":"fixture",
                        "messages":[{"role":"user","content":"hello"}],
                        "stream":false
                    }));
                } else {
                    assert_eq!(body, &case().input);
                }
            }
        }).await.expect("bounded remote-acceptance fixture");
    }
}

#[tokio::test]
async fn agent_tls_reports_negotiation_and_rejects_disallowed_peers_before_http() {
    use std::{
        collections::BTreeMap,
        path::Path,
        sync::Arc,
        time::Duration,
    };

    use rustls::{
        CipherSuite,
        ServerConfig,
        crypto::aws_lc_rs,
        pki_types::{
            CertificateDer,
            PrivateKeyDer,
            pem::PemObject,
        },
        version::{
            TLS12,
            TLS13,
        },
    };
    use tls::Minimum;
    use tokio_rustls::TlsAcceptor;
    use vigilo::operations::resources::{
        AgentDestination,
        AgentDestinationPolicy,
        Resolution,
    };

    struct Loopback;
    impl AgentDestinationPolicy for Loopback {
        fn authorize<'a>(&'a self, address: AgentDestination<'a>) -> Resolution<'a, ()> {
            Box::pin(async move {
                assert!(address.address.ip().is_loopback());
                Ok(())
            })
        }
    }

    let mut guard = agent_client::destination::Guard::new(Arc::new(Loopback));
    guard.lookup = |_, port| Ok(vec![([127, 0, 0, 1], port).into()]);
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mlkem = aws_lc_rs::kx_group::MLKEM1024;
    let hybrid = aws_lc_rs::kx_group::X25519MLKEM768;
    let x25519 = aws_lc_rs::kx_group::X25519;
    enum Certificate {
        Ecdsa,
        MlDsa,
        MixedChain,
    }
    use Certificate::*;

    let require_mldsa = Some(tls::ServerCertificate::MlDsa87);
    for (minimum, group, version, certificate, trust, required, expected) in [
        (
            Minimum::PostQuantum,
            mlkem,
            &TLS13,
            MixedChain,
            true,
            None,
            Some("post_quantum"),
        ),
        (
            Minimum::Classical12,
            mlkem,
            &TLS13,
            MlDsa,
            true,
            None,
            Some("post_quantum"),
        ),
        (
            Minimum::PostQuantum,
            hybrid,
            &TLS13,
            Ecdsa,
            true,
            None,
            Some("post_quantum"),
        ),
        (
            Minimum::PostQuantum,
            mlkem,
            &TLS13,
            Ecdsa,
            true,
            None,
            Some("post_quantum"),
        ),
        (
            Minimum::Classical12,
            x25519,
            &TLS13,
            Ecdsa,
            true,
            None,
            Some("classical13"),
        ),
        (
            Minimum::Classical12,
            x25519,
            &TLS12,
            Ecdsa,
            true,
            None,
            Some("classical12"),
        ),
        (
            Minimum::Cnsa2,
            mlkem,
            &TLS13,
            MlDsa,
            true,
            None,
            Some("cnsa2"),
        ),
        (Minimum::Cnsa2, mlkem, &TLS13, MixedChain, true, None, None),
        (Minimum::Cnsa2, mlkem, &TLS13, Ecdsa, true, None, None),
        (Minimum::Cnsa2, hybrid, &TLS13, Ecdsa, true, None, None),
        (
            Minimum::PostQuantum,
            x25519,
            &TLS13,
            Ecdsa,
            true,
            None,
            None,
        ),
        (
            Minimum::Classical13,
            x25519,
            &TLS12,
            Ecdsa,
            true,
            None,
            None,
        ),
        (
            Minimum::PostQuantum,
            hybrid,
            &TLS13,
            Ecdsa,
            false,
            None,
            None,
        ),
        (
            Minimum::PostQuantum,
            hybrid,
            &TLS13,
            MlDsa,
            true,
            require_mldsa,
            Some("post_quantum"),
        ),
        (
            Minimum::PostQuantum,
            hybrid,
            &TLS13,
            MixedChain,
            true,
            require_mldsa,
            None,
        ),
        (
            Minimum::PostQuantum,
            hybrid,
            &TLS13,
            Ecdsa,
            true,
            require_mldsa,
            None,
        ),
        (
            Minimum::PostQuantum,
            hybrid,
            &TLS13,
            MlDsa,
            false,
            require_mldsa,
            None,
        ),
        (
            Minimum::Classical12,
            x25519,
            &TLS12,
            Ecdsa,
            true,
            require_mldsa,
            None,
        ),
    ] {
        let pq_cert = !matches!(certificate, Ecdsa);
        let (dir, name) = if pq_cert {
            ("broker-tls", "broker.invalid")
        } else {
            ("agent-http-tls", "agent.invalid")
        };
        let (leaf, root) = match certificate {
            MixedChain => ("ecdsa-issued-server.pem", "ecdsa-root.pem"),
            _ => ("server.pem", "test-root.pem"),
        };
        let dir = fixtures.join(dir);
        let certificate = CertificateDer::from_pem_file(dir.join(leaf)).unwrap();
        let key = PrivateKeyDer::from_pem_file(dir.join("server-key.pem")).unwrap();
        let mut provider = aws_lc_rs::default_provider();
        provider.kx_groups = vec![group];
        if pq_cert {
            provider
                .cipher_suites
                .retain(|suite| suite.suite() == CipherSuite::TLS13_AES_256_GCM_SHA384);
        }
        let server = ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[version])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certificate], key)
            .unwrap();
        let root = dir.join(root);
        let client = transport::Client::new(Arc::new(
            tls::ClientPolicy::with_server_certificate(minimum, trust.then_some(&root), required)
                .unwrap(),
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "https://{name}:{}/invoke",
            listener.local_addr().unwrap().port()
        );
        let serve = async {
            let (tcp, _) = listener.accept().await.unwrap();
            let Ok(mut stream) = TlsAcceptor::from(Arc::new(server)).accept(tcp).await else {
                return false;
            };
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                assert!(request.len() < 4096);
                match stream.read_u8().await {
                    Ok(byte) => request.push(byte),
                    Err(_) => return false,
                }
            }
            assert!(request.starts_with(b"POST /invoke HTTP/1.1\r\n"));
            assert!(
                String::from_utf8_lossy(&request)
                    .to_ascii_lowercase()
                    .contains("\r\nauthorization: bearer canary\r\n")
            );
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
            true
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
        let pin = guard
            .authorize(
                &url,
                &BTreeMap::new(),
                Some(Uuid::from_u128(1)),
                Uuid::from_u128(2),
                deadline,
            )
            .await
            .unwrap();
        let exchange = client.exchange(Some(pin), true);
        let request = client
            .request(http::Method::POST, &url)
            .unwrap()
            .header(http::header::AUTHORIZATION, "Bearer canary")
            .body(transport::Body::default())
            .unwrap();
        let (response, saw_http) = tokio::time::timeout_at(deadline, async {
            tokio::join!(exchange.execute(request, deadline), serve)
        })
        .await
        .unwrap();
        if let Some(level) = expected {
            let response = response.unwrap();
            let evidence = response.extensions().get::<tls::Negotiation>().unwrap();
            let metadata = serde_json::to_value(evidence).unwrap();
            assert_eq!(metadata["level"], level, "{minimum:?} with {leaf}");
            assert_eq!(metadata["key_exchange"], group.name().as_str().unwrap());
            for field in ["version", "cipher", "server_signature"] {
                assert!(metadata[field].is_string(), "missing {field}");
            }
            if pq_cert {
                assert_eq!(metadata["server_signature"], "ML_DSA_87");
            }
            assert!(saw_http);
            assert!(!metadata.to_string().contains("canary"));
        } else {
            assert_eq!(
                response.unwrap_err().kind,
                agent_client::failure::Kind::Transport
            );
            assert!(!saw_http);
        }
    }
    let strict = transport::Client::new(Arc::new(
        tls::ClientPolicy::new(Minimum::PostQuantum, None).unwrap(),
    ));
    assert_eq!(
        strict
            .request(http::Method::POST, "http://agent.invalid/")
            .unwrap_err()
            .kind,
        agent_client::failure::Kind::Configuration,
    );
}

#[tokio::test]
async fn pooled_agent_https_returns_the_same_tls_evidence_for_each_response() {
    use std::{
        path::Path,
        sync::Arc,
        time::Duration,
    };

    use http_body_util::BodyExt;
    use hyper_util::client::proxy::matcher::Matcher;
    use rustls::{
        ServerConfig,
        crypto::aws_lc_rs,
        pki_types::{
            CertificateDer,
            PrivateKeyDer,
            pem::PemObject,
        },
        version::TLS13,
    };

    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/agent-http-tls");
    let certificate = CertificateDer::from_pem_file(fixtures.join("server.pem")).unwrap();
    let key = PrivateKeyDer::from_pem_file(fixtures.join("server-key.pem")).unwrap();
    let mut provider = aws_lc_rs::default_provider();
    provider.kx_groups = vec![aws_lc_rs::kx_group::X25519MLKEM768];
    let server = ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key)
        .unwrap();

    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let matcher = Matcher::builder()
        .https(format!("http://{}", proxy.local_addr().unwrap()))
        .build();
    let root = fixtures.join("test-root.pem");
    let client = transport::Client::with_proxy(
        Arc::new(tls::ClientPolicy::new(tls::Minimum::PostQuantum, Some(&root)).unwrap()),
        matcher,
    );
    let exchange = client.exchange(None, false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    let serve = async {
        let (mut proxy, _) = proxy.accept().await.unwrap();
        let request = read_headers(&mut proxy).await;
        assert!(request.starts_with(b"CONNECT agent.invalid:443 HTTP/1.1\r\n"));
        proxy
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .unwrap();
        let mut stream = tokio_rustls::TlsAcceptor::from(Arc::new(server))
            .accept(proxy)
            .await
            .unwrap();
        for _ in 0..2 {
            let request = read_headers(&mut stream).await;
            assert!(request.starts_with(b"GET /invoke HTTP/1.1\r\n"));
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await
                .unwrap();
        }
        let request = read_headers(&mut stream).await;
        assert!(request.starts_with(b"GET /invoke HTTP/1.1\r\n"));
        stream.write_all(
            b"HTTP/1.1 302 Found\r\nLocation: http://agent.invalid/invoke\r\nContent-Length: 0\r\n\r\n",
        ).await.unwrap();
    };
    let invoke = async {
        let mut evidence = Vec::new();
        for _ in 0..2 {
            let request = client
                .request(http::Method::GET, "https://agent.invalid/invoke")
                .unwrap()
                .body(transport::Body::default())
                .unwrap();
            let response = exchange.execute(request, deadline).await.unwrap();
            evidence.push(
                response
                    .extensions()
                    .get::<tls::Negotiation>()
                    .unwrap()
                    .clone(),
            );
            assert_eq!(
                response
                    .into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .as_ref(),
                b"ok"
            );
        }
        assert_eq!(evidence[0], evidence[1]);
        assert_eq!(
            serde_json::to_value(&evidence[0]).unwrap()["level"],
            "post_quantum"
        );
        let request = client
            .request(http::Method::GET, "https://agent.invalid/invoke")
            .unwrap()
            .body(transport::Body::default())
            .unwrap();
        let failure = exchange.execute(request, deadline).await.unwrap_err();
        assert_eq!(failure.kind, agent_client::failure::Kind::Configuration);
        assert!(failure.to_string().contains("requires HTTPS"));
    };
    tokio::time::timeout_at(deadline, async { tokio::join!(serve, invoke) })
        .await
        .unwrap();
}

async fn read_headers(stream: &mut (impl tokio::io::AsyncRead + Unpin)) -> Vec<u8> {
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        assert!(headers.len() < 4096);
        headers.push(stream.read_u8().await.unwrap());
    }
    headers
}

#[tokio::test]
async fn streamed_response_above_inline_limit() {
    let size = 4_194_305;
    let mut response =
        format!("HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Length: {size}\r\n\r\n")
            .into_bytes();
    response.resize(response.len() + size, 42);
    let output = invoke_media(&response, size as u64, Some("image/png"))
        .await
        .unwrap()
        .output;
    assert!(output.captured_body.is_none());
    let body = output.streamed_body.unwrap();
    assert_eq!(body.len(), size as u64);
    assert_eq!(
        body.digest(),
        blake3::hash(&response[response.len() - size..])
            .to_hex()
            .as_str()
    );
    assert_eq!(body.read(4_194_304, 1).unwrap(), [42]);
    drop(body);
    // An interrupted transfer must never hand a partial file to an evaluator.
    assert!(
        invoke_media(
            &response[..response.len() - 1],
            size as u64,
            Some("image/png")
        )
        .await
        .is_err()
    );
    let encoded = gzip_bytes(&response[response.len() - size..]);
    let mut compressed = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: image/png\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
        encoded.len()
    ).into_bytes();
    compressed.extend_from_slice(&encoded);
    let decoded = invoke_media(&compressed, size as u64, Some("image/png"))
        .await
        .unwrap()
        .output
        .streamed_body
        .unwrap();
    assert_eq!(decoded.len(), size as u64);
    assert_eq!(decoded.read(4_194_304, 1).unwrap(), [42]);
    drop(decoded);
    assert!(
        invoke_media(&compressed, size as u64 - 1, Some("image/png"))
            .await
            .is_err()
    );
    assert!(
        invoke_media(&response, size as u64 - 1, Some("image/png"))
            .await
            .is_err()
    );
    assert!(
        invoke_media(&response, size as u64, Some("video/mp4"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn streamed_capture_matches_successful_headers_and_preserves_opaque_bytes() {
    for (media, header) in [
        ("application/pdf", "APPLICATION/PDF"),
        ("audio/wav", "audio/wav"),
        ("application/octet-stream", "application/octet-stream"),
        (
            "application/vnd.example+binary",
            "application/vnd.example+binary",
        ),
        ("text/plain", "text/plain; charset=UTF-8"),
        ("application/json", "application/json; charset=\"utf-8\""),
    ] {
        let mut reply =
            format!("HTTP/1.1 200 OK\r\nContent-Type: {header}\r\nContent-Length: 4\r\n\r\n")
                .into_bytes();
        let bytes = [0, 255, 128, 1];
        reply.extend_from_slice(&bytes);
        let stream = invoke_media(&reply, 4, Some(media))
            .await
            .unwrap()
            .output
            .streamed_body
            .unwrap();
        assert_eq!(stream.media(), media);
        assert_eq!(stream.read(0, 4).unwrap(), bytes);
        assert_eq!(stream.digest(), blake3::hash(&bytes).to_hex().as_str());
    }
    for header in [
        "",
        "Content-Type: application/pdf; charset=utf-8\r\n",
        "Content-Type: audio/wav\r\n",
        "Content-Type: application/pdf\r\nContent-Type: application/pdf\r\n",
    ] {
        let reply = format!("HTTP/1.1 200 OK\r\n{header}Content-Length: 1\r\n\r\nx");
        assert!(
            invoke_media(reply.as_bytes(), 1, Some("application/pdf"))
                .await
                .is_err(),
            "{header}"
        );
    }
}

#[tokio::test]
async fn raw_asset_retries_start_at_zero_and_never_follow_redirects() {
    use std::{
        sync::Arc,
        time::Duration,
    };

    use agent_client::{
        failure::{
            Failure,
            Kind,
        },
        files::{
            Assets,
            Reader,
        },
    };
    use serde_json::json;
    struct Verified;
    #[async_trait::async_trait]
    impl Assets for Verified {
        fn info(&self, role: &str, name: &str) -> Option<(&str, u64)> {
            assert_eq!((role, name), ("input", "source"));
            Some(("image/png", 4))
        }
        async fn open(&self, role: &str, name: &str) -> std::io::Result<Reader> {
            self.info(role, name);
            Ok(Box::new(std::io::Cursor::new([0, 255, 10, 30])))
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/upload", listener.local_addr().unwrap());
    let mut p = serde_json::to_value(profile(&url)).unwrap();
    p["harness"]["request"] = json!({"media_type":"image/png","source":"assets.input.source"});
    let target: RunProfile = serde_json::from_value(p).unwrap();
    let client = client();
    let creds = agent_client::credentials::Provider::default();
    let probe = case();
    let invoke = |max_request_bytes| {
        agent_client::invoke(
            agent_client::Services {
                assets: Some(Arc::new(Verified)),
                destination: None,
                resources: None,
                client: &client,
                credentials: &creds,
                limits: Limits {
                    max_request_bytes,
                    ..Default::default()
                },
            },
            Uuid::nil(),
            Uuid::nil(),
            Uuid::now_v7(),
            &target,
            &probe,
        )
    };
    let oversize = invoke(3).await.unwrap_err();
    assert_eq!(
        oversize.downcast_ref::<Failure>().unwrap().kind,
        Kind::BodyLimit
    );
    // With zero sends on overflow the next accepted connection is the retry fixture.
    for status in [503, 200, 307] {
        let serve = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let head = String::from_utf8(read_headers(&mut socket).await).unwrap();
            assert_no_agent_trace(&head);
            assert!(head.starts_with("POST /upload HTTP/1.1"));
            assert!(
                head.to_ascii_lowercase()
                    .contains("content-type: image/png\r\n")
            );
            assert!(head.to_ascii_lowercase().contains("content-length: 4\r\n"));
            let mut body = [0; 4];
            socket.read_exact(&mut body).await.unwrap();
            assert_eq!(body, [0, 255, 10, 30]);
            socket.write_all(format!("HTTP/1.1 {status} Test\r\nLocation: {url}\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok").as_bytes()).await.unwrap();
        };
        let (_, result) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(serve, invoke(4))
        })
        .await
        .unwrap();
        if status == 200 {
            result.unwrap();
        } else {
            let err = result.unwrap_err();
            let failure = err.downcast_ref::<Failure>().unwrap();
            assert_eq!(failure.http_status, Some(status));
            assert_eq!(failure.retryable, status == 503);
        }
    }
    let listener = listener.into_std().unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}
