//! Qualifies release downloads and SDK credential discovery against TLS 1.3 peers.
//!
//! Restricting each listener to one group isolates key-exchange support from
//! certificate verification. Release redirects exercise the actual downloader's
//! origin and HTTPS boundaries. The SDK test exercises real credential discovery
//! in a subprocess with its own environment and verifies the resulting signature.

use std::{
    net::SocketAddr,
    path::{
        Path,
        PathBuf,
    },
    sync::Arc,
    time::Duration,
};

use anyhow::{
    Context as _,
    ensure,
};
use tokio::{
    io::{
        AsyncReadExt as _,
        AsyncWriteExt as _,
    },
    net::TcpListener,
    process::Command,
    time::timeout,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        self,
        NamedGroup,
        crypto::{
            SupportedKxGroup,
            aws_lc_rs,
        },
        pki_types::{
            CertificateDer,
            PrivateKeyDer,
            pem::PemObject,
        },
    },
};

#[path = "../src/core_evaluators/http.rs"]
mod http;

const DEADLINE: Duration = Duration::from_secs(25);
const GROUPS: [&dyn SupportedKxGroup; 3] = [
    aws_lc_rs::kx_group::MLKEM1024,
    aws_lc_rs::kx_group::X25519MLKEM768,
    aws_lc_rs::kx_group::X25519,
];
const STORAGE_LIST: &str = r#"<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>fixture</Name><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>"#;

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

struct Peer {
    listener: TcpListener,
    acceptor: TlsAcceptor,
    group: NamedGroup,
}

impl Peer {
    async fn bind(group: &'static dyn SupportedKxGroup) -> anyhow::Result<Self> {
        let certs = fixture("evaluator-http-tls");
        let mut provider = aws_lc_rs::default_provider();
        provider.kx_groups = vec![group];
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from_pem_file(certs.join("server.pem"))?],
                PrivateKeyDer::from_pem_file(certs.join("server-key.pem"))?,
            )?;
        Ok(Self {
            listener: TcpListener::bind("127.0.0.1:0").await?,
            acceptor: TlsAcceptor::from(Arc::new(config)),
            group: group.name(),
        })
    }

    fn addr(&self) -> anyhow::Result<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    async fn respond(
        self,
        body: &str,
        verify: impl FnOnce(&str) -> anyhow::Result<()>,
    ) -> anyhow::Result<bool> {
        self.reply(
            &format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ),
            verify,
        )
        .await
    }

    async fn reply(
        &self,
        reply: &str,
        verify: impl FnOnce(&str) -> anyhow::Result<()>,
    ) -> anyhow::Result<bool> {
        let (tcp, _) = self.listener.accept().await?;
        let mut socket = match self.acceptor.accept(tcp).await {
            Ok(socket) => socket,
            Err(error) => {
                println!("{:?}: handshake rejected ({error})", self.group);
                return Ok(false);
            }
        };
        let session = socket.get_ref().1;
        assert_eq!(
            session.protocol_version(),
            Some(rustls::ProtocolVersion::TLSv1_3)
        );
        assert_eq!(
            session
                .negotiated_key_exchange_group()
                .map(SupportedKxGroup::name),
            Some(self.group)
        );
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") {
            ensure!(
                headers.len() < 8192,
                "request headers exceeded fixture limit"
            );
            headers.push(socket.read_u8().await?);
        }
        verify(std::str::from_utf8(&headers)?)?;
        socket.write_all(reply.as_bytes()).await?;
        socket.shutdown().await?;
        println!("{:?}: TLS 1.3 request accepted", self.group);
        Ok(true)
    }
}

fn authorization(headers: &str) -> Option<&str> {
    headers.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("authorization")
            .then(|| value.trim())
    })
}

#[tokio::test]
async fn release_downloader_keeps_the_api_token_on_its_https_origin() -> anyhow::Result<()> {
    let api = Peer::bind(aws_lc_rs::kx_group::X25519).await?;
    let assets = Peer::bind(aws_lc_rs::kx_group::X25519).await?;
    let api_url = format!("https://{}/releases", api.addr()?).parse()?;
    let asset_url = format!("https://{}/catalog.v2.json", assets.addr()?);
    let client = http::client_builder()
        .no_proxy()
        .add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(fixture(
            "evaluator-http-tls/test-root.pem",
        ))?)?)
        .build()?;

    let api_redirects = async {
        let verify_bearer = |headers: &str| {
            ensure!(
                authorization(headers) == Some("Bearer fixture-token"),
                "the API origin did not receive its test token"
            );
            Ok(())
        };
        let relative_redirect = "HTTP/1.1 302 Found\r\nLocation: /redirect\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        assert!(api.reply(relative_redirect, verify_bearer).await?);
        let asset_redirect = format!(
            "HTTP/1.1 302 Found\r\nLocation: {asset_url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        assert!(api.reply(&asset_redirect, verify_bearer).await?);
        anyhow::Ok(())
    };
    let download = async {
        let response = http::response(&client, api_url, Some("fixture-token")).await?;
        assert_eq!(response.url().as_str(), asset_url);
        assert_eq!(response.text().await?, "fixture manifest");
        anyhow::Ok(())
    };
    let asset = assets.respond("fixture manifest", |headers| {
        ensure!(
            headers.starts_with("GET /catalog.v2.json HTTP/1.1\r\n")
                && authorization(headers).is_none(),
            "the download origin must receive a GET without the bearer token"
        );
        Ok(())
    });
    let (_, _, served) = timeout(DEADLINE, async {
        tokio::try_join!(download, api_redirects, asset)
    })
    .await??;
    assert!(served);
    Ok(())
}

#[tokio::test]
async fn release_downloader_rejects_redirect_to_plain_http() -> anyhow::Result<()> {
    let api = Peer::bind(aws_lc_rs::kx_group::X25519).await?;
    let plaintext = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("https://{}/releases", api.addr()?).parse()?;
    let client = http::client_builder()
        .no_proxy()
        .add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(fixture(
            "evaluator-http-tls/test-root.pem",
        ))?)?)
        .build()?;
    let response = format!(
        "HTTP/1.1 302 Found\r\nLocation: http://{}/asset\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        plaintext.local_addr()?
    );
    let reject = async {
        let error = http::response(&client, url, Some("fixture-token"))
            .await
            .expect_err("the HTTPS client must reject an HTTP redirect");
        ensure!(
            error
                .downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_redirect),
            "{error:#}"
        );
        Ok(())
    };
    let (_, served) = timeout(DEADLINE, async {
        tokio::try_join!(reject, api.reply(&response, |_| Ok(())))
    })
    .await??;
    assert!(served);
    assert!(
        timeout(Duration::from_millis(100), plaintext.accept())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn release_downloader_reports_tls_groups_and_verifies_peer_identity() -> anyhow::Result<()> {
    let trusted = fixture("evaluator-http-tls/test-root.pem");
    let untrusted = fixture("agent-http-tls/test-root.pem");
    let mut best = None;
    for group in GROUPS {
        if release_probe(group, "127.0.0.1", &trusted).await? {
            best = best.or(Some(group));
        }
    }
    let best = best.context("release downloader rejected every TLS 1.3 group")?;
    assert!(!release_probe(best, "localhost", &trusted).await?);
    assert!(!release_probe(best, "127.0.0.1", &untrusted).await?);
    Ok(())
}

async fn release_probe(
    group: &'static dyn SupportedKxGroup,
    host: &str,
    root: &Path,
) -> anyhow::Result<bool> {
    let peer = Peer::bind(group).await?;
    let addr = peer.addr()?;
    let client = http::client_builder()
        .no_proxy()
        .resolve(host, addr)
        .add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(root)?)?)
        .build()?;
    let url = format!("https://{host}:{}/catalog.json", addr.port()).parse()?;
    let request = async {
        match http::response(&client, url, None).await {
            Ok(response) => {
                assert_eq!(response.text().await?, "fixture catalog");
                Ok(true)
            }
            Err(error) => {
                ensure!(
                    error
                        .downcast_ref::<reqwest::Error>()
                        .is_some_and(reqwest::Error::is_connect),
                    "{error:#}"
                );
                Ok(false)
            }
        }
    };
    let serve = peer.respond("fixture catalog", |headers| {
        ensure!(
            headers.starts_with("GET /catalog.json HTTP/1.1\r\n"),
            "unexpected catalog request"
        );
        Ok(())
    });
    let (downloaded, served) =
        timeout(DEADLINE, async { tokio::try_join!(request, serve) }).await??;
    assert_eq!(downloaded, served);
    Ok(served)
}

#[tokio::test]
async fn sdk_credential_bootstrap_reports_tls_groups_and_verifies_peer_identity()
-> anyhow::Result<()> {
    let trusted = fixture("evaluator-http-tls/test-root.pem");
    let untrusted = fixture("agent-http-tls/test-root.pem");
    let mut best = None;
    for group in GROUPS {
        if sdk_probe(group, "127.0.0.1", &trusted).await? {
            best = best.or(Some(group));
        }
    }
    let best = best.context("SDK credential chain rejected every TLS 1.3 group")?;
    assert!(!sdk_probe(best, "localhost", &trusted).await?);
    assert!(!sdk_probe(best, "127.0.0.1", &untrusted).await?);
    Ok(())
}

async fn sdk_probe(
    group: &'static dyn SupportedKxGroup,
    host: &str,
    root: &Path,
) -> anyhow::Result<bool> {
    let credentials = Peer::bind(group).await?;
    let storage = Peer::bind(aws_lc_rs::kx_group::X25519MLKEM768).await?;
    let credentials_url = format!("https://{host}:{}/credentials", credentials.addr()?.port());
    let storage_endpoint = format!("https://{}", storage.addr()?);
    let storage_root = fixture("evaluator-http-tls/test-root.pem");
    let dir = tempfile::tempdir()?;
    let owner = dir.path().join("storage.toml");
    let profile = dir.path().join("empty");
    std::fs::write(&profile, "")?;
    std::fs::write(
        &owner,
        format!(
            "adapter = 's3'\nalias = 'fixture'\nbucket = 'fixture'\nprefix = 'scope'\nregion = 'us-east-1'\nendpoint = '{storage_endpoint}'\npath_style = true\ntls_minimum = 'post-quantum'\ntls_ca_file = {}\n",
            toml::Value::String(
                storage_root
                    .to_str()
                    .context("fixture path must be UTF-8")?
                    .into()
            ),
        ),
    )?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_vigilo"));
    command
        .current_dir(dir.path())
        .env_clear()
        .env("AWS_CONTAINER_CREDENTIALS_FULL_URI", credentials_url)
        .env("AWS_CONTAINER_AUTHORIZATION_TOKEN", "fixture-token")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_MAX_ATTEMPTS", "1")
        .env("AWS_CONFIG_FILE", &profile)
        .env("AWS_SHARED_CREDENTIALS_FILE", &profile)
        .env("SSL_CERT_FILE", root)
        .kill_on_drop(true)
        .args([
            "--database-url",
            "postgresql://127.0.0.1:1/unused",
            "evaluator",
            "cleanup",
            "once",
            "--storage-config",
        ])
        .arg(owner);
    let credentials_json = serde_json::json!({
        "AccessKeyId": "fixture-access",
        "SecretAccessKey": "fixture-secret",
        "Token": "fixture-session",
        "Expiration": (chrono::Utc::now() + chrono::Duration::hours(1))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    })
    .to_string();
    let bootstrap = credentials.respond(&credentials_json, |headers| {
        ensure!(
            headers.starts_with("GET /credentials HTTP/1.1\r\n"),
            "unexpected credential request"
        );
        ensure!(
            headers
                .to_ascii_lowercase()
                .contains("\r\nauthorization: fixture-token\r\n"),
            "credential request omitted its authorization token"
        );
        Ok(())
    });
    let run_cleanup = async {
        let output = command.output();
        let signed_list = storage.respond(STORAGE_LIST, |headers| {
            let request = headers.lines().next().context("missing storage request")?;
            let target = request
                .strip_prefix("GET ")
                .and_then(|request| request.strip_suffix(" HTTP/1.1"))
                .context("expected a storage GET request")?;
            let (bucket, query) = target.split_once('?').context("missing list query")?;
            ensure!(
                matches!(bucket, "/fixture" | "/fixture/")
                    && query.split('&').any(|field| field == "list-type=2"),
                "unexpected storage request {request}"
            );
            let headers = headers.to_ascii_lowercase();
            ensure!(
                headers.contains("\r\nauthorization: aws4-hmac-sha256 credential=fixture-access/"),
                "storage request omitted discovered credentials"
            );
            ensure!(
                headers.contains("\r\nx-amz-security-token: fixture-session\r\n"),
                "storage request omitted discovered session token"
            );
            Ok(())
        });
        tokio::pin!(output, signed_list);
        tokio::select! {
            biased;
            listed = &mut signed_list => anyhow::Ok((output.await?, listed?)),
            output = &mut output => Ok((output?, false)),
        }
    };
    let (served, (output, listed)) =
        timeout(DEADLINE, async { tokio::try_join!(bootstrap, run_cleanup) }).await??;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        served, listed,
        "SDK credential acceptance must lead to signed object I/O\n{stderr}"
    );
    assert_eq!(served, output.status.success(), "{stderr}");
    Ok(served)
}
