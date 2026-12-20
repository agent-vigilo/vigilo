//! Opt-in signed S3 API acceptance against an explicitly selected disposable
//! namespace. The endpoint may be Ceph RGW or AWS S3. No missing-variable skips:
//! callers provide credentials, bucket and endpoint selection. Cleanup deletes
//! only this invocation's exact keys, including after an assertion error.
#![allow(dead_code)] // Reuse the binary's contracts without publishing a library API.
#[path = "../src/blob_storage.rs"]
mod blob_storage;
#[path = "support/storage_contracts.rs"]
mod contracts;
#[path = "../src/tls.rs"]
mod tls;

use aws_sdk_s3::{
    Client,
    config::{
        BehaviorVersion,
        Credentials,
        Region,
        retry::RetryConfig,
    },
    primitives::ByteStream,
};
use blob_storage::{
    BlobStorage,
    Budget,
    ErrorKind,
    Resources,
    s3::{
        S3Config,
        S3Storage,
    },
};
use contracts::case_storage::{
    FormatLimits,
    ObjectRef,
    StorageFormat,
};
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;

static SERVICE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn signed_storage_reads_require_the_configured_tls_floor() -> anyhow::Result<()> {
    use std::{
        path::Path,
        sync::Arc,
        time::Duration,
    };

    use tokio::{
        io::AsyncWriteExt,
        net::TcpListener,
    };
    use tokio_rustls::{
        TlsAcceptor,
        rustls::{
            self,
            crypto::aws_lc_rs,
            pki_types::{
                CertificateDer,
                PrivateKeyDer,
                pem::PemObject,
            },
        },
    };

    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/evaluator-http-tls");
    let limits = FormatLimits::default();
    let reference = ObjectRef::for_bytes(
        "acceptance".into(),
        "sample".into(),
        StorageFormat::DatasetManifest,
        b"data",
        &limits,
    )?;
    let cancel = CancellationToken::new();
    for (group, host, trust, certificate_setting, accept) in [
        (
            aws_lc_rs::kx_group::X25519MLKEM768,
            "127.0.0.1",
            true,
            "",
            true,
        ),
        (aws_lc_rs::kx_group::X25519, "127.0.0.1", true, "", false),
        (
            aws_lc_rs::kx_group::X25519MLKEM768,
            "localhost",
            true,
            "",
            false,
        ),
        (
            aws_lc_rs::kx_group::X25519MLKEM768,
            "127.0.0.1",
            false,
            "",
            false,
        ),
        (
            aws_lc_rs::kx_group::X25519MLKEM768,
            "127.0.0.1",
            true,
            "\nserver_certificate = 'ml-dsa-87'",
            false,
        ),
    ] {
        let mut provider = aws_lc_rs::default_provider();
        provider.kx_groups = vec![group];
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let server = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from_pem_file(fixture.join("server.pem"))?],
                PrivateKeyDer::from_pem_file(fixture.join("server-key.pem"))?,
            )?;
        let mut owner: blob_storage::config::OwnerConfig = toml::from_str(&format!(
            "adapter = 's3'\nalias = 'acceptance'\nbucket = 'fixture'\nprefix = 'scope'\nregion = 'us-east-1'\nendpoint = 'https://{host}:{port}'\npath_style = true{certificate_setting}"
        ))?;
        owner = owner.with_credentials(aws_sdk_s3::config::SharedCredentialsProvider::new(
            Credentials::new("fixture", "fixture-secret", None, None, "fixture"),
        ))?;
        if trust {
            let blob_storage::config::OwnerConfig::S3 { tls_ca_file, .. } = &mut owner;
            *tls_ca_file = Some(fixture.join("test-root.pem"));
        }
        let mut budget = Budget::standard();
        budget.requests = 1;
        let mut reference = reference.clone();
        reference.revision = Some(contracts::case_storage::StorageVersion {
            binding: owner.binding_hash()?,
            id: "tls".into(),
            mode: contracts::case_storage::ProtectionMode::Governance,
            retain_until: 4070908800,
        });
        let store = owner.reader(limits.clone(), budget, &cancel).await?;
        let respond = async {
            let (socket, _) = listener.accept().await?;
            let Ok(mut socket) = TlsAcceptor::from(Arc::new(server)).accept(socket).await else {
                return anyhow::Ok(false);
            };
            assert_eq!(
                socket
                    .get_ref()
                    .1
                    .negotiated_key_exchange_group()
                    .unwrap()
                    .name(),
                rustls::NamedGroup::X25519MLKEM768
            );
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") && request.len() < 8192 {
                request.push(socket.read_u8().await?);
            }
            let request = std::str::from_utf8(&request)?.to_ascii_lowercase();
            let request_line = request.lines().next().unwrap();
            let mut fields = request_line.split_whitespace();
            assert_eq!(fields.next(), Some("get"));
            assert_eq!(
                fields.next().unwrap().split('?').next(),
                Some("/fixture/scope/sample")
            );
            assert_eq!(fields.next(), Some("http/1.1"));
            assert!(request.contains("\r\nauthorization: aws4-hmac-sha256 "));
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nx-amz-version-id: tls\r\nx-amz-object-lock-mode: GOVERNANCE\r\nx-amz-object-lock-retain-until-date: 2099-01-01T00:00:00Z\r\nConnection: close\r\n\r\ndata")
                .await?;
            socket.shutdown().await?;
            Ok(true)
        };
        let (read, sent) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(store.read(&reference, budget, &cancel), respond)
        })
        .await?;
        assert_eq!(
            sent?, accept,
            "peer received unexpected HTTP for {host} / {trust}"
        );
        assert_eq!(
            read.is_ok(),
            accept,
            "unexpected read result for {host} / {trust}"
        );
    }
    Ok(())
}

fn variable(name: &str) -> anyhow::Result<String> {
    std::env::var(name)
        .map_err(|_| anyhow::anyhow!("required service-test variable {name} is missing"))
}
fn config(prefix: &str) -> anyhow::Result<S3Config> {
    let endpoint = variable("VIGILO_BLOB_TEST_ENDPOINT")?;
    Ok(S3Config {
        binding: blake3::hash(prefix.as_bytes()).to_hex().to_string(),
        credentials_provider: None,
        alias: "acceptance".into(),
        probe_key: format!("capability-probes/{}", uuid::Uuid::now_v7()),
        bucket: variable("VIGILO_BLOB_TEST_BUCKET")?,
        prefix: prefix.into(),
        region: std::env::var("VIGILO_BLOB_TEST_REGION").unwrap_or_else(|_| "us-east-1".into()),
        endpoint: if endpoint == "aws" {
            None
        } else {
            Some(endpoint)
        },
        allow_http: true,
        path_style: true,
        tls_minimum: std::env::var("VIGILO_BLOB_TEST_TLS_MINIMUM")
            .ok()
            .map(|value| {
                <tls::Minimum as clap::ValueEnum>::from_str(&value, false)
                    .map_err(anyhow::Error::msg)
            })
            .transpose()?,
        tls_ca_file: std::env::var_os("VIGILO_BLOB_TEST_TLS_CA_FILE").map(Into::into),
        server_certificate: None,
        credential_variables: Some((
            "VIGILO_BLOB_TEST_ACCESS_KEY_ID".into(),
            "VIGILO_BLOB_TEST_SECRET_ACCESS_KEY".into(),
            std::env::var("VIGILO_BLOB_TEST_SESSION_TOKEN")
                .ok()
                .map(|_| "VIGILO_BLOB_TEST_SESSION_TOKEN".into()),
        )),
    })
}
async fn raw(config: &S3Config) -> anyhow::Result<Client> {
    let credentials = Credentials::new(
        variable("VIGILO_BLOB_TEST_ACCESS_KEY_ID")?,
        variable("VIGILO_BLOB_TEST_SECRET_ACCESS_KEY")?,
        std::env::var("VIGILO_BLOB_TEST_SESSION_TOKEN").ok(),
        None,
        "acceptance",
    );
    let mut b = aws_sdk_s3::config::Builder::new()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new(config.region.clone()))
        .credentials_provider(credentials)
        .retry_config(RetryConfig::disabled())
        .timeout_config(
            aws_sdk_s3::config::timeout::TimeoutConfig::builder()
                .connect_timeout(std::time::Duration::from_secs(2))
                .read_timeout(std::time::Duration::from_secs(5))
                .operation_timeout(std::time::Duration::from_secs(10))
                .build(),
        )
        .force_path_style(true);
    let oracle = std::env::var("VIGILO_BLOB_TEST_ORACLE_ENDPOINT").ok();
    if let Some(endpoint) = oracle.as_ref().or(config.endpoint.as_ref()) {
        b = b.endpoint_url(endpoint);
    }
    Ok(Client::from_conf(b.build()))
}
fn input(bytes: &[u8]) -> blob_storage::Reader {
    Box::new(std::io::Cursor::new(bytes.to_vec()))
}
fn expect_kind<T>(
    result: std::result::Result<T, blob_storage::StorageError>,
    expected: ErrorKind,
) -> anyhow::Result<()> {
    match result {
        Err(e) if e.kind == expected => Ok(()),
        Err(e) => Err(e.into()),
        Ok(_) => anyhow::bail!("expected {expected:?}"),
    }
}

#[tokio::test]
async fn signed_storage_contract() -> anyhow::Result<()> {
    // Restart acceptance cannot overlap another test using this endpoint.
    let _service = SERVICE_LOCK.lock().await;
    let prefix = format!("adapter-acceptance/{}", uuid::Uuid::now_v7());
    let cfg = config(&prefix)?;
    let client = raw(&cfg).await?;
    let cancel = CancellationToken::new();
    let resources = Resources::standard();
    let limits = FormatLimits::default();
    let connection = config(&prefix)?;
    let probe = format!("{prefix}/{}", connection.probe_key);
    let reconnect = config(&prefix)?;
    let reconnect_probe = format!("{prefix}/{}", reconnect.probe_key);
    let mut denied = config(&prefix)?;
    let denied_probe = format!("{prefix}/{}", denied.probe_key);
    variable("VIGILO_BLOB_TEST_INVALID_SECRET_ACCESS_KEY")?;
    denied.credential_variables = Some((
        "VIGILO_BLOB_TEST_ACCESS_KEY_ID".into(),
        "VIGILO_BLOB_TEST_INVALID_SECRET_ACCESS_KEY".into(),
        None,
    ));
    let data = vec![b'x'; 1024 * 1024 + 17]; // Cross multiple fixed-size stream buffers.
    let r = ObjectRef::for_bytes(
        "acceptance".into(),
        "cases/data".into(),
        StorageFormat::CaseSegment,
        &data,
        &limits,
    )?;
    let key = format!("{prefix}/{}", r.key);
    let result: anyhow::Result<()> = async {
        let store = S3Storage::open(
            connection,
            limits.clone(),
            resources.clone(),
            Budget::standard(),
            &cancel,
        )
        .await?;
        expect_kind(
            S3Storage::open(
                denied,
                limits.clone(),
                resources.clone(),
                Budget::standard(),
                &cancel,
            )
            .await,
            ErrorKind::Unauthorized,
        )?;
        let pinned = store
            .create(&r, input(&data), Budget::standard(), &cancel)
            .await?;
        let pin = pinned.revision.as_ref().expect("missing immutable version");
        assert!(pin.current());
        let stored = client
            .head_object()
            .bucket(&cfg.bucket)
            .key(&key)
            .version_id(&pin.id)
            .send()
            .await?;
        assert_eq!(
            stored.object_lock_mode(),
            Some(&aws_sdk_s3::types::ObjectLockMode::Governance)
        );
        assert_eq!(
            stored.object_lock_retain_until_date().map(|d| d.secs()),
            Some(pin.retain_until)
        );
        let retry = store
            .create(&r, input(&data), Budget::standard(), &cancel)
            .await?;
        assert_eq!(retry, pinned);
        let mut shortened = pinned.clone();
        shortened.revision.as_mut().unwrap().retain_until += 60;
        expect_kind(
            store.read(&shortened, Budget::standard(), &cancel).await,
            ErrorKind::Corrupt,
        )?;
        // Even an exact cleanup request cannot remove a held version.
        expect_kind(
            store
                .remove_owned(&pinned, Budget::standard(), &cancel)
                .await,
            ErrorKind::Unauthorized,
        )?;

        let mut changed = r.clone();
        changed.digest = blake3::hash(&vec![b'y'; data.len()]).to_hex().to_string();
        expect_kind(
            store
                .create(
                    &changed,
                    input(&vec![b'y'; data.len()]),
                    Budget::standard(),
                    &cancel,
                )
                .await,
            ErrorKind::Conflict,
        )?;
        expect_kind(
            store.read(&r, Budget::standard(), &cancel).await,
            ErrorKind::Invalid,
        )?;
        let mut foreign = pinned.clone();
        foreign.revision.as_mut().unwrap().binding = "0".repeat(64);
        expect_kind(
            store.read(&foreign, Budget::standard(), &cancel).await,
            ErrorKind::Invalid,
        )?;
        let mut missing = pinned.clone();
        missing.key = "cases/missing".into();
        expect_kind(
            store.read(&missing, Budget::standard(), &cancel).await,
            ErrorKind::Missing,
        )?;
        // Both invalid signing and valid signing with the configured credentials
        // pass through the provider's real authentication path.
        let bad = Client::from_conf(
            client
                .config()
                .to_builder()
                .credentials_provider(Credentials::new(
                    "invalid-key",
                    "invalid-secret",
                    None,
                    None,
                    "negative-acceptance",
                ))
                .build(),
        );
        let error = bad
            .get_object()
            .bucket(&cfg.bucket)
            .key(&key)
            .send()
            .await
            .err()
            .ok_or_else(|| anyhow::anyhow!("invalid credentials accepted"))?;
        anyhow::ensure!(
            error
                .raw_response()
                .is_some_and(|r| r.status().as_u16() == 403),
            "unexpected unauthorized response"
        );
        // Extend only on the disposable local fixture. A lost checkpoint
        // must be replayable without shortening the already extended version.
        if cfg
            .endpoint
            .as_deref()
            .is_some_and(|s| s.starts_with("http://127.0.0.1:"))
        {
            let maintenance = blob_storage::s3::S3Transport::build(&cfg).await?;
            maintenance.audit_retention().await?;
            let target = pin.retain_until + 358 * 86400;
            let renew =
                |size, until| maintenance.renew(&r.key, &pin.id, size, pin.retain_until, until);
            let size = data.len() as i64;
            assert!(renew(size + 1, target).await.is_err());
            assert_eq!(renew(size, target).await?, target);
            assert_eq!(renew(size, target - 1).await?, target);
            assert!(
                maintenance
                    .renew(&r.key, &pin.id, size, target + 1, target + 2)
                    .await
                    .is_err()
            );
        }
        drop(store);
        if let Ok(container) = std::env::var("VIGILO_BLOB_TEST_RESTART_CONTAINER") {
            let status = tokio::time::timeout(
                std::time::Duration::from_secs(60),
                tokio::process::Command::new("docker")
                    .args(["restart", "--timeout", "45", &container])
                    .kill_on_drop(true)
                    .status(),
            )
            .await??;
            anyhow::ensure!(status.success(), "selected Ceph restart failed");
            // Bounded readiness loop; each probe has its own finite deadline.
            let mut ready = false;
            for _ in 0..60 {
                if tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    client.head_object().bucket(&cfg.bucket).key(&key).send(),
                )
                .await
                .is_ok_and(|r| r.is_ok())
                {
                    ready = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
            anyhow::ensure!(ready, "object not readable after service restart");
        }
        let reopened =
            S3Storage::open(reconnect, limits, resources, Budget::standard(), &cancel).await?;
        let r = pinned;
        let file = reopened.read(&r, Budget::standard(), &cancel).await?;
        let mut actual = Vec::new();
        file.reader().await?.read_to_end(&mut actual).await?;
        anyhow::ensure!(actual == data, "restart changed bytes");
        // Exercise a signed, nonzero-offset member read and verify its own digest.
        let mut pack = r.clone();
        pack.schema = StorageFormat::ResponsePack;
        let expected = &data[17..1041];
        let digest = blake3::hash(expected).to_hex().to_string();
        let member = reopened
            .member(&pack, 17, 1024, &digest, Budget::standard(), &cancel)
            .await?;
        anyhow::ensure!(member == expected, "incorrect range contents");
        expect_kind(
            reopened
                .member(
                    &pack,
                    17,
                    1024,
                    &"0".repeat(64),
                    Budget::standard(),
                    &cancel,
                )
                .await,
            ErrorKind::Corrupt,
        )?;
        let mut wrong = r.clone();
        wrong.digest = "0".repeat(64);
        expect_kind(
            reopened.read(&wrong, Budget::standard(), &cancel).await,
            ErrorKind::Corrupt,
        )?;
        // Simulate external corruption using only this fixture's exact owned key.
        client
            .put_object()
            .bucket(&cfg.bucket)
            .key(&key)
            .body(ByteStream::from_static(b"truncated"))
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("fixture corruption upload failed"))?;
        let mut unprotected = r.clone();
        unprotected.revision = None;
        expect_kind(
            reopened
                .create(&unprotected, input(&data), Budget::standard(), &cancel)
                .await,
            ErrorKind::MissingGovernanceRetention,
        )?;
        let mut unpinned_pack = pack.clone();
        unpinned_pack.revision = None;
        expect_kind(
            reopened
                .member(
                    &unpinned_pack,
                    17,
                    1024,
                    &digest,
                    Budget::standard(),
                    &cancel,
                )
                .await,
            ErrorKind::Invalid,
        )?;
        // An unrelated latest version and a delete marker cannot redirect either read.
        for hide in [false, true] {
            if hide {
                client
                    .delete_object()
                    .bucket(&cfg.bucket)
                    .key(&key)
                    .send()
                    .await?;
            }
            reopened.read(&r, Budget::standard(), &cancel).await?;
            anyhow::ensure!(
                reopened
                    .member(&pack, 17, 1024, &digest, Budget::standard(), &cancel)
                    .await?
                    == expected
            );
        }
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        expect_kind(
            reopened.read(&r, Budget::standard(), &cancelled).await,
            ErrorKind::Cancelled,
        )?;
        Ok(())
    }
    .await;
    for owned in [&key, &probe, &reconnect_probe, &denied_probe] {
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            client.delete_object().bucket(&cfg.bucket).key(owned).send(),
        )
        .await?
        .map_err(|_| {
            anyhow::anyhow!("exact fixture cleanup failed: {owned}; acceptance: {result:?}")
        })?;
    }
    result
}

#[path = "support/storage_proxy.rs"]
mod storage_proxy;

/// Wait for a fault injected after this operation's starting observation.
async fn wait_for_proxy_fault(proxy: &storage_proxy::Proxy, before: usize) -> anyhow::Result<()> {
    use anyhow::Context;
    let mut faults = proxy.faults.clone();
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        faults.wait_for(|count| *count > before),
    )
    .await
    .context("storage proxy did not inject the expected fault")??;
    Ok(())
}

/// Faults are injected on signed requests forwarded to the selected local Ceph
/// service, rather than substituting an application-level fake adapter.
#[tokio::test]
async fn ceph_fault_contract() -> anyhow::Result<()> {
    let _service = SERVICE_LOCK.lock().await;
    use std::time::Duration;
    let upstream = variable("VIGILO_BLOB_TEST_ENDPOINT")?;
    anyhow::ensure!(
        upstream.starts_with("http://127.0.0.1:"),
        "fault acceptance requires the disposable local Ceph endpoint"
    );
    let proxy = storage_proxy::Proxy::start(upstream).await?;
    let prefix = format!("adapter-faults/{}", uuid::Uuid::now_v7());
    let cfg = config(&prefix)?;
    let client = raw(&cfg).await?;
    let mut connection = config(&prefix)?;
    connection.endpoint = Some(proxy.endpoint.clone());
    let probe = format!("{prefix}/{}", connection.probe_key);
    let cancel = CancellationToken::new();
    let limits = FormatLimits::default();
    let r = ObjectRef::for_bytes(
        "acceptance".into(),
        "cases/faults".into(),
        StorageFormat::CaseSegment,
        &vec![b'x'; 1024 * 1024],
        &limits,
    )?;
    let key = format!("{prefix}/{}", r.key);
    let interrupted = format!("{prefix}/cases/interrupted");
    let result: anyhow::Result<()> = async {
        let store = S3Storage::open(
            connection,
            limits,
            Resources::standard(),
            Budget::standard(),
            &cancel,
        )
        .await?;
        proxy.set(2);
        let r=store
            .create(
                &r,
                input(&vec![b'x'; 1024 * 1024]),
                Budget::standard(),
                &cancel,
            )
            .await?;
        anyhow::ensure!(
            proxy.count() == 2,
            "lost PUT response was not reconciled by one GET"
        );
        // Match the receipt to the expired deadline so the failure proves
        // expiry independently of the guard against shortened protection.
        let mut expired = r.clone();
        expired.revision.as_mut().unwrap().retain_until = 946684800;
        proxy.set(6);
        expect_kind(
            store.read(&expired, Budget::standard(), &cancel).await,
            ErrorKind::MissingGovernanceRetention,
        )?;
        proxy.set(0);
        store.read(&expired, Budget::standard(), &cancel).await?;
        proxy.set(1);
        expect_kind(
            store.read(&r, Budget::standard(), &cancel).await,
            ErrorKind::Exhausted,
        )?;
        anyhow::ensure!(
            proxy.count() == 3,
            "SDK retries multiplied the three-request budget"
        );
        proxy.set(3);
        let mut budget = Budget::standard();
        budget.no_progress = Duration::from_secs(3);
        let before = *proxy.faults.borrow();
        let read = store.read(&r, budget, &cancel);
        tokio::pin!(read);
        tokio::select! {
            biased;
            fault = wait_for_proxy_fault(&proxy, before) => fault?,
            _ = &mut read => anyhow::bail!("read completed before the proxy stalled the response body"),
        }
        expect_kind(read.await, ErrorKind::Timeout)?;
        proxy.set(3);
        let before = *proxy.faults.borrow();
        let token = CancellationToken::new();
        let stop = token.clone();
        let (result, fault) = tokio::join!(store.read(&r, Budget::standard(), &token), async {
            let fault = wait_for_proxy_fault(&proxy, before).await;
            stop.cancel();
            fault
        });
        fault?;
        expect_kind(result, ErrorKind::Cancelled)?;
        anyhow::ensure!(
            proxy.count() == 1,
            "read cancellation did not reach transport"
        );
        proxy.set(4);
        let before = *proxy.faults.borrow();
        let mut other = r.clone();
        other.revision=None;
        other.key = "cases/interrupted".into();
        let token = CancellationToken::new();
        let stop = token.clone();
        let (result, fault) = tokio::join!(
            store.create(
                &other,
                input(&vec![b'x'; 1024 * 1024]),
                Budget::standard(),
                &token
            ),
            async {
                let fault = wait_for_proxy_fault(&proxy, before).await;
                stop.cancel();
                fault
            }
        );
        fault?;
        match result {
            Err(e) => {
                anyhow::ensure!(
                    e.kind == ErrorKind::Cancelled && e.uncertain && e.key == other.key,
                    "cancelled PUT lost exact uncertainty context"
                );
            }
            Ok(_) => anyhow::bail!("cancelled PUT succeeded"),
        }
        let absent = client
            .head_object()
            .bucket(&cfg.bucket)
            .key(&interrupted)
            .send()
            .await
            .err()
            .ok_or_else(|| anyhow::anyhow!("incomplete upload became visible"))?;
        anyhow::ensure!(
            absent
                .raw_response()
                .is_some_and(|r| r.status().as_u16() == 404),
            "unexpected incomplete-upload status"
        );
        proxy.set(0);
        store.read(&r, Budget::standard(), &cancel).await?;
        Ok(())
    }
    .await;
    // Keep the proxy alive until in-flight partial uploads close, then remove
    // only the exact fixture keys; no bucket or prefix deletion is allowed.
    drop(proxy);
    for owned in [&key, &interrupted, &probe] {
        tokio::time::timeout(
            Duration::from_secs(30),
            client.delete_object().bucket(&cfg.bucket).key(owned).send(),
        )
        .await?
        .map_err(|_| {
            anyhow::anyhow!("exact fixture cleanup failed: {owned}; acceptance: {result:?}")
        })?;
    }
    result
}

/// The explicit signing provider takes precedence and cannot fall back to valid
/// process credentials when it denies resolution. Exact keys are cleaned on error.
#[tokio::test]
async fn injected_signing_provider_has_no_ambient_fallback() -> anyhow::Result<()> {
    use aws_credential_types::provider::{
        ProvideCredentials,
        SharedCredentialsProvider,
        error::CredentialsError,
        future,
    };
    #[derive(Debug)]
    struct Denied;
    impl ProvideCredentials for Denied {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            future::ProvideCredentials::ready(Err(CredentialsError::provider_error(
                "fixture denied",
            )))
        }
    }
    let _service = SERVICE_LOCK.lock().await;
    let prefix = format!("injected-signing/{}", uuid::Uuid::now_v7());
    let cfg = config(&prefix)?;
    let client = raw(&cfg).await?;
    let cancel = CancellationToken::new();
    let limits = FormatLimits::default();
    let data = b"injected-provider-fixture";
    let reference = ObjectRef::for_bytes(
        "acceptance".into(),
        "cases/data".into(),
        StorageFormat::CaseSegment,
        data,
        &limits,
    )?;
    let key = format!("{prefix}/{}", reference.key);
    let mut injected = config(&prefix)?;
    let probe = format!("{prefix}/{}", injected.probe_key);
    injected.credentials_provider = Some(SharedCredentialsProvider::new(Credentials::new(
        variable("VIGILO_BLOB_TEST_ACCESS_KEY_ID")?,
        variable("VIGILO_BLOB_TEST_SECRET_ACCESS_KEY")?,
        None,
        None,
        "injected-fixture",
    )));
    injected.credential_variables = Some((
        "UNUSED_INJECTED_ACCESS".into(),
        "UNUSED_INJECTED_SECRET".into(),
        None,
    ));
    let result: anyhow::Result<()> = async {
        let store = S3Storage::open(
            injected,
            limits.clone(),
            Resources::standard(),
            Budget::standard(),
            &cancel,
        )
        .await?;
        let reference = store
            .create(&reference, input(data), Budget::standard(), &cancel)
            .await?;
        let value = store.read(&reference, Budget::standard(), &cancel).await?;
        let mut bytes = Vec::new();
        value.reader().await?.read_to_end(&mut bytes).await?;
        anyhow::ensure!(bytes == data);
        let mut denied = config(&prefix)?; // Valid environment bindings deliberately remain present.
        denied.credentials_provider = Some(SharedCredentialsProvider::new(Denied));
        let denied = S3Storage::reader(
            denied,
            limits,
            Resources::standard(),
            Budget::standard(),
            &cancel,
        )
        .await?;
        anyhow::ensure!(
            denied
                .read(&reference, Budget::standard(), &cancel)
                .await
                .is_err(),
            "denied provider used ambient credentials"
        );
        Ok(())
    }
    .await;
    for owned in [&key, &probe] {
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            client.delete_object().bucket(&cfg.bucket).key(owned).send(),
        )
        .await?
        .map_err(|_| anyhow::anyhow!("injected fixture exact cleanup failed"))?;
    }
    result
}
