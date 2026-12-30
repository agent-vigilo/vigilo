//! Public publication and cleanup contract against PostgreSQL and real S3.

#[path = "evaluator_registry_services/assets.rs"]
mod assets;
#[path = "support/evaluator_package.rs"]
mod evaluator_package;
#[path = "evaluator_registry_services/evidence.rs"]
mod evidence;
#[path = "evaluator_registry_services/identity.rs"]
mod identity;

#[path = "support/publisher.rs"]
mod publisher_fixture;

use std::time::Duration;

use anyhow::{
    Context,
    Result,
    ensure,
};
use aws_sdk_s3::{
    Client as S3,
    config::{
        BehaviorVersion,
        Credentials,
        Region,
        retry::RetryConfig,
    },
    primitives::ByteStream,
};
use futures_util::FutureExt;
use sqlx::{
    ConnectOptions,
    PgPool,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use vigilo::operations::{
    Client,
    Config,
    Error,
    UserClient,
    UserConfig,
    UserContext,
    evaluators::{
        CleanupLimits,
        EvaluatorId,
        Options,
        PackagePreflight,
        PackageUpload,
        PackageUploadRequest,
        PresignedUploads,
        UploadPolicy,
    },
};

struct Storage {
    s3: S3,
    bucket: String,
    prefix: String,
    toml: String,
    tls_ca_file: Option<std::path::PathBuf>,
    strict_tls: bool,
}

impl Storage {
    fn open() -> Result<Self> {
        let variable = |name: &str| std::env::var(name).with_context(|| format!("set {name}"));
        let endpoint = variable("VIGILO_BLOB_TEST_ENDPOINT")?;
        let bucket = variable("VIGILO_BLOB_TEST_BUCKET")?;
        let prefix = format!("evaluator-acceptance/{}", Uuid::now_v7());
        let region =
            std::env::var("VIGILO_BLOB_TEST_REGION").unwrap_or_else(|_| "us-east-1".into());
        let session_token = std::env::var("VIGILO_BLOB_TEST_SESSION_TOKEN").ok();
        let mut config = aws_sdk_s3::config::Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(region.clone()))
            .retry_config(RetryConfig::disabled())
            .timeout_config(
                aws_sdk_s3::config::timeout::TimeoutConfig::builder()
                    .operation_timeout(Duration::from_secs(15))
                    .build(),
            )
            .credentials_provider(Credentials::new(
                variable("VIGILO_BLOB_TEST_ACCESS_KEY_ID")?,
                variable("VIGILO_BLOB_TEST_SECRET_ACCESS_KEY")?,
                session_token.clone(),
                None,
                "evaluator-acceptance",
            ))
            .force_path_style(true);
        let mut toml = format!(
            "adapter = 's3'\nalias = 'registry'\nbucket = '{bucket}'\nprefix = '{prefix}'\nregion = '{region}'\nallow_http = true\npath_style = true\n",
        );
        let tls_ca_file =
            std::env::var_os("VIGILO_BLOB_TEST_TLS_CA_FILE").map(std::path::PathBuf::from);
        let strict_tls = std::env::var("VIGILO_BLOB_TEST_TLS_MINIMUM").as_deref() == Ok("cnsa2");
        if strict_tls {
            toml.push_str("tls_minimum = 'cnsa2'\n");
        }
        if let Some(path) = &tls_ca_file {
            let path = path.to_str().context("fixture CA path must be UTF-8")?;
            toml.push_str(&format!(
                "tls_ca_file = {}\n",
                toml::Value::String(path.into())
            ));
        }
        if endpoint != "aws" {
            toml.push_str(&format!("endpoint = '{endpoint}'\n"));
            config = config.endpoint_url(
                std::env::var("VIGILO_BLOB_TEST_ORACLE_ENDPOINT").unwrap_or(endpoint),
            );
        }
        toml.push_str("[credential_variables]\naccess_key = 'VIGILO_BLOB_TEST_ACCESS_KEY_ID'\nsecret_key = 'VIGILO_BLOB_TEST_SECRET_ACCESS_KEY'\n");
        if session_token.is_some() {
            toml.push_str("session_token = 'VIGILO_BLOB_TEST_SESSION_TOKEN'\n");
        }
        Ok(Self {
            s3: S3::from_conf(config.build()),
            bucket,
            prefix,
            toml,
            tls_ca_file,
            strict_tls,
        })
    }

    /// Independent URL consumers share the same trusted root but offer only
    /// one group so a TLS policy failure cannot be masked by another group.
    fn upload_client(&self, post_quantum: bool) -> Result<reqwest::Client> {
        let mut builder = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .redirect(reqwest::redirect::Policy::none());
        if let Some(file) = &self.tls_ca_file {
            use rustls::{
                crypto::aws_lc_rs,
                pki_types::{
                    CertificateDer,
                    pem::PemObject,
                },
            };
            let mut roots = rustls::RootCertStore::empty();
            for cert in CertificateDer::pem_file_iter(file)? {
                roots.add(cert?)?;
            }
            let mut provider = aws_lc_rs::default_provider();
            provider.kx_groups = vec![match (post_quantum, self.strict_tls) {
                (true, true) => aws_lc_rs::kx_group::MLKEM1024,
                (true, false) => aws_lc_rs::kx_group::X25519MLKEM768,
                (false, _) => aws_lc_rs::kx_group::X25519,
            }];
            let config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(provider))
                .with_protocol_versions(&[&rustls::version::TLS13])?
                .with_root_certificates(roots)
                .with_no_client_auth();
            builder = builder
                .https_only(true)
                .no_proxy()
                .use_preconfigured_tls(config);
        }
        Ok(builder.build()?)
    }

    async fn keys(&self) -> Result<Vec<String>> {
        let page = self
            .s3
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(format!("{}/", self.prefix))
            .max_keys(64)
            .send()
            .await?;
        ensure!(
            !page.is_truncated().unwrap_or(false),
            "fixture object budget exceeded"
        );
        Ok(page
            .contents()
            .iter()
            .filter_map(|entry| entry.key().map(str::to_owned))
            .collect())
    }

    async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<()> {
        assert!(key.starts_with(&format!("{}/", self.prefix)));
        self.s3
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .body(ByteStream::from(bytes))
            .send()
            .await?;
        Ok(())
    }

    async fn read(&self, key: &str) -> Result<Vec<u8>> {
        assert!(key.starts_with(&format!("{}/", self.prefix)));
        let response = self
            .s3
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await?;
        ensure!(
            response
                .content_length()
                .is_some_and(|len| (0..=5_000_000).contains(&len))
        );
        Ok(response.body.collect().await?.into_bytes().to_vec())
    }

    async fn clear(&self) -> Result<()> {
        for key in self.keys().await? {
            self.s3
                .delete_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await?;
        }
        Ok(())
    }
}

fn upload(preflight: PackagePreflight) -> PackageUpload {
    match preflight {
        PackagePreflight::Upload(upload) => upload,
        PackagePreflight::Published(_) => panic!("expected upload attempt"),
    }
}

fn upload_policy() -> Result<UploadPolicy> {
    Ok(UploadPolicy::new(Duration::from_secs(120))?
        .with_presigned_uploads(PresignedUploads::Enabled))
}

async fn send(http: &reqwest::Client, ticket: &PackageUpload, bytes: Vec<u8>) -> Result<u16> {
    let mut request = http.put(&ticket.url);
    for (name, value) in &ticket.headers {
        if name != "content-length" {
            request = request.header(name, value);
        }
    }
    Ok(request
        .header("content-length", bytes.len())
        .body(bytes)
        .send()
        .await
        .map_err(reqwest::Error::without_url)?
        .status()
        .as_u16())
}

#[sqlx::test(migrations = "./migrations")]
async fn registry_publication_and_cleanup(pool: PgPool) -> Result<()> {
    with_storage(&pool, exercise).await
}

async fn with_storage(
    pool: &PgPool,
    run: impl AsyncFn(&PgPool, &Storage) -> Result<()>,
) -> Result<()> {
    let storage = Storage::open()?;
    let result = std::panic::AssertUnwindSafe(Box::pin(run(pool, &storage)))
        .catch_unwind()
        .await;
    storage.clear().await?;
    ensure!(
        storage.keys().await?.is_empty(),
        "registry fixture leaked objects"
    );
    match result {
        Ok(result) => result,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

async fn exercise(pool: &PgPool, storage: &Storage) -> Result<()> {
    let url = pool.connect_options().to_url_lossy().to_string();
    let client = Client::new(Config::new(url.clone()))?;
    let evaluator = client.evaluators("vigilo", Options::default())?;
    let before = storage.keys().await?;
    let disabled = evaluator
        .package_registry(
            &storage.toml,
            UploadPolicy::new(Duration::from_secs(120))?
                .with_presigned_uploads(PresignedUploads::Disabled),
        )
        .await?;
    assert_eq!(
        storage.keys().await?,
        before,
        "disabled registry ran a signed probe"
    );
    let registry = evaluator
        .package_registry(&storage.toml, upload_policy()?)
        .await
        .context("qualify registry upload endpoint")?;
    let cancel = CancellationToken::new();
    // Cold startup and the empty sweep both work without a listening database.
    let offline = Client::new(Config::new(
        "postgresql://unused:unused@127.0.0.1:1/unused".into(),
    ))?;
    let offline_cleanup = offline.evaluator_registry_cleanup(&storage.toml).await?;
    let empty = tokio::time::timeout(
        Duration::from_secs(3),
        offline_cleanup.sweep(CleanupLimits::default(), None, &cancel),
    )
    .await??;
    assert_eq!(empty.expired_markers, 0);

    let readme = b"# Fixture\n\n[empty example](examples/empty.json)\n";
    let archive = evaluator_package::package(
        "registry-fixture",
        "response_resource_fixture.wasm",
        &[("README.md", readme), ("examples/empty.json", b"")],
    )?;
    let prepared = evaluator
        .prepare_package(archive.as_slice(), &cancel)
        .await?;
    let archive_digest = blake3::hash(&archive);
    assert_eq!(prepared.archive_blake3(), archive_digest.as_bytes());
    let mut request = PackageUploadRequest {
        evaluator: EvaluatorId::parse("vigilo/registry-fixture:0.1.0")?,
        publication_id: prepared.publication_id(),
        archive_bytes: archive.len() as u64,
        archive_blake3: blake3::hash(&archive).to_string(),
    };
    let signer = publisher_fixture::Signer::register(pool, "vigilo").await?;
    let signature = signer.sign(&request.evaluator, &archive)?;
    drop(prepared);
    let before = storage.keys().await?;
    assert!(matches!(
        disabled.begin_upload(&request, &signature).await,
        Err(Error::Conflict("presigned registry uploads are disabled"))
    ));
    assert_eq!(
        storage.keys().await?,
        before,
        "disabled registry created an upload attempt"
    );
    let first = upload(registry.begin_upload(&request, &signature).await?);
    let second = upload(registry.begin_upload(&request, &signature).await?);
    assert_ne!(first.attempt, second.attempt);
    assert_eq!(
        first
            .attempt
            .to_string()
            .parse::<vigilo::operations::evaluators::UploadAttempt>()?,
        first.attempt
    );
    assert!(matches!(
        registry
            .finish_upload(&request, first.attempt, &signature, &cancel)
            .await,
        Err(Error::Conflict(_))
    ));

    if storage.tls_ca_file.is_some() {
        let error = send(&storage.upload_client(false)?, &first, archive.clone())
            .await
            .expect_err("the native PQ-only listener accepted a classical uploader");
        assert!(
            error
                .downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_connect)
        );
    }
    let http = storage.upload_client(true)?;
    let mut oversized = archive.clone();
    oversized.push(0);
    assert!((400..500).contains(&send(&http, &first, oversized).await?));
    assert_eq!(send(&http, &first, archive.clone()).await?, 200);
    let mut altered = archive.clone();
    altered[0] ^= 1;
    assert_eq!(send(&http, &first, altered).await?, 412);
    assert_eq!(send(&http, &second, archive.clone()).await?, 200);
    let signature_for_other_bytes = signer.sign(&request.evaluator, b"other archive bytes")?;
    assert!(matches!(
        disabled
            .finish_upload(&request, first.attempt, &signature_for_other_bytes, &cancel)
            .await,
        Err(Error::InvalidInput(
            "evaluator publisher signature verification failed"
        ))
    ));

    let wrong_archive =
        evaluator_package::fixture("wrong-evaluator", "response_resource_fixture.wasm")?;
    let wrong_request = PackageUploadRequest {
        evaluator: EvaluatorId::parse("vigilo/wrong-evaluator:0.1.0")?,
        publication_id: request.publication_id,
        archive_bytes: wrong_archive.len() as u64,
        archive_blake3: blake3::hash(&wrong_archive).to_string(),
    };
    let wrong_signature = signer.sign(&wrong_request.evaluator, &wrong_archive)?;
    let wrong = upload(
        registry
            .begin_upload(&wrong_request, &wrong_signature)
            .await?,
    );
    assert_eq!(send(&http, &wrong, wrong_archive).await?, 200);
    assert!(matches!(
        registry
            .finish_upload(&wrong_request, wrong.attempt, &wrong_signature, &cancel)
            .await,
        Err(Error::InvalidInput(_))
    ));

    // Separate handles model two hosts racing the version constraint.
    let other = Client::new(Config::new(url))?
        .evaluators("vigilo", Options::default())?
        .package_registry(&storage.toml, upload_policy()?)
        .await?;
    let (a, b) = tokio::join!(
        disabled.finish_upload(&request, first.attempt, &signature, &cancel),
        other.finish_upload(&request, second.attempt, &signature, &cancel),
    );
    let a = a?;
    let b = b?;
    assert_eq!(a.evaluator.id, b.evaluator.id);
    let proof = evaluator.publication_evidence(&request.evaluator).await?;
    assert!(matches!(
        proof,
        Some(vigilo::operations::evaluators::PublicationEvidence::Publisher { .. })
    ));
    assert_eq!(a.archive.blake3, archive_digest.to_hex().to_string());
    assert_eq!(a.archive.bytes, archive.len() as u64);
    assert_eq!(
        a.archive.revision.mode,
        vigilo::operations::evaluators::ProtectionMode::Governance
    );
    let archive_key = format!("{}/{}", storage.prefix, a.archive.key);
    assert_eq!(storage.read(&archive_key).await?, archive);
    let wasm = storage
        .read(&format!("{}/{}", storage.prefix, a.wasm.key))
        .await?;
    assert_eq!(a.wasm.bytes, wasm.len() as u64);
    assert_eq!(a.wasm.blake3, blake3::hash(&wasm).to_hex().to_string());
    assert_eq!(a.wasm.media_type, "application/wasm");
    for (path, expected) in [
        ("README.md", readme.as_slice()),
        ("examples/empty.json", b"".as_slice()),
    ] {
        let file = &a.files[path];
        assert_eq!(
            storage
                .read(&format!("{}/{}", storage.prefix, file.key))
                .await?,
            expected
        );
        assert_eq!(file.blake3, blake3::hash(expected).to_hex().to_string());
    }
    let published: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluator_package_releases")
        .fetch_one(pool)
        .await?;
    assert_eq!(published, 1);
    let keys = storage.keys().await?;
    let (winning_id, losing_id) =
        if a.evaluator.id.to_string() == first.attempt.to_string().rsplit('/').next().unwrap() {
            (first.attempt, second.attempt)
        } else {
            (second.attempt, first.attempt)
        };
    let marker = keys
        .iter()
        .find(|key| key.ends_with(&format!("/pending/{losing_id}")))
        .context("losing attempt marker")?;
    assert!(matches!(
        disabled.begin_upload(&request, &signature).await?,
        PackagePreflight::Published(_)
    ));
    assert_eq!(
        other
            .finish_upload(&request, winning_id, &signature, &cancel)
            .await?
            .evaluator
            .id,
        a.evaluator.id,
        "retry recovered the committed release across hosts"
    );
    request.publication_id = format!("v1:{}", "0".repeat(64)).parse().unwrap();
    assert!(matches!(
        registry.begin_upload(&request, &signature).await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(
        storage.keys().await?,
        keys,
        "preflight performed no object writes"
    );

    evaluator
        .set_state(
            &request.evaluator,
            vigilo::operations::evaluators::State::Removed,
            Some("withdraw release".into()),
        )
        .await?;
    assert!(matches!(
        evaluator.inspect(&request.evaluator).await,
        Err(Error::EvaluatorNotFound(_))
    ));
    assert!(
        evaluator
            .publication_evidence(&request.evaluator)
            .await?
            .is_none()
    );
    // Only the winning release qualifies, including every extracted file.
    if std::env::var("VIGILO_BLOB_TEST_ENDPOINT")?.starts_with("http://127.0.0.1:") {
        use vigilo::operations::retention::renew_page;
        let first = renew_page(pool, &storage.toml).await?;
        assert_eq!(first.failed, 0);
        assert_eq!(first.verified, 2 + a.files.len());
        assert_eq!(first.expired, 0);
        assert!(!first.full_page);
        let second = renew_page(pool, &storage.toml).await?;
        assert_eq!((second.verified, second.failed), (0, 0));
        let deadline: i64 = sqlx::query_scalar(
            "SELECT min(retain_until) FROM storage_retention WHERE source='release'",
        )
        .fetch_one(pool)
        .await?;
        assert!(deadline >= a.archive.revision.retain_until + 357 * 86400);
    }
    // Keep the independent S3 scenarios off the same async test stack.
    Box::pin(cleanup_attempts(
        pool,
        storage,
        &client,
        marker,
        a.evaluator.id,
        a.files.len(),
    ))
    .await?;
    assert_eq!(storage.read(&archive_key).await?, archive);
    evaluator
        .restore(&request.evaluator, "review completed")
        .await?;
    request.publication_id = a.publication_id;
    let PackagePreflight::Published(restored) = disabled.begin_upload(&request, &signature).await?
    else {
        anyhow::bail!("restore lost the published release")
    };
    assert_eq!(restored.evaluator.id, a.evaluator.id);
    assert_eq!(
        serde_json::to_value(evaluator.publication_evidence(&request.evaluator).await?)?,
        serde_json::to_value(proof)?
    );
    for (original, current) in [(&a.archive, &restored.archive), (&a.wasm, &restored.wasm)]
        .into_iter()
        .chain(
            a.files
                .iter()
                .map(|(path, file)| (file, &restored.files[path])),
        )
    {
        assert_eq!(
            serde_json::to_value(original)?,
            serde_json::to_value(current)?
        );
        let bytes = storage
            .s3
            .get_object()
            .bucket(&storage.bucket)
            .key(format!("{}/{}", storage.prefix, current.key))
            .version_id(&current.revision.id)
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        assert_eq!(blake3::hash(&bytes).to_hex().as_str(), original.blake3);
    }
    Box::pin(hosted_isolation(pool, storage)).await
}

async fn cleanup_attempts(
    pool: &PgPool,
    storage: &Storage,
    client: &Client,
    marker: &str,
    winner: Uuid,
    files: usize,
) -> Result<()> {
    let cleanup = client.evaluator_registry_cleanup(&storage.toml).await?;
    let cancel = CancellationToken::new();
    // Expire the losing attempt and restore the winner's marker, modeling a
    // crash before the confirmed publisher could acknowledge the marker.
    let (root, token) = marker.split_once("/pending/").unwrap();
    let expiry = chrono::Utc::now().timestamp() - 1;
    let (_, loser) = token.split_once('/').unwrap();
    let registry_id = loser.split_once('/').unwrap().0;
    let loser_marker = format!("{root}/pending/{expiry:012}/{loser}");
    let original = storage.read(marker).await?;
    storage.put(&loser_marker, original.clone()).await?;
    let rejected = cleanup
        .sweep(CleanupLimits::default(), None, &cancel)
        .await?;
    assert_eq!((rejected.failed_attempts, rejected.deleted_keys), (1, 0));
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM evaluator_package_claims WHERE attempt_id=$1)"
        )
        .bind(Uuid::parse_str(loser.split_once('/').unwrap().1)?)
        .fetch_one(pool)
        .await?
    );
    let expired_marker = |key: &str| -> Result<Vec<u8>> {
        let mut data: serde_json::Value = serde_json::from_slice(&original)?;
        data["key"] = key
            .strip_prefix(&format!("{}/", storage.prefix))
            .unwrap()
            .into();
        data["publish_before"] = (expiry - 180).into();
        Ok(serde_json::to_vec(&data)?)
    };
    storage
        .put(&loser_marker, expired_marker(&loser_marker)?)
        .await?;
    storage
        .s3
        .delete_object()
        .bucket(&storage.bucket)
        .key(marker)
        .send()
        .await?;
    let winner_marker = format!("{root}/pending/{expiry:012}/{registry_id}/{}", winner);

    // A losing attempt does not own every key under its prefix.
    let unknown = format!("{root}/attempts/{loser}/files/9999");
    storage.put(&unknown, b"unrelated".to_vec()).await?;
    let refused = cleanup
        .sweep(CleanupLimits::default(), None, &cancel)
        .await?;
    assert_eq!(refused.failed_attempts, 1);
    assert_eq!(storage.read(&unknown).await?, b"unrelated");
    assert!(storage.read(&loser_marker).await.is_ok());
    storage
        .s3
        .delete_object()
        .bucket(&storage.bucket)
        .key(&unknown)
        .send()
        .await?;
    // Real failed publications are protected. Cleanup must leave the
    // marker, inventory and held versions available for a later retry.
    let held = cleanup
        .sweep(CleanupLimits::default(), None, &cancel)
        .await?;
    assert_eq!(held.failed_attempts, 1);
    assert_eq!(held.reclaimed_attempts, 0);
    assert!(storage.read(&loser_marker).await.is_ok());
    let held_prefix = format!("{root}/attempts/{loser}/");
    assert!(
        storage
            .read(&format!("{held_prefix}members.json"))
            .await
            .is_ok()
    );
    assert!(
        storage
            .read(&format!("{held_prefix}package.tar.gz"))
            .await
            .is_ok()
    );

    // Model a separate, disposable extraction whose protection has ended.
    // Exercise bounded cleanup alongside the held attempt.
    let synthetic = Uuid::now_v7();
    let losing_prefix = format!("{root}/attempts/{registry_id}/{synthetic}/");
    let disposable_marker = format!(
        "{root}/pending/{:012}/{registry_id}/{synthetic}",
        expiry - 1
    );
    for key in storage
        .keys()
        .await?
        .iter()
        .filter(|key| key.starts_with(&held_prefix))
    {
        let mut bytes = storage.read(key).await?;
        if key.ends_with("/members.json") {
            let mut inventory: serde_json::Value = serde_json::from_slice(&bytes)?;
            inventory["prefix"] = losing_prefix
                .strip_prefix(&format!("{}/", storage.prefix))
                .unwrap()
                .into();
            bytes = serde_json::to_vec(&inventory)?;
        }
        storage
            .put(&key.replacen(&held_prefix, &losing_prefix, 1), bytes)
            .await?;
    }
    storage
        .put(&disposable_marker, expired_marker(&disposable_marker)?)
        .await?;
    storage
        .put(&winner_marker, expired_marker(&winner_marker)?)
        .await?;

    let mut expected = storage.keys().await?;
    let before = expected.len();
    expected.retain(|key| {
        !key.starts_with(&losing_prefix) && key != &disposable_marker && key != &winner_marker
    });
    let disposable = before - expected.len();
    // Two markers, the archive, Wasm, extraction inventory and numbered files.
    assert_eq!(disposable, 5 + files);
    let short = cleanup
        .sweep(CleanupLimits::new(1, 2)?, None, &cancel)
        .await?;
    assert_eq!(short.expired_markers, 1);
    assert!(short.next.is_some());
    assert!(short.deleted_keys <= 2);
    let mut published_markers_cleared = short.published_markers_cleared;
    let mut reclaimed = short.reclaimed_attempts;
    let mut after = short.next;
    let cleanup = client.evaluator_registry_cleanup(&storage.toml).await?;
    let mut deleted = usize::from(short.deleted_keys);
    // Each single-marker pass deletes at least one key or reaches the
    // unexpired marker and resets the cursor. Either attempt may sort first.
    for _ in 0..2 * disposable {
        let outcome = cleanup
            .sweep(CleanupLimits::new(1, 2)?, after, &cancel)
            .await?;
        assert!(outcome.failed_attempts <= 1);
        assert!(outcome.deleted_keys <= 2);
        deleted += usize::from(outcome.deleted_keys);
        published_markers_cleared += outcome.published_markers_cleared;
        reclaimed += outcome.reclaimed_attempts;
        after = outcome.next;
        if reclaimed == 1 && published_markers_cleared == 1 {
            break;
        }
    }
    assert_eq!((reclaimed, published_markers_cleared), (1, 1));
    assert_eq!(deleted, disposable);
    assert_eq!(
        storage.keys().await?,
        expected,
        "retain the complete release and the unexpired attempt"
    );
    let foreign = format!("{root}/pending/{expiry:012}/{}/{}", Uuid::now_v7(), winner);
    storage.put(&foreign, b"another registry".to_vec()).await?;
    let sweep = cleanup
        .sweep(CleanupLimits::default(), None, &cancel)
        .await?;
    assert_eq!(
        (
            sweep.expired_markers,
            sweep.failed_attempts,
            sweep.deleted_keys
        ),
        (2, 1, 0)
    );
    assert_eq!(storage.read(&foreign).await?, b"another registry");
    Ok(())
}

async fn hosted_isolation(pool: &PgPool, storage: &Storage) -> Result<()> {
    let role = format!("evaluator_package_{}", Uuid::now_v7().simple());
    let actor = UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    let other = UserContext::new(actor.tenant_id(), Uuid::now_v7()).unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'fixture';
         GRANT USAGE ON SCHEMA public TO {role};
         ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;
         GRANT SELECT, INSERT ON evaluators TO {role};
         GRANT SELECT ON evaluator_package_registry TO {role};
         GRANT EXECUTE ON FUNCTION vigilo_lock_evaluator_publisher_key(text,text),
             vigilo_evaluator_signer_der(text) TO {role};
         CREATE POLICY fixture_registry ON evaluators TO {role} USING (namespace IN ('caller','rival'));
         GRANT SELECT, INSERT ON evaluator_package_claims, evaluator_package_releases TO {role};
         CREATE POLICY fixture_claims ON evaluator_package_claims TO {role} USING
           (tenant_id = current_setting('vigilo.tenant_id', true)::uuid
            AND actor_id = current_setting('vigilo.actor_id', true)::uuid);
         CREATE POLICY fixture_releases ON evaluator_package_releases TO {role} USING
           (tenant_id = current_setting('vigilo.tenant_id', true)::uuid);"
    )))
    .execute(pool)
    .await?;
    let result = std::panic::AssertUnwindSafe(hosted_publish(pool, &role, storage, actor, other))
        .catch_unwind()
        .await;
    let cleaned = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role}; DROP ROLE {role};"
    )))
    .execute(pool)
    .await
    .context("drop registry fixture role");
    match result {
        Ok(result) => result.and(cleaned.map(drop)),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

async fn hosted_publish(
    pool: &PgPool,
    role: &str,
    storage: &Storage,
    actor: UserContext,
    other: UserContext,
) -> Result<()> {
    let mut url = pool
        .connect_options()
        .as_ref()
        .clone()
        .username(role)
        .password("fixture")
        .to_url_lossy();
    url.set_query(None);
    let users = UserClient::new(UserConfig {
        control: Config::new(url.to_string()),
        database_role: role.into(),
        execution_databases: Default::default(),
    })?;
    let evaluator = users.evaluators("caller", Options::default()).await?;
    let service = evaluator
        .package_registry(&storage.toml, upload_policy()?)
        .await?;
    let cancel = CancellationToken::new();
    let archive = evaluator_package::fixture("hosted-fixture", "response_resource_fixture.wasm")?;
    let bound = evaluator.user(actor);
    let prepared = bound.prepare_package(archive.as_slice(), &cancel).await?;
    let request = PackageUploadRequest {
        evaluator: EvaluatorId::parse("caller/hosted-fixture:0.1.0")?,
        publication_id: prepared.publication_id(),
        archive_bytes: archive.len() as u64,
        archive_blake3: blake3::hash(&archive).to_string(),
    };
    let signer = publisher_fixture::Signer::register(pool, "caller").await?;
    let signature = signer.sign(&request.evaluator, &archive)?;
    drop(prepared);
    let publisher = service.user(actor);
    let ticket = upload(publisher.begin_upload(&request, &signature).await?);
    let http = storage.upload_client(true)?;
    assert_eq!(send(&http, &ticket, archive.clone()).await?, 200);
    assert!(matches!(
        service
            .user(other)
            .finish_upload(&request, ticket.attempt, &signature, &cancel)
            .await,
        Err(Error::InvalidInput(_))
    ));
    let wrong_signature = signer.sign(&request.evaluator, b"different archive")?;
    assert!(matches!(
        publisher
            .finish_upload(&request, ticket.attempt, &wrong_signature, &cancel)
            .await,
        Err(Error::InvalidInput(
            "evaluator publisher signature verification failed"
        ))
    ));
    let release = publisher
        .finish_upload(&request, ticket.attempt, &signature, &cancel)
        .await?;
    assert_eq!(release.evaluator.namespace, "caller");
    assert!(matches!(
        publisher.begin_upload(&request, &signature).await?,
        PackagePreflight::Published(_)
    ));
    assert!(matches!(
        service
            .user(UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap())
            .finish_upload(&request, ticket.attempt, &signature, &cancel)
            .await,
        Err(Error::Conflict(_))
    ));
    // Another tenant has a valid grant but cannot see the winning release.
    let rival_service = service.for_namespace("rival")?;
    let rival = rival_service.user(UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap());
    let key = publisher_fixture::Signer::register(pool, "rival").await?;
    let rival_request = PackageUploadRequest {
        evaluator: EvaluatorId::parse("rival/hosted-fixture:0.1.0")?,
        ..request.clone()
    };
    let proof = key.sign(&rival_request.evaluator, &archive)?;
    let losing = upload(rival.begin_upload(&rival_request, &proof).await?);
    assert_eq!(send(&http, &losing, archive).await?, 200);
    for _ in 0..2 {
        assert!(matches!(
            rival
                .finish_upload(&rival_request, losing.attempt, &proof, &cancel)
                .await,
            Err(Error::Conflict(
                "evaluator upload expired, was reclaimed, or is unavailable"
            ))
        ));
    }
    let retry = publisher
        .finish_upload(&request, ticket.attempt, &signature, &cancel)
        .await?;
    assert_eq!(retry.evaluator.id, release.evaluator.id);
    Ok(())
}
