//! Object-backed evaluator publication and standalone registry maintenance.
//!
//! A private marker precedes all writes. PostgreSQL arbitrates publication and
//! reclamation by attempt ID only after the storage work is verified. The same
//! storage binding and registry identity scope publication and cleanup.

mod attachments;
mod cleanup;
mod persistence;
mod suites;
use std::{
    collections::BTreeMap,
    str::FromStr,
    time::Duration,
};

use chrono::Utc;
pub use cleanup::{
    CleanupLimits,
    CleanupOutcome,
    RegistryCleanup,
};
use serde::{
    Deserialize,
    Serialize,
};
use sqlx::types::Json;
pub(super) use suites::OBJECT_PAGE;

use super::{
    publication_signatures::{
        Authorization,
        Origin,
    },
    *,
};
pub use crate::contracts::case_storage::{
    ProtectionMode,
    StorageVersion,
};
use crate::{
    blob_storage::{
        ErrorKind,
        StorageError,
        config::OwnerConfig,
        s3::S3Transport,
    },
    contracts::evaluator_abi::MAX_WASM_ARTIFACT_BYTES,
    evaluator_package,
};

const UPLOAD_LIFETIME: Duration = Duration::from_secs(15 * 60);
const PUBLISH_LIFETIME: Duration = Duration::from_secs(60 * 60);
const PUBLISH_BUDGET: Duration = Duration::from_secs(5 * 60);
const MARKER_LIMIT: u64 = 16 * 1024;

/// Operator-owned registry storage binding shared by publication and admission.
/// Opening the transport is lazy, so a run with warm cell artifacts can
/// prepare even when the registry endpoint is unavailable.
#[derive(Clone)]
pub struct RegistryBinding(Arc<Binding>);

struct Binding {
    owner: OwnerConfig,
    hash: String,
    transport: tokio::sync::OnceCell<Arc<S3Transport>>,
    staging: Arc<tokio::sync::Semaphore>,
    endpoint: Option<String>,
}

pub(super) fn transient(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<StorageError>()
        .is_some_and(|e| matches!(e.kind, ErrorKind::Transient | ErrorKind::Timeout))
        || error.is::<tokio::time::error::Elapsed>()
        || error.downcast_ref::<std::io::Error>().is_some_and(|e| {
            matches!(
                e.kind(),
                std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::Interrupted
                    | std::io::ErrorKind::ConnectionReset
            )
        })
}

impl RegistryBinding {
    pub fn new(storage_toml: &str) -> Result<Self, Error> {
        Self::from_owner(owner(storage_toml)?).map_err(Error::Dependency)
    }

    pub(crate) fn from_owner(owner: OwnerConfig) -> anyhow::Result<Self> {
        Self::at(owner, None)
    }

    pub(crate) fn standalone(owner: OwnerConfig) -> anyhow::Result<Self> {
        let endpoint = match std::env::var("VIGILO_EVALUATOR_REGISTRY_ENDPOINT") {
            Ok(value) => Some(value),
            Err(std::env::VarError::NotPresent) => None,
            Err(error) => return Err(error.into()),
        };
        Self::at(owner, endpoint)
    }

    fn at(owner: OwnerConfig, endpoint: Option<String>) -> anyhow::Result<Self> {
        owner.validate(&Default::default())?;
        Ok(Self(Arc::new(Binding {
            hash: owner.binding_hash()?,
            owner,
            transport: Default::default(),
            staging: Arc::new(tokio::sync::Semaphore::new(4)),
            endpoint,
        })))
    }

    /// One bounded read of the recorded revision, never the latest object.
    pub(super) async fn copy_pinned(
        &self,
        pin: &PackageObject,
        file: &mut tokio::fs::File,
        transfer: crate::evaluator_companions::TransferLimits,
    ) -> anyhow::Result<()> {
        let transport = self.transport().await?;
        let (hash, _) = tokio::time::timeout(
            Duration::from_secs(transfer.request_seconds),
            transport.registry_copy_with(
                &pin.key,
                pin.bytes,
                Some(&pin.revision),
                file,
                Some((
                    transfer.buffer_bytes,
                    Duration::from_secs(transfer.idle_seconds),
                )),
            ),
        )
        .await??;
        anyhow::ensure!(
            hash.to_hex().as_str() == pin.blake3,
            "registry object digest mismatch"
        );
        Ok(())
    }

    pub(crate) async fn stage_permit(&self) -> anyhow::Result<tokio::sync::OwnedSemaphorePermit> {
        Ok(self.0.staging.clone().acquire_owned().await?)
    }

    pub(super) fn storage_hash(&self) -> &str {
        &self.0.hash
    }

    pub(super) async fn transport(&self) -> anyhow::Result<Arc<S3Transport>> {
        Ok(self
            .0
            .transport
            .get_or_try_init(|| async {
                Ok::<_, anyhow::Error>(Arc::new(
                    self.0
                        .owner
                        .evaluator_registry_at(self.0.endpoint.as_deref())
                        .await?,
                ))
            })
            .await?
            .clone())
    }

    pub(crate) async fn read_wasm(
        &self,
        binding: &str,
        object: &PackageObject,
    ) -> anyhow::Result<Vec<u8>> {
        anyhow::ensure!(
            self.0.hash == binding
                && object.media_type == "application/wasm"
                && (1..=MAX_WASM_ARTIFACT_BYTES).contains(&object.bytes),
            "evaluator registry Wasm binding or metadata differs"
        );
        let mut bytes = Vec::new();
        let (digest, _) = self
            .transport()
            .await?
            .registry_copy(
                &object.key,
                object.bytes,
                Some(&object.revision),
                &mut bytes,
            )
            .await?;
        anyhow::ensure!(
            bytes.len() as u64 == object.bytes && digest.to_hex().as_str() == object.blake3,
            "evaluator registry Wasm differs from its verified object reference"
        );
        Ok(bytes)
    }
}

/// Publisher configuration supplied at the trusted host root. The storage
/// endpoint must enforce a finite total lifetime for admitted writes, including
/// writes that start immediately before a URL expires.
#[derive(Clone)]
pub struct UploadPolicy {
    max_write_duration: Duration,
    presigned_uploads: Option<PresignedUploads>,
}

/// Whether an operator permits clients to upload directly to this registry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PresignedUploads {
    /// Refuse new signed upload URLs for this registry.
    Disabled,
    /// The operator authorizes the upload listener for this registry binding.
    Enabled,
}

impl UploadPolicy {
    /// Configure the endpoint's enforced upper bound on a write, including its
    /// commit. Cleanup reserves this window and an additional clock-skew margin.
    pub fn new(max_write_duration: Duration) -> Result<Self, Error> {
        if !(Duration::from_secs(1)..=PUBLISH_LIFETIME).contains(&max_write_duration)
            || max_write_duration.subsec_nanos() != 0
        {
            return Err(Error::InvalidConfiguration(
                "evaluator storage write duration must be a whole number of seconds between 1 and 3600",
            ));
        }
        Ok(Self {
            max_write_duration,
            presigned_uploads: None,
        })
    }

    /// Set issuance for this publisher. By default, a binding requiring PQ
    /// refuses issuance until the host explicitly approves its upload listener.
    pub fn with_presigned_uploads(mut self, mode: PresignedUploads) -> Self {
        self.presigned_uploads = Some(mode);
        self
    }
}

/// Preflight declaration. Hosts obtain the publication ID from the portable package.
#[derive(Clone)]
pub struct PackageUploadRequest {
    pub evaluator: EvaluatorId,
    pub publication_id: PublicationId,
    pub archive_bytes: u64,
    /// Lowercase BLAKE3-256 hex of the exact signed compressed archive.
    pub archive_blake3: String,
}

/// Opaque handle an uploader can retain across process restarts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UploadAttempt {
    reclaim_after: i64,
    registry: Uuid,
    id: Uuid,
}

impl std::fmt::Display for UploadAttempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:012}/{}/{}",
            self.reclaim_after, self.registry, self.id
        )
    }
}

impl FromStr for UploadAttempt {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        let invalid = || Error::InvalidInput("invalid evaluator upload attempt");
        let (expiry, identity) = value.split_once('/').ok_or_else(invalid)?;
        let (registry, id) = identity.split_once('/').ok_or_else(invalid)?;
        if expiry.len() != 12
            || registry.len() != 36
            || id.len() != 36
            || !expiry.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(invalid());
        }
        let attempt = Self {
            reclaim_after: expiry.parse().map_err(|_| invalid())?,
            registry: registry.parse().map_err(|_| invalid())?,
            id: id.parse().map_err(|_| invalid())?,
        };
        if attempt.id.is_nil() || attempt.registry.is_nil() || attempt.to_string() != value {
            return Err(invalid());
        }
        Ok(attempt)
    }
}

/// A credential for one immutable PUT. Keep the URL private and send every
/// returned header with the declared archive length.
pub struct PackageUpload {
    pub attempt: UploadAttempt,
    pub expires_at: chrono::DateTime<Utc>,
    pub url: String,
    pub headers: BTreeMap<String, String>,
}

/// A matching release or a signed upload for a new attempt.
pub enum PackagePreflight {
    Published(Box<PackageRelease>),
    Upload(PackageUpload),
}

/// Verified immutable object metadata. Keys are relative to the configured
/// storage prefix. Digests are lowercase BLAKE3 hex.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PackageObject {
    pub key: String,
    pub bytes: u64,
    pub blake3: String,
    pub media_type: String,
    pub revision: StorageVersion,
}

/// A committed package. Archive identity is separate from logical package identity.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PackageRelease {
    pub evaluator: Descriptor,
    pub publication_id: PublicationId,
    pub storage_binding: String,
    pub archive: PackageObject,
    pub wasm: PackageObject,
    pub files: BTreeMap<String, PackageObject>,
}

/// Results of one bounded eviction pass for a cell's storage binding.
#[derive(Debug, serde::Serialize)]
pub struct CellEviction {
    pub deleted: usize,
    pub pending_retry: usize,
}

impl crate::operations::Client {
    /// Reclaim idle staged Wasm for a single operator-owned cell storage binding.
    pub async fn evict_cell_evaluators(
        &self,
        storage_toml: &str,
        limit: u16,
        cancel: &CancellationToken,
    ) -> Result<CellEviction, Error> {
        evict_cell(
            self.database.control().await.map_err(Error::Dependency)?,
            &owner(storage_toml)?,
            limit,
            cancel,
        )
        .await
        .map_err(Error::Dependency)
    }
}

pub(crate) async fn evict_cell(
    db: &sqlx::PgPool,
    owner: &OwnerConfig,
    limit: u16,
    cancel: &CancellationToken,
) -> anyhow::Result<CellEviction> {
    let (deleted, pending_retry) =
        crate::evaluator_artifacts::evict(db, owner, limit, cancel).await?;
    Ok(CellEviction {
        deleted,
        pending_retry,
    })
}

/// Trusted shared-registry publisher factory. Derive caller handles only after
/// authenticating the caller and authorizing publication into the bound namespace.
#[derive(Clone)]
pub struct PackageRegistryService(PackageRegistry);

impl PackageRegistryService {
    /// Bind another authorized namespace while sharing the registry transport
    /// and preparation budget.
    pub fn for_namespace(&self, publication_namespace: &str) -> Result<Self, Error> {
        namespace(publication_namespace)?;
        let mut registry = self.0.clone();
        registry.client.namespace = publication_namespace.into();
        Ok(Self(registry))
    }

    pub fn user(&self, caller: UserContext) -> PackageRegistry {
        let mut registry = self.0.clone();
        registry.client.caller = Some(caller);
        registry
    }
}

/// Publisher scoped to a single namespace and registry storage binding.
#[derive(Clone)]
pub struct PackageRegistry {
    client: EvaluatorClient,
    registry: Uuid,
    storage: Arc<RegistryStorage>,
    policy: UploadPolicy,
}

struct RegistryStorage {
    root: String,
    binding: String,
    s3: Arc<S3Transport>,
}

impl RegistryStorage {
    async fn open(owner: OwnerConfig) -> Result<Arc<Self>, Error> {
        let configured = RegistryBinding::from_owner(owner).map_err(Error::Dependency)?;
        Self::configured(&configured).await
    }

    async fn configured(configured: &RegistryBinding) -> Result<Arc<Self>, Error> {
        let binding = configured.0.hash.clone();
        let s3 = tokio::time::timeout(Duration::from_secs(30), configured.transport())
            .await
            .map_err(|e| Error::Dependency(e.into()))?
            .map_err(Error::Dependency)?;
        Ok(Arc::new(Self {
            root: format!("evaluators/v1/{binding}"),
            binding,
            s3,
        }))
    }

    fn marker_prefix(&self) -> String {
        format!("{}/pending/", self.root)
    }

    fn marker(&self, attempt: UploadAttempt) -> String {
        format!("{}{attempt}", self.marker_prefix())
    }

    fn objects(&self, attempt: UploadAttempt) -> String {
        self.objects_for(attempt.registry, attempt.id)
    }

    fn objects_for(&self, registry: Uuid, attempt: Uuid) -> String {
        format!("{}/attempts/{registry}/{attempt}/", self.root)
    }
}

fn owner(storage_toml: &str) -> Result<OwnerConfig, Error> {
    if storage_toml.len() > 64 * 1024 {
        return Err(Error::InvalidConfiguration("storage config exceeds 64 KiB"));
    }
    toml::from_str(storage_toml).map_err(|_| {
        Error::InvalidConfiguration("invalid evaluator registry storage configuration")
    })
}

impl EvaluatorClient {
    /// Open an operator publisher and verify the endpoint's signed-upload behavior
    /// when issuance is enabled.
    pub async fn package_registry(
        &self,
        storage_toml: &str,
        policy: UploadPolicy,
    ) -> Result<PackageRegistry, Error> {
        if self.caller.is_some() {
            return Err(Error::InvalidConfiguration(
                "use the trusted evaluator service",
            ));
        }
        PackageRegistry::open(self.clone(), owner(storage_toml)?, policy).await
    }
}

impl EvaluatorService {
    /// Open a hosted publisher. The user database role must have independent
    /// row protection on both release metadata and publication claims.
    pub async fn package_registry(
        &self,
        storage_toml: &str,
        policy: UploadPolicy,
    ) -> Result<PackageRegistryService, Error> {
        self.client.validate_registry_permissions().await?;
        Ok(PackageRegistryService(
            PackageRegistry::open(self.client.clone(), owner(storage_toml)?, policy).await?,
        ))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    #[serde(default)]
    suite: bool,
    key: String,
    evaluator: String,
    publication_id: PublicationId,
    archive_bytes: u64,
    archive_blake3: String,
    origin: Origin,
    tenant: Option<Uuid>,
    actor: Option<Uuid>,
    upload_expires: i64,
    publish_before: i64,
}

/// Stored before extraction. Files are numbered consecutively from zero.
/// This compact inventory bounds ownership even after a partial publication.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Extraction {
    prefix: String,
    files: usize,
    #[serde(default)]
    companions: usize,
}

impl Marker {
    fn matches(
        &self,
        request: &PackageUploadRequest,
        origin: &Origin,
        caller: Option<UserContext>,
    ) -> bool {
        self.evaluator == request.evaluator.to_string()
            && self.publication_id == request.publication_id
            && self.archive_bytes == request.archive_bytes
            && self.archive_blake3 == request.archive_blake3
            && &self.origin == origin
            && self.tenant == caller.map(UserContext::tenant_id)
            && self.actor == caller.map(UserContext::actor_id)
    }
}

impl PackageRegistry {
    async fn open(
        client: EvaluatorClient,
        mut owner: OwnerConfig,
        mut policy: UploadPolicy,
    ) -> Result<Self, Error> {
        if let Some(context) = &client.runtime.cli {
            let (floor, configured) = context.registry_transport_policy();
            owner = owner.with_tls_floor(floor);
            policy.presigned_uploads = match (configured, policy.presigned_uploads) {
                (Some(PresignedUploads::Disabled), _) | (_, Some(PresignedUploads::Disabled)) => {
                    Some(PresignedUploads::Disabled)
                }
                (system, requested) => system.or(requested),
            };
        }
        let presigned_uploads = policy.presigned_uploads.unwrap_or_else(|| {
            if owner.requires_post_quantum_tls() {
                PresignedUploads::Disabled
            } else {
                PresignedUploads::Enabled
            }
        });
        policy.presigned_uploads = Some(presigned_uploads);
        let binding = RegistryBinding::from_owner(owner).map_err(Error::Dependency)?;
        let registry = Self::configured(client, &binding, policy).await?;
        if presigned_uploads == PresignedUploads::Enabled {
            tokio::time::timeout(Duration::from_secs(60), registry.verify_upload_endpoint())
                .await
                .map_err(|e| Error::Dependency(e.into()))?
                .map_err(Error::Dependency)?;
        }
        Ok(registry)
    }

    async fn configured(
        client: EvaluatorClient,
        binding: &RegistryBinding,
        policy: UploadPolicy,
    ) -> Result<Self, Error> {
        let registry = *client
            .runtime
            .registry_id
            .get_or_try_init(|| {
                bounded(async {
                    Ok(sqlx::query_scalar(
                        "SELECT id FROM evaluator_package_registry WHERE singleton",
                    )
                    .fetch_one(client.database.pool().await?)
                    .await?)
                })
            })
            .await?;
        let storage = RegistryStorage::configured(binding).await?;
        Ok(Self {
            client,
            registry,
            storage,
            policy,
        })
    }

    pub(super) async fn publish_local(
        client: &EvaluatorClient,
        mut prepared: PreparedPackage,
        guard: Option<&mut official::InstallGuard<'_>>,
    ) -> Result<Publication, Error> {
        let authorization = prepared.authorization.take().ok_or(Error::InvalidInput(
            "evaluator publication requires a publisher signature",
        ))?;
        if client.caller.is_some() {
            client.validate_registry_permissions().await?;
        }
        let binding = client
            .runtime
            .registry_storage()
            .await
            .map_err(Error::Dependency)?;
        // Server-originated PUTs have a five-minute total publication budget.
        let registry =
            Self::configured(client.clone(), binding, UploadPolicy::new(PUBLISH_BUDGET)?).await?;
        let request = PackageUploadRequest {
            evaluator: EvaluatorId::parse(&format!(
                "{}/{}:{}",
                client.namespace,
                prepared.name(),
                prepared.version()
            ))?,
            publication_id: prepared.publication_id,
            archive_bytes: prepared.archive_bytes,
            archive_blake3: prepared.archive_blake3.to_hex().to_string(),
        };
        registry.validate(&request)?;
        if prepared.external.is_some() && !matches!(authorization, Authorization::Official(..)) {
            return Err(Error::InvalidInput(
                "external cases require a verified official manifest",
            ));
        }
        if prepared.suite.is_some() {
            client.suite_permissions().await?;
        }
        if let Some(release) = registry.existing(&request, &authorization).await? {
            if let (Some(suite), Authorization::Official(_)) = (&prepared.suite, &authorization) {
                registry
                    .attach_official(&request, &authorization, &release, suite)
                    .await?;
            }
            return Ok(Publication {
                publication_id: release.publication_id,
                evaluator: release.evaluator,
                reused: true,
            });
        }
        let origin = authorization.origin();
        let (attempt, publish_before) = if let Some(suite) = &prepared.suite {
            registry
                .check_suite_authority(&authorization, &request)
                .await?;
            registry
                .resume_suite(&request, &origin, suite, None)
                .await?
        } else {
            let (a, m) =
                tokio::time::timeout(PUBLISH_BUDGET, registry.record_attempt(&request, &origin))
                    .await
                    .map_err(|e| Error::Dependency(e.into()))?
                    .map_err(Error::Dependency)?;
            (a, m.publish_before)
        };
        let PreparedPackage {
            file,
            component,
            files,
            archive_blake3,
            suite,
            external,
            _permit,
            ..
        } = prepared;
        let member_count = suite.as_ref().map_or(0, |s| s.members.len());
        let mut release = tokio::time::timeout(PUBLISH_BUDGET, async {
            Self::check_publication_window(publish_before)?;
            let key = format!("{}package.tar.gz", registry.storage.objects(attempt));
            let revision = registry
                .storage
                .s3
                .registry_put_file(&key, file.path(), request.archive_bytes, archive_blake3)
                .await
                .map_err(Error::Dependency)?;
            let archive = PackageObject {
                revision,
                key,
                bytes: request.archive_bytes,
                blake3: request.archive_blake3.clone(),
                media_type: "application/gzip".into(),
            };
            registry
                .store_release(
                    &request,
                    attempt,
                    publish_before,
                    archive,
                    (component, files, member_count),
                )
                .await
        })
        .await
        .map_err(|e| Error::Dependency(e.into()))??;
        if let Some(s) = &suite {
            registry
                .transfer_suite(attempt, publish_before, s, &authorization, &request)
                .await?;
        }
        let summary = suite.as_ref().map(|s| &s.summary).or(external.as_ref());
        if let Some(s) = summary {
            release.evaluator.collection_count = s.collections.len() as i32;
            release.evaluator.case_count = s.collections.iter().map(|c| c.case_count).sum();
        }
        let inserted = registry
            .commit(
                attempt,
                publish_before,
                &release,
                &authorization,
                (summary, suite.is_some()),
                guard,
            )
            .await?;
        let evaluator = if inserted {
            registry.clear_marker(attempt).await;
            release.evaluator
        } else {
            let winner = registry.recover(&request, &authorization).await?;
            if let (Some(suite), Authorization::Official(_)) = (&suite, &authorization) {
                registry
                    .attach_official(&request, &authorization, &winner, suite)
                    .await?;
            }
            winner.evaluator
        };
        Ok(Publication {
            publication_id: request.publication_id,
            evaluator,
            reused: !inserted,
        })
    }

    fn validate(&self, request: &PackageUploadRequest) -> Result<(), Error> {
        if request.evaluator.namespace != self.client.namespace {
            return Err(Error::InvalidInput(
                "evaluator namespace is outside publication scope",
            ));
        }
        evaluator_package::validate_identity(request.evaluator.name(), request.evaluator.version())
            .map_err(|_| Error::InvalidInput("invalid evaluator package name or version"))?;
        if crate::contracts::evaluator_publication::digest(&request.archive_blake3).is_err()
            || request.archive_bytes == 0
            || request.archive_bytes > self.client.runtime.options.package_limits.archive_bytes
        {
            return Err(Error::InvalidInput(
                "invalid evaluator package digest or length",
            ));
        }
        Ok(())
    }

    fn attempt(&self, publish_before: i64) -> UploadAttempt {
        UploadAttempt {
            reclaim_after: publish_before + self.policy.max_write_duration.as_secs() as i64 + 60,
            registry: self.registry,
            id: Uuid::now_v7(),
        }
    }

    /// Return a matching release with one indexed version lookup, or record a
    /// pending attempt and issue a finite presigned PUT for its archive.
    pub async fn begin_upload(
        &self,
        request: &PackageUploadRequest,
        signature: &PublisherSignature,
    ) -> Result<PackagePreflight, Error> {
        self.validate(request)?;
        let auth = Authorization::Publisher(signature.clone());
        if let Some(release) = self.existing(request, &auth).await? {
            return Ok(PackagePreflight::Published(Box::new(release)));
        }
        if self.policy.presigned_uploads != Some(PresignedUploads::Enabled) {
            return Err(Error::Conflict("presigned registry uploads are disabled"));
        }
        self.check_authority(&auth, request).await?;
        tokio::time::timeout(
            Duration::from_secs(60),
            self.issue_upload(request, &auth.origin()),
        )
        .await
        .map_err(|e| Error::Dependency(e.into()))?
        .map(PackagePreflight::Upload)
        .map_err(Error::Dependency)
    }

    async fn check_authority(
        &self,
        auth: &Authorization,
        request: &PackageUploadRequest,
    ) -> Result<(), Error> {
        bounded(async {
            let mut c = self.client.connection().await?;
            auth.verify(&mut c, &request.evaluator, &request.archive_blake3)
                .await?;
            c.finish().await
        })
        .await
    }

    async fn issue_upload(
        &self,
        request: &PackageUploadRequest,
        origin: &Origin,
    ) -> anyhow::Result<PackageUpload> {
        let (attempt, marker) = self.record_attempt(request, origin).await?;
        let expires_at = chrono::DateTime::from_timestamp(marker.upload_expires, 0)
            .ok_or_else(|| anyhow::anyhow!("invalid upload deadline"))?;
        let signed = self
            .storage
            .s3
            .registry_presign(
                &format!("{}package.tar.gz", self.storage.objects(attempt)),
                marker.archive_bytes,
                (expires_at - Utc::now()).to_std()?,
            )
            .await?;
        Ok(PackageUpload {
            attempt,
            expires_at,
            url: signed.uri().into(),
            headers: signed
                .headers()
                .map(|(name, value)| (name.into(), value.into()))
                .collect(),
        })
    }

    async fn record_attempt(
        &self,
        request: &PackageUploadRequest,
        origin: &Origin,
    ) -> anyhow::Result<(UploadAttempt, Marker)> {
        self.record_until(request, origin, PUBLISH_LIFETIME.as_secs(), false)
            .await
    }
    async fn record_until(
        &self,
        request: &PackageUploadRequest,
        origin: &Origin,
        lifetime: u64,
        suite: bool,
    ) -> anyhow::Result<(UploadAttempt, Marker)> {
        let now = Utc::now().timestamp();
        let publish_before = now + lifetime as i64;
        let attempt = self.attempt(publish_before);
        let marker = Marker {
            suite,
            key: self.storage.marker(attempt),
            evaluator: request.evaluator.to_string(),
            publication_id: request.publication_id,
            archive_bytes: request.archive_bytes,
            archive_blake3: request.archive_blake3.clone(),
            origin: origin.clone(),
            tenant: self.client.caller.map(UserContext::tenant_id),
            actor: self.client.caller.map(UserContext::actor_id),
            upload_expires: now + UPLOAD_LIFETIME.as_secs() as i64,
            publish_before,
        };
        self.storage
            .s3
            .registry_put(&marker.key, serde_json::to_vec(&marker)?)
            .await?;
        Ok((attempt, marker))
    }

    /// Verify, store and commit an uploaded package. The durable release can be
    /// recovered with the original preflight request after an uncertain response.
    pub async fn finish_upload(
        &self,
        request: &PackageUploadRequest,
        attempt: UploadAttempt,
        signature: &PublisherSignature,
        cancel: &CancellationToken,
    ) -> Result<PackageRelease, Error> {
        self.validate(request)?;
        if attempt.registry != self.registry {
            return Err(Error::InvalidInput(
                "evaluator upload belongs to another registry",
            ));
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            result = tokio::time::timeout(PUBLISH_BUDGET, Box::pin(self.finish(request, attempt, signature))) => {
                result.map_err(|e| Error::Dependency(e.into()))?
            }
        }
    }

    async fn finish(
        &self,
        request: &PackageUploadRequest,
        attempt: UploadAttempt,
        signature: &PublisherSignature,
    ) -> Result<PackageRelease, Error> {
        let auth = Authorization::Publisher(signature.clone());
        let marker_key = self.storage.marker(attempt);
        let bytes = match self
            .storage
            .s3
            .registry_read(&marker_key, MARKER_LIMIT)
            .await
        {
            Ok(bytes) => bytes,
            Err(error) if missing(&error) => return self.recover(request, &auth).await,
            Err(error) => return Err(Error::Dependency(error)),
        };
        let marker: Marker =
            serde_json::from_slice(&bytes).map_err(|e| Error::Dependency(e.into()))?;
        if marker.suite
            || marker.key != marker_key
            || !marker.matches(request, &auth.origin(), self.client.caller)
        {
            return Err(Error::InvalidInput(
                "evaluator upload does not belong to this request",
            ));
        }
        if Utc::now().timestamp() >= marker.publish_before {
            return self.recover(request, &auth).await;
        }
        if let Some(release) = self.existing(request, &auth).await? {
            return Ok(release);
        }
        let release = self
            .prepare_release(request, attempt, marker.publish_before)
            .await?;
        if !self
            .commit(
                attempt,
                marker.publish_before,
                &release,
                &auth,
                (None, false),
                None,
            )
            .await?
        {
            return self.recover(request, &auth).await;
        }
        self.clear_marker(attempt).await;
        Ok(release)
    }

    async fn clear_marker(&self, attempt: UploadAttempt) {
        if let Err(error) = self
            .storage
            .s3
            .registry_delete(&[self.storage.marker(attempt)])
            .await
        {
            tracing::warn!(attempt = %attempt.id, %error, "published evaluator marker retained for cleanup");
        }
    }

    async fn recover(
        &self,
        request: &PackageUploadRequest,
        auth: &Authorization,
    ) -> Result<PackageRelease, Error> {
        self.existing(request, auth).await?.ok_or(Error::Conflict(
            "evaluator upload expired, was reclaimed, or is unavailable",
        ))
    }

    async fn prepare_release(
        &self,
        request: &PackageUploadRequest,
        attempt: UploadAttempt,
        publish_before: i64,
    ) -> Result<PackageRelease, Error> {
        let runtime = &self.client.runtime;
        let permit = runtime
            .prepare
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::Conflict("evaluator preparation closed"))?;
        let prefix = self.storage.objects(attempt);
        let archive_key = format!("{prefix}package.tar.gz");
        let file = tempfile::tempfile().map_err(|e| Error::Dependency(e.into()))?;
        let output =
            tokio::fs::File::from_std(file.try_clone().map_err(|e| Error::Dependency(e.into()))?);
        let (digest, revision) = self
            .storage
            .s3
            .registry_admit(&archive_key, request.archive_bytes, output)
            .await
            .map_err(|error| {
                if missing(&error) {
                    Error::Conflict("evaluator archive has not been uploaded")
                } else {
                    Error::Dependency(error)
                }
            })?;
        if digest.to_hex().as_str() != request.archive_blake3 {
            return Err(Error::InvalidInput(
                "uploaded evaluator archive digest differs from preflight",
            ));
        }
        let archive = PackageObject {
            revision,
            key: archive_key,
            bytes: request.archive_bytes,
            blake3: request.archive_blake3.clone(),
            media_type: "application/gzip".into(),
        };
        let wasm = runtime.wasm().await.map_err(Error::Dependency)?;
        let limits = runtime.options.package_limits;
        let publication_id = request.publication_id;
        let evaluator = request.evaluator.clone();
        let prepared = tokio::task::spawn_blocking(move || {
            use std::io::Seek;
            let mut file = file;
            file.rewind().map_err(|e| Error::Dependency(e.into()))?;
            let mut verified = evaluator_package::load_archive(file, limits)
                .map_err(|_| Error::InvalidInput("invalid uploaded evaluator archive"))?;
            if verified.summary.publication_id != publication_id
                || verified.input.name != evaluator.name
                || verified.input.version != evaluator.version
            {
                return Err(Error::InvalidInput(
                    "uploaded evaluator differs from preflight",
                ));
            }
            let files = verified.take_served_files();
            let component = wasm
                .prepare_portable(verified.input)
                .map_err(Error::Dependency)?;
            Ok::<_, Error>((component, files, permit))
        })
        .await
        .map_err(|e| Error::Dependency(e.into()))??;
        let (component, files, _permit) = prepared;
        self.store_release(
            request,
            attempt,
            publish_before,
            archive,
            (component, files, 0),
        )
        .await
    }

    async fn record_members(
        &self,
        prefix: &str,
        files: usize,
        companions: usize,
    ) -> Result<(), Error> {
        let inventory = serde_json::to_vec(&Extraction {
            prefix: prefix.to_owned(),
            files,
            companions,
        })
        .map_err(|e| Error::Dependency(e.into()))?;
        self.storage
            .s3
            .registry_put(&format!("{prefix}members.json"), inventory)
            .await
            .map_err(Error::Dependency)?;
        Ok(())
    }

    async fn store_release(
        &self,
        request: &PackageUploadRequest,
        attempt: UploadAttempt,
        publish_before: i64,
        archive: PackageObject,
        (component, files, companions): (Component, evaluator_package::Files, usize),
    ) -> Result<PackageRelease, Error> {
        if !(1..=MAX_WASM_ARTIFACT_BYTES).contains(&(component.wasm_bytes.len() as u64)) {
            return Err(Error::InvalidInput(
                "evaluator Wasm exceeds the cell artifact limit",
            ));
        }
        let prefix = self.storage.objects(attempt);
        Self::check_publication_window(publish_before)?;
        self.record_members(&prefix, files.len(), companions)
            .await?;
        let (evaluator, bytes) = descriptor(attempt.id, &request.evaluator, component);
        let wasm = self
            .write_artifact(
                format!("{prefix}evaluator.wasm"),
                bytes,
                "application/wasm",
                publish_before,
            )
            .await?;
        let mut references = BTreeMap::new();
        for (index, (path, bytes)) in files.into_iter().enumerate() {
            let media_type =
                evaluator_package::assets::asset_media_type(&path).map_err(Error::Dependency)?;
            let reference = self
                .write_artifact(
                    format!("{prefix}files/{index:04}"),
                    bytes,
                    media_type,
                    publish_before,
                )
                .await?;
            references.insert(path, reference);
        }
        Ok(PackageRelease {
            evaluator,
            publication_id: request.publication_id,
            storage_binding: self.storage.binding.clone(),
            archive,
            wasm,
            files: references,
        })
    }

    fn check_publication_window(publish_before: i64) -> Result<(), Error> {
        if Utc::now().timestamp() >= publish_before {
            return Err(Error::Conflict(
                "evaluator upload publication window expired",
            ));
        }
        Ok(())
    }

    async fn write_artifact(
        &self,
        key: String,
        bytes: Vec<u8>,
        media_type: &str,
        publish_before: i64,
    ) -> Result<PackageObject, Error> {
        Self::check_publication_window(publish_before)?;
        let digest = blake3::hash(&bytes);
        let length = bytes.len() as u64;
        let revision = self
            .storage
            .s3
            .registry_artifact(&key, bytes, digest)
            .await
            .map_err(Error::Dependency)?;
        Ok(PackageObject {
            key,
            bytes: length,
            blake3: digest.to_hex().to_string(),
            media_type: media_type.into(),
            revision,
        })
    }

    /// Prove exact length, conditional creation and rejection of extra S3 headers
    /// against the configured endpoint before exposing any uploader credential.
    async fn verify_upload_endpoint(&self) -> anyhow::Result<()> {
        let s3 = &self.storage.s3;
        let lifetime = Duration::from_secs(30);
        let attempt = self.attempt(Utc::now().timestamp() + lifetime.as_secs() as i64);
        let marker = self.storage.marker(attempt);
        let key = format!("{}probe", self.storage.objects(attempt));
        s3.registry_put(&marker, format!("probe:{marker}").into_bytes())
            .await?;
        let signed = s3.registry_presign(&key, 1, lifetime).await?;
        let http = s3.registry_upload_probe_client()?;
        let send = |bytes: &'static [u8], acl: bool| {
            let mut request = http.put(signed.uri());
            for (name, value) in signed.headers() {
                if !name.eq_ignore_ascii_case("content-length") {
                    request = request.header(name, value);
                }
            }
            if acl {
                request = request.header("x-amz-acl", "private");
            }
            request
                .header("content-length", bytes.len())
                .body(bytes)
                .send()
        };
        let oversized = send(b"xx", false)
            .await
            .map_err(reqwest::Error::without_url)?;
        anyhow::ensure!(
            oversized.status().is_client_error(),
            "registry accepted an oversized presigned upload"
        );
        let elevated = send(b"x", true)
            .await
            .map_err(reqwest::Error::without_url)?;
        anyhow::ensure!(
            elevated.status().is_client_error(),
            "registry accepted an unsigned access-control header"
        );
        let created = send(b"x", false)
            .await
            .map_err(reqwest::Error::without_url)?;
        anyhow::ensure!(
            created.status().is_success(),
            "registry rejected a valid presigned upload ({})",
            created.status()
        );
        let overwritten = send(b"y", false)
            .await
            .map_err(reqwest::Error::without_url)?;
        anyhow::ensure!(
            overwritten.status().as_u16() == 412,
            "registry lacks conditional presigned writes"
        );
        anyhow::ensure!(
            s3.registry_read(&key, 1).await? == b"x",
            "registry modified a conditional upload"
        );
        let (keys, truncated) = s3
            .registry_list(&self.storage.objects(attempt), None, 2)
            .await?;
        anyhow::ensure!(
            keys == std::slice::from_ref(&key) && !truncated,
            "registry failed to list a completed upload"
        );
        s3.registry_delete(&[key]).await?;
        s3.registry_delete(&[marker]).await
    }
}

fn missing(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<StorageError>()
        .is_some_and(|error| error.kind == ErrorKind::Missing)
}

fn descriptor(id: Uuid, identity: &EvaluatorId, component: Component) -> (Descriptor, Vec<u8>) {
    // Match the microsecond precision of the committed PostgreSQL descriptor.
    let now = chrono::DateTime::from_timestamp_micros(Utc::now().timestamp_micros())
        .expect("current UTC timestamp fits PostgreSQL precision");
    (
        Descriptor {
            id,
            collection_count: 0,
            case_count: 0,
            namespace: identity.namespace.clone(),
            name: component.name,
            version: component.version,
            content_hash: component.wasm_hash,
            wasm_size_bytes: component.wasm_bytes.len() as i64,
            interface_name: component.interface_name,
            interface_version: component.interface_version,
            wit_world: component.wit_world,
            abi_contract_hash: component.abi.contract_hash,
            abi_adapter: component.abi.adapter,
            runtime: component.runtime,
            runtime_version: component.runtime_version,
            runtime_fingerprint: component.runtime_fingerprint,
            description: component.description,
            tags: component.tags,
            metadata: component.metadata,
            state: State::Active,
            state_reason: None,
            created_at: now,
            updated_at: now,
        },
        component.wasm_bytes,
    )
}
