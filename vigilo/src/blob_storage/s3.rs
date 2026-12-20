//! S3 API transport for AWS S3 and Ceph RGW.
//!
//! SDK signing and credential resolution stay here. Single conditional PUTs
//! stream private files (all supported objects are at most 64 MiB), so there are
//! no multipart IDs to leak or abort. The outer store owns retries, integrity,
//! admission and endpoint capability checks; this transport issues one request.

use aws_sdk_s3::{
    Client,
    config::{
        BehaviorVersion,
        Credentials,
        Region,
        RequestChecksumCalculation,
        ResponseChecksumValidation,
        retry::RetryConfig,
        timeout::TimeoutConfig,
    },
    primitives::{
        ByteStream,
        DateTime,
    },
    types::ObjectLockMode,
};

use super::*;

/// Initial protection is independent of publication lifetime and may only grow.
fn deadline() -> i64 {
    chrono::Utc::now().timestamp() + 7 * 86400
}

#[path = "s3/http.rs"]
mod http;
#[path = "s3/registry.rs"]
mod registry;
#[path = "s3/retention.rs"]
mod retention;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Preserve explicitly configured local HTTP. TLS endpoints use the PQ floor
/// unless their binding selects a policy explicitly.
pub(super) fn default_tls_minimum(endpoint: Option<&str>, allow_http: bool) -> crate::tls::Minimum {
    use crate::tls::Minimum;
    if allow_http
        && endpoint
            .and_then(|value| reqwest::Url::parse(value).ok())
            .is_some_and(|url| url.scheme() == "http")
    {
        Minimum::Classical12
    } else {
        Minimum::PostQuantum
    }
}

/// Logical owner configuration, not part of a persisted object reference.
/// Omit endpoint for AWS; allow HTTP only for a deliberately local endpoint.
/// Credential variable names select a static/session pair; None uses the AWS
/// default credential chain (including workload-role credentials).
pub(crate) struct S3Config {
    pub binding: String,
    pub alias: String,
    /// Unique caller-owned key, recorded before connection for crash cleanup.
    pub probe_key: String,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub allow_http: bool,
    pub path_style: bool,
    pub tls_minimum: Option<crate::tls::Minimum>,
    pub tls_ca_file: Option<std::path::PathBuf>,
    pub server_certificate: Option<crate::tls::ServerCertificate>,
    pub credential_variables: Option<(String, String, Option<String>)>,
    pub credentials_provider: Option<aws_sdk_s3::config::SharedCredentialsProvider>,
}

pub(crate) struct S3Transport {
    binding: String,
    client: Client,
    bucket: String,
    prefix: String,
    tls_policy: Option<crate::tls::ClientPolicy>,
    allow_http: bool,
}
pub(crate) type S3Storage = Store<S3Transport>;
impl S3Storage {
    /// Opens an existing immutable namespace for reads without creating probe
    /// objects. Publication has already checked write capabilities; readers
    /// need version-specific reads and access to retention metadata.
    pub async fn reader(
        config: S3Config,
        limits: FormatLimits,
        resources: Arc<Resources>,
        budget: Budget,
        cancel: &CancellationToken,
    ) -> Result<Self> {
        limits
            .validate()
            .map_err(|_| StorageError::new(ErrorKind::Invalid))?;
        if resources.capacity as usize > limits.staging_spool_bytes {
            return Err(StorageError::new(ErrorKind::Invalid));
        }
        let op = Operation::new(budget, cancel)?;
        let transport = op.wait(S3Transport::build(&config)).await?;
        Ok(Store {
            transport,
            alias: config.alias,
            limits,
            resources,
        })
    }
    /// Resolve credentials within the caller deadline and prove endpoint
    /// capabilities. The caller retains its recorded probe key for crash cleanup.
    pub async fn open(
        config: S3Config,
        limits: FormatLimits,
        resources: Arc<Resources>,
        budget: Budget,
        cancel: &CancellationToken,
    ) -> Result<Self> {
        limits
            .validate()
            .map_err(|_| StorageError::new(ErrorKind::Invalid))?;
        let op = Operation::new(budget, cancel)?;
        let transport = op.wait(S3Transport::build(&config)).await?;
        Store::connect(
            transport,
            config.alias,
            limits,
            resources,
            budget,
            cancel,
            config.probe_key,
        )
        .await
    }
}
impl S3Transport {
    fn version(&self, id: Option<String>, until: i64) -> Result<StorageVersion> {
        let version = StorageVersion {
            binding: self.binding.clone(),
            id: id.unwrap_or_default(),
            mode: ProtectionMode::Governance,
            retain_until: until,
        };
        version
            .validate()
            .map_err(|_| StorageError::new(ErrorKind::MissingGovernanceRetention))?;
        Ok(version)
    }

    fn version_id(&self, version: Option<&StorageVersion>) -> Result<Option<String>> {
        version
            .map(|pin| {
                pin.validate()
                    .map_err(|_| StorageError::new(ErrorKind::Invalid))?;
                if pin.binding != self.binding {
                    return Err(StorageError::new(ErrorKind::Invalid));
                }
                Ok(pin.id.clone())
            })
            .transpose()
    }

    /// Check metadata from the same GET as the bytes. Renewals can extend
    /// retention, but cannot replace the pinned identity or shorten coverage.
    fn observed(
        &self,
        result: &aws_sdk_s3::operation::get_object::GetObjectOutput,
        expected: Option<&StorageVersion>,
    ) -> Result<StorageVersion> {
        if result.delete_marker() == Some(true)
            || result.object_lock_mode() != Some(&ObjectLockMode::Governance)
        {
            return Err(StorageError::new(ErrorKind::MissingGovernanceRetention));
        }
        let actual = self.version(
            result.version_id.clone(),
            result
                .object_lock_retain_until_date()
                .map_or(0, DateTime::secs),
        )?;
        if let Some(pin) = expected
            && (pin.id != actual.id
                || pin.binding != actual.binding
                || actual.retain_until < pin.retain_until)
        {
            return Err(StorageError::new(ErrorKind::Corrupt));
        }
        if !actual.current() {
            return Err(StorageError::new(ErrorKind::MissingGovernanceRetention));
        }
        Ok(expected.cloned().unwrap_or(actual))
    }

    pub(crate) async fn build(config: &S3Config) -> Result<Self> {
        let invalid = || StorageError::new(ErrorKind::Invalid);
        let default_minimum = default_tls_minimum(config.endpoint.as_deref(), config.allow_http);
        let minimum = config.tls_minimum.unwrap_or(default_minimum);
        let certificate = config.server_certificate;
        let minimum = certificate.map_or(minimum, |certificate| certificate.minimum(minimum));
        // Validate the namespace and owner with the same logical-key contract.
        ObjectRef::for_bytes(
            config.alias.clone(),
            format!("{}/probe", config.prefix),
            StorageFormat::DatasetManifest,
            b"x",
            &FormatLimits::default(),
        )
        .map_err(|_| invalid())?;
        if config.bucket.is_empty()
            || config.bucket.len() > 63
            || !config
                .bucket
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b".-".contains(&c))
            || config.region.is_empty()
            || config.region.len() > 128
            || !config
                .region
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        {
            return Err(invalid());
        }
        if let Some(endpoint) = &config.endpoint {
            let url = reqwest::Url::parse(endpoint).map_err(|_| invalid())?;
            let allow_http = config.allow_http && minimum.allows_http();
            if !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
                || url.host_str().is_none()
                || !(url.scheme() == "https" || (allow_http && url.scheme() == "http"))
            {
                return Err(invalid());
            }
        }
        let timeout = TimeoutConfig::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(Duration::from_secs(15))
            .operation_timeout(Duration::from_secs(120))
            .build();
        let mut builder = aws_sdk_s3::config::Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(config.region.clone()));
        let tls_policy = if !default_minimum.allows_http()
            || config.tls_minimum.is_some()
            || config.tls_ca_file.is_some()
            || certificate.is_some()
        {
            let ca_file = config.tls_ca_file.clone();
            let policy = tokio::task::spawn_blocking(move || {
                crate::tls::ClientPolicy::with_server_certificate(
                    minimum,
                    ca_file.as_deref(),
                    certificate,
                )
            })
            .await
            .map_err(|e| StorageError::io(std::io::Error::other(e)))?
            .map_err(|e| StorageError {
                source: Some(std::io::Error::other(e)),
                ..invalid()
            })?;
            builder = builder.http_client(http::client(&policy, config.allow_http));
            Some(policy)
        } else {
            None
        };
        if let Some(provider) = &config.credentials_provider {
            builder = builder.credentials_provider(provider.clone());
        } else if let Some((access, secret, token)) = &config.credential_variables {
            let access = std::env::var(access).map_err(|_| invalid())?;
            let secret = std::env::var(secret).map_err(|_| invalid())?;
            let token = token
                .as_ref()
                .map(std::env::var)
                .transpose()
                .map_err(|_| invalid())?;
            if access.is_empty()
                || secret.is_empty()
                || token.as_ref().is_some_and(String::is_empty)
            {
                return Err(invalid());
            }
            builder = builder.credentials_provider(Credentials::new(
                access,
                secret,
                token,
                None,
                "configured-environment",
            ));
        } else {
            let shared = aws_config::defaults(BehaviorVersion::latest())
                .region(Region::new(config.region.clone()))
                .retry_config(RetryConfig::disabled())
                .timeout_config(timeout.clone())
                .load()
                .await;
            builder =
                builder.credentials_provider(shared.credentials_provider().ok_or_else(invalid)?);
        }
        builder = builder
            .retry_config(RetryConfig::disabled())
            .timeout_config(timeout)
            .force_path_style(config.path_style)
            // Retained PUTs opt in to the required transport checksum. Keep
            // probes and presigned requests free of optional SDK framing.
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .response_checksum_validation(ResponseChecksumValidation::WhenRequired);
        if let Some(endpoint) = &config.endpoint {
            builder = builder.endpoint_url(endpoint);
        }
        Ok(Self {
            client: Client::from_conf(builder.build()),
            binding: config.binding.clone(),
            bucket: config.bucket.clone(),
            prefix: config.prefix.clone(),
            tls_policy,
            allow_http: config.allow_http,
        })
    }

    /// The registry's signed capability probe is a Vigilo-originated request too.
    pub(crate) fn registry_upload_probe_client(&self) -> anyhow::Result<reqwest::Client> {
        let mut builder = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none());
        if let Some(policy) = &self.tls_policy {
            builder = builder
                .https_only(!(self.allow_http && policy.minimum().allows_http()))
                .no_proxy()
                .use_preconfigured_tls((*policy.config()).clone());
        }
        Ok(builder.build()?)
    }
    fn request_config(no_progress: Duration) -> aws_sdk_s3::config::Builder {
        aws_sdk_s3::config::Builder::new()
            .timeout_config(
                TimeoutConfig::builder()
                    .connect_timeout(CONNECT_TIMEOUT)
                    .read_timeout(no_progress)
                    .build(),
            )
            .stalled_stream_protection(
                aws_sdk_s3::config::StalledStreamProtectionConfig::enabled()
                    .grace_period(no_progress)
                    .build(),
            )
    }
    fn key(&self, key: &str) -> Result<String> {
        let key = format!("{}/{}", self.prefix, key);
        if key.len() > 1024 {
            return Err(StorageError::new(ErrorKind::Invalid));
        }
        Ok(key)
    }
}

/// Status and SDK failure class are sufficient for decisions. Never retain an
/// SDK diagnostic that may contain authorization headers or a signed URL.
fn classify<E: std::fmt::Debug>(error: aws_sdk_s3::error::SdkError<E>) -> StorageError {
    let status = error.raw_response().map(|r| r.status().as_u16());
    let kind = match status {
        Some(401 | 403) => ErrorKind::Unauthorized,
        Some(404) => ErrorKind::Missing,
        Some(412) => ErrorKind::Conflict,
        Some(405 | 501) => ErrorKind::Unsupported,
        Some(408 | 409 | 429 | 500 | 502 | 503 | 504) => ErrorKind::Transient,
        None if matches!(
            error,
            aws_sdk_s3::error::SdkError::TimeoutError(_)
                | aws_sdk_s3::error::SdkError::DispatchFailure(_)
                | aws_sdk_s3::error::SdkError::ResponseError(_)
        ) =>
        {
            ErrorKind::Transient
        }
        _ => ErrorKind::Invalid,
    };
    let mut result = StorageError::new(kind);
    result.status = status;
    result
}
#[async_trait]
impl Transport for S3Transport {
    fn validate_read(&self, reference: &ObjectRef) -> Result<()> {
        self.version_id(reference.revision.as_ref())?
            .ok_or_else(|| StorageError::new(ErrorKind::Invalid))?;
        Ok(())
    }
    async fn put(
        &self,
        reference: &ObjectRef,
        path: &Path,
        buffer: usize,
        no_progress: Duration,
    ) -> Result<Option<StorageVersion>> {
        let body = ByteStream::read_from()
            .path(path)
            .buffer_size(buffer)
            .build()
            .await
            .map_err(|_| StorageError::new(ErrorKind::Local))?;
        let until = deadline();
        let probe = reference.key.starts_with("capability-probes/");
        let mut request = self.client.put_object();
        if !probe {
            request = request
                .object_lock_mode(ObjectLockMode::Governance)
                .object_lock_retain_until_date(DateTime::from_secs(until))
                .checksum_algorithm(aws_sdk_s3::types::ChecksumAlgorithm::Crc32);
        }
        let result = request
            .bucket(&self.bucket)
            .key(self.key(&reference.key)?)
            .if_none_match("*")
            .content_length(reference.byte_count as i64)
            .body(body)
            .customize()
            .config_override(Self::request_config(no_progress))
            .send()
            .await
            .map_err(classify)?;
        if probe {
            Ok(None)
        } else {
            self.version(result.version_id, until).map(Some)
        }
    }
    async fn get(&self, reference: &ObjectRef, no_progress: Duration) -> Result<Download> {
        let result = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(self.key(&reference.key)?)
            .set_version_id(self.version_id(reference.revision.as_ref())?)
            .customize()
            .config_override(Self::request_config(no_progress))
            .send()
            .await
            .map_err(classify)?;
        let length = result
            .content_length()
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(|| StorageError::new(ErrorKind::Corrupt))?;
        Ok(Download {
            length,
            revision: if reference.revision.is_none()
                && reference.key.starts_with("capability-probes/")
            {
                None
            } else {
                Some(self.observed(&result, reference.revision.as_ref())?)
            },
            reader: Box::new(result.body.into_async_read()),
        })
    }
    async fn range(
        &self,
        object: &ObjectRef,
        offset: u64,
        length: u64,
        no_progress: Duration,
    ) -> Result<Download> {
        let end = offset
            .checked_add(length)
            .filter(|n| *n <= object.byte_count && length > 0)
            .ok_or_else(|| StorageError::new(ErrorKind::Invalid))?
            - 1;
        let result = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(self.key(&object.key)?)
            .range(format!("bytes={offset}-{end}"))
            .set_version_id(self.version_id(object.revision.as_ref())?)
            .customize()
            .config_override(Self::request_config(no_progress))
            .send()
            .await
            .map_err(classify)?;
        let expected = format!("bytes {offset}-{end}/{}", object.byte_count);
        if result.content_range() != Some(expected.as_str())
            || result.content_length() != Some(length as i64)
        {
            return Err(StorageError::new(ErrorKind::Corrupt));
        }
        Ok(Download {
            length,
            revision: Some(self.observed(&result, object.revision.as_ref())?),
            reader: Box::new(result.body.into_async_read()),
        })
    }
    async fn disposable_version(&self, key: &str) -> Result<String> {
        let key = self.key(key)?;
        let page = self
            .client
            .list_object_versions()
            .bucket(&self.bucket)
            .prefix(&key)
            .max_keys(2)
            .send()
            .await
            .map_err(classify)?;
        let mut versions = page
            .versions()
            .iter()
            .filter(|v| v.key() == Some(key.as_str()));
        let first = versions.next();
        if versions.next().is_some()
            || page
                .delete_markers()
                .iter()
                .any(|v| v.key() == Some(key.as_str()))
        {
            return Err(StorageError::new(ErrorKind::Conflict));
        }
        first
            .ok_or_else(|| StorageError::new(ErrorKind::Missing))?
            .version_id()
            .filter(|id| !id.is_empty() && *id != "null")
            .map(str::to_owned)
            .ok_or_else(|| StorageError::new(ErrorKind::MissingGovernanceRetention))
    }
    async fn delete_object(&self, key: &str, version: &str) -> Result<()> {
        self.client
            .delete_object()
            .version_id(version)
            .bucket(&self.bucket)
            .key(self.key(key)?)
            .send()
            .await
            .map_err(classify)?;
        Ok(())
    }
}
