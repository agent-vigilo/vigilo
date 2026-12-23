//! Owner configuration kept separate from durable references and case policy.
//!
//! A binding hash pins the alias's physical namespace for an upload. Credential
//! variable names may rotate without changing identity; endpoint/bucket/prefix
//! changes fail closed rather than silently redirecting recorded references.
use anyhow::{
    Result,
    ensure,
};
static RESOURCES: std::sync::OnceLock<std::sync::Arc<Resources>> = std::sync::OnceLock::new();
use serde::{
    Deserialize,
    Serialize,
};
use tokio_util::sync::CancellationToken;

use super::{
    Budget,
    Resources,
    s3::{
        S3Config,
        S3Storage,
        S3Transport,
        default_tls_minimum,
    },
};
use crate::{
    contracts::case_storage::{
        FormatLimits,
        ObjectRef,
        StorageFormat,
    },
    tls::{
        Minimum,
        ServerCertificate,
    },
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CredentialVariables {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
}
#[derive(Clone, Deserialize)]
#[serde(tag = "adapter", rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) enum OwnerConfig {
    S3 {
        alias: String,
        bucket: String,
        prefix: String,
        region: String,
        endpoint: Option<String>,
        /// Trusted route for publication and maintenance of this same namespace.
        owner_endpoint_variable: Option<String>,
        /// Optional environment variable for a read route to the same namespace. The canonical
        /// endpoint remains the binding identity; every read verifies its hash.
        read_endpoint_variable: Option<String>,
        response_endpoint_variable: Option<String>,
        #[serde(default)]
        allow_http: bool,
        #[serde(default)]
        path_style: bool,
        tls_minimum: Option<Minimum>,
        tls_ca_file: Option<std::path::PathBuf>,
        server_certificate: Option<ServerCertificate>,
        credential_variables: Option<CredentialVariables>,
        #[serde(skip)]
        read_endpoint_override: Option<String>,
        #[serde(skip)]
        credentials_provider: Option<aws_sdk_s3::config::SharedCredentialsProvider>,
    },
}
impl OwnerConfig {
    /// Injected bindings cannot consult process files, variables or SDK defaults.
    pub(crate) fn validate_injected(&self) -> Result<()> {
        let Self::S3 {
            credential_variables,
            owner_endpoint_variable,
            read_endpoint_variable,
            response_endpoint_variable,
            tls_ca_file,
            ..
        } = self;
        ensure!(
            credential_variables.is_none()
                && owner_endpoint_variable.is_none()
                && read_endpoint_variable.is_none()
                && response_endpoint_variable.is_none(),
            "injected storage cannot use environment bindings"
        );
        ensure!(
            tls_ca_file.is_none(),
            "injected storage cannot load a CA file"
        );
        Ok(())
    }

    pub(crate) fn tls_minimum(&self) -> Minimum {
        let Self::S3 {
            tls_minimum,
            endpoint,
            allow_http,
            server_certificate,
            ..
        } = self;
        let minimum =
            tls_minimum.unwrap_or_else(|| default_tls_minimum(endpoint.as_deref(), *allow_http));
        server_certificate.map_or(minimum, |certificate| certificate.minimum(minimum))
    }

    /// Identify policies that require PQ key exchange or server authentication.
    pub(crate) fn requires_post_quantum_tls(&self) -> bool {
        let Self::S3 {
            server_certificate, ..
        } = self;
        server_certificate.is_some() || self.tls_minimum() >= Minimum::PostQuantum
    }

    /// Apply a deployment floor without weakening a stricter binding.
    pub(crate) fn with_tls_floor(mut self, floor: Option<Minimum>) -> Self {
        let Self::S3 { tls_minimum, .. } = &mut self;
        *tls_minimum = (*tls_minimum).max(floor);
        self
    }
    pub(crate) fn with_credentials(
        mut self,
        provider: aws_sdk_s3::config::SharedCredentialsProvider,
    ) -> Result<Self> {
        self.validate_injected()?;
        let Self::S3 {
            credentials_provider,
            ..
        } = &mut self;
        *credentials_provider = Some(provider);
        Ok(self)
    }
    /// Select an explicit read route without changing the pinned namespace.
    pub(crate) fn with_read_endpoint(mut self, endpoint: String) -> Result<Self> {
        ensure!(
            endpoint.len() <= 64 * 1024,
            "storage read endpoint exceeds 64 KiB"
        );
        let Self::S3 {
            allow_http,
            read_endpoint_override,
            ..
        } = &mut self;
        validate_endpoint(&endpoint, *allow_http)?;
        *read_endpoint_override = Some(endpoint);
        Ok(self)
    }
    /// Reads a bounded owner configuration. Secrets remain environment references.
    pub fn load(path: &std::path::Path) -> Result<Self> {
        use std::io::Read;
        ensure!(
            std::fs::metadata(path)?.is_file(),
            "storage config must be a regular file"
        );
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(64 * 1024 + 1)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 64 * 1024, "storage config exceeds 64 KiB");
        Ok(toml::from_str(std::str::from_utf8(&bytes)?)?)
    }
    pub fn alias(&self) -> &str {
        match self {
            Self::S3 { alias, .. } => alias,
        }
    }
    pub fn binding_hash(&self) -> Result<String> {
        #[derive(Serialize)]
        struct Binding<'a> {
            // This serialized key is part of existing storage identities.
            provider: &'a str,
            alias: &'a str,
            bucket: &'a str,
            prefix: &'a str,
            region: &'a str,
            endpoint: &'a Option<String>,
            path_style: bool,
        }
        match self {
            Self::S3 {
                alias,
                bucket,
                prefix,
                region,
                endpoint,
                path_style,
                ..
            } => Ok(blake3::hash(&serde_json::to_vec(&Binding {
                provider: "s3",
                alias,
                bucket,
                prefix,
                region,
                endpoint,
                path_style: *path_style,
            })?)
            .to_hex()
            .to_string()),
        }
    }
    pub fn validate(&self, limits: &FormatLimits) -> Result<()> {
        limits.validate()?;
        match self {
            Self::S3 {
                alias,
                bucket,
                prefix,
                region,
                endpoint,
                owner_endpoint_variable,
                read_endpoint_variable,
                response_endpoint_variable,
                allow_http,
                ..
            } => {
                ObjectRef::for_bytes(
                    alias.clone(),
                    format!("{prefix}/probe"),
                    StorageFormat::DatasetManifest,
                    b"probe-a",
                    limits,
                )?;
                ensure!(
                    prefix.len() <= 256
                        && !bucket.is_empty()
                        && bucket.len() <= 63
                        && bucket.bytes().all(|c| c.is_ascii_lowercase()
                            || c.is_ascii_digit()
                            || b".-".contains(&c)),
                    "invalid storage namespace"
                );
                ensure!(
                    !region.is_empty()
                        && region.len() <= 128
                        && region
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || c == b'-'),
                    "invalid storage region"
                );
                for variable in owner_endpoint_variable
                    .iter()
                    .chain(read_endpoint_variable)
                    .chain(response_endpoint_variable)
                {
                    ensure!(
                        !variable.is_empty()
                            && variable.len() <= 128
                            && variable
                                .bytes()
                                .all(|c| c.is_ascii_alphanumeric() || c == b'_'),
                        "invalid storage endpoint variable"
                    );
                }
                if let Some(endpoint) = endpoint {
                    validate_endpoint(endpoint, *allow_http && self.tls_minimum().allows_http())?;
                }
            }
        }
        Ok(())
    }
    /// Never send response bytes to a route authorized only for input reads.
    pub(crate) fn response_route(mut self) -> Self {
        let Self::S3 {
            read_endpoint_variable,
            read_endpoint_override,
            response_endpoint_variable,
            ..
        } = &mut self;
        *read_endpoint_override = None;
        *read_endpoint_variable = response_endpoint_variable.take();
        self
    }
    /// Connects to an admitted namespace without issuing write probes.
    pub async fn reader(
        &self,
        limits: FormatLimits,
        budget: Budget,
        cancel: &CancellationToken,
    ) -> Result<Box<dyn super::BlobStorage>> {
        self.validate(&limits)?;
        let Self::S3 {
            alias,
            bucket,
            prefix,
            region,
            endpoint,
            owner_endpoint_variable: _,
            read_endpoint_variable,
            response_endpoint_variable: _,
            allow_http,
            path_style,
            credential_variables,
            credentials_provider,
            read_endpoint_override,
            tls_minimum,
            tls_ca_file,
            server_certificate,
        } = self;
        let read_endpoint = if let Some(endpoint) = read_endpoint_override {
            Some(endpoint.clone())
        } else {
            endpoint_from_variable(read_endpoint_variable.as_deref())?
        };
        Ok(Box::new(
            S3Storage::reader(
                S3Config {
                    binding: self.binding_hash()?,
                    alias: alias.clone(),
                    probe_key: String::new(),
                    bucket: bucket.clone(),
                    prefix: prefix.clone(),
                    region: region.clone(),
                    endpoint: read_endpoint.or_else(|| endpoint.clone()),
                    allow_http: *allow_http,
                    path_style: *path_style,
                    tls_minimum: *tls_minimum,
                    tls_ca_file: tls_ca_file.clone(),
                    server_certificate: *server_certificate,
                    credentials_provider: credentials_provider.clone(),
                    credential_variables: credential_variables.as_ref().map(|v| {
                        (
                            v.access_key.clone(),
                            v.secret_key.clone(),
                            v.session_token.clone(),
                        )
                    }),
                },
                limits,
                RESOURCES.get_or_init(Resources::standard).clone(),
                budget,
                cancel,
            )
            .await?,
        ))
    }
    /// Operator transfers use the trusted owner route for both directions.
    /// Worker read replicas must never receive a write or attest to a cutover.
    pub(crate) async fn transfer_store(
        &self,
        limits: FormatLimits,
        budget: Budget,
        cancel: &CancellationToken,
    ) -> Result<Box<dyn super::BlobStorage>> {
        self.validate(&limits)?;
        Ok(Box::new(
            S3Storage::reader(
                self.s3_write_config(String::new())?,
                limits,
                RESOURCES.get_or_init(Resources::standard).clone(),
                budget,
                cancel,
            )
            .await?,
        ))
    }

    pub async fn open(
        &self,
        probe_key: String,
        limits: FormatLimits,
        budget: Budget,
        cancel: &CancellationToken,
    ) -> Result<Box<dyn super::BlobStorage>> {
        self.validate(&limits)?;
        Ok(Box::new(
            S3Storage::open(
                self.s3_write_config(probe_key)?,
                limits,
                RESOURCES.get_or_init(Resources::standard).clone(),
                budget,
                cancel,
            )
            .await?,
        ))
    }

    /// Open the owner endpoint without creating an upload probe.
    pub(crate) async fn maintenance_transport(&self) -> Result<S3Transport> {
        self.validate(&FormatLimits::default())?;
        Ok(S3Transport::build(&self.s3_write_config(String::new())?).await?)
    }

    pub(crate) async fn evaluator_registry(&self) -> Result<S3Transport> {
        self.maintenance_transport().await
    }

    pub(crate) async fn evaluator_registry_at(
        &self,
        endpoint: Option<&str>,
    ) -> Result<S3Transport> {
        self.validate(&FormatLimits::default())?;
        let mut config = self.s3_write_config(String::new())?;
        if let Some(endpoint) = endpoint {
            validate_endpoint(endpoint, config.allow_http)?;
            config.endpoint = Some(endpoint.into());
        }
        Ok(S3Transport::build(&config).await?)
    }

    fn s3_write_config(&self, probe_key: String) -> Result<S3Config> {
        Ok(match self {
            Self::S3 {
                alias,
                bucket,
                prefix,
                region,
                endpoint,
                owner_endpoint_variable,
                read_endpoint_variable: _,
                response_endpoint_variable: _,
                allow_http,
                path_style,
                credential_variables,
                credentials_provider,
                read_endpoint_override: _,
                tls_minimum,
                tls_ca_file,
                server_certificate,
            } => S3Config {
                binding: self.binding_hash()?,
                alias: alias.clone(),
                probe_key,
                bucket: bucket.clone(),
                prefix: prefix.clone(),
                region: region.clone(),
                endpoint: match endpoint_from_variable(owner_endpoint_variable.as_deref())? {
                    Some(route) => {
                        validate_endpoint(&route, *allow_http && self.tls_minimum().allows_http())?;
                        Some(route)
                    }
                    None => endpoint.clone(),
                },
                allow_http: *allow_http,
                path_style: *path_style,
                tls_minimum: *tls_minimum,
                tls_ca_file: tls_ca_file.clone(),
                server_certificate: *server_certificate,
                credentials_provider: credentials_provider.clone(),
                credential_variables: credential_variables.as_ref().map(|v| {
                    (
                        v.access_key.clone(),
                        v.secret_key.clone(),
                        v.session_token.clone(),
                    )
                }),
            },
        })
    }
}

/// An absent variable leaves the canonical endpoint in effect. Never fall
/// back after an invalid value or include the value in an error.
fn endpoint_from_variable(name: Option<&str>) -> Result<Option<String>> {
    let Some(name) = name else { return Ok(None) };
    match std::env::var(name) {
        Ok(value) => {
            ensure!(
                !value.is_empty() && value.len() <= 64 * 1024,
                "invalid storage endpoint length"
            );
            Ok(Some(value))
        }
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(_) => anyhow::bail!("invalid storage endpoint variable {name}"),
    }
}

fn validate_endpoint(endpoint: &str, allow_http: bool) -> Result<()> {
    let url = reqwest::Url::parse(endpoint)?;
    ensure!(
        url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.host_str().is_some()
            && (url.scheme() == "https" || (allow_http && url.scheme() == "http")),
        "invalid storage endpoint"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn adapter_key_preserves_storage_binding_identity() {
        let owner: OwnerConfig = toml::from_str(
            "adapter='s3'\nalias='cases'\nbucket='cases'\nprefix='vigilo'\nregion='us-east-1'\nendpoint='http://127.0.0.1:3900'\nallow_http=true\npath_style=true\n",
        )
        .unwrap();
        // Recorded from the original binding hash for these storage settings.
        assert_eq!(
            owner.binding_hash().unwrap(),
            "415ddb69090b5f55bb30ef88c7eda4f6f67b8d8a7784ac9c0b0df9cdf9d4e4e5"
        );
    }
    #[test]
    fn binding_pins_namespace_but_allows_credential_rotation() {
        let text = "adapter='s3'\nalias='cases'\nbucket='cases'\nprefix='vigilo'\nregion='us-east-1'\nendpoint='http://127.0.0.1:3900'\nallow_http=true\npath_style=true\n";
        let a: OwnerConfig = toml::from_str(text).unwrap();
        a.validate(&FormatLimits::default()).unwrap();
        let b: OwnerConfig = toml::from_str(&format!(
            "{text}\nread_endpoint_variable='INTERNAL_READ_ROUTE'\n[credential_variables]\naccess_key='A'\nsecret_key='B'\n"
        ))
        .unwrap();
        assert_eq!(a.binding_hash().unwrap(), b.binding_hash().unwrap());
        let moved: OwnerConfig =
            toml::from_str(&text.replace("prefix='vigilo'", "prefix='elsewhere'")).unwrap();
        assert_ne!(a.binding_hash().unwrap(), moved.binding_hash().unwrap());
        assert!(
            toml::from_str::<OwnerConfig>(&text.replace("adapter='s3'", "adapter='unknown'"))
                .is_err()
        );
    }
    #[test]
    fn only_explicit_owner_routes_can_redirect_publication() -> Result<()> {
        let base = "adapter='s3'\nalias='cases'\nbucket='cases'\nprefix='data'\nregion='us-east-1'\nendpoint='https://storage.example'\n";
        let owner: OwnerConfig = toml::from_str(base)?;
        let read_only = owner
            .clone()
            .with_read_endpoint("https://reader.example".into())?;
        assert_eq!(
            read_only
                .s3_write_config(String::new())?
                .endpoint
                .as_deref(),
            Some("https://storage.example")
        );
        let routed: OwnerConfig = toml::from_str(&format!(
            "{base}owner_endpoint_variable='VIGILO_TEST_UNSET_OWNER_ROUTE'"
        ))?;
        routed.validate(&FormatLimits::default())?;
        assert_eq!(owner.binding_hash()?, routed.binding_hash()?);
        assert_eq!(
            routed.s3_write_config(String::new())?.endpoint.as_deref(),
            Some("https://storage.example")
        );
        assert!(routed.validate_injected().is_err());
        for name in ["", "bad-name"] {
            let invalid: OwnerConfig =
                toml::from_str(&format!("{base}owner_endpoint_variable='{name}'"))?;
            assert!(invalid.validate(&FormatLimits::default()).is_err());
        }
        Ok(())
    }

    #[test]
    fn unsafe_endpoint_and_owner_configuration_is_rejected() {
        for endpoint in [
            "https://user:secret@example.com",
            "https://example.com?secret=x",
            "file:///tmp/store",
            "http://example.com",
        ] {
            let text = format!(
                "adapter='s3'\nalias='cases'\nbucket='cases'\nprefix='vigilo'\nregion='us-east-1'\nendpoint='{endpoint}'\n"
            );
            let owner: OwnerConfig = toml::from_str(&text).unwrap();
            assert!(owner.validate(&FormatLimits::default()).is_err());
        }
    }

    #[test]
    fn storage_floor_controls_transport_without_changing_binding_identity() -> Result<()> {
        let text = "adapter='s3'\nalias='cases'\nbucket='cases'\nprefix='vigilo'\nregion='us-east-1'\nendpoint='http://127.0.0.1:3900'\nallow_http=true";
        let owner: OwnerConfig = toml::from_str(text)?;
        owner.validate(&FormatLimits::default())?;
        assert!(!owner.requires_post_quantum_tls());
        let protected = owner.clone().with_tls_floor(Some(Minimum::PostQuantum));
        assert!(protected.requires_post_quantum_tls());
        assert_eq!(protected.binding_hash()?, owner.binding_hash()?);
        assert!(protected.validate(&FormatLimits::default()).is_err());
        let authenticated: OwnerConfig =
            toml::from_str(&format!("{text}\nserver_certificate='ml-dsa-87'"))?;
        assert_eq!(authenticated.binding_hash()?, owner.binding_hash()?);
        assert_eq!(authenticated.tls_minimum(), Minimum::Classical13);
        assert!(authenticated.requires_post_quantum_tls());
        assert!(authenticated.validate(&FormatLimits::default()).is_err());
        let strict: OwnerConfig = toml::from_str(&format!("{text}\ntls_minimum='cnsa2'"))?;
        let strict = strict.with_tls_floor(Some(Minimum::PostQuantum));
        assert_eq!(strict.tls_minimum(), Minimum::Cnsa2);
        Ok(())
    }
}
