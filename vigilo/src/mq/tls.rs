//! Broker socket setup and certificate verification for each AMQP session.
//!
//! Each AMQPS connection uses an explicit provider and verifies the host from
//! the broker URI. Reconnects rebuild the same TLS policy from broker config.

use std::{
    io,
    path::Path,
    sync::Arc,
    time::Duration,
};

use anyhow::Context as _;
use async_rs::Runtime;
use lapin::{
    AsyncTcpStream,
    Connection,
    ConnectionProperties,
    Error as LapinError,
    tcp::RustlsConnector,
    uri::{
        AMQPScheme,
        AMQPUri,
    },
};
use rustls::{
    ClientConfig,
    RootCertStore,
    crypto::aws_lc_rs,
    pki_types::{
        CertificateDer,
        pem::PemObject,
    },
    version::TLS13,
};

use super::Config;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// TLS policy for a RabbitMQ connection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum BrokerTlsProfile {
    /// Require post-quantum TLS on AMQPS. An explicit AMQP URI uses plaintext.
    #[default]
    Standard,
    /// Require AMQPS while permitting classical TLS 1.2 and 1.3.
    #[value(name = "classical12")]
    Classical12,
    /// Require TLS 1.3 while permitting classical key exchange.
    #[value(name = "classical13")]
    Classical13,
    /// Require TLS 1.3 and an ML-KEM key exchange.
    PostQuantum,
    /// Require TLS 1.3 with the CNSA 2.0 key exchange, cipher and signature.
    #[value(name = "cnsa2")]
    Cnsa2,
}

impl BrokerTlsProfile {
    pub(crate) fn minimum(self) -> Option<crate::tls::Minimum> {
        use crate::tls::Minimum;
        match self {
            Self::Standard => None,
            Self::Classical12 => Some(Minimum::Classical12),
            Self::Classical13 => Some(Minimum::Classical13),
            Self::PostQuantum => Some(Minimum::PostQuantum),
            Self::Cnsa2 => Some(Minimum::Cnsa2),
        }
    }
}

/// Operator approval for a temporary exception on one configured broker binding.
#[derive(Clone, Debug)]
pub struct BrokerTlsException {
    /// Credential-free AMQPS URL identifying the broker and virtual host.
    pub endpoint: String,
    pub owner: String,
    pub reason: String,
    pub expires_at: chrono::DateTime<chrono::Utc>,
}

impl BrokerTlsException {
    pub(super) fn validate_for(&self, uri: &AMQPUri) -> anyhow::Result<()> {
        let endpoint = reqwest::Url::parse(&self.endpoint)
            .map_err(|_| anyhow::anyhow!("invalid broker TLS exception endpoint"))?;
        anyhow::ensure!(
            endpoint.scheme() == "amqps"
                && endpoint.has_host()
                && endpoint.username().is_empty()
                && endpoint.password().is_none()
                && endpoint.query().is_none()
                && endpoint.fragment().is_none(),
            "broker TLS exception endpoint must be an AMQPS URL without credentials, query, or fragment"
        );
        let approved = parse_uri(endpoint.as_str())?;
        anyhow::ensure!(
            approved
                .authority
                .host
                .eq_ignore_ascii_case(&uri.authority.host)
                && approved.authority.port == uri.authority.port
                && approved.vhost == uri.vhost,
            "broker TLS exception does not match the configured endpoint"
        );
        self.remaining()?;
        Ok(())
    }

    pub(crate) fn remaining(&self) -> anyhow::Result<Duration> {
        anyhow::ensure!(
            !self.owner.trim().is_empty() && !self.reason.trim().is_empty(),
            "an explicit broker TLS exception requires an owner and reason"
        );
        let remaining = (self.expires_at - chrono::Utc::now())
            .to_std()
            .context("broker TLS exception has expired")?;
        anyhow::ensure!(!remaining.is_zero(), "broker TLS exception has expired");
        Ok(remaining)
    }
}

pub(super) fn parse_uri(uri: &str) -> anyhow::Result<AMQPUri> {
    // The parser's error can contain the original URI and its credentials.
    uri.parse()
        .map_err(|_| anyhow::anyhow!("invalid RabbitMQ connection URL"))
}

/// Opens the AMQP session with a deadline covering TCP, TLS and AMQP setup.
pub(super) async fn connect(config: &Config) -> anyhow::Result<Connection> {
    let uri = parse_uri(&config.uri)?;
    let deadline = uri
        .query
        .connection_timeout()
        .unwrap_or(CONNECT_TIMEOUT)
        .min(CONNECT_TIMEOUT);
    let properties = ConnectionProperties::default();
    let connector = if uri.scheme == AMQPScheme::AMQPS {
        let profile = config.tls_profile;
        let ca_file = config.tls_ca_file.clone();
        let certificate = config.server_certificate;
        Some(
            tokio::task::spawn_blocking(move || {
                let roots = load_roots(ca_file.as_deref())?;
                Ok::<_, anyhow::Error>(RustlsConnector::from(client_config(
                    profile,
                    roots,
                    certificate,
                )?))
            })
            .await
            .context("RabbitMQ TLS configuration task failed")??,
        )
    } else {
        None
    };

    let deadline = config
        .tls_exception
        .as_ref()
        .map(BrokerTlsException::remaining)
        .transpose()?
        .map_or(deadline, |remaining| deadline.min(remaining));

    let connection = tokio::time::timeout(deadline, async {
        let Some(connector) = connector else {
            return Connection::connect_uri(uri, properties).await;
        };
        Connection::connector(uri, Runtime::tokio_current(), async move |uri, runtime| {
            let socket = AsyncTcpStream::connect(
                &runtime,
                runtime.to_socket_addrs((uri.authority.host.clone(), uri.authority.port)),
            ).await?;
            let stream = socket.into_rustls(&connector, &uri.authority.host).await?;
            if let AsyncTcpStream::Rustls(stream) = &stream {
                let tls = stream.get_ref().1;
                tracing::debug!(
                    protocol = ?tls.protocol_version(),
                    key_exchange = ?tls.negotiated_key_exchange_group().map(|group| group.name()),
                    cipher = ?tls.negotiated_cipher_suite().map(|suite| suite.suite()),
                    "negotiated RabbitMQ TLS"
                );
            }
            Ok(stream)
        }, properties).await
    })
    .await
    .map_err(|_| {
        LapinError::from(io::Error::new(
            io::ErrorKind::TimedOut,
            "RabbitMQ connection deadline exceeded",
        ))
    })??;
    Ok(connection)
}

/// A supplied CA bundle defines the trust store. Load platform roots otherwise.
fn load_roots(ca_file: Option<&Path>) -> anyhow::Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    if let Some(ca_file) = ca_file {
        for certificate in CertificateDer::pem_file_iter(ca_file)
            .context("could not open RabbitMQ TLS CA bundle")?
        {
            roots
                .add(certificate.context("invalid PEM in RabbitMQ TLS CA bundle")?)
                .context("invalid certificate in RabbitMQ TLS CA bundle")?;
        }
    } else {
        let native = rustls_native_certs::load_native_certs();
        roots.add_parsable_certificates(native.certs);
        if !native.errors.is_empty() {
            tracing::debug!(errors = ?native.errors, "could not load some platform TLS roots");
        }
    }
    anyhow::ensure!(!roots.is_empty(), "RabbitMQ TLS trust store is empty");
    Ok(roots)
}

fn client_config(
    profile: BrokerTlsProfile,
    roots: RootCertStore,
    certificate: Option<crate::tls::ServerCertificate>,
) -> anyhow::Result<ClientConfig> {
    let mut provider = aws_lc_rs::default_provider();
    let versions = match profile {
        BrokerTlsProfile::Classical12 if certificate.is_none() => rustls::DEFAULT_VERSIONS,
        BrokerTlsProfile::Classical12 | BrokerTlsProfile::Classical13 => &[&TLS13],
        BrokerTlsProfile::Standard | BrokerTlsProfile::PostQuantum => {
            provider.kx_groups = vec![
                aws_lc_rs::kx_group::MLKEM1024,
                aws_lc_rs::kx_group::X25519MLKEM768,
            ];
            &[&TLS13]
        }
        BrokerTlsProfile::Cnsa2 => {
            crate::tls::restrict_to_cnsa_algorithms(&mut provider)?;
            &[&TLS13]
        }
    };
    if let Some(certificate) = certificate {
        certificate.restrict(&mut provider)?;
    }
    let mut config = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(versions)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    if certificate.is_some()
        || matches!(
            profile,
            BrokerTlsProfile::Standard | BrokerTlsProfile::PostQuantum | BrokerTlsProfile::Cnsa2
        )
    {
        config.resumption = rustls::client::Resumption::disabled();
    }
    Ok(config)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use rustls::{
        CipherSuite,
        NamedGroup,
        ServerConfig,
        pki_types::{
            PrivateKeyDer,
            ServerName,
        },
    };
    use tokio_rustls::{
        TlsAcceptor,
        TlsConnector,
    };

    use super::*;

    // The certificate and private key are fixtures for in-memory TLS only.
    const SERVER_CERT: &[u8] = include_bytes!("../../tests/fixtures/broker-tls/server.pem");
    const SERVER_KEY: &[u8] = include_bytes!("../../tests/fixtures/broker-tls/server-key.pem");

    #[tokio::test]
    async fn protected_broker_profiles_disable_session_resumption() {
        use crate::tls::{
            ServerCertificate,
            resumption_tests,
        };

        for (profile, certificate, group) in [
            (
                BrokerTlsProfile::Standard,
                None,
                aws_lc_rs::kx_group::X25519MLKEM768,
            ),
            (
                BrokerTlsProfile::PostQuantum,
                None,
                aws_lc_rs::kx_group::X25519MLKEM768,
            ),
            (
                BrokerTlsProfile::Cnsa2,
                None,
                aws_lc_rs::kx_group::MLKEM1024,
            ),
            (
                BrokerTlsProfile::Classical13,
                Some(ServerCertificate::MlDsa87),
                aws_lc_rs::kx_group::X25519MLKEM768,
            ),
        ] {
            let client = client_config(profile, resumption_tests::roots(), certificate).unwrap();
            resumption_tests::full_reconnects(client, group).await;
        }
    }

    #[tokio::test]
    async fn broker_cnsa2_verifies_the_peer_and_requires_standalone_mlkem1024() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/broker-tls/test-root.pem");
        let trusted = || load_roots(Some(&root)).unwrap();
        for (group, profile, name, roots, expected) in [
            (
                aws_lc_rs::kx_group::MLKEM1024,
                BrokerTlsProfile::Cnsa2,
                "broker.invalid",
                trusted(),
                Some(NamedGroup::MLKEM1024),
            ),
            (
                aws_lc_rs::kx_group::X25519MLKEM768,
                BrokerTlsProfile::Standard,
                "broker.invalid",
                trusted(),
                Some(NamedGroup::X25519MLKEM768),
            ),
            (
                aws_lc_rs::kx_group::X25519MLKEM768,
                BrokerTlsProfile::PostQuantum,
                "broker.invalid",
                trusted(),
                Some(NamedGroup::X25519MLKEM768),
            ),
            (
                aws_lc_rs::kx_group::X25519,
                BrokerTlsProfile::Standard,
                "broker.invalid",
                trusted(),
                None,
            ),
            (
                aws_lc_rs::kx_group::X25519,
                BrokerTlsProfile::PostQuantum,
                "broker.invalid",
                trusted(),
                None,
            ),
            (
                aws_lc_rs::kx_group::X25519,
                BrokerTlsProfile::Classical12,
                "broker.invalid",
                trusted(),
                Some(NamedGroup::X25519),
            ),
            (
                aws_lc_rs::kx_group::X25519MLKEM768,
                BrokerTlsProfile::Cnsa2,
                "broker.invalid",
                trusted(),
                None,
            ),
            (
                aws_lc_rs::kx_group::MLKEM1024,
                BrokerTlsProfile::Cnsa2,
                "other.invalid",
                trusted(),
                None,
            ),
            (
                aws_lc_rs::kx_group::MLKEM1024,
                BrokerTlsProfile::Cnsa2,
                "broker.invalid",
                RootCertStore::empty(),
                None,
            ),
        ] {
            let mut provider = aws_lc_rs::default_provider();
            provider.kx_groups = vec![group];
            let acceptor = TlsAcceptor::from(Arc::new(
                ServerConfig::builder_with_provider(Arc::new(provider))
                    .with_protocol_versions(&[&TLS13])
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(
                        vec![CertificateDer::from_pem_slice(SERVER_CERT).unwrap()],
                        PrivateKeyDer::from_pem_slice(SERVER_KEY).unwrap(),
                    )
                    .unwrap(),
            ));
            let connector =
                TlsConnector::from(Arc::new(client_config(profile, roots, None).unwrap()));
            let (client_io, server_io) = tokio::io::duplex(16384);
            let (client, server) = tokio::time::timeout(Duration::from_secs(4), async {
                tokio::join!(
                    connector.connect(ServerName::try_from(name).unwrap(), client_io),
                    acceptor.accept(server_io),
                )
            })
            .await
            .unwrap();
            if let Some(expected) = expected {
                let client = client.unwrap();
                let connection = client.get_ref().1;
                assert_eq!(
                    connection.negotiated_key_exchange_group().unwrap().name(),
                    expected
                );
                if matches!(
                    profile,
                    BrokerTlsProfile::PostQuantum | BrokerTlsProfile::Cnsa2
                ) {
                    assert_eq!(
                        connection.negotiated_cipher_suite().unwrap().suite(),
                        CipherSuite::TLS13_AES_256_GCM_SHA384
                    );
                }
                assert!(server.is_ok());
            } else {
                assert!(client.is_err());
            }
        }
    }

    #[test]
    fn strict_broker_tls_settings_reject_plain_amqp() {
        let plaintext = Config::explicit("amqp://localhost".into(), None);
        let exception = BrokerTlsException {
            endpoint: "amqps://localhost".into(),
            owner: "fixture".into(),
            reason: "TLS 1.2 listener".into(),
            expires_at: chrono::Utc::now() + chrono::TimeDelta::minutes(1),
        };
        assert!(
            plaintext
                .clone()
                .with_tls(
                    BrokerTlsProfile::Standard,
                    None,
                    Some(exception.clone()),
                    None
                )
                .is_err()
        );
        assert!(
            plaintext
                .clone()
                .with_tls(BrokerTlsProfile::Cnsa2, None, None, None)
                .is_err()
        );
        assert!(
            plaintext
                .clone()
                .with_tls(
                    BrokerTlsProfile::Standard,
                    None,
                    None,
                    Some(crate::tls::ServerCertificate::MlDsa87),
                )
                .is_err()
        );
        assert!(
            plaintext
                .with_tls(
                    BrokerTlsProfile::Standard,
                    Some("test.pem".into()),
                    None,
                    None
                )
                .is_err()
        );
        let tls = Config::explicit("amqps://localhost".into(), None);
        for endpoint in [
            "amqps://other.example",
            "amqps://localhost:5672",
            "amqps://localhost/other",
        ] {
            assert!(
                Config::explicit(endpoint.into(), None)
                    .with_tls(
                        BrokerTlsProfile::Classical12,
                        None,
                        Some(exception.clone()),
                        None
                    )
                    .is_err()
            );
        }
        assert!(
            tls.clone()
                .with_tls(BrokerTlsProfile::Classical12, None, None, None)
                .is_err()
        );
        assert!(
            tls.clone()
                .with_tls(BrokerTlsProfile::Classical12, None, Some(exception), None)
                .is_ok()
        );
        assert!(
            tls.with_tls(BrokerTlsProfile::Cnsa2, Some("test.pem".into()), None, None)
                .is_ok()
        );
    }
}
