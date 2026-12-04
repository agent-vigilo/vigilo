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
    /// AMQPS supports TLS 1.2 and 1.3 and prefers hybrid exchange for TLS 1.3.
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
        Some(
            tokio::task::spawn_blocking(move || {
                let roots = load_roots(ca_file.as_deref())?;
                Ok::<_, anyhow::Error>(RustlsConnector::from(client_config(profile, roots)?))
            })
            .await
            .context("RabbitMQ TLS configuration task failed")??,
        )
    } else {
        None
    };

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

fn client_config(profile: BrokerTlsProfile, roots: RootCertStore) -> anyhow::Result<ClientConfig> {
    let mut provider = aws_lc_rs::default_provider();
    let versions = match profile {
        BrokerTlsProfile::Standard | BrokerTlsProfile::Classical12 => rustls::DEFAULT_VERSIONS,
        BrokerTlsProfile::Classical13 => &[&TLS13],
        BrokerTlsProfile::PostQuantum => {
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
    let mut config = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(versions)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    if matches!(
        profile,
        BrokerTlsProfile::PostQuantum | BrokerTlsProfile::Cnsa2
    ) {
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
            let connector = TlsConnector::from(Arc::new(client_config(profile, roots).unwrap()));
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
        assert!(
            plaintext
                .clone()
                .with_tls(BrokerTlsProfile::Cnsa2, None)
                .is_err()
        );
        assert!(
            plaintext
                .with_tls(BrokerTlsProfile::Standard, Some("test.pem".into()))
                .is_err()
        );
        let tls = Config::explicit("amqps://localhost".into(), None);
        assert!(
            tls.with_tls(BrokerTlsProfile::Cnsa2, Some("test.pem".into()))
                .is_ok()
        );
    }
}
