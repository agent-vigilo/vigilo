//! In-memory qualification of full and resumed TLS 1.3 handshakes.
//!
//! A retained server configuration issues tickets across connections. Only the
//! experimental clients in this test module enable resumption on shared TLS.

use std::{
    io,
    time::Duration,
};

use rustls::{
    ClientConnection,
    HandshakeKind,
    ServerConfig,
    client::Tls12Resumption,
    crypto::SupportedKxGroup,
    pki_types::PrivateKeyDer,
};
use tokio::io::{
    AsyncReadExt as _,
    AsyncWriteExt as _,
};
use tokio_rustls::{
    TlsAcceptor,
    TlsConnector,
};

use super::*;

const ROOT: &[u8] = include_bytes!("../../tests/fixtures/broker-tls/test-root.pem");
const CERT: &[u8] = include_bytes!("../../tests/fixtures/broker-tls/server.pem");
const KEY: &[u8] = include_bytes!("../../tests/fixtures/broker-tls/server-key.pem");
const NAME: &str = "broker.invalid";

pub(crate) fn roots() -> RootCertStore {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(ROOT).unwrap())
        .unwrap();
    roots
}

fn ticket_server(group: &'static dyn SupportedKxGroup) -> ServerConfig {
    let mut provider = aws_lc_rs::default_provider();
    provider.kx_groups = vec![group];
    provider
        .cipher_suites
        .retain(|suite| suite.suite() == CipherSuite::TLS13_AES_256_GCM_SHA384);
    let mut config = ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from_pem_slice(CERT).unwrap()],
            PrivateKeyDer::from_pem_slice(KEY).unwrap(),
        )
        .unwrap();
    config.send_tls13_tickets = 2;
    config.max_early_data_size = 64;
    config
}

/// Read application data after the handshake so the client drains issued tickets.
async fn connect(
    config: &Arc<ClientConfig>,
    server: &Arc<ServerConfig>,
    name: ServerName<'static>,
) -> io::Result<(ClientConnection, Option<SignatureScheme>)> {
    let connector = TlsConnector::from(config.clone());
    let acceptor = TlsAcceptor::from(server.clone());
    let (client_io, server_io) = tokio::io::duplex(32 * 1024);
    let (client, peer_kind) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            async {
                let (stream, signature) =
                    observe_handshake(connector.connect(name, client_io)).await;
                let mut stream = stream?;
                assert_eq!(stream.read_u8().await?, 42);
                io::Result::Ok((stream.into_inner().1, signature))
            },
            async {
                let mut stream = acceptor.accept(server_io).await?;
                let kind = stream.get_ref().1.handshake_kind();
                stream.write_u8(42).await?;
                stream.flush().await?;
                io::Result::Ok(kind)
            }
        )
    })
    .await
    .expect("bounded TLS handshake and ticket delivery");
    let (client, signature) = client?;
    assert_eq!(client.handshake_kind(), peer_kind?);
    assert!(!client.is_early_data_accepted());
    Ok((client, signature))
}

fn assert_parameters(client: &ClientConnection, expected: NamedGroup) {
    assert_eq!(client.protocol_version(), Some(ProtocolVersion::TLSv1_3));
    assert_eq!(
        client.negotiated_key_exchange_group().unwrap().name(),
        expected
    );
    assert_eq!(
        client.negotiated_cipher_suite().unwrap().suite(),
        CipherSuite::TLS13_AES_256_GCM_SHA384
    );
}

fn assert_full(client: &ClientConnection) {
    assert!(matches!(
        client.handshake_kind(),
        Some(HandshakeKind::Full | HandshakeKind::FullWithHelloRetryRequest)
    ));
}

/// Two physical connections under one client configuration and a ticket-capable peer.
pub(crate) async fn full_reconnects(
    client: ClientConfig,
    group: &'static dyn SupportedKxGroup,
) -> [Option<SignatureScheme>; 2] {
    assert!(!client.enable_early_data);
    let client = Arc::new(client);
    let server = Arc::new(ticket_server(group));
    let mut signatures = [None; 2];
    for observed in &mut signatures {
        let (tls, signature) = connect(&client, &server, ServerName::try_from(NAME).unwrap())
            .await
            .unwrap();
        assert_full(&tls);
        assert_parameters(&tls, group.name());
        *observed = signature;
    }
    signatures
}

#[tokio::test]
async fn https_policy_disables_resumption_and_reauthenticates_each_new_connection() {
    for (minimum, certificate, group) in [
        (
            Minimum::PostQuantum,
            None,
            aws_lc_rs::kx_group::X25519MLKEM768,
        ),
        (
            Minimum::Classical13,
            Some(ServerCertificate::MlDsa87),
            aws_lc_rs::kx_group::X25519MLKEM768,
        ),
        (Minimum::Cnsa2, None, aws_lc_rs::kx_group::MLKEM1024),
    ] {
        let signatures =
            full_reconnects(client_config(minimum, roots(), certificate).unwrap(), group).await;
        assert_eq!(signatures, [Some(SignatureScheme::ML_DSA_87); 2]);
    }
}

fn with_tickets(mut client: ClientConfig) -> Arc<ClientConfig> {
    assert!(!client.enable_early_data);
    client.resumption =
        Resumption::in_memory_sessions(2).tls12_resumption(Tls12Resumption::Disabled);
    Arc::new(client)
}

#[tokio::test]
async fn tls13_resumption_preserves_fresh_kem_but_has_no_current_server_signature() {
    for (minimum, group, level) in [
        (
            Minimum::PostQuantum,
            aws_lc_rs::kx_group::X25519MLKEM768,
            "post_quantum",
        ),
        (Minimum::Cnsa2, aws_lc_rs::kx_group::MLKEM1024, "cnsa2"),
    ] {
        let client = with_tickets(client_config(minimum, roots(), None).unwrap());
        let server = Arc::new(ticket_server(group));
        let name = ServerName::try_from(NAME).unwrap();
        let (initial, signature) = connect(&client, &server, name.clone()).await.unwrap();
        assert_full(&initial);
        let evidence = Negotiation::from_session(&initial, signature, minimum).unwrap();
        assert_eq!(evidence.level, level);
        assert_eq!(signature, Some(SignatureScheme::ML_DSA_87));

        let (resumed, signature) = connect(&client, &server, name).await.unwrap();
        assert_eq!(resumed.handshake_kind(), Some(HandshakeKind::Resumed));
        assert_parameters(&resumed, group.name());
        assert_eq!(resumed.peer_certificates(), initial.peer_certificates());
        assert_eq!(signature, None);
        assert!(Negotiation::from_session(&resumed, signature, minimum).is_err());
    }
}

#[tokio::test]
async fn resumption_cannot_skip_the_key_exchange_floor_or_a_new_trust_verifier() {
    let minimum = Minimum::PostQuantum;
    let client = with_tickets(client_config(minimum, roots(), None).unwrap());
    let server = Arc::new(ticket_server(aws_lc_rs::kx_group::X25519MLKEM768));
    let name = ServerName::try_from(NAME).unwrap();
    assert_full(&connect(&client, &server, name.clone()).await.unwrap().0);

    let mut classical = ticket_server(aws_lc_rs::kx_group::X25519);
    classical.session_storage = server.session_storage.clone();
    assert!(
        connect(&client, &Arc::new(classical), name.clone())
            .await
            .is_err()
    );

    // Ensure a ticket is available after the failed reconnect.
    assert!(connect(&client, &server, name.clone()).await.is_ok());
    let mut changed = client_config(minimum, load_roots(None).unwrap(), None).unwrap();
    changed.resumption = client.resumption.clone();
    let error = connect(&Arc::new(changed), &server, name)
        .await
        .unwrap_err();
    assert_eq!(
        error
            .get_ref()
            .and_then(|cause| cause.downcast_ref::<rustls::Error>()),
        Some(&rustls::Error::InvalidCertificate(
            rustls::CertificateError::UnknownIssuer
        ))
    );
}
