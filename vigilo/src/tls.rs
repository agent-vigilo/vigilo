//! Outbound TLS policy and negotiation evidence.
//!
//! Each transport owns its trust roots and address policy. This module selects
//! protocols and algorithms with an explicit Rustls provider, and observes the
//! authenticated TLS session without exporting certificates or key material.

#[cfg(test)]
#[path = "tls/resumption_tests.rs"]
pub(crate) mod resumption_tests;

use std::{
    cell::Cell,
    future::Future,
    io,
    path::Path,
    sync::{
        Arc,
        OnceLock,
    },
};

use anyhow::Context as _;
use rustls::{
    CipherSuite,
    ClientConfig,
    CommonState,
    DigitallySignedStruct,
    NamedGroup,
    ProtocolVersion,
    RootCertStore,
    SignatureScheme,
    client::{
        Resumption,
        WebPkiServerVerifier,
        danger::{
            HandshakeSignatureValid,
            ServerCertVerified,
            ServerCertVerifier,
        },
    },
    crypto::{
        CryptoProvider,
        aws_lc_rs,
    },
    pki_types::{
        CertificateDer,
        ServerName,
        UnixTime,
        pem::PemObject,
    },
    version::{
        TLS12,
        TLS13,
    },
};
use serde::Serialize;

/// Minimum security for outbound HTTP traffic. Each HTTPS policy offers
/// stronger allowed algorithms first. Peers select the final combination.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, clap::ValueEnum, serde::Deserialize,
)]
#[serde(rename_all = "kebab-case")]
pub enum Minimum {
    /// Accept modern classical TLS 1.2 and allow explicitly configured HTTP.
    #[value(name = "classical12")]
    Classical12,
    /// Require TLS 1.3, including classical TLS 1.3.
    #[value(name = "classical13")]
    Classical13,
    /// Require a standalone or hybrid ML-KEM key exchange.
    #[default]
    PostQuantum,
    /// Require ML-KEM-1024, ML-DSA-87, and AES-256-GCM with SHA-384.
    #[value(name = "cnsa2")]
    Cnsa2,
}

impl Minimum {
    pub(crate) fn allows_http(self) -> bool {
        self == Self::Classical12
    }
}

/// Optional server authentication requirement independent of key exchange.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
pub enum ServerCertificate {
    /// Require ML-DSA-87 for the handshake signature and certificate path.
    #[serde(rename = "ml-dsa-87")]
    MlDsa87,
}

impl ServerCertificate {
    /// Certificate authentication with ML-DSA requires TLS 1.3.
    pub(crate) fn minimum(self, minimum: Minimum) -> Minimum {
        match self {
            Self::MlDsa87 => minimum.max(Minimum::Classical13),
        }
    }

    pub(crate) fn restrict(self, provider: &mut CryptoProvider) -> anyhow::Result<()> {
        let scheme = match self {
            Self::MlDsa87 => SignatureScheme::ML_DSA_87,
        };
        let algorithms = &mut provider.signature_verification_algorithms;
        let index = algorithms
            .mapping
            .iter()
            .position(|(supported, _)| *supported == scheme)
            .context("TLS provider does not support ML-DSA-87")?;
        algorithms.mapping = &algorithms.mapping[index..=index];
        algorithms.all = algorithms.mapping[0].1;
        Ok(())
    }
}

/// Immutable outbound policy and trust roots configured by the runtime owner.
pub struct ClientPolicy {
    minimum: Minimum,
    config: Arc<ClientConfig>,
}

impl ClientPolicy {
    /// Build a policy using an operator PEM bundle or the public WebPKI roots.
    /// Load it at setup or on a blocking executor when supplying a file path.
    pub fn new(minimum: Minimum, ca_file: Option<&Path>) -> anyhow::Result<Self> {
        Self::with_server_certificate(minimum, ca_file, None)
    }

    /// Build a policy with a separate server authentication requirement.
    pub fn with_server_certificate(
        minimum: Minimum,
        ca_file: Option<&Path>,
        certificate: Option<ServerCertificate>,
    ) -> anyhow::Result<Self> {
        let minimum = certificate.map_or(minimum, |certificate| certificate.minimum(minimum));
        let config = client_config(minimum, load_roots(ca_file)?, certificate)?;
        Ok(Self {
            minimum,
            config: Arc::new(config),
        })
    }

    pub(crate) fn public_default() -> Result<Arc<Self>, &'static str> {
        static POLICY: OnceLock<Result<Arc<ClientPolicy>, &'static str>> = OnceLock::new();
        POLICY
            .get_or_init(|| {
                Self::new(Minimum::default(), None)
                    .map(Arc::new)
                    .map_err(|_| "default outbound TLS policy unavailable")
            })
            .clone()
    }

    pub(crate) fn minimum(&self) -> Minimum {
        self.minimum
    }

    pub(crate) fn config(&self) -> Arc<ClientConfig> {
        self.config.clone()
    }
}

/// Connection evidence safe to include in an invocation diagnostic.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Negotiation {
    level: &'static str,
    version: &'static str,
    key_exchange: &'static str,
    cipher: &'static str,
    server_signature: &'static str,
}

impl Negotiation {
    /// Read the negotiated parameters and classify them under the verifier's policy.
    pub(crate) fn from_session(
        session: &CommonState,
        signature: Option<SignatureScheme>,
        minimum: Minimum,
    ) -> io::Result<Self> {
        let missing = || io::Error::other("missing TLS negotiation details");
        let version = session.protocol_version().ok_or_else(missing)?;
        let group = session
            .negotiated_key_exchange_group()
            .ok_or_else(missing)?
            .name();
        let cipher = session
            .negotiated_cipher_suite()
            .ok_or_else(missing)?
            .suite();
        let signature = signature.ok_or_else(missing)?;
        let level = match (version, group, cipher, signature) {
            (
                ProtocolVersion::TLSv1_3,
                NamedGroup::MLKEM1024,
                CipherSuite::TLS13_AES_256_GCM_SHA384,
                SignatureScheme::ML_DSA_87,
            ) if minimum == Minimum::Cnsa2 => "cnsa2",
            (
                ProtocolVersion::TLSv1_3,
                NamedGroup::MLKEM1024 | NamedGroup::X25519MLKEM768,
                _,
                _,
            ) => "post_quantum",
            (ProtocolVersion::TLSv1_3, _, _, _) => "classical13",
            (ProtocolVersion::TLSv1_2, _, _, _) => "classical12",
            _ => return Err(missing()),
        };
        Ok(Self {
            level,
            version: version.as_str().ok_or_else(missing)?,
            key_exchange: group.as_str().ok_or_else(missing)?,
            cipher: cipher.as_str().ok_or_else(missing)?,
            server_signature: signature.as_str().ok_or_else(missing)?,
        })
    }
}

/// An explicit operator bundle defines trust for the outbound policy.
/// Otherwise use the public WebPKI roots.
fn load_roots(ca_file: Option<&Path>) -> anyhow::Result<RootCertStore> {
    let Some(path) = ca_file else {
        return Ok(RootCertStore::from_iter(
            webpki_roots::TLS_SERVER_ROOTS.iter().cloned(),
        ));
    };
    let mut roots = RootCertStore::empty();
    for certificate in
        CertificateDer::pem_file_iter(path).context("could not open TLS CA bundle")?
    {
        roots
            .add(certificate.context("invalid PEM in TLS CA bundle")?)
            .context("invalid certificate in TLS CA bundle")?;
    }
    anyhow::ensure!(!roots.is_empty(), "TLS CA bundle is empty");
    Ok(roots)
}

/// Build a trust- and hostname-verifying TLS client configuration. Reuse full
/// connections through the HTTP pool. A new connection needs a full handshake
/// to retain exact authentication evidence, so resumption and 0-RTT are off.
fn client_config(
    minimum: Minimum,
    roots: RootCertStore,
    certificate: Option<ServerCertificate>,
) -> anyhow::Result<ClientConfig> {
    let mut provider = aws_lc_rs::default_provider();
    provider.kx_groups = vec![aws_lc_rs::kx_group::MLKEM1024];
    if minimum == Minimum::Cnsa2 {
        restrict_to_cnsa_algorithms(&mut provider)?;
    } else {
        provider.kx_groups.push(aws_lc_rs::kx_group::X25519MLKEM768);
        if minimum < Minimum::PostQuantum {
            provider.kx_groups.extend([
                aws_lc_rs::kx_group::X25519,
                aws_lc_rs::kx_group::SECP256R1,
                aws_lc_rs::kx_group::SECP384R1,
            ]);
        }
        provider.cipher_suites.retain(|suite| {
            suite.tls13().is_some()
                || matches!(
                    suite.suite(),
                    CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
                        | CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
                        | CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256
                        | CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384
                )
        });
        provider
            .cipher_suites
            .sort_by_key(|suite| suite.suite() != CipherSuite::TLS13_AES_256_GCM_SHA384);
        if let Some(certificate) = certificate {
            certificate.restrict(&mut provider)?;
        }
    }
    let versions = if minimum == Minimum::Classical12 {
        &[&TLS13, &TLS12][..]
    } else {
        &[&TLS13][..]
    };
    let provider = Arc::new(provider);
    let verifier =
        WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider.clone()).build()?;
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Verifier(verifier)))
        .with_no_client_auth();
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    config.resumption = Resumption::disabled();
    Ok(config)
}

/// Constrain handshake signatures and certificate chain signatures for strict CNSA.
pub(crate) fn restrict_to_cnsa_algorithms(provider: &mut CryptoProvider) -> anyhow::Result<()> {
    provider.kx_groups = vec![aws_lc_rs::kx_group::MLKEM1024];
    provider
        .cipher_suites
        .retain(|suite| suite.suite() == CipherSuite::TLS13_AES_256_GCM_SHA384);
    ServerCertificate::MlDsa87.restrict(provider)
}

tokio::task_local! {
    static SERVER_SIGNATURE: Cell<Option<SignatureScheme>>;
}

/// Scope the verifier's observation to the future that owns this handshake.
pub(crate) async fn observe_handshake<F: Future>(
    handshake: F,
) -> (F::Output, Option<SignatureScheme>) {
    SERVER_SIGNATURE
        .scope(Cell::new(None), async {
            let result = handshake.await;
            (result, SERVER_SIGNATURE.with(Cell::get))
        })
        .await
}

#[derive(Debug)]
struct Verifier(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        certificate: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        self.0
            .verify_server_cert(certificate, intermediates, name, ocsp, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let verified = self
            .0
            .verify_tls12_signature(message, certificate, signature)?;
        let _ = SERVER_SIGNATURE.try_with(|slot| slot.set(Some(signature.scheme)));
        Ok(verified)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let verified = self
            .0
            .verify_tls13_signature(message, certificate, signature)?;
        let _ = SERVER_SIGNATURE.try_with(|slot| slot.set(Some(signature.scheme)));
        Ok(verified)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        let mut schemes = self.0.supported_verify_schemes();
        schemes.sort_by_key(|scheme| *scheme != SignatureScheme::ML_DSA_87);
        schemes
    }
}
