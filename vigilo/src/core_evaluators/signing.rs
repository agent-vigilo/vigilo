//! Verifies purpose-bound detached JWS signatures on exact official bytes.
//! Trust comes from a bounded list of bundled ML-DSA-87 public keys.

use anyhow::{
    Context as _,
    ensure,
};
use aws_lc_rs::{
    encoding::AsDer as _,
    signature::{
        ML_DSA_87,
        UnparsedPublicKey,
    },
};
use base64::{
    Engine as _,
    engine::general_purpose::URL_SAFE_NO_PAD,
};
use rustls::pki_types::{
    SubjectPublicKeyInfoDer,
    pem::PemObject,
};
use serde::Deserialize;

pub(crate) const MAX_SIGNATURE_BYTES: u64 = 8 * 1024;
pub(super) const SIGNATURE_NAME: &str = "catalog.v3.jws";
pub(super) const MANIFEST_NAME: &str = "catalog.v3.json";
pub(super) const CONTENT_TYPE: &str = "vigilo-evaluator-catalog-v3+json";
const PUBLIC_KEYS: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/vigilo-evaluators-signer.pem"));

/// The consumer chooses the purpose before examining untrusted bytes.
#[derive(Clone, Copy)]
#[cfg_attr(
    not(any(test, feature = "release-verifier", feature = "evaluator-oci-services")),
    expect(dead_code, reason = "pending directory source integration")
)]
pub(super) enum Purpose {
    Catalog,
    Record,
    Directory,
}

impl Purpose {
    fn content_type(self) -> &'static str {
        match self {
            Self::Catalog => CONTENT_TYPE,
            Self::Record => "vigilo-evaluator-record-v1+json",
            Self::Directory => "vigilo-evaluator-directory-v1+json",
        }
    }
}

pub(super) struct Trust(Vec<SubjectPublicKeyInfoDer<'static>>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Signature<'a> {
    protected: &'a str,
    signature: &'a str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Header<'a> {
    alg: &'a str,
    typ: &'a str,
}

impl Trust {
    #[cfg(test)]
    pub(super) fn with_rotation(&self, other: &Self) -> Self {
        Self(self.0.iter().chain(&other.0).cloned().collect())
    }

    pub(super) fn bundled() -> anyhow::Result<Self> {
        Self::from_pem(PUBLIC_KEYS)
    }

    pub(super) fn from_pem(bytes: &[u8]) -> anyhow::Result<Self> {
        ensure!(
            bytes.len() <= 32 * 1024,
            "official evaluator signer file is too large"
        );
        let keys = SubjectPublicKeyInfoDer::pem_slice_iter(bytes)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| anyhow::anyhow!("invalid official evaluator signer PEM: {error}"))?;
        ensure!(
            (1..=8).contains(&keys.len()),
            "expected 1..=8 official evaluator signer public keys; use --skip-evaluators for database-only setup"
        );
        for key in &keys {
            let parsed = aws_lc_rs::signature::ParsedPublicKey::new(&ML_DSA_87, key.as_ref())
                .map_err(|_| anyhow::anyhow!("invalid ML-DSA-87 official evaluator signer"))?;
            let canonical = parsed
                .as_der()
                .map_err(|_| anyhow::anyhow!("invalid official signer DER"))?;
            ensure!(
                canonical.as_ref() == key.as_ref(),
                "noncanonical official signer DER"
            );
        }
        Ok(Self(keys))
    }

    /// Return the fingerprint of the key authenticating these exact bytes.
    /// A later catalog signature alone cannot establish historical ownership.
    pub(super) fn verify(&self, manifest: &[u8], document: &[u8]) -> anyhow::Result<blake3::Hash> {
        self.verify_for(Purpose::Catalog, manifest, document)
    }

    pub(super) fn verify_for(
        &self,
        purpose: Purpose,
        manifest: &[u8],
        document: &[u8],
    ) -> anyhow::Result<blake3::Hash> {
        let max = match purpose {
            Purpose::Directory => 1 << 20,
            Purpose::Catalog | Purpose::Record => super::MAX_CATALOG,
        };
        ensure!(
            (1..=max).contains(&(manifest.len() as u64))
                && (1..=MAX_SIGNATURE_BYTES).contains(&(document.len() as u64)),
            "official proof exceeds limits"
        );
        let signature: Signature<'_> = serde_json::from_slice(document)
            .context("invalid official evaluator signature document")?;
        ensure!(
            signature.protected.len() <= 256,
            "official evaluator signature header is too large"
        );
        let header_bytes = URL_SAFE_NO_PAD.decode(signature.protected).map_err(|_| {
            anyhow::anyhow!("invalid encoding of official evaluator signature header")
        })?;
        let header: Header<'_> = serde_json::from_slice(&header_bytes)?;
        ensure!(
            header.alg == "ML-DSA-87" && header.typ == purpose.content_type(),
            "unexpected official evaluator signature algorithm or type"
        );
        let raw = URL_SAFE_NO_PAD
            .decode(signature.signature)
            .map_err(|_| anyhow::anyhow!("invalid encoding of official evaluator signature"))?;

        let invalid = "official evaluator manifest signature does not match a trusted key";
        ensure!(raw.len() == 4627, "{invalid}");
        let message = signing_input(signature.protected, manifest);
        let signer = self
            .0
            .iter()
            .find(|key| {
                UnparsedPublicKey::new(&ML_DSA_87, key.as_ref())
                    .verify(message.as_bytes(), &raw)
                    .is_ok()
            })
            .context(invalid)?;
        Ok(blake3::hash(signer.as_ref()))
    }
}

fn signing_input(protected: &str, manifest: &[u8]) -> String {
    format!("{protected}.{}", URL_SAFE_NO_PAD.encode(manifest))
}

#[cfg(test)]
pub(super) fn fixture() -> (Trust, impl Fn(&[u8]) -> Vec<u8>) {
    fixture_for(Purpose::Catalog)
}

#[cfg(test)]
pub(super) fn fixture_for(purpose: Purpose) -> (Trust, impl Fn(&[u8]) -> Vec<u8>) {
    use aws_lc_rs::{
        encoding::AsDer,
        signature::{
            KeyPair as _,
            ML_DSA_87_SIGNING,
            PqdsaKeyPair,
        },
    };
    use base64::engine::general_purpose::STANDARD;

    let key = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let der = key.public_key().as_der().unwrap();
    let pem = format!(
        "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----\n",
        STANDARD.encode(der.as_ref()),
    );
    let trust = Trust::from_pem(pem.as_bytes()).unwrap();
    let protected = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&serde_json::json!({"alg":"ML-DSA-87","typ":purpose.content_type()}))
            .unwrap(),
    );
    (trust, move |bytes| {
        let mut signature = vec![0; 4627];
        let length = key
            .sign(signing_input(&protected, bytes).as_bytes(), &mut signature)
            .unwrap();
        signature.truncate(length);
        serde_json::to_vec(&serde_json::json!({
            "protected": protected,
            "signature": URL_SAFE_NO_PAD.encode(signature),
        }))
        .unwrap()
    })
}

#[cfg(test)]
#[test]
fn rejects_changed_bytes_and_untrusted_keys() {
    let (trust, sign) = fixture();
    let bytes = b"{\"test\":true}\n";
    let signature = sign(bytes);
    trust.verify(bytes, &signature).unwrap();
    assert!(trust.verify(&bytes[..bytes.len() - 1], &signature).is_err());
    assert!(fixture().0.verify(bytes, &signature).is_err());
    assert!(trust.verify(bytes, b"{}").is_err());
}

#[cfg(test)]
#[test]
fn identifies_the_matching_official_signer_during_rotation() {
    let (mut trust, first) = fixture();
    let (replacement, second) = fixture();
    let bytes = b"exact signed catalog";
    trust.0.extend(replacement.0);
    for (index, signature) in [first(bytes), second(bytes)].iter().enumerate() {
        assert_eq!(
            trust.verify(bytes, signature).unwrap(),
            blake3::hash(trust.0[index].as_ref())
        );
    }
}

#[cfg(test)]
#[path = "tests/distribution.rs"]
pub(super) mod distribution;
