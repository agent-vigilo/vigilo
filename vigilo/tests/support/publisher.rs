//! Disposable publisher authority for registry integration fixtures.
#![allow(dead_code)]
use anyhow::Result;
use aws_lc_rs::{
    encoding::AsDer,
    signature::{
        KeyPair as _,
        ML_DSA_87_SIGNING,
        PqdsaKeyPair,
    },
};
use base64::{
    Engine as _,
    engine::general_purpose::STANDARD,
};
use vigilo::operations::evaluators::{
    EvaluatorId,
    PreparedPackage,
    PublisherSignature,
    PublisherTrust,
};

pub struct Signer {
    key: PqdsaKeyPair,
    pem: String,
    id: String,
    namespace: String,
}

impl Signer {
    pub fn generate(namespace: &str) -> Result<Self> {
        let key = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING)
            .map_err(|_| anyhow::anyhow!("fixture key generation failed"))?;
        let der = key
            .public_key()
            .as_der()
            .map_err(|_| anyhow::anyhow!("fixture public key encoding failed"))?;
        let pem = format!(
            "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----\n",
            STANDARD.encode(der.as_ref())
        );
        let id = blake3::hash(der.as_ref()).to_string();
        Ok(Self {
            key,
            pem,
            id,
            namespace: namespace.into(),
        })
    }

    pub async fn register(pool: &sqlx::PgPool, namespace: &str) -> Result<Self> {
        let signer = Self::generate(namespace)?;
        let authority = PublisherTrust::new(pool.clone(), namespace)?;
        let registered = authority.register(signer.public_pem()).await?;
        anyhow::ensure!(
            registered.key_id == signer.id,
            "wrong registered fingerprint"
        );
        Ok(signer)
    }

    pub fn public_pem(&self) -> &[u8] {
        self.pem.as_bytes()
    }

    pub fn key_id(&self) -> &str {
        &self.id
    }

    pub fn attach(&self, prepared: PreparedPackage) -> Result<PreparedPackage> {
        let id = EvaluatorId::parse(&format!(
            "{}/{}:{}",
            self.namespace,
            prepared.name(),
            prepared.version()
        ))?;
        let proof = self.sign_digest(&id, prepared.archive_blake3())?;
        Ok(prepared.with_signature(proof))
    }

    pub fn sign(&self, id: &EvaluatorId, bytes: &[u8]) -> Result<PublisherSignature> {
        self.sign_digest(id, blake3::hash(bytes).as_bytes())
    }

    fn sign_digest(&self, id: &EvaluatorId, digest: &[u8; 32]) -> Result<PublisherSignature> {
        Ok(PublisherSignature::new(
            &self.id,
            &self.detached(id, digest)?,
        )?)
    }

    pub fn detached(&self, id: &EvaluatorId, digest: &[u8; 32]) -> Result<Vec<u8>> {
        let mut signature = [0; 4627];
        let length = self
            .key
            .sign(
                &PublisherSignature::signing_payload(id, digest),
                &mut signature,
            )
            .map_err(|_| anyhow::anyhow!("fixture signing failed"))?;
        Ok(signature[..length].to_vec())
    }
}
