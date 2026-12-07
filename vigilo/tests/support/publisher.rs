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
use sha2::{
    Digest,
    Sha384,
};
use vigilo::operations::evaluators::{
    EvaluatorId,
    PreparedPackage,
    PublisherSignature,
    PublisherTrust,
};

pub struct Signer {
    key: PqdsaKeyPair,
    id: String,
    namespace: String,
}

impl Signer {
    pub async fn register(pool: &sqlx::PgPool, namespace: &str) -> Result<Self> {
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
        let authority = PublisherTrust::new(pool.clone(), namespace)?;
        let registered = authority.register(pem.as_bytes()).await?;
        Ok(Self {
            key,
            id: registered.key_id,
            namespace: namespace.into(),
        })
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
        let proof = self.sign_digest(&id, prepared.archive_sha384())?;
        Ok(prepared.with_signature(proof))
    }

    pub fn sign(&self, id: &EvaluatorId, bytes: &[u8]) -> Result<PublisherSignature> {
        self.sign_digest(id, &Sha384::digest(bytes).into())
    }

    fn sign_digest(&self, id: &EvaluatorId, digest: &[u8; 48]) -> Result<PublisherSignature> {
        let mut signature = [0; 4627];
        let length = self
            .key
            .sign(
                &PublisherSignature::signing_payload(id, digest),
                &mut signature,
            )
            .map_err(|_| anyhow::anyhow!("fixture signing failed"))?;
        Ok(PublisherSignature::new(&self.id, &signature[..length])?)
    }
}
