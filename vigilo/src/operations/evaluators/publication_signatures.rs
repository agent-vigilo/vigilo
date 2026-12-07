//! Exact archive authentication and provenance for registry publications.
//! Publisher key authorization is locked inside the publication transaction.

use std::sync::Arc;

use aws_lc_rs::signature::{
    ML_DSA_87,
    UnparsedPublicKey,
};
use base64::{
    Engine as _,
    engine::general_purpose::STANDARD,
};
use serde::{
    Deserialize,
    Serialize,
};
use sha2::{
    Digest,
    Sha384,
};

use super::{
    Error,
    EvaluatorClient,
    EvaluatorId,
    bounded,
};

/// Detached ML-DSA-87 signature from a registered namespace publisher.
#[derive(Clone)]
pub struct PublisherSignature {
    key_id: String,
    signature: Vec<u8>,
}

impl PublisherSignature {
    /// Accept a registered key fingerprint and a raw ML-DSA-87 signature.
    pub fn new(key_id: &str, signature: &[u8]) -> Result<Self, Error> {
        super::publisher_trust::validate_id(key_id)?;
        if signature.len() != 4627 {
            return Err(Error::InvalidInput(
                "expected a raw ML-DSA-87 publisher signature",
            ));
        }
        Ok(Self {
            key_id: key_id.into(),
            signature: signature.to_vec(),
        })
    }

    /// Bytes to sign with pure ML-DSA-87 and an empty context.
    pub fn signing_payload(evaluator: &EvaluatorId, archive_sha384: &[u8; 48]) -> Vec<u8> {
        format!(
            "vigilo/evaluator-publication/v1\n{evaluator}\n{}\n",
            digest_hex(archive_sha384)
        )
        .into_bytes()
    }
}

fn digest_hex(digest: &[u8; 48]) -> String {
    use std::fmt::Write as _;
    let mut result = String::with_capacity(96);
    for byte in digest {
        write!(result, "{byte:02x}").expect("write to a string");
    }
    result
}

/// The unmodified official setup manifest and its detached JWS.
#[derive(Debug)]
pub struct SignedOfficialManifest {
    pub manifest: Vec<u8>,
    pub signature: Vec<u8>,
}

pub(crate) struct VerifiedOfficialManifest {
    digest: String,
    signed: SignedOfficialManifest,
}

impl VerifiedOfficialManifest {
    /// Wrap exact manifest bytes after the official verifier accepts their JWS.
    pub(crate) fn verified(manifest: Vec<u8>, signature: Vec<u8>) -> Self {
        Self {
            digest: format!("{:x}", Sha384::digest(&manifest)),
            signed: SignedOfficialManifest {
                manifest,
                signature,
            },
        }
    }
}

#[derive(Clone)]
pub(super) enum Authorization {
    Publisher(PublisherSignature),
    Official(Arc<VerifiedOfficialManifest>, String),
}

/// Durable proof recorded with the evaluator version.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PublicationEvidence {
    Publisher {
        key_id: String,
        /// Standard base64 encoding of the exact signed payload.
        payload: String,
        /// Standard base64 encoding of the raw ML-DSA-87 signature.
        signature: String,
    },
    Official {
        /// SHA-384 digest of the signed manifest.
        manifest_digest: String,
        /// BLAKE3-256 digest of the exact archive from the signed manifest.
        archive_blake3: String,
    },
}

impl Authorization {
    pub(super) async fn verify(
        &self,
        connection: &mut sqlx::PgConnection,
        evaluator: &EvaluatorId,
        archive_sha384: &[u8; 48],
        archive_blake3: &str,
    ) -> anyhow::Result<PublicationEvidence> {
        match self {
            Self::Publisher(proof) => {
                let key: Option<Vec<u8>> =
                    sqlx::query_scalar("SELECT vigilo_lock_evaluator_publisher_key($1,$2)")
                        .bind(evaluator.namespace())
                        .bind(&proof.key_id)
                        .fetch_one(connection)
                        .await?;
                let key = key.ok_or(Error::Conflict(
                    "evaluator publisher key is unknown or revoked",
                ))?;
                let payload = PublisherSignature::signing_payload(evaluator, archive_sha384);
                UnparsedPublicKey::new(&ML_DSA_87, key)
                    .verify(&payload, &proof.signature)
                    .map_err(|_| {
                        Error::InvalidInput("evaluator publisher signature verification failed")
                    })?;
                Ok(PublicationEvidence::Publisher {
                    key_id: proof.key_id.clone(),
                    payload: STANDARD.encode(payload),
                    signature: STANDARD.encode(&proof.signature),
                })
            }
            Self::Official(manifest, expected) => {
                if expected != archive_blake3 || evaluator.namespace() != "vigilo" {
                    return Err(Error::InvalidInput(
                        "official evaluator archive differs from signed manifest",
                    )
                    .into());
                }
                sqlx::query(
                    "INSERT INTO evaluator_official_manifests (digest,manifest,signature)
                             VALUES ($1,$2,$3) ON CONFLICT (digest) DO NOTHING",
                )
                .bind(&manifest.digest)
                .bind(&manifest.signed.manifest)
                .bind(&manifest.signed.signature)
                .execute(connection)
                .await?;
                Ok(PublicationEvidence::Official {
                    manifest_digest: manifest.digest.clone(),
                    archive_blake3: expected.clone(),
                })
            }
        }
    }
}

impl EvaluatorClient {
    /// Read signature evidence through the release's existing visibility policy.
    pub async fn publication_evidence(
        &self,
        id: &EvaluatorId,
    ) -> Result<Option<PublicationEvidence>, Error> {
        bounded(async {
            let mut connection = self.connection().await?;
            let evidence: Option<sqlx::types::Json<PublicationEvidence>> = sqlx::query_scalar(
                "SELECT r.descriptor->'publication_evidence'
                   FROM evaluator_package_releases r JOIN evaluators e ON e.id=r.attempt_id
                  WHERE r.namespace=$1 AND r.name=$2 AND r.version=$3",
            )
            .bind(id.namespace())
            .bind(id.name())
            .bind(id.version())
            .fetch_optional(&mut *connection)
            .await?
            .flatten();
            connection.finish().await?;
            Ok(evidence.map(|v| v.0))
        })
        .await
    }

    /// Retrieve the exact signed manifest through a visible official version.
    pub async fn official_publication_manifest(
        &self,
        id: &EvaluatorId,
    ) -> Result<Option<SignedOfficialManifest>, Error> {
        bounded(async {
            let mut connection = self.connection().await?;
            let manifest: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
                "SELECT m.manifest,m.signature FROM evaluator_package_releases r
                 JOIN evaluators e ON e.id=r.attempt_id
                 JOIN evaluator_official_manifests m ON m.digest=r.official_manifest_digest
                 WHERE r.namespace=$1 AND r.name=$2 AND r.version=$3",
            )
            .bind(id.namespace())
            .bind(id.name())
            .bind(id.version())
            .fetch_optional(&mut *connection)
            .await?;
            connection.finish().await?;
            Ok(
                manifest.map(|(manifest, signature)| SignedOfficialManifest {
                    manifest,
                    signature,
                }),
            )
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use aws_lc_rs::{
        encoding::AsDer,
        signature::{
            KeyPair as _,
            ML_DSA_87_SIGNING,
            PqdsaKeyPair,
        },
    };
    use sqlx::PgPool;

    use super::*;
    use crate::operations::evaluators::PublisherTrust;

    #[sqlx::test(migrations = "./migrations")]
    #[ignore = "requires PostgreSQL"]
    async fn signature_binds_exact_bytes_and_commit_lock_serializes_revocation(pool: PgPool) {
        let key = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
        let public = key.public_key().as_der().unwrap();
        let pem = format!(
            "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----\n",
            STANDARD.encode(public.as_ref())
        );
        let trust = PublisherTrust::new(pool.clone(), "acme").unwrap();
        let registered = trust.register(pem.as_bytes()).await.unwrap();
        let id = EvaluatorId::parse("acme/score:1.0.0").unwrap();
        let digest: [u8; 48] = Sha384::digest(b"fixture archive").into();
        let archive_blake3 = blake3::hash(b"fixture archive").to_hex();
        let mut signature = [0; 4627];
        key.sign(
            &PublisherSignature::signing_payload(&id, &digest),
            &mut signature,
        )
        .unwrap();
        let proof = Authorization::Publisher(
            PublisherSignature::new(&registered.key_id, &signature).unwrap(),
        );

        let mut invalid = pool.begin().await.unwrap();
        assert!(
            proof
                .verify(&mut invalid, &id, &[0; 48], archive_blake3.as_str())
                .await
                .is_err()
        );
        assert!(
            proof
                .verify(
                    &mut invalid,
                    &EvaluatorId::parse("acme/score:2.0.0").unwrap(),
                    &digest,
                    archive_blake3.as_str(),
                )
                .await
                .is_err()
        );
        assert!(
            proof
                .verify(
                    &mut invalid,
                    &EvaluatorId::parse("other/score:1.0.0").unwrap(),
                    &digest,
                    archive_blake3.as_str(),
                )
                .await
                .is_err()
        );
        invalid.rollback().await.unwrap();

        let mut publication = pool.begin().await.unwrap();
        assert!(matches!(
            proof
                .verify(&mut publication, &id, &digest, archive_blake3.as_str())
                .await
                .unwrap(),
            PublicationEvidence::Publisher { .. }
        ));
        let publisher_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *publication)
            .await
            .unwrap();
        let mut revoke = Box::pin(trust.revoke(&registered.key_id));
        let blocked = async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                       WHERE $1 = ANY(pg_blocking_pids(pid)))",
                )
                .bind(publisher_pid)
                .fetch_one(&pool)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            result = &mut revoke => panic!("revocation completed before publication: {result:?}"),
            result = tokio::time::timeout(std::time::Duration::from_secs(5), blocked) => {
                result.expect("observe revocation blocked on publication");
            }
        }
        publication.commit().await.unwrap();
        assert!(revoke.await.unwrap().revoked_at.is_some());

        let mut later_publication = pool.begin().await.unwrap();
        assert!(
            proof
                .verify(
                    &mut later_publication,
                    &id,
                    &digest,
                    archive_blake3.as_str()
                )
                .await
                .is_err()
        );
    }
}
