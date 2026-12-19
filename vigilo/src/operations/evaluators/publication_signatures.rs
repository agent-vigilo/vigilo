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
    /// The digest covers the exact compressed archive bytes.
    pub fn signing_payload(evaluator: &EvaluatorId, archive_blake3: &[u8; 32]) -> Vec<u8> {
        format!(
            "vigilo/evaluator-publication/v2\n{evaluator}\n{}\n",
            blake3::Hash::from_bytes(*archive_blake3).to_hex()
        )
        .into_bytes()
    }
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
            digest: blake3::hash(&manifest).to_hex().to_string(),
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
        /// BLAKE3-256 digest of the exact signed manifest bytes.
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
                if blake3::hash(&key).to_hex().as_str() != proof.key_id {
                    return Err(Error::Conflict(
                        "evaluator publisher key ID does not match its public key",
                    )
                    .into());
                }
                let digest = blake3::Hash::from_hex(archive_blake3)?;
                let payload = PublisherSignature::signing_payload(evaluator, digest.as_bytes());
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
                  WHERE r.namespace=$1 AND r.name=$2 AND r.version=$3 AND e.state <> 'removed'",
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
                 WHERE r.namespace=$1 AND r.name=$2 AND r.version=$3 AND e.state <> 'removed'",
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
    use sha2::{
        Digest,
        Sha384,
    };
    use sqlx::PgPool;

    use super::*;
    use crate::operations::evaluators::PublisherTrust;

    #[test]
    fn signing_payload_uses_the_v2_statement_with_lf_terminated_lines() {
        let id = EvaluatorId::parse("acme/score:1.0.0").unwrap();
        let expected = format!(
            "vigilo/evaluator-publication/v2\nacme/score:1.0.0\n{}\n",
            "ab".repeat(32)
        );
        assert_eq!(
            PublisherSignature::signing_payload(&id, &[0xab; 32]),
            expected.as_bytes()
        );
    }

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
        let digest = blake3::hash(b"fixture archive");
        let archive_blake3 = digest.to_hex();
        let mut signature = [0; 4627];
        key.sign(
            &PublisherSignature::signing_payload(&id, digest.as_bytes()),
            &mut signature,
        )
        .unwrap();
        let proof = Authorization::Publisher(
            PublisherSignature::new(&registered.key_id, &signature).unwrap(),
        );
        let mismatched_key_id = "0".repeat(64);
        sqlx::query(
            "INSERT INTO evaluator_publisher_keys (namespace,key_id,public_key_der) VALUES ('acme',$1,$2)",
        )
        .bind(&mismatched_key_id)
        .bind(public.as_ref())
        .execute(&pool)
        .await
        .unwrap();
        let mismatched = Authorization::Publisher(
            PublisherSignature::new(&mismatched_key_id, &signature).unwrap(),
        );

        let mut invalid = pool.begin().await.unwrap();
        assert!(matches!(
            mismatched.verify(&mut invalid, &id, archive_blake3.as_str()).await,
            Err(error) if matches!(error.downcast_ref::<Error>(),
                Some(Error::Conflict("evaluator publisher key ID does not match its public key")))
        ));
        let wrong_archive = blake3::hash(b"altered archive").to_hex();
        assert!(
            proof
                .verify(&mut invalid, &id, wrong_archive.as_str())
                .await
                .is_err()
        );
        assert!(
            proof
                .verify(
                    &mut invalid,
                    &EvaluatorId::parse("acme/score:2.0.0").unwrap(),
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
                    archive_blake3.as_str(),
                )
                .await
                .is_err()
        );
        let legacy_payload = format!(
            "vigilo/evaluator-publication/v1\n{id}\n{:x}\n",
            Sha384::digest(b"fixture archive")
        );
        key.sign(legacy_payload.as_bytes(), &mut signature).unwrap();
        let legacy = Authorization::Publisher(
            PublisherSignature::new(&registered.key_id, &signature).unwrap(),
        );
        assert!(matches!(
            legacy.verify(&mut invalid, &id, archive_blake3.as_str()).await,
            Err(error) if matches!(error.downcast_ref::<Error>(),
                Some(Error::InvalidInput("evaluator publisher signature verification failed")))
        ));
        invalid.rollback().await.unwrap();

        let mut publication = pool.begin().await.unwrap();
        assert!(matches!(
            proof
                .verify(&mut publication, &id, archive_blake3.as_str())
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
                .verify(&mut later_publication, &id, archive_blake3.as_str())
                .await
                .is_err()
        );
    }
}
