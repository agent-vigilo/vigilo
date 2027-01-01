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
    VerifiedOfficialManifest,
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

    fn verify(
        &self,
        reference: &str,
        archive: blake3::Hash,
        der: &[u8],
    ) -> anyhow::Result<VerifiedPublication> {
        VerifiedPublication::publisher(reference, archive, der, &self.signature, Some(&self.key_id))
    }

    /// Bytes to sign with pure ML-DSA-87 and an empty context.
    /// The digest covers the exact compressed archive bytes.
    pub fn signing_payload(evaluator: &EvaluatorId, archive_blake3: &[u8; 32]) -> Vec<u8> {
        Self::statement(evaluator, archive_blake3)
    }

    fn statement(evaluator: impl std::fmt::Display, archive_blake3: &[u8; 32]) -> Vec<u8> {
        format!(
            "vigilo/evaluator-publication/v2\n{evaluator}\n{}\n",
            blake3::Hash::from_bytes(*archive_blake3).to_hex()
        )
        .into_bytes()
    }
}

/// The unmodified official publication manifest and its detached JWS.
#[derive(Debug)]
pub struct SignedOfficialManifest {
    pub manifest: Vec<u8>,
    pub signature: Vec<u8>,
}

#[derive(Clone)]
pub(super) enum Authorization {
    Publisher(PublisherSignature),
    Official(Arc<VerifiedOfficialManifest>),
}

/// Durable proof recorded with the evaluator version.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PublicationEvidence {
    Publisher {
        key_id: String,
        /// Standard base64 encoding of the exact signed payload.
        payload: String,
        /// Standard base64 encoding of the raw ML-DSA-87 signature.
        signature: String,
    },
    Official {
        /// Fingerprint of the trusted signer of the original version.
        signer_id: String,
        /// BLAKE3-256 digest of the exact signed manifest bytes.
        manifest_digest: String,
        /// BLAKE3-256 digest of the exact archive from the signed manifest.
        archive_blake3: String,
    },
}

impl PublicationEvidence {
    /// Verify both the retained statement bytes and their signature against the
    /// registered public key. The evidence cannot supply a replacement key.
    pub(super) fn verify_retained_publisher(
        &self,
        reference: &str,
        archive: blake3::Hash,
        der: &[u8],
    ) -> anyhow::Result<()> {
        let Self::Publisher {
            key_id,
            payload,
            signature,
        } = self
        else {
            anyhow::bail!("expected publisher evidence");
        };
        anyhow::ensure!(
            payload
                == &STANDARD.encode(PublisherSignature::statement(reference, archive.as_bytes())),
            "publisher statement differs"
        );
        PublisherSignature::new(key_id, &STANDARD.decode(signature)?)?
            .verify(reference, archive, der)?;
        Ok(())
    }
}

/// Authenticated statement for exact archive bytes. This value can only be
/// constructed by checking a signature. Registry ownership, historical priority
/// and lifecycle decisions remain separate from cryptographic verification.
///
/// A signed claim alone cannot identify the logical package.
/// ```compile_fail
/// use vigilo::operations::evaluators::VerifiedPublication;
/// fn pin(proof: &VerifiedPublication) { let _ = proof.id(); }
/// ```
pub struct VerifiedPublication {
    reference: String,
    evidence: PublicationEvidence,
}

impl VerifiedPublication {
    /// Verify a detached v2 statement using a caller-pinned ML-DSA-87 key.
    /// Supply the exact reference from the package and the locally measured
    /// compressed digest. The caller is responsible for establishing key trust.
    pub fn verify_publisher(
        reference: &str,
        archive_blake3: &[u8; 32],
        trusted_public_key_pem: &[u8],
        signature: &[u8],
    ) -> anyhow::Result<Self> {
        let der = super::publisher_trust::public_key(trusted_public_key_pem)?;
        Self::publisher(
            reference,
            blake3::Hash::from_bytes(*archive_blake3),
            &der,
            signature,
            None,
        )
    }

    /// The original signed reference, including the namespace excluded from the ID.
    pub fn signed_reference(&self) -> &str {
        &self.reference
    }

    /// The original proof, suitable for storage alongside the publication.
    pub fn evidence(&self) -> &PublicationEvidence {
        &self.evidence
    }

    fn publisher(
        reference: &str,
        archive: blake3::Hash,
        der: &[u8],
        signature: &[u8],
        expected_key: Option<&str>,
    ) -> anyhow::Result<Self> {
        let signer = blake3::hash(der);
        let key_id = signer.to_hex();
        if expected_key.is_some_and(|key| key != key_id.as_str()) {
            return Err(Error::Conflict(
                "evaluator publisher key ID does not match its public key",
            )
            .into());
        }
        crate::contracts::evaluator_ref::validate_reference(reference)?;
        let payload = PublisherSignature::statement(reference, archive.as_bytes());
        UnparsedPublicKey::new(&ML_DSA_87, der)
            .verify(&payload, signature)
            .map_err(|_| {
                Error::InvalidInput("evaluator publisher signature verification failed")
            })?;
        Ok(Self {
            reference: reference.into(),
            evidence: PublicationEvidence::Publisher {
                key_id: key_id.to_string(),
                payload: STANDARD.encode(payload),
                signature: STANDARD.encode(signature),
            },
        })
    }
}

/// Stable authority for an upload. Randomized signature bytes are excluded.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Origin {
    Publisher(String),
    Official {
        manifest_digest: String,
        signer_id: String,
    },
}

/// Read only through the visible release. A retained signer authenticates
/// retries even after retirement, never a new publication.
#[derive(sqlx::FromRow)]
pub(super) struct RetainedOrigin {
    publisher_key_id: Option<String>,
    signer_der: Option<Vec<u8>>,
    official_manifest_digest: Option<String>,
    official_signer_id: Option<String>,
}

impl Authorization {
    pub(super) fn origin(&self) -> Origin {
        match self {
            Self::Publisher(proof) => Origin::Publisher(proof.key_id.clone()),
            Self::Official(manifest) => Origin::Official {
                manifest_digest: manifest.proof().0.into(),
                signer_id: manifest.signer_id(),
            },
        }
    }

    pub(super) fn verify_replay(
        &self,
        evaluator: &EvaluatorId,
        archive_blake3: &str,
        retained: RetainedOrigin,
    ) -> anyhow::Result<()> {
        let reference = evaluator.to_string();
        let archive = crate::contracts::evaluator_publication::digest(archive_blake3)?;
        let conflict = || Error::Conflict("evaluator version has a different publication origin");
        match self {
            Self::Publisher(proof) => {
                if retained.publisher_key_id.as_ref() != Some(&proof.key_id) {
                    return Err(conflict().into());
                }
                let der = retained.signer_der.ok_or_else(conflict)?;
                proof.verify(&reference, archive, &der)?;
            }
            Self::Official(manifest) => {
                manifest.verify_archive(&reference, archive)?;
                if retained.official_manifest_digest.as_deref() != Some(manifest.proof().0)
                    || retained.official_signer_id != Some(manifest.signer_id())
                {
                    return Err(conflict().into());
                }
            }
        }
        Ok(())
    }

    pub(super) async fn verify(
        &self,
        connection: &mut sqlx::PgConnection,
        evaluator: &EvaluatorId,
        archive_blake3: &str,
    ) -> anyhow::Result<VerifiedPublication> {
        let reference = evaluator.to_string();
        let archive = crate::contracts::evaluator_publication::digest(archive_blake3)?;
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
                proof.verify(&reference, archive, &key)
            }
            Self::Official(manifest) => {
                manifest.verify_archive(&reference, archive)?;
                let (digest, signed) = manifest.proof();
                let signer_id = manifest.signer_id();
                sqlx::query(
                    "WITH body AS (
                        INSERT INTO evaluator_official_manifests (digest,manifest)
                        VALUES ($1,$2) ON CONFLICT (digest) DO NOTHING
                     )
                     INSERT INTO evaluator_official_proofs (manifest_digest,signer_id,signature)
                     VALUES ($1,$4,$3) ON CONFLICT (manifest_digest,signer_id) DO NOTHING",
                )
                .bind(digest)
                .bind(&signed.manifest)
                .bind(&signed.signature)
                .bind(&signer_id)
                .execute(connection)
                .await
                .map_err(super::signing_keys::admission_error)?;
                Ok(VerifiedPublication {
                    reference,
                    evidence: PublicationEvidence::Official {
                        signer_id,
                        manifest_digest: digest.to_owned(),
                        archive_blake3: archive_blake3.into(),
                    },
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
                   FROM evaluator_package_releases r JOIN evaluators e ON e.id=r.attempt_id AND e.registry_ref=r.registry_ref
                  WHERE r.registry_ref=vigilo_evaluator_reference($1,$2,$3) AND e.state <> 'removed'",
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
                "SELECT m.manifest,p.signature FROM evaluator_package_releases r
                 JOIN evaluators e ON e.id=r.attempt_id AND e.registry_ref=r.registry_ref
                 JOIN evaluator_official_manifests m ON m.digest=r.official_manifest_digest
                 JOIN evaluator_official_proofs p ON (p.manifest_digest,p.signer_id) =
                     (r.official_manifest_digest,r.official_signer_id)
                 WHERE r.registry_ref=vigilo_evaluator_reference($1,$2,$3) AND e.state <> 'removed'",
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
    fn verify_retained_publisher_binds_statement_signature_and_archive() {
        let key = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
        let der = key.public_key().as_der().unwrap();
        let reference = "acme/score:1.0.0";
        let hash = blake3::hash(b"body");
        let bytes = PublisherSignature::statement(reference, hash.as_bytes());
        let mut sig = [0u8; 4627];
        key.sign(&bytes, &mut sig).unwrap();
        let evidence = |payload: &[u8], signature: &[u8]| PublicationEvidence::Publisher {
            key_id: blake3::hash(der.as_ref()).to_string(),
            payload: STANDARD.encode(payload),
            signature: STANDARD.encode(signature),
        };
        let proof = evidence(&bytes, &sig);
        proof
            .verify_retained_publisher(reference, hash, der.as_ref())
            .unwrap();
        assert!(
            proof
                .verify_retained_publisher("other/score:1.0.0", hash, der.as_ref())
                .is_err()
        );
        assert!(
            proof
                .verify_retained_publisher(reference, blake3::hash(b"changed"), der.as_ref())
                .is_err()
        );
        assert!(
            evidence(b"changed", &sig)
                .verify_retained_publisher(reference, hash, der.as_ref())
                .is_err()
        );
        sig[0] ^= 1;
        assert!(
            evidence(&bytes, &sig)
                .verify_retained_publisher(reference, hash, der.as_ref())
                .is_err()
        );
    }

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
            "WITH seeded AS (
                 INSERT INTO evaluator_publisher_signers (key_id,public_key_der) VALUES ($1,$2)
                 RETURNING key_id,owner_id
             ) INSERT INTO evaluator_publisher_keys (namespace,key_id,owner_id)
               SELECT 'acme',key_id,owner_id FROM seeded",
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
        let verified = proof
            .verify(&mut publication, &id, archive_blake3.as_str())
            .await
            .unwrap();
        assert!(matches!(
            verified.evidence(),
            PublicationEvidence::Publisher { .. }
        ));
        assert_eq!(verified.signed_reference(), id.to_string());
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
