//! Scoped reads for transfer. Only visible, runnable releases can provide
//! receipts. Group official proof bodies independently of the archive batch.
use anyhow::{
    Context,
    ensure,
};
use sqlx::types::Json;
use uuid::Uuid;

use super::super::{
    EvaluatorClient,
    PackageObject,
    PublicationEvidence,
    SignedOfficialManifest,
    bounded,
};

#[derive(sqlx::FromRow)]
pub(super) struct Receipt {
    pub registry: Uuid,
    pub attempt_id: Uuid,
    pub registry_ref: String,
    pub publication_id: String,
    pub binding: String,
    pub archive: Json<PackageObject>,
    pub evidence: Json<PublicationEvidence>,
    pub has_cases: bool,
    publisher_key_id: Option<String>,
    signer: Option<Vec<u8>>,
    official_manifest_digest: Option<String>,
    official_signer_id: Option<String>,
}

impl Receipt {
    pub fn verify_origin(&self) -> anyhow::Result<()> {
        match &self.evidence.0 {
            PublicationEvidence::Publisher { key_id, .. } => {
                ensure!(
                    self.publisher_key_id.as_ref() == Some(key_id)
                        && self.official_manifest_digest.is_none()
                        && self.official_signer_id.is_none(),
                    "publisher attribution differs"
                );
                self.evidence.verify_retained_publisher(
                    &self.registry_ref,
                    crate::contracts::evaluator_publication::digest(&self.archive.blake3)?,
                    self.signer.as_deref().context("missing publisher key")?,
                )?;
            }
            PublicationEvidence::Official {
                signer_id,
                manifest_digest,
                archive_blake3,
            } => {
                ensure!(
                    self.publisher_key_id.is_none()
                        && self.official_manifest_digest.as_ref() == Some(manifest_digest)
                        && self.official_signer_id.as_ref() == Some(signer_id)
                        && *archive_blake3 == self.archive.blake3,
                    "official attribution differs"
                );
            }
        }
        Ok(())
    }
}

pub(super) async fn receipts(
    client: &EvaluatorClient,
    ids: &[Uuid],
) -> anyhow::Result<Vec<Receipt>> {
    Ok(bounded(async {
        let mut conn = client.connection().await?;
        let rows = sqlx::query_as::<_, Receipt>(
            "SELECT s.id AS registry, r.attempt_id,r.registry_ref,r.publication_id,
                 r.descriptor->>'storage_binding' AS binding,r.descriptor->'archive' AS archive,
                 r.descriptor->'publication_evidence' AS evidence,r.suite IS NOT NULL AS has_cases,
                 r.publisher_key_id,vigilo_evaluator_signer_der(r.publisher_key_id) AS signer,
                 r.official_manifest_digest,r.official_signer_id
             FROM unnest($1::uuid[]) WITH ORDINALITY AS requested(id,ord)
             JOIN evaluator_package_releases r ON r.attempt_id=requested.id
             JOIN evaluators e ON e.id=r.attempt_id AND e.registry_ref=r.registry_ref
             CROSS JOIN evaluator_package_registry s
             WHERE s.singleton AND e.state IN ('active','deprecated','yanked')
               AND e.publisher_compromised_at IS NULL
             ORDER BY requested.ord",
        )
        .bind(ids)
        .fetch_all(&mut *conn)
        .await?;
        conn.finish().await?;
        ensure!(rows.len() == ids.len(), "unavailable evaluator archive");
        Ok(rows)
    })
    .await?)
}

/// Each ID represents one distinct (manifest, signer) pair. Never materialize
/// the full worst-case 256 * 4 MiB of proof bytes.
pub(super) async fn proofs(
    client: &EvaluatorClient,
    ids: &[Uuid],
) -> anyhow::Result<Vec<SignedOfficialManifest>> {
    Ok(bounded(async {
        let mut conn = client.connection().await?;
        let rows = sqlx::query_as::<_, (Vec<u8>, Vec<u8>)>(
            "SELECT m.manifest,p.signature
             FROM unnest($1::uuid[]) WITH ORDINALITY AS requested(id,ord)
             JOIN evaluator_package_releases r ON r.attempt_id=requested.id
             JOIN evaluators e ON e.id=r.attempt_id AND e.registry_ref=r.registry_ref
             JOIN evaluator_official_manifests m ON m.digest=r.official_manifest_digest
             JOIN evaluator_official_proofs p ON p.manifest_digest=m.digest AND p.signer_id=r.official_signer_id
             WHERE e.state IN ('active','deprecated','yanked') AND e.publisher_compromised_at IS NULL
             ORDER BY requested.ord",
        )
        .bind(ids)
        .fetch_all(&mut *conn)
        .await?;
        conn.finish().await?;
        ensure!(rows.len() == ids.len(), "unavailable official proof");
        Ok(rows
            .into_iter()
            .map(|(manifest, signature)| SignedOfficialManifest { manifest, signature })
            .collect())
    })
    .await?)
}

/// A long copy must not expose a release withdrawn during transfer.
pub(super) async fn recheck(client: &EvaluatorClient, ids: &[Uuid]) -> anyhow::Result<()> {
    bounded(async {
        let mut conn = client.connection().await?;
        let n: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM evaluator_package_releases r
              JOIN evaluators e ON e.id=r.attempt_id AND e.registry_ref=r.registry_ref
              WHERE r.attempt_id=ANY($1) AND e.state IN ('active','deprecated','yanked')
                AND e.publisher_compromised_at IS NULL",
        )
        .bind(ids)
        .fetch_one(&mut *conn)
        .await?;
        conn.finish().await?;
        ensure!(
            n == ids.len() as i64,
            "evaluator access changed during export"
        );
        Ok(())
    })
    .await?;
    Ok(())
}
