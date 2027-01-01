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
pub(in crate::operations::evaluators) struct Receipt {
    pub registry: Uuid,
    pub attempt_id: Uuid,
    pub stage: Option<Uuid>,
    pub registry_ref: String,
    pub publication_id: String,
    pub binding: String,
    pub archive: Json<PackageObject>,
    pub evidence: Json<PublicationEvidence>,
    pub(super) cases: Option<Json<super::Commitments>>,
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

pub(in crate::operations::evaluators) async fn receipts(
    client: &EvaluatorClient,
    ids: &[Uuid],
) -> anyhow::Result<Vec<Receipt>> {
    Ok(bounded(async {
        let mut conn = client.connection().await?;
        let rows = sqlx::query_as::<_, Receipt>(
            "SELECT s.id AS registry, r.attempt_id,r.registry_ref,r.publication_id,
                 CASE WHEN r.suite IS NOT NULL THEN vigilo_suite_stage(r.attempt_id,r.official_manifest_digest IS NOT NULL) END AS stage,
                 r.descriptor->>'storage_binding' AS binding,r.descriptor->'archive' AS archive,
                 r.descriptor->'publication_evidence' AS evidence,CASE WHEN r.suite IS NOT NULL THEN jsonb_build_object(
                     'inventory_bytes',r.suite->'inventory_bytes','inventory_blake3',r.suite->'inventory_blake3',
                     'root_bytes',r.suite->'root_bytes','root_blake3',r.suite->'root_blake3') END AS cases,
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
pub(in crate::operations::evaluators) async fn proofs(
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

/// Page across the whole export so many small suites share a query. The
/// caller consumes suites in UUID order, independent of output ordinals.
#[derive(Default)]
pub(super) struct Pages {
    ids: Vec<Uuid>,
    releases: Vec<Uuid>,
    cursor: (Uuid, i32),
    buffered: std::collections::VecDeque<Page>,
    exhausted: bool,
    consumed: i64,
}

type Page = (Uuid, i32, Json<Vec<PackageObject>>);
const BATCH: usize = 32;

impl Pages {
    pub(super) fn new(rows: &[Receipt]) -> Self {
        Self {
            ids: rows.iter().filter_map(|r| r.stage).collect(),
            releases: rows
                .iter()
                .filter(|r| r.stage.is_some())
                .map(|r| r.attempt_id)
                .collect(),
            cursor: (Uuid::nil(), -1),
            ..Default::default()
        }
    }

    pub(super) async fn next(
        &mut self,
        client: &EvaluatorClient,
        id: Uuid,
        page: usize,
    ) -> anyhow::Result<Vec<PackageObject>> {
        if self.buffered.is_empty() && !self.exhausted {
            let batch = bounded(async {
                let mut c = client.connection().await?;
                let rows = sqlx::query_as::<_, Page>(
                    "SELECT p.attempt_id,p.page,p.items FROM evaluator_suite_pages p
                     JOIN unnest($1::uuid[],$5::uuid[]) AS a(stage,release_id) ON a.stage=p.attempt_id
                     JOIN evaluator_package_releases r ON r.attempt_id=a.release_id
                     JOIN evaluators e ON e.id=r.attempt_id AND e.registry_ref=r.registry_ref
                     WHERE p.kind='objects' AND p.attempt_id=ANY($1)
                       AND (p.attempt_id,p.page)>($2,$3)
                       AND e.state IN ('active','deprecated','yanked') AND e.publisher_compromised_at IS NULL
                     ORDER BY p.attempt_id,p.page LIMIT $4",
                )
                .bind(&self.ids)
                .bind(self.cursor.0)
                .bind(self.cursor.1)
                .bind(BATCH as i64)
                .bind(&self.releases)
                .fetch_all(&mut *c)
                .await?;
                c.finish().await?;
                Ok(rows)
            })
            .await?;
            self.exhausted = batch.len() < BATCH;
            if let Some((id, n, _)) = batch.last() {
                self.cursor = (*id, *n);
            }
            self.buffered = batch.into();
        }
        let (attempt, n, Json(items)) = self
            .buffered
            .pop_front()
            .context("missing companion receipt page")?;
        ensure!(
            attempt == id && n == page as i32,
            "misordered companion receipt page"
        );
        self.consumed += 1;
        Ok(items)
    }

    pub(super) async fn finish(self, client: &EvaluatorClient) -> anyhow::Result<()> {
        if self.ids.is_empty() {
            return Ok(());
        }
        ensure!(self.buffered.is_empty(), "surplus companion receipts");
        // Committed pages are immutable. A complete walk must still see
        // exactly this many pages, including when the last batch was full.
        bounded(async {
            let mut c = client.connection().await?;
            let n: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM evaluator_suite_pages
                 WHERE kind='objects' AND attempt_id=ANY($1)",
            )
            .bind(&self.ids)
            .fetch_one(&mut *c)
            .await?;
            c.finish().await?;
            ensure!(
                n == self.consumed,
                "companion access or receipt count changed"
            );
            Ok(())
        })
        .await?;
        Ok(())
    }
}
