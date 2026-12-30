//! Attach local cases to a previously admitted official archive. The release
//! keeps its original authority and identity. A separate marked attempt owns
//! only companion bytes. Claim, link and retention commit together.
use super::*;
use crate::evaluator_companions::VerifiedSuite;

impl PackageRegistry {
    async fn attached(&self, id: Uuid) -> Result<bool, Error> {
        bounded(async {
            let mut c = self.client.connection().await?;
            let local: bool = sqlx::query_scalar(
                "SELECT vigilo_official_suite(r.attempt_id) IS NOT NULL
                FROM evaluator_package_releases r JOIN evaluators e ON e.id=r.attempt_id AND e.registry_ref=r.registry_ref
                WHERE r.attempt_id=$1 AND r.official_manifest_digest IS NOT NULL AND r.suite IS NOT NULL
                  AND e.state IN ('active','deprecated','yanked') AND e.publisher_compromised_at IS NULL",
            )
            .bind(id)
            .fetch_one(&mut *c)
            .await?;
            c.finish().await?;
            Ok(local)
        }).await
    }

    pub(super) async fn attach_official(
        &self,
        request: &PackageUploadRequest,
        auth: &Authorization,
        release: &PackageRelease,
        suite: &VerifiedSuite,
    ) -> Result<(), Error> {
        let id = release.evaluator.id;
        if self.attached(id).await? {
            return Ok(());
        }
        let (attempt, deadline) = self
            .resume_suite(request, &auth.origin(), suite, Some(id))
            .await?;
        Self::check_publication_window(deadline)?;
        tokio::time::timeout(
            PUBLISH_BUDGET,
            self.record_members(&self.storage.objects(attempt), 0, suite.members.len()),
        )
        .await
        .map_err(|e| Error::Dependency(e.into()))??;
        self.transfer_suite(attempt, deadline, suite, auth, request)
            .await?;
        let inserted = bounded(async {
            let mut tx = db::Connection::transaction(
                self.client.database.pool().await?,
                self.client.caller,
            ).await?;
            if !self.claim_attempt(&mut tx, attempt, deadline).await? {
                return Ok(false);
            }
            // Re-read under caller policies. Activation locks the release and
            // signing key before accepting pages or scheduling retention.
            let linked = sqlx::query(
                "INSERT INTO evaluator_official_suites(release_id,attempt_id)
                SELECT r.attempt_id,$2 FROM evaluator_package_releases r
                JOIN evaluators e ON e.id=r.attempt_id AND e.registry_ref=r.registry_ref
                WHERE r.attempt_id=$1 AND r.suite=$3 AND r.publication_id=$4
                    AND e.state IN ('active','deprecated','yanked') AND e.publisher_compromised_at IS NULL
                ON CONFLICT DO NOTHING",
            )
            .bind(id)
            .bind(attempt.id)
            .bind(Json(&suite.summary))
            .bind(request.publication_id.to_string())
            .execute(&mut *tx)
            .await?;
            if linked.rows_affected() != 1 {
                return Ok(false);
            }
            tx.finish().await?;
            Ok(true)
        }).await?;
        if inserted {
            self.clear_marker(attempt).await;
        } else if !self.attached(id).await? {
            return Err(Error::Conflict("official suite unavailable"));
        }
        Ok(())
    }
}
