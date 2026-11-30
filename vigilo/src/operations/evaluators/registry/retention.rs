//! Retire extracted files for permanently removed releases. Release identities
//! and the exact uploaded archives remain durable audit records.

use super::*;

/// Results of one retained-release cleanup pass.
#[derive(Debug, Default)]
pub struct RetirementOutcome {
    pub examined: u16,
    pub live_preparations: u16,
    pub retired_releases: u16,
    pub deleted_keys: u16,
    pub failed_releases: u16,
}

impl RegistryCleanup {
    /// Process an indexed page of removed releases in this storage binding.
    /// Unfinished or uncertain deletions stay eligible for the next retry.
    /// Use the marker limit as the maximum number of releases to examine.
    pub async fn sweep_removed(
        &self,
        limits: CleanupLimits,
        cancel: &CancellationToken,
    ) -> Result<RetirementOutcome, Error> {
        let _admitted = self
            .admission
            .try_lock()
            .map_err(|_| Error::Conflict("evaluator cleanup already running on this handle"))?;
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            result = self.retire_page(limits) => result,
        }
    }

    async fn retire_page(&self, limits: CleanupLimits) -> Result<RetirementOutcome, Error> {
        let (registry, candidates) = self.reserve_retirements(limits.markers).await?;
        let mut outcome = RetirementOutcome {
            examined: candidates.len() as u16,
            ..Default::default()
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
        let mut remaining = limits.deletes;
        let mut retired = Vec::new();
        for (attempt, live) in candidates {
            if live {
                outcome.live_preparations += 1;
                continue;
            }
            if remaining == 0 || tokio::time::Instant::now() >= deadline {
                break;
            }
            let attempt_deadline =
                (tokio::time::Instant::now() + Duration::from_secs(15)).min(deadline);
            match tokio::time::timeout_at(
                attempt_deadline,
                self.retire_objects(registry, attempt, &mut remaining),
            )
            .await
            {
                Ok(Ok((complete, deletes))) => {
                    outcome.deleted_keys += deletes;
                    if complete {
                        retired.push(attempt);
                    }
                }
                result => {
                    outcome.failed_releases += 1;
                    tracing::warn!(%attempt, ?result, "evaluator release retention will retry");
                }
            }
        }
        if !retired.is_empty() {
            self.finish_retirements(&retired).await?;
        }
        outcome.retired_releases = retired.len() as u16;
        Ok(outcome)
    }

    async fn reserve_retirements(&self, limit: u16) -> Result<(Uuid, Vec<(Uuid, bool)>), Error> {
        bounded(async {
            let mut tx = self.database.pool().await?.begin().await?;
            let (_, registry): (String, Uuid) = sqlx::query_as(
                "SELECT set_config('row_security', 'off', true), id FROM evaluator_package_registry WHERE singleton",
            )
            .fetch_one(&mut *tx)
            .await?;
            // Back off pinned, partial and uncertain attempts alike. A page of
            // live preparations cannot hide subsequent releases indefinitely.
            let rows = sqlx::query_as(
                "WITH due AS MATERIALIZED (
                   SELECT attempt_id, next_at FROM evaluator_package_retirements
                    WHERE storage_binding = $1 AND next_at <= statement_timestamp()
                    ORDER BY next_at, attempt_id LIMIT $2 FOR UPDATE SKIP LOCKED
                 ), reserved AS (
                   UPDATE evaluator_package_retirements q
                      SET next_at = clock_timestamp() + interval '5 minutes'
                     FROM due WHERE q.attempt_id = due.attempt_id
                    RETURNING q.attempt_id, due.next_at
                 )
                 SELECT attempt_id, EXISTS (
                     SELECT 1 FROM evaluator_package_preparations p WHERE p.evaluator_id = r.attempt_id
                 ) FROM reserved r ORDER BY next_at, attempt_id",
            )
            .bind(&self.storage.binding)
            .bind(i64::from(limit))
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok((registry, rows))
        })
        .await
    }

    async fn finish_retirements(&self, retired: &[Uuid]) -> Result<(), Error> {
        bounded(async {
            let mut tx = self.database.pool().await?.begin().await?;
            sqlx::query("SET LOCAL row_security = off").execute(&mut *tx).await?;
            sqlx::query(
                "DELETE FROM evaluator_package_retirements WHERE storage_binding = $1 AND attempt_id = ANY($2)",
            )
            .bind(&self.storage.binding)
            .bind(retired)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    async fn retire_objects(
        &self,
        registry: Uuid,
        attempt: Uuid,
        remaining: &mut u16,
    ) -> anyhow::Result<(bool, u16)> {
        let root = self.storage.objects_for(registry, attempt);
        let files = format!("{root}files/");
        let s3 = &self.storage.s3;
        let (mut keys, truncated) = s3.registry_list(&files, None, *remaining).await?;
        anyhow::ensure!(
            keys.iter().all(|key| key.strip_prefix(&files).is_some_and(
                |suffix| suffix.len() >= 4 && suffix.bytes().all(|b| b.is_ascii_digit())
            )),
            "evaluator extraction contains a foreign object"
        );
        let complete = !truncated && keys.len() < usize::from(*remaining);
        if complete {
            keys.push(format!("{root}{}", evaluator_package::WASM));
        }
        let count = keys.len() as u16;
        // Charge the full attempted batch even for partial storage failure.
        *remaining -= count;
        s3.registry_delete(&keys).await?;
        Ok((complete, count))
    }
}
