//! Restartable suite publication. Only verified local input can create a
//! staging record. Checkpoints are immutable and scoped to caller, release,
//! registry and storage. The normal publication claim arbitrates cleanup.
//! No SQL connection is held during file reads or network transfers.
use std::io::{
    Read,
    Write,
};

use futures_util::{
    StreamExt,
    TryStreamExt,
    stream,
};
use tokio::io::AsyncBufReadExt;

use super::*;
use crate::evaluator_companions::VerifiedSuite;

const OBJECT_PAGE: usize = 16;
const INDEX_BATCH: usize = 16;

impl PackageRegistry {
    pub(super) async fn check_suite_authority(
        &self,
        auth: &Authorization,
        request: &PackageUploadRequest,
        digest: &str,
    ) -> Result<(), Error> {
        if !matches!(auth, Authorization::Publisher(_)) {
            return Err(Error::InvalidInput(
                "suite publication requires a publisher signature",
            ));
        }
        self.client.suite_permissions().await?;
        bounded(async {
            let mut c = self.client.connection().await?;
            auth.verify(&mut c, &request.evaluator, digest).await?;
            c.finish().await
        })
        .await
    }

    /// A fresh marker precedes all writes. Concurrent first attempts may
    /// compete, but only the winner owns a release. Others age out normally.
    pub(super) async fn resume_suite(
        &self,
        request: &PackageUploadRequest,
        digest: &str,
        suite: &VerifiedSuite,
    ) -> Result<(UploadAttempt, i64), Error> {
        let caller = self.client.caller;
        let tenant = caller.map(UserContext::tenant_id);
        let actor = caller.map(UserContext::actor_id);
        let scope = blake3::hash(
            &serde_json::to_vec(&(
                self.registry,
                &self.storage.binding,
                tenant,
                actor,
                request.evaluator.to_string(),
                digest,
            ))
            .expect("serializable release scope"),
        )
        .to_hex()
        .to_string();
        let previous = bounded(async {
            if caller.is_some() {
                db::validate_table(self.client.database.pool().await?, "evaluator_suite_stages")
                    .await?;
            }
            let mut c = self.client.connection().await?;
            let row = sqlx::query_as::<_, (Uuid, i64, i64)>("SELECT attempt_id,publish_before,reclaim_after FROM evaluator_suite_stages
                WHERE scope=$1 AND publish_before>extract(epoch FROM clock_timestamp()) AND tenant_id IS NOT DISTINCT FROM $2
                  AND actor_id IS NOT DISTINCT FROM $3 ORDER BY publish_before DESC LIMIT 1")
                .bind(&scope)
                .bind(tenant)
                .bind(actor)
                .fetch_optional(&mut *c)
                .await?;
            c.finish().await?;
            Ok(row)
        })
        .await?;
        let limits = self.client.runtime.options.companions.transfer;
        if let Some((id, publish_before, reclaim_after)) = previous {
            let attempt = UploadAttempt {
                id,
                registry: self.registry,
                reclaim_after,
            };
            let key = self.storage.marker(attempt);
            let bytes = tokio::time::timeout(
                PUBLISH_BUDGET,
                self.storage.s3.registry_read(&key, MARKER_LIMIT),
            )
            .await
            .map_err(|e| Error::Dependency(e.into()))?
            .map_err(Error::Dependency)?;
            let marker: Marker =
                serde_json::from_slice(&bytes).map_err(|e| Error::Dependency(e.into()))?;
            if !marker.suite
                || marker.key != key
                || marker.publish_before != publish_before
                || !marker.matches(request, caller)
            {
                return Err(Error::Conflict("mismatched evaluator staging marker"));
            }
            return Ok((attempt, publish_before));
        }
        let (attempt, marker) = tokio::time::timeout(
            PUBLISH_BUDGET,
            self.record_until(request, limits.staging_seconds, true),
        )
        .await
        .map_err(|e| Error::Dependency(e.into()))?
        .map_err(Error::Dependency)?;
        bounded(async {
            let mut c = self.client.connection().await?;
            sqlx::query("INSERT INTO evaluator_suite_stages(attempt_id,scope,tenant_id,actor_id,publish_before,reclaim_after,object_count,case_count)
                VALUES($1,$2,$3,$4,$5,$6,$7,$8)")
                .bind(attempt.id)
                .bind(scope)
                .bind(tenant)
                .bind(actor)
                .bind(marker.publish_before)
                .bind(attempt.reclaim_after)
                .bind(suite.members.len() as i32)
                .bind(
                    suite
                        .summary
                        .collections
                        .iter()
                        .map(|c| c.case_count)
                        .sum::<i32>(),
                )
                .execute(&mut *c)
                .await?;
            c.finish().await?;
            Ok((attempt, marker.publish_before))
        })
        .await
    }

    // Verify exact equality on uncertain insert or concurrent retry. Neither
    // stale checkpoints nor partial batches can advance the published index.
    async fn checkpoint(
        &self,
        id: Uuid,
        kind: &str,
        first: usize,
        pages: &[serde_json::Value],
    ) -> Result<(), Error> {
        bounded(async {
            let mut tx =
                db::Connection::transaction(self.client.database.pool().await?, self.client.caller)
                    .await?;
            sqlx::query("INSERT INTO evaluator_suite_pages(attempt_id,kind,page,items)
              SELECT $1,$2,$3::integer+(n-1)::integer,v FROM jsonb_array_elements($4) WITH ORDINALITY AS t(v,n)
              ON CONFLICT DO NOTHING")
                .bind(id)
                .bind(kind)
                .bind(first as i32)
                .bind(Json(pages))
                .execute(&mut *tx)
                .await?;
            let matched: i64 = sqlx::query_scalar("SELECT count(*) FROM jsonb_array_elements($4) WITH ORDINALITY AS t(v,n)
                 JOIN evaluator_suite_pages p ON p.attempt_id=$1 AND p.kind=$2 AND p.page=$3::integer+(n-1)::integer AND p.items=t.v")
                .bind(id)
                .bind(kind)
                .bind(first as i32)
                .bind(Json(pages))
                .fetch_one(&mut *tx)
                .await?;
            anyhow::ensure!(
                matched as usize == pages.len(),
                "evaluator suite checkpoint differs"
            );
            tx.finish().await
        })
        .await
    }

    async fn store_index(&self, id: Uuid, suite: &VerifiedSuite) -> Result<(), Error> {
        let file = suite
            .index
            .try_clone()
            .map_err(|e| Error::Dependency(e.into()))?;
        let mut lines = tokio::io::BufReader::new(tokio::fs::File::from_std(file)).lines();
        let mut first = 0;
        loop {
            let mut batch = Vec::new();
            for _ in 0..INDEX_BATCH {
                let mut page = Vec::new();
                for _ in 0..CASE_PAGE {
                    let Some(line) = lines
                        .next_line()
                        .await
                        .map_err(|e| Error::Dependency(e.into()))?
                    else {
                        break;
                    };
                    page.push(
                        serde_json::from_str(&line).map_err(|e| Error::Dependency(e.into()))?,
                    );
                }
                if page.is_empty() {
                    break;
                }
                batch.push(serde_json::Value::Array(page));
            }
            if batch.is_empty() {
                break;
            }
            self.checkpoint(id, "cases", first, &batch).await?;
            first += batch.len();
        }
        Ok(())
    }

    pub(super) async fn transfer_suite(
        &self,
        attempt: UploadAttempt,
        deadline: i64,
        suite: &VerifiedSuite,
        auth: &Authorization,
        request: &PackageUploadRequest,
        digest: &str,
    ) -> Result<(), Error> {
        let limits = self.client.runtime.options.companions.transfer;
        let prefix = format!("{}cases/", self.storage.objects(attempt));
        let mut authority = tokio::time::Instant::now();
        for (page, members) in suite.members.chunks(OBJECT_PAGE).enumerate() {
            Self::check_publication_window(deadline)?;
            if tokio::time::Instant::now() >= authority {
                self.check_suite_authority(auth, request, digest).await?;
                authority = tokio::time::Instant::now() + PUBLISH_BUDGET;
            }
            let previous = bounded(async {
                let mut c = self.client.connection().await?;
                let old = sqlx::query_scalar::<_, Json<Vec<PackageObject>>>("SELECT items FROM evaluator_suite_pages WHERE attempt_id=$1 AND kind='objects' AND page=$2")
                    .bind(attempt.id)
                    .bind(page as i32)
                    .fetch_optional(&mut *c)
                    .await?;
                c.finish().await?;
                Ok(old)
            })
            .await?;
            let start = page * OBJECT_PAGE;
            if let Some(Json(objects)) = previous {
                if objects.len() != members.len()
                    || objects.iter().zip(members).enumerate().any(|(i, (o, m))| {
                        o.key != format!("{prefix}{:05}", start + i)
                            || o.bytes != m.bytes
                            || o.blake3 != m.digest.to_hex().as_str()
                    })
                {
                    return Err(Error::Conflict("mismatched companion receipt"));
                }
                continue;
            }
            let uploads = stream::iter(start..start + members.len())
                .map(|i| {
                    self.transfer_member(suite, i, format!("{prefix}{i:05}"), limits, deadline)
                })
                .buffered(limits.concurrency)
                .try_collect::<Vec<_>>();
            let objects = uploads.await.map_err(Error::Dependency)?;
            self.checkpoint(attempt.id, "objects", page, &[serde_json::json!(objects)])
                .await?;
        }
        self.store_index(attempt.id, suite).await
    }

    async fn transfer_member(
        &self,
        suite: &VerifiedSuite,
        i: usize,
        key: String,
        limits: TransferLimits,
        deadline: i64,
    ) -> anyhow::Result<PackageObject> {
        let member = &suite.members[i];
        let mut source = suite.open(i)?.take(member.bytes + 1);
        let bytes = member.bytes;
        let digest = member.digest;
        let tmp = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            let mut file = tempfile::NamedTempFile::new()?;
            let mut buffer = vec![0; limits.buffer_bytes];
            let mut hash = blake3::Hasher::new();
            loop {
                let n = source.read(&mut buffer)?;
                if n == 0 {
                    break;
                }
                hash.update(&buffer[..n]);
                file.write_all(&buffer[..n])?;
            }
            anyhow::ensure!(
                source.limit() == 1 && hash.finalize() == digest,
                "changed case companion"
            );
            Ok(file)
        })
        .await??;
        for retry in 0..limits.attempts {
            Self::check_publication_window(deadline)?;
            let remaining = (deadline - Utc::now().timestamp()).max(0) as u64;
            let upload = self.storage.s3.registry_put_companion(
                &key,
                tmp.path(),
                bytes,
                digest,
                limits.buffer_bytes,
                Duration::from_secs(limits.idle_seconds),
            );
            let result = tokio::time::timeout(
                Duration::from_secs(remaining.min(limits.request_seconds)),
                upload,
            )
            .await;
            match result {
                Ok(Ok(revision)) => {
                    return Ok(PackageObject {
                        key,
                        revision,
                        bytes,
                        blake3: digest.to_hex().to_string(),
                        media_type: if i == 0 {
                            "application/x-ndjson"
                        } else if member.name.ends_with(".gz") {
                            "application/gzip"
                        } else {
                            "application/x-tar"
                        }
                        .into(),
                    });
                }
                Ok(Err(e)) if retry + 1 == limits.attempts || !transient(&e) => return Err(e),
                Err(e) if retry + 1 == limits.attempts => return Err(e.into()),
                _ => tokio::time::sleep(Duration::from_millis(100 << retry)).await,
            }
        }
        anyhow::bail!("companion attempts exhausted")
    }
}

fn transient(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<StorageError>()
        .is_some_and(|e| matches!(e.kind, ErrorKind::Transient | ErrorKind::Timeout))
        || error.is::<tokio::time::error::Elapsed>()
        || error.downcast_ref::<std::io::Error>().is_some_and(|e| {
            matches!(
                e.kind(),
                std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::Interrupted
                    | std::io::ErrorKind::ConnectionReset
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test(migrations = "./migrations")]
    #[ignore = "requires PostgreSQL"]
    async fn abandoned_suite_cleanup_requires_the_matching_claim(
        pool: sqlx::PgPool,
    ) -> anyhow::Result<()> {
        let attempt = Uuid::now_v7();
        sqlx::query("INSERT INTO evaluator_suite_stages(attempt_id,scope,publish_before,reclaim_after,object_count,case_count)
         VALUES ($1,'fixture',4102444800,4102445200,2,1)")
            .bind(attempt)
            .execute(&pool)
            .await?;
        let insert = "INSERT INTO evaluator_suite_pages(attempt_id,kind,page,items) VALUES ($1,'cases',$2,'[[1]]')";
        assert!(
            sqlx::query(insert)
                .bind(attempt)
                .bind(1)
                .execute(&pool)
                .await
                .is_err()
        );
        sqlx::query(insert)
            .bind(attempt)
            .bind(0)
            .execute(&pool)
            .await?;
        let delete = "DELETE FROM evaluator_suite_pages WHERE attempt_id=$1";
        assert!(
            sqlx::query(delete)
                .bind(attempt)
                .execute(&pool)
                .await
                .is_err()
        );
        sqlx::query("INSERT INTO evaluator_package_claims(attempt_id,published) VALUES ($1,false)")
            .bind(attempt)
            .execute(&pool)
            .await?;
        assert_eq!(
            sqlx::query(delete)
                .bind(attempt)
                .execute(&pool)
                .await?
                .rows_affected(),
            1
        );
        assert!(
            sqlx::query(insert)
                .bind(attempt)
                .bind(0)
                .execute(&pool)
                .await
                .is_err()
        );
        sqlx::query("DELETE FROM evaluator_suite_stages WHERE attempt_id=$1")
            .bind(attempt)
            .execute(&pool)
            .await?;
        Ok(())
    }
}
