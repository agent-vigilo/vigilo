//! Bounded cleanup for one registry partition, independent of execution.

use futures_util::{
    StreamExt,
    stream,
};

use super::*;

#[derive(Clone, Copy)]
enum AttemptKind {
    Suite,
    Package,
    Probe,
}

impl Extraction {
    fn owns(&self, name: &str) -> bool {
        match name {
            "evaluator.wasm" | "members.json" => true,
            _ if name.starts_with("cases/") => name[6..].parse::<usize>().is_ok_and(|i| {
                self.companions <= 8193 && i < self.companions && name == format!("cases/{i:05}")
            }),
            _ => name
                .strip_prefix("files/")
                .and_then(|number| number.parse::<usize>().ok())
                .is_some_and(|i| i < self.files && name == format!("files/{i:04}")),
        }
    }
}

/// Hard limits for one cleanup pass. The delete budget includes markers.
#[derive(Clone, Copy)]
pub struct CleanupLimits {
    pub(super) markers: u16,
    pub(super) deletes: u16,
}

impl Default for CleanupLimits {
    fn default() -> Self {
        Self {
            markers: Self::DEFAULT_MARKERS,
            deletes: Self::DEFAULT_DELETES,
        }
    }
}

impl CleanupLimits {
    pub(crate) const DEFAULT_MARKERS: u16 = 64;
    pub(crate) const DEFAULT_DELETES: u16 = 256;

    pub fn new(markers: u16, deletes: u16) -> Result<Self, Error> {
        if !(1..=256).contains(&markers) || !(2..=1000).contains(&deletes) {
            return Err(Error::InvalidConfiguration(
                "cleanup requires 1–256 markers and 2–1000 deletes",
            ));
        }
        Ok(Self { markers, deletes })
    }
}

/// Outcome of one pass. Feed `next` into the next call, including after a
/// partial failure, to let newer markers advance. None restarts the scan.
#[derive(Debug, Default)]
pub struct CleanupOutcome {
    pub expired_markers: u16,
    pub published_markers_cleared: u16,
    pub reclaimed_attempts: u16,
    pub deleted_keys: u16,
    pub failed_attempts: u16,
    pub next: Option<UploadAttempt>,
}

/// Registry maintenance authority, scoped to the database and storage binding.
/// The database role must see all attempt claims in this registry.
#[derive(Clone)]
pub struct RegistryCleanup {
    pub(super) database: Database,
    pub(super) storage: Arc<RegistryStorage>,
    pub(super) admission: Arc<tokio::sync::Mutex<()>>,
}

impl crate::operations::Client {
    /// Bind cleanup to an operator-owned storage configuration and registry database.
    pub async fn evaluator_registry_cleanup(
        &self,
        storage_toml: &str,
    ) -> Result<RegistryCleanup, Error> {
        RegistryCleanup::open(
            Database::Router(self.database.clone()),
            owner(storage_toml)?,
        )
        .await
    }
}

impl RegistryCleanup {
    async fn open(database: Database, owner: OwnerConfig) -> Result<Self, Error> {
        let storage = RegistryStorage::open(owner).await?;
        Ok(Self::bound(database, storage))
    }

    fn bound(database: Database, storage: Arc<RegistryStorage>) -> Self {
        Self {
            storage,
            database,
            admission: Arc::default(),
        }
    }

    pub(crate) async fn operator(context: &Context, owner: OwnerConfig) -> Result<Self, Error> {
        let binding = RegistryBinding::standalone(owner).map_err(Error::Dependency)?;
        let storage = RegistryStorage::configured(&binding).await?;
        Ok(Self::bound(Database::Cli(context.clone()), storage))
    }

    /// Process one expired marker page. A page with zero expired markers
    /// performs zero database queries. Published releases retain all objects.
    pub async fn sweep(
        &self,
        limits: CleanupLimits,
        after: Option<UploadAttempt>,
        cancel: &CancellationToken,
    ) -> Result<CleanupOutcome, Error> {
        let _admitted = self
            .admission
            .try_lock()
            .map_err(|_| Error::Conflict("evaluator cleanup already running on this handle"))?;
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            result = self.sweep_page(limits, after) => result,
        }
    }

    async fn sweep_page(
        &self,
        limits: CleanupLimits,
        after: Option<UploadAttempt>,
    ) -> Result<CleanupOutcome, Error> {
        let prefix = self.storage.marker_prefix();
        let after = after.map(|attempt| self.storage.marker(attempt));
        let (keys, truncated) = tokio::time::timeout(
            Duration::from_secs(30),
            self.storage
                .s3
                .registry_list(&prefix, after.as_deref(), limits.markers),
        )
        .await
        .map_err(|e| Error::Dependency(e.into()))?
        .map_err(Error::Dependency)?;
        let now = Utc::now().timestamp();
        let mut outcome = CleanupOutcome::default();
        let mut expired = Vec::new();
        for key in keys {
            let suffix = key
                .strip_prefix(&prefix)
                .ok_or(Error::InvalidInput("invalid evaluator marker prefix"))?;
            let attempt = suffix.parse::<UploadAttempt>().map_err(|_| {
                Error::Dependency(anyhow::anyhow!(
                    "registry contains an invalid upload marker key"
                ))
            })?;
            if attempt.reclaim_after > now {
                break;
            }
            expired.push(attempt);
        }
        if expired.is_empty() {
            return Ok(outcome);
        }
        // Verify the marker before acquiring an irreversible publication fence.
        // A copied marker at an earlier expiry cannot close a live upload.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3 * 60);
        let checked = stream::iter(expired.clone())
            .map(|attempt| async move {
                tokio::time::timeout(Duration::from_secs(15), self.inspect_marker(attempt))
                    .await
                    .ok()
                    .and_then(Result::ok)
            })
            .buffered(8)
            .take_until(tokio::time::sleep(Duration::from_secs(60)))
            .collect::<Vec<_>>()
            .await;
        let verified: Vec<_> = expired
            .iter()
            .zip(&checked)
            .filter_map(|(&attempt, kind)| kind.map(|_| attempt))
            .collect();
        let (registry, claims) = persistence::claim_cleanup(&self.database, &verified).await?;
        outcome.expired_markers = expired.len() as u16;
        let mut remaining = limits.deletes;
        let mut last = None;
        for (&attempt, kind) in expired.iter().zip(checked) {
            if remaining < 2 || tokio::time::Instant::now() >= deadline {
                break;
            }
            last = Some(attempt);
            if attempt.registry != registry {
                continue;
            }
            let Some(kind) = kind else {
                outcome.failed_attempts += 1;
                continue;
            };
            let Some(&published) = claims.get(&attempt.id) else {
                continue;
            };
            let attempt_deadline =
                (tokio::time::Instant::now() + Duration::from_secs(15)).min(deadline);
            let result = tokio::time::timeout_at(
                attempt_deadline,
                self.clear_attempt(attempt, kind, published, &mut remaining, &mut outcome),
            )
            .await;
            if !matches!(result, Ok(Ok(()))) {
                outcome.failed_attempts += 1;
                tracing::warn!(attempt = %attempt.id, ?result, "evaluator cleanup will retry");
            }
        }
        if last != expired.last().copied()
            || (truncated && expired.len() == usize::from(limits.markers))
        {
            outcome.next = last;
        }
        Ok(outcome)
    }

    async fn inspect_marker(&self, attempt: UploadAttempt) -> anyhow::Result<AttemptKind> {
        let key = self.storage.marker(attempt);
        let bytes = self.storage.s3.registry_read(&key, MARKER_LIMIT).await?;
        if bytes == format!("probe:{key}").as_bytes() {
            return Ok(AttemptKind::Probe);
        }
        let marker: Marker = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(
            marker.key == key
                && marker.publish_before > 0
                && marker.publish_before < attempt.reclaim_after - 60,
            "invalid registry cleanup marker"
        );
        Ok(if marker.suite {
            AttemptKind::Suite
        } else {
            AttemptKind::Package
        })
    }

    /// Listing locates candidates only. The marker owns the exact probe or
    /// archive, and only the extraction inventory authorizes Wasm and files.
    async fn disposable_page(
        &self,
        attempt: UploadAttempt,
        kind: AttemptKind,
        limit: u16,
    ) -> anyhow::Result<(Vec<String>, bool)> {
        let prefix = self.storage.objects(attempt);
        let (mut keys, mut more) = self.storage.s3.registry_list(&prefix, None, limit).await?;
        let primary = match kind {
            AttemptKind::Probe => "probe",
            AttemptKind::Suite | AttemptKind::Package => "package.tar.gz",
        };
        if keys
            .iter()
            .all(|k| k.strip_prefix(&prefix) == Some(primary))
        {
            return Ok((keys, more));
        }
        anyhow::ensure!(!matches!(kind, AttemptKind::Probe), "unknown probe object");
        let inventory = format!("{prefix}members.json");
        let bytes = self
            .storage
            .s3
            .registry_read(&inventory, MARKER_LIMIT)
            .await?;
        let extraction: Extraction = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(
            extraction.prefix == prefix
                && (matches!(kind, AttemptKind::Suite) == (extraction.companions > 0)),
            "foreign extraction inventory"
        );
        for key in &keys {
            let name = key
                .strip_prefix(&prefix)
                .ok_or_else(|| anyhow::anyhow!("foreign registry key"))?;
            anyhow::ensure!(
                name == primary || extraction.owns(name),
                "unknown evaluator object"
            );
        }
        // members.json sorts after every extracted object. Never submit it
        // with those objects: a partial batch must leave proof for the retry.
        if let Some(index) = keys.iter().position(|key| key == &inventory)
            && index != 0
        {
            keys.truncate(index);
            more = true;
        }
        Ok((keys, more))
    }

    async fn clear_attempt(
        &self,
        attempt: UploadAttempt,
        kind: AttemptKind,
        published: bool,
        remaining: &mut u16,
        outcome: &mut CleanupOutcome,
    ) -> anyhow::Result<()> {
        let s3 = &self.storage.s3;
        if !published {
            let (keys, truncated) = self.disposable_page(attempt, kind, *remaining - 1).await?;
            let count = keys.len() as u16;
            // Charge attempted deletions even when S3 reports an uncertain or partial result.
            *remaining -= count;
            s3.registry_delete(&keys).await?;
            outcome.deleted_keys += count;
            if truncated {
                return Ok(());
            }
        }
        if !published && matches!(kind, AttemptKind::Suite) {
            // A failed sweep keeps the marker. Bound database cleanup too.
            let pool = self.database.pool().await?;
            let removed = sqlx::query(
                "DELETE FROM evaluator_suite_pages WHERE ctid IN
                (SELECT ctid FROM evaluator_suite_pages WHERE attempt_id=$1 LIMIT 256)",
            )
            .bind(attempt.id)
            .execute(pool)
            .await?
            .rows_affected();
            if removed == 256 {
                return Ok(());
            }
            sqlx::query("DELETE FROM evaluator_suite_stages WHERE attempt_id=$1")
                .bind(attempt.id)
                .execute(pool)
                .await?;
        }
        *remaining -= 1;
        s3.registry_delete(&[self.storage.marker(attempt)]).await?;
        outcome.deleted_keys += 1;
        if published {
            outcome.published_markers_cleared += 1;
        } else {
            outcome.reclaimed_attempts += 1;
        }
        Ok(())
    }
}

#[test]
fn companion_cleanup_requires_exact_numbered_members() {
    let proof = Extraction {
        prefix: "fixture".into(),
        files: 1,
        companions: 2,
    };
    for key in ["cases/00000", "cases/00001", "files/0000", "members.json"] {
        assert!(proof.owns(key))
    }
    for key in [
        "cases/00002",
        "cases/001",
        "cases/+0001",
        "cases/../00000",
        "cases/00001/other",
        "files/0001",
    ] {
        assert!(!proof.owns(key))
    }
}
