//! Bounded cleanup for one registry partition, independent of execution.

use super::*;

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
        let (registry, claims) = persistence::claim_cleanup(&self.database, &expired).await?;
        outcome.expired_markers = expired.len() as u16;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3 * 60);
        let mut remaining = limits.deletes;
        let mut last = None;
        for &attempt in &expired {
            if remaining < 2 || tokio::time::Instant::now() >= deadline {
                break;
            }
            last = Some(attempt);
            if attempt.registry != registry {
                continue;
            }
            let Some(&published) = claims.get(&attempt.id) else {
                continue;
            };
            let attempt_deadline =
                (tokio::time::Instant::now() + Duration::from_secs(15)).min(deadline);
            let result = tokio::time::timeout_at(
                attempt_deadline,
                self.clear_attempt(attempt, published, &mut remaining, &mut outcome),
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

    async fn clear_attempt(
        &self,
        attempt: UploadAttempt,
        published: bool,
        remaining: &mut u16,
        outcome: &mut CleanupOutcome,
    ) -> anyhow::Result<()> {
        let s3 = &self.storage.s3;
        if !published {
            let (keys, truncated) = s3
                .registry_list(&self.storage.objects(attempt), None, *remaining - 1)
                .await?;
            let count = keys.len() as u16;
            // Charge attempted deletions even when S3 reports an uncertain or partial result.
            *remaining -= count;
            s3.registry_delete(&keys).await?;
            outcome.deleted_keys += count;
            if truncated {
                return Ok(());
            }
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
