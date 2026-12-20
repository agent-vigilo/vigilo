//! Maintenance uses exact version metadata only. Never select the latest
//! version, overwrite bytes, shorten a deadline or request a bypass.
use anyhow::{
    Context as _,
    ensure,
};
use aws_sdk_s3::{
    error::ProvideErrorMetadata,
    types::{
        BucketVersioningStatus,
        ChecksumAlgorithm,
        ExpirationStatus,
        ObjectLockEnabled,
        ObjectLockRetention,
        ObjectLockRetentionMode,
    },
};

use super::*;

impl S3Transport {
    /// Require explicit bucket capability evidence, including permission to
    /// distinguish absent lifecycle rules from a failed inspection.
    pub(crate) async fn audit_retention(&self) -> anyhow::Result<()> {
        let versions = self
            .client
            .get_bucket_versioning()
            .bucket(&self.bucket)
            .send()
            .await
            .map_err(classify)?;
        ensure!(
            versions.status() == Some(&BucketVersioningStatus::Enabled),
            "bucket versioning is required"
        );
        let result = self
            .client
            .get_object_lock_configuration()
            .bucket(&self.bucket)
            .send()
            .await
            .map_err(classify)?;
        let config = result
            .object_lock_configuration()
            .context("missing Object Lock configuration")?;
        ensure!(
            config.object_lock_enabled() == Some(&ObjectLockEnabled::Enabled),
            "Object Lock is required"
        );
        if let Some(default) = config.rule().and_then(|r| r.default_retention()) {
            ensure!(
                default.mode() == Some(&ObjectLockRetentionMode::Governance),
                "incompatible default retention"
            );
        }
        match self
            .client
            .get_bucket_lifecycle_configuration()
            .bucket(&self.bucket)
            .send()
            .await
        {
            Ok(policy) => ensure!(
                policy
                    .rules()
                    .iter()
                    .all(|rule| rule.status() == &ExpirationStatus::Disabled
                        || (rule.expiration().is_none()
                            && rule.noncurrent_version_expiration().is_none())),
                "retained storage must not expire current or noncurrent versions"
            ),
            Err(e)
                if e.as_service_error().and_then(|s| s.code())
                    == Some("NoSuchLifecycleConfiguration") => {}
            Err(e) => return Err(classify(e).into()),
        }
        Ok(())
    }

    async fn coverage(&self, key: &str, id: &str, bytes: i64) -> anyhow::Result<i64> {
        let head = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .version_id(id)
            .send()
            .await
            .map_err(classify)?;
        ensure!(
            head.version_id() == Some(id)
                && head.content_length() == Some(bytes)
                && head.delete_marker() != Some(true),
            "storage version mismatch"
        );
        ensure!(
            head.object_lock_mode() == Some(&ObjectLockMode::Governance),
            "missing governance protection"
        );
        Ok(head
            .object_lock_retain_until_date()
            .context("missing retention deadline")?
            .secs())
    }

    /// A previous attempt may have committed remotely before losing its
    /// checkpoint. A longer verified deadline is sufficient on replay.
    pub(crate) async fn renew(
        &self,
        key: &str,
        id: &str,
        bytes: i64,
        minimum: i64,
        target: i64,
    ) -> anyhow::Result<i64> {
        let physical = self.key(key)?;
        let current = self.coverage(&physical, id, bytes).await?;
        ensure!(current >= minimum, "retention was shortened");
        if current >= target {
            return Ok(current);
        }
        self.client
            .put_object_retention()
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .bucket(&self.bucket)
            .key(&physical)
            .version_id(id)
            .retention(
                ObjectLockRetention::builder()
                    .mode(ObjectLockRetentionMode::Governance)
                    .retain_until_date(DateTime::from_secs(target))
                    .build(),
            )
            .send()
            .await
            .map_err(classify)?;
        let verified = self.coverage(&physical, id, bytes).await?;
        ensure!(verified >= target, "renewal could not be verified");
        Ok(verified)
    }
}
