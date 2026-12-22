//! Exact-key access for immutable evaluator artifacts and bounded cleanup.

use aws_sdk_s3::{
    presigning::{
        PresignedRequest,
        PresigningConfig,
    },
    types::{
        Delete,
        ObjectIdentifier,
    },
};
use tokio::io::{
    AsyncReadExt,
    AsyncWrite,
    AsyncWriteExt,
};

use super::*;

impl S3Transport {
    pub(crate) async fn registry_presign(
        &self,
        key: &str,
        length: u64,
        lifetime: Duration,
    ) -> anyhow::Result<PresignedRequest> {
        let signed = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(key)?)
            .content_length(i64::try_from(length)?)
            .content_type("application/gzip")
            .if_none_match("*")
            .presigned(PresigningConfig::expires_in(lifetime)?)
            .await
            .map_err(classify)?;
        let url = reqwest::Url::parse(signed.uri())?;
        let headers = url
            .query_pairs()
            .find(|(name, _)| name == "X-Amz-SignedHeaders")
            .map(|(_, value)| value);
        anyhow::ensure!(
            headers.is_some_and(|value| {
                ["content-length", "content-type", "host", "if-none-match"]
                    .iter()
                    .all(|name| value.split(';').any(|signed| &signed == name))
            }),
            "registry upload signature lacks its length or ownership conditions"
        );
        Ok(signed)
    }

    /// Verify bytes on replay, including after an earlier uncertain write.
    pub(crate) async fn registry_put(&self, key: &str, bytes: Vec<u8>) -> anyhow::Result<()> {
        // Operational markers have a bounded lifetime and are never evidence.
        let result = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(key)?)
            .if_none_match("*")
            .body(ByteStream::from(bytes.clone()))
            .send()
            .await
            .map_err(classify);
        if let Err(error) = result
            && !matches!(error.kind, ErrorKind::Conflict | ErrorKind::Transient)
        {
            return Err(error.into());
        }
        anyhow::ensure!(
            self.registry_read(key, bytes.len() as u64).await? == bytes,
            "registry marker mismatch"
        );
        Ok(())
    }

    pub(crate) async fn registry_artifact(
        &self,
        key: &str,
        bytes: Vec<u8>,
        digest: blake3::Hash,
    ) -> anyhow::Result<StorageVersion> {
        self.registry_upload(
            key,
            bytes.len() as u64,
            digest,
            ByteStream::from(bytes),
            None,
        )
        .await
    }

    /// Upload a server-owned scratch file using its verified exact identity.
    pub(crate) async fn registry_put_file(
        &self,
        key: &str,
        path: &Path,
        length: u64,
        digest: blake3::Hash,
    ) -> anyhow::Result<StorageVersion> {
        let body = ByteStream::read_from().path(path).build().await?;
        self.registry_upload(key, length, digest, body, None).await
    }
    pub(crate) async fn registry_put_companion(
        &self,
        key: &str,
        path: &Path,
        length: u64,
        digest: blake3::Hash,
        buffer: usize,
        idle: Duration,
    ) -> anyhow::Result<StorageVersion> {
        let body = ByteStream::read_from()
            .path(path)
            .buffer_size(buffer)
            .build()
            .await?;
        self.registry_upload(key, length, digest, body, Some((buffer, idle)))
            .await
    }

    async fn registry_upload(
        &self,
        key: &str,
        length: u64,
        digest: blake3::Hash,
        body: ByteStream,
        transfer: Option<(usize, Duration)>,
    ) -> anyhow::Result<StorageVersion> {
        let until = deadline();
        let result = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(key)?)
            .content_length(i64::try_from(length)?)
            .if_none_match("*")
            .object_lock_mode(ObjectLockMode::Governance)
            .object_lock_retain_until_date(DateTime::from_secs(until))
            .checksum_algorithm(aws_sdk_s3::types::ChecksumAlgorithm::Crc32)
            .body(body)
            .send()
            .await
            .map_err(classify);
        let expected = match result {
            Ok(response) => Some(self.version(response.version_id, until)?),
            Err(e) if matches!(e.kind, ErrorKind::Conflict | ErrorKind::Transient) => None,
            Err(e) => return Err(e.into()),
        };
        let (verified, pin) = self
            .registry_copy_with(key, length, expected.as_ref(), tokio::io::sink(), transfer)
            .await?;
        anyhow::ensure!(
            verified == digest,
            "registry object differs from verified bytes"
        );
        Ok(pin)
    }

    /// A presigned upload is untrusted staging until the publisher locks
    /// and verifies that specific version. Never grant the uploader retention rights.
    pub(crate) async fn registry_admit(
        &self,
        key: &str,
        length: u64,
        output: impl AsyncWrite + Unpin,
    ) -> anyhow::Result<(blake3::Hash, StorageVersion)> {
        let physical = self.key(key)?;
        let head = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(&physical)
            .send()
            .await
            .map_err(classify)?;
        anyhow::ensure!(
            head.content_length() == Some(i64::try_from(length)?),
            "unexpected archive length"
        );
        let until = deadline();
        let pin = self.version(head.version_id, until)?;
        // A staged upload can be unprotected, but never change an existing
        // protection mode or ask storage to bypass retention.
        anyhow::ensure!(
            matches!(
                head.object_lock_mode.as_ref(),
                None | Some(ObjectLockMode::Governance)
            ),
            "unexpected retention mode on staged archive"
        );
        if head.object_lock_mode.is_none()
            || head
                .object_lock_retain_until_date
                .as_ref()
                .is_none_or(|date| date.secs() < until)
        {
            self.client
                .put_object_retention()
                .checksum_algorithm(aws_sdk_s3::types::ChecksumAlgorithm::Crc32)
                .bucket(&self.bucket)
                .key(physical)
                .version_id(&pin.id)
                .retention(
                    aws_sdk_s3::types::ObjectLockRetention::builder()
                        .mode(aws_sdk_s3::types::ObjectLockRetentionMode::Governance)
                        .retain_until_date(DateTime::from_secs(until))
                        .build(),
                )
                .send()
                .await
                .map_err(classify)?;
        }
        self.registry_copy(key, length, Some(&pin), output).await
    }

    async fn registry_body(
        &self,
        key: &str,
        limit: u64,
    ) -> anyhow::Result<impl tokio::io::AsyncRead + Unpin> {
        let response = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(self.key(key)?)
            .send()
            .await
            .map_err(classify)?;
        anyhow::ensure!(
            response
                .content_length()
                .is_some_and(|size| size >= 0 && size as u64 <= limit),
            "registry object length exceeds its limit"
        );
        Ok(response.body.into_async_read())
    }

    pub(crate) async fn registry_read(&self, key: &str, limit: u64) -> anyhow::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.registry_body(key, limit)
            .await?
            .take(limit + 1)
            .read_to_end(&mut bytes)
            .await?;
        anyhow::ensure!(
            bytes.len() as u64 <= limit,
            "registry read exceeds its limit"
        );
        Ok(bytes)
    }

    /// Stream exactly the declared bytes and hash as they are copied.
    pub(crate) async fn registry_copy(
        &self,
        key: &str,
        length: u64,
        pin: Option<&StorageVersion>,
        destination: impl AsyncWrite + Unpin,
    ) -> anyhow::Result<(blake3::Hash, StorageVersion)> {
        self.registry_copy_with(key, length, pin, destination, None)
            .await
    }
    pub(crate) async fn registry_copy_with(
        &self,
        key: &str,
        length: u64,
        pin: Option<&StorageVersion>,
        mut destination: impl AsyncWrite + Unpin,
        transfer: Option<(usize, Duration)>,
    ) -> anyhow::Result<(blake3::Hash, StorageVersion)> {
        let response = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(self.key(key)?)
            .set_version_id(self.version_id(pin)?)
            .send()
            .await
            .map_err(classify)?;
        let version = self.observed(&response, pin)?;
        anyhow::ensure!(
            response.content_length() == Some(i64::try_from(length)?),
            "registry object length mismatch"
        );
        let mut body = response.body.into_async_read().take(length + 1);
        let mut buffer = vec![0; transfer.map_or(32 * 1024, |t| t.0)];
        let mut hasher = blake3::Hasher::new();
        let mut received = 0;
        loop {
            let read = body.read(&mut buffer);
            let count = if let Some((_, idle)) = transfer {
                tokio::time::timeout(idle, read).await??
            } else {
                read.await?
            };
            if count == 0 {
                break;
            }
            received += count as u64;
            anyhow::ensure!(
                received <= length,
                "registry object exceeds declared length"
            );
            hasher.update(&buffer[..count]);
            destination.write_all(&buffer[..count]).await?;
        }
        anyhow::ensure!(
            received == length,
            "registry object is shorter than declared"
        );
        destination.flush().await?;
        Ok((hasher.finalize(), version))
    }

    pub(crate) async fn registry_list(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: u16,
    ) -> anyhow::Result<(Vec<String>, bool)> {
        let physical_prefix = self.key(prefix)?;
        let physical_after = after.map(|key| self.key(key)).transpose()?;
        let response = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(&physical_prefix)
            .set_start_after(physical_after)
            .max_keys(i32::from(limit))
            .send()
            .await
            .map_err(classify)?;
        let truncated = response.is_truncated().unwrap_or(false);
        let keys = response
            .contents()
            .iter()
            .map(|object| {
                let key = object
                    .key()
                    .filter(|key| key.starts_with(&physical_prefix))
                    .ok_or_else(|| anyhow::anyhow!("registry listing contains a foreign object"))?;
                Ok(key[self.prefix.len() + 1..].to_owned())
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        anyhow::ensure!(
            keys.len() <= usize::from(limit)
                && (!truncated || !keys.is_empty())
                && keys.windows(2).all(|pair| pair[0] < pair[1])
                && keys
                    .first()
                    .is_none_or(|key| after.is_none_or(|after| key.as_str() > after)),
            "registry listing is out of bounds or order"
        );
        Ok((keys, truncated))
    }

    pub(crate) async fn registry_delete(&self, keys: &[String]) -> anyhow::Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut objects = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(8) {
            let versions = futures_util::future::join_all(
                chunk.iter().map(|key| self.disposable_version(key)),
            )
            .await;
            for (key, version) in chunk.iter().zip(versions) {
                match version {
                    Ok(version) => objects.push(
                        ObjectIdentifier::builder()
                            .key(self.key(key)?)
                            .version_id(version)
                            .build()?,
                    ),
                    Err(error) if error.kind == ErrorKind::Missing => (),
                    Err(error) => return Err(error.into()),
                }
            }
        }
        if objects.is_empty() {
            return Ok(());
        }
        let result = self
            .client
            .delete_objects()
            .bucket(&self.bucket)
            .delete(
                Delete::builder()
                    .set_objects(Some(objects))
                    .quiet(true)
                    .build()?,
            )
            .send()
            .await
            .map_err(classify)?;
        anyhow::ensure!(
            result.errors().is_empty(),
            "registry object deletion was incomplete"
        );
        Ok(())
    }
}
