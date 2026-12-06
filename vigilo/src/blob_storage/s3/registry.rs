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
        let length = bytes.len() as u64;
        let digest = blake3::hash(&bytes);
        self.registry_upload(key, length, digest, ByteStream::from(bytes))
            .await
    }

    /// Upload a server-owned scratch file using its verified exact identity.
    pub(crate) async fn registry_put_file(
        &self,
        key: &str,
        path: &Path,
        length: u64,
        digest: blake3::Hash,
    ) -> anyhow::Result<()> {
        let body = ByteStream::read_from().path(path).build().await?;
        self.registry_upload(key, length, digest, body).await
    }

    async fn registry_upload(
        &self,
        key: &str,
        length: u64,
        digest: blake3::Hash,
        body: ByteStream,
    ) -> anyhow::Result<()> {
        let result = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(key)?)
            .content_length(i64::try_from(length)?)
            .if_none_match("*")
            .body(body)
            .send()
            .await
            .map_err(classify);
        if let Err(error) = result
            && error.kind != ErrorKind::Conflict
        {
            return Err(error.into());
        }
        let verified = self
            .registry_copy(key, length, tokio::io::sink(), None)
            .await?;
        anyhow::ensure!(
            verified == digest,
            "registry object differs from verified bytes"
        );
        Ok(())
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
        mut destination: impl AsyncWrite + Unpin,
        mut sha384: Option<&mut sha2::Sha384>,
    ) -> anyhow::Result<blake3::Hash> {
        use sha2::Digest as _;
        let mut body = self.registry_body(key, length).await?.take(length + 1);
        let mut buffer = vec![0; 32 * 1024];
        let mut hasher = blake3::Hasher::new();
        let mut received = 0;
        loop {
            let count = body.read(&mut buffer).await?;
            if count == 0 {
                break;
            }
            received += count as u64;
            anyhow::ensure!(
                received <= length,
                "registry object exceeds declared length"
            );
            hasher.update(&buffer[..count]);
            if let Some(digest) = sha384.as_deref_mut() {
                digest.update(&buffer[..count]);
            }
            destination.write_all(&buffer[..count]).await?;
        }
        anyhow::ensure!(
            received == length,
            "registry object is shorter than declared"
        );
        destination.flush().await?;
        Ok(hasher.finalize())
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
        let objects = keys
            .iter()
            .map(|key| Ok(ObjectIdentifier::builder().key(self.key(key)?).build()?))
            .collect::<anyhow::Result<Vec<_>>>()?;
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
