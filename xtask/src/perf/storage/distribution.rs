//! Stream distribution fixtures through the disposable campaign bucket. Every
//! successful write is verified by version, length, governance deadline and hash.
//! The harness owns and tears down the volume, including rejected attempts.
use std::{
    fs::File,
    io::{
        BufWriter,
        Write,
    },
    path::Path,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use aws_sdk_s3::{
    primitives::{
        ByteStream,
        DateTime,
    },
    types::{
        ChecksumAlgorithm,
        ObjectLockMode,
    },
};

use super::Reader;

const BUCKET: &str = "vigilo-perf";

pub(in crate::perf) struct Receipt {
    key: String,
    version: String,
    until: i64,
    bytes: u64,
    digest: String,
}

impl Reader {
    pub(in crate::perf) fn publish_volume(
        &self,
        path: &Path,
        bytes: u64,
        digest: &str,
    ) -> Result<Receipt> {
        ensure!(
            bytes > 0 && bytes <= 1100 << 20 && path.metadata()?.len() == bytes,
            "unexpected volume length"
        );
        let key = format!("{}/distribution/{}", self.prefix, uuid::Uuid::now_v7());
        let until = chrono::Utc::now().timestamp() + 7 * 86400;
        let version = self.runtime.block_on(async {
            let body = ByteStream::read_from()
                .path(path)
                .buffer_size(256 << 10)
                .build()
                .await?;
            let put = self
                .client
                .put_object()
                .bucket(BUCKET)
                .key(&key)
                .if_none_match("*")
                .object_lock_mode(ObjectLockMode::Governance)
                .object_lock_retain_until_date(DateTime::from_secs(until))
                .checksum_algorithm(ChecksumAlgorithm::Crc32)
                .body(body)
                .send()
                .await?;
            put.version_id
                .filter(|v| !v.is_empty() && v != "null")
                .context("missing version")
        })?;
        Ok(Receipt {
            key,
            version,
            until,
            bytes,
            digest: digest.into(),
        })
    }

    pub(in crate::perf) fn fetch_volume(&self, r: &Receipt, target: Option<&Path>) -> Result<()> {
        let mut file = target
            .map(File::create_new)
            .transpose()?
            .map(BufWriter::new);
        self.runtime.block_on(async {
            let mut get = self
                .client
                .get_object()
                .bucket(BUCKET)
                .key(&r.key)
                .version_id(&r.version)
                .send()
                .await?;
            ensure!(
                get.version_id() == Some(r.version.as_str())
                    && get.content_length() == Some(r.bytes as i64)
                    && get.object_lock_mode() == Some(&ObjectLockMode::Governance)
                    && get
                        .object_lock_retain_until_date()
                        .is_some_and(|d| d.secs() >= r.until),
                "unprotected or wrong volume"
            );
            let mut hash = blake3::Hasher::new();
            let mut bytes = 0;
            while let Some(chunk) = get.body.try_next().await? {
                bytes += chunk.len() as u64;
                ensure!(bytes <= r.bytes, "excess volume bytes");
                hash.update(&chunk);
                if let Some(out) = file.as_mut() {
                    out.write_all(&chunk)?;
                }
            }
            if let Some(out) = file.as_mut() {
                out.flush()?;
            }
            ensure!(
                bytes == r.bytes && hash.finalize().to_hex().as_str() == r.digest,
                "corrupt volume"
            );
            Ok(())
        })
    }
}
