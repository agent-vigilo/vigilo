//! Asset source authority and bounded two-pass ingestion. Only compact path
//! metadata survives the first pass. Reopen through the same directory handle
//! or explicit caller capability, never through the process working directory.
use std::{
    collections::BTreeMap,
    io::Read,
    path::Path,
    sync::{
        Arc,
        Mutex,
    },
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use tokio_util::sync::CancellationToken;

use super::sources::{
    Opener,
    Root,
};
use crate::contracts::case_storage::assets::{
    self,
    AssetLimits,
    Binding,
    Fingerprint,
};

#[derive(Default)]
pub(crate) struct PreparedAssets {
    openers: BTreeMap<String, Arc<Mutex<Opener>>>,
    files: BTreeMap<String, (String, Fingerprint)>,
    bytes: u64,
}

fn scan(
    mut reader: impl Read,
    limit: u64,
    retain: bool,
    cancel: &CancellationToken,
) -> Result<(Fingerprint, Vec<u8>)> {
    let mut hash = blake3::Hasher::new();
    let mut buffer = vec![0; 64 * 1024];
    let mut bytes = Vec::new();
    let mut length = 0;
    loop {
        ensure!(!cancel.is_cancelled(), "asset read cancelled");
        let n = reader.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        length += n as u64;
        ensure!(length <= limit, "asset exceeds byte limit");
        hash.update(&buffer[..n]);
        if retain {
            bytes.extend_from_slice(&buffer[..n])
        }
    }
    ensure!(length > 0, "empty case asset");
    Ok((
        Fingerprint {
            byte_length: length,
            blake3: hash.finalize().to_hex().to_string(),
        },
        bytes,
    ))
}

impl PreparedAssets {
    pub(super) fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    pub(crate) fn resolve(
        &mut self,
        source: &serde_json::Value,
        root: &Root,
        manifest: &Path,
        limits: AssetLimits,
        cancel: &CancellationToken,
    ) -> Result<Vec<Binding>> {
        self.resolve_checked(source, root, manifest, limits, cancel, |_| Ok(()))
    }

    /// Apply caller-specific path restrictions before opening a new asset.
    /// The caller must use the same policy for the lifetime of this cache.
    pub(crate) fn resolve_checked(
        &mut self,
        source: &serde_json::Value,
        root: &Root,
        manifest: &Path,
        limits: AssetLimits,
        cancel: &CancellationToken,
        check_path: impl Fn(&str) -> Result<()>,
    ) -> Result<Vec<Binding>> {
        assets::resolve(source, limits, |path, media| {
            let origin = root.origin();
            let key = format!("{origin}\0{path}");
            if let Some((original, fp)) = self.files.get(&key) {
                ensure!(original == media, "conflicting media types for asset path");
                return Ok(fp.clone());
            }
            check_path(path)?;
            ensure!(
                self.files.len() < limits.max_paths,
                "assets exceed max_paths"
            );
            if !self.openers.contains_key(origin) {
                self.openers.insert(
                    origin.into(),
                    Arc::new(Mutex::new(Opener::new(root.clone(), manifest)?)),
                );
            }
            let reader = self
                .openers
                .get(origin)
                .context("missing asset root")?
                .lock()
                .map_err(|_| anyhow::anyhow!("asset root unavailable"))?
                .open(path)?;
            let (fp, _) = scan(
                reader,
                limits
                    .max_file_bytes
                    .min(limits.max_dataset_bytes - self.bytes),
                false,
                cancel,
            )?;
            self.bytes += fp.byte_length;
            self.files.insert(key, (media.into(), fp.clone()));
            Ok(fp)
        })
    }

    /// Reopen a manifest-relative asset through the original directory capability.
    /// The retained bytes must match the fingerprint used to resolve the case.
    pub(crate) async fn read_verified(
        &self,
        path: &str,
        expected: &Fingerprint,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        self.reopen(
            &format!("{}\0{path}", Root::Manifest.origin()),
            expected,
            true,
            cancel,
        )
        .await
    }

    async fn reopen(
        &self,
        path: &str,
        expected: &Fingerprint,
        retain: bool,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        let (origin, path) = path.split_once('\0').context("invalid asset origin")?;
        let opener = self
            .openers
            .get(origin)
            .cloned()
            .context("missing asset root")?;
        let path = path.to_owned();
        let expected = expected.clone();
        let token = cancel.child_token();
        let _guard = token.clone().drop_guard();
        tokio::task::spawn_blocking(move || {
            let reader = opener
                .lock()
                .map_err(|_| anyhow::anyhow!("asset root unavailable"))?
                .read(&path, false)?;
            let (actual, bytes) = scan(reader, expected.byte_length, retain, &token)?;
            ensure!(actual == expected, "case asset changed since preparation");
            Ok(bytes)
        })
        .await?
    }

    pub(crate) async fn revalidate(&self, cancel: &CancellationToken) -> Result<()> {
        for (path, (_, fp)) in &self.files {
            self.reopen(path, fp, false, cancel).await?;
        }
        Ok(())
    }
}

impl std::fmt::Debug for PreparedAssets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedAssets")
            .field("paths", &self.files.len())
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

#[path = "assets/catalog.rs"]
mod catalog;
pub(super) use catalog::publish;

impl super::Prepared {
    /// Reuse skips the upload pass, so repeat source verification explicitly.
    pub(crate) async fn verify_assets(&self, cancel: &CancellationToken) -> Result<()> {
        self.assets.revalidate(cancel).await
    }
}
