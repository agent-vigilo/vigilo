//! Official companion assets are content-addressed within the exact signed
//! collection. Setup admits only metadata. Retrieval uses an explicit offline
//! directory or the fixed release origin and never forwards API credentials.
use std::{
    path::PathBuf,
    time::Duration,
};

use anyhow::{
    Context as _,
    Result,
    ensure,
};
use serde::{
    Deserialize,
    Serialize,
};
use tokio::io::AsyncWriteExt;

use super::{
    Catalog,
    Release,
    asset_size,
    asset_url,
    http,
    valid_hash,
};
use crate::{
    evaluator_package::companions::Summary,
    operations::evaluators::{
        CollectionCase,
        EvaluatorId,
        TransferLimits,
    },
};

pub(super) const ROWS: usize = 65536;
pub(super) const WIDTH: usize = 17;

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Pin {
    blake3: String,
    bytes: u64,
}
impl Pin {
    fn name(&self) -> String {
        format!("cases-{}", self.blake3)
    }
}
#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Assets {
    objects: Vec<Pin>,
    index: Vec<Pin>,
}
impl Assets {
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            self.objects.len() >= 2
                && !self.index.is_empty()
                && self.objects.len() + self.index.len() <= 995,
            "invalid official companion count"
        );
        for p in self.objects.iter().chain(&self.index) {
            ensure!(
                valid_hash(&p.blake3) && (1..=1 << 30).contains(&p.bytes),
                "invalid official companion pin"
            );
        }
        Ok(())
    }
    pub(super) fn check_release(&self, release: &Release) -> Result<()> {
        for p in self.objects.iter().chain(&self.index) {
            ensure!(
                asset_size(release, &p.name(), 1 << 30)? == p.bytes,
                "official companion size differs"
            );
        }
        Ok(())
    }
    pub(crate) fn check_summary(&self, s: &Summary) -> Result<()> {
        self.validate()?;
        let first = &self.objects[0];
        ensure!(
            first.blake3 == s.inventory_blake3 && first.bytes == s.inventory_bytes,
            "official inventory differs"
        );
        let n = s
            .collections
            .iter()
            .map(|c| c.case_count as usize)
            .sum::<usize>();
        ensure!(
            self.index.len() == n.div_ceil(ROWS)
                && self
                    .index
                    .iter()
                    .enumerate()
                    .all(|(i, p)| p.bytes == ((n - i * ROWS).min(ROWS) * WIDTH) as u64),
            "invalid official case index"
        );
        Ok(())
    }
}

pub(crate) struct Companions {
    collection: String,
    assets: Assets,
    directory: Option<PathBuf>,
    client: reqwest::Client,
}
impl Companions {
    /// The manifest digest was recorded by verified setup, never accepted
    /// from the dataset. Reopen only the matching evaluator archive.
    pub(crate) fn new(
        body: &[u8],
        pin: &str,
        id: &EvaluatorId,
        archive: &str,
        directory: Option<PathBuf>,
    ) -> Result<Self> {
        ensure!(
            body.len() as u64 <= super::MAX_CATALOG
                && blake3::hash(body).to_hex().as_str() == pin
                && id.namespace() == "vigilo",
            "official catalog pin mismatch"
        );
        let catalog: Catalog = serde_json::from_slice(body)?;
        super::collection_key(&catalog.collection)?;
        catalog.validate(
            &catalog.collection,
            super::PackageLimits::DEFAULT.archive_bytes,
        )?;
        let entry = catalog
            .evaluators
            .into_iter()
            .find(|e| {
                e.name == id.name() && e.version == id.version() && e.archive_blake3 == archive
            })
            .context("unavailable official evaluator pin")?;
        let assets = entry.cases.context("missing official companion pins")?;
        Ok(Self {
            collection: catalog.collection,
            assets,
            directory,
            client: http::client_builder().build()?,
        })
    }

    async fn copy(
        &self,
        p: &Pin,
        out: &mut (impl tokio::io::AsyncWrite + Unpin),
        limits: TransferLimits,
    ) -> Result<()> {
        let mut hash = blake3::Hasher::new();
        let mut n = 0u64;
        let name = p.name();
        let idle = Duration::from_secs(limits.idle_seconds);
        let work = async {
            if let Some(dir) = &self.directory {
                return p.copy_local(dir, out, limits).await;
            } else {
                let mut response =
                    http::response(&self.client, asset_url(&self.collection, &name)?, None).await?;
                ensure!(
                    response.status() == reqwest::StatusCode::OK
                        && response.content_length().is_none_or(|v| v == p.bytes),
                    "invalid official companion response"
                );
                while let Some(chunk) = tokio::time::timeout(idle, response.chunk()).await?? {
                    n += chunk.len() as u64;
                    ensure!(n <= p.bytes, "oversized official companion");
                    hash.update(&chunk);
                    out.write_all(&chunk).await?;
                }
            }
            out.flush().await?;
            ensure!(
                n == p.bytes && hash.finalize().to_hex().as_str() == p.blake3,
                "official companion identity mismatch"
            );
            Ok(())
        };
        tokio::time::timeout(Duration::from_secs(limits.request_seconds), work).await?
    }
    pub(crate) async fn fetch(
        &self,
        i: usize,
        bytes: u64,
        digest: &str,
        out: &mut tokio::fs::File,
        limits: TransferLimits,
    ) -> Result<()> {
        let pin = self
            .assets
            .objects
            .get(i)
            .context("missing official volume")?;
        ensure!(
            pin.bytes == bytes && pin.blake3 == digest,
            "inventory and signed catalog disagree"
        );
        self.copy(pin, out, limits).await
    }
    pub(crate) async fn page(
        &self,
        summary: &Summary,
        base: usize,
        start: usize,
        end: usize,
        limits: TransferLimits,
    ) -> Result<Vec<CollectionCase>> {
        self.assets.check_summary(summary)?;
        let mut rows = vec![];
        let mut page = Vec::new();
        for ordinal in start..end {
            let i = base + ordinal;
            if ordinal == start || i.is_multiple_of(ROWS) {
                page.clear();
                self.copy(
                    self.assets
                        .index
                        .get(i / ROWS)
                        .context("missing index page")?,
                    &mut page,
                    limits,
                )
                .await?;
            }
            let at = (i % ROWS) * WIDTH;
            let row = page.get(at..at + WIDTH).context("short case index")?;
            let task_type = summary
                .task_types
                .get(row[16] as usize)
                .context("invalid task ordinal")?
                .clone();
            rows.push(CollectionCase {
                ordinal,
                id: uuid::Uuid::from_slice(&row[..16])?,
                task_type,
            });
        }
        Ok(rows)
    }
}

impl Pin {
    async fn copy_local(
        &self,
        dir: &std::path::Path,
        out: &mut (impl tokio::io::AsyncWrite + Unpin),
        limits: TransferLimits,
    ) -> Result<()> {
        use tokio::io::AsyncReadExt;
        let path = dir.join(self.name());
        let meta = tokio::fs::symlink_metadata(&path).await?;
        ensure!(
            meta.is_file() && meta.len() == self.bytes,
            "expected regular offline companion of signed size"
        );
        let mut input = tokio::fs::File::open(path).await?;
        let mut buf = vec![0; limits.buffer_bytes];
        let mut hash = blake3::Hasher::new();
        let mut n = 0;
        loop {
            let count = input.read(&mut buf).await?;
            if count == 0 {
                break;
            }
            n += count as u64;
            ensure!(n <= self.bytes, "oversized offline companion");
            hash.update(&buf[..count]);
            out.write_all(&buf[..count]).await?;
        }
        out.flush().await?;
        ensure!(
            n == self.bytes && hash.finalize().to_hex().as_str() == self.blake3,
            "official companion identity mismatch"
        );
        Ok(())
    }
}

impl Assets {
    /// Export cannot construct an HTTP client or fall back to discovery.
    pub(crate) async fn export_member(
        &self,
        dir: &std::path::Path,
        i: usize,
        member: &crate::evaluator_companions::Member,
        out: &mut tokio::fs::File,
        limits: TransferLimits,
    ) -> Result<()> {
        let pin = self.objects.get(i).context("missing official member")?;
        ensure!(
            pin.bytes == member.bytes && pin.blake3 == member.digest.to_hex().as_str(),
            "official object differs from inventory"
        );
        tokio::time::timeout(
            Duration::from_secs(limits.request_seconds),
            pin.copy_local(dir, out, limits),
        )
        .await?
    }

    /// Derive discovery pages from verified cases instead of trusting an
    /// unrelated index file. Only the current page hash is retained.
    #[cfg(test)]
    pub(crate) fn verify_index(
        &self,
        suite: crate::evaluator_companions::VerifiedSuite,
    ) -> Result<()> {
        self.verify_replay(&suite.summary, &suite.members, suite.index)
    }

    pub(crate) fn verify_replay(
        &self,
        summary: &Summary,
        members: &[crate::evaluator_companions::Member],
        index: std::fs::File,
    ) -> Result<()> {
        self.check_summary(summary)?;
        ensure!(
            members.len() == self.objects.len()
                && members
                    .iter()
                    .zip(&self.objects)
                    .all(|(m, p)| m.bytes == p.bytes && m.digest.to_hex().as_str() == p.blake3),
            "official companion object sequence differs"
        );
        let mut pins = self.index.iter();
        index_pages(index, summary, |bytes, hash| {
            let pin = pins.next().context("unexpected index page")?;
            ensure!(
                bytes == pin.bytes && hash.to_hex().as_str() == pin.blake3,
                "official case index differs"
            );
            Ok(())
        })?;
        ensure!(pins.len() == 0, "incomplete official case index");
        Ok(())
    }
}

/// Recreate the exact binary pages for both flat and grouped commitments.
/// Hash rows directly from the portable spool without retaining page bytes.
pub(super) fn index_pages(
    index: std::fs::File,
    summary: &Summary,
    mut emit: impl FnMut(u64, blake3::Hash) -> Result<()>,
) -> Result<()> {
    let mut hash = blake3::Hasher::new();
    let mut n = 0;
    let mut remaining = summary
        .collections
        .iter()
        .map(|c| c.case_count as u64)
        .sum::<u64>();
    crate::evaluator_companions::encode_index(index, summary, |row| {
        remaining = remaining.checked_sub(1).context("unexpected index row")?;
        hash.update(row);
        n += row.len();
        if n == ROWS * WIDTH || remaining == 0 {
            emit(n as u64, hash.finalize())?;
            hash.reset();
            n = 0;
        }
        Ok(())
    })?;
    ensure!(remaining == 0, "incomplete official case index");
    Ok(())
}
