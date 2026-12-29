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

const ROWS: usize = 65536;
const WIDTH: usize = 17;

#[derive(Serialize, Deserialize, PartialEq)]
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
#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Assets {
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
    pub(super) fn check_summary(&self, s: &Summary) -> Result<()> {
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
        use tokio::io::AsyncReadExt;
        let mut hash = blake3::Hasher::new();
        let mut n = 0u64;
        let name = p.name();
        let idle = Duration::from_secs(limits.idle_seconds);
        let work = async {
            if let Some(dir) = &self.directory {
                let path = dir.join(&name);
                ensure!(
                    tokio::fs::symlink_metadata(&path).await?.is_file(),
                    "expected regular offline companion"
                );
                let mut input = tokio::fs::File::open(path).await?;
                let mut buf = vec![0; limits.buffer_bytes];
                loop {
                    let count = input.read(&mut buf).await?;
                    if count == 0 {
                        break;
                    }
                    n += count as u64;
                    ensure!(n <= p.bytes, "oversized offline companion");
                    hash.update(&buf[..count]);
                    out.write_all(&buf[..count]).await?;
                }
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
