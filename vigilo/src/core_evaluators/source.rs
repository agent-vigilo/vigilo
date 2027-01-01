//! Bounded reads for signed official discovery and release evidence.
//! One admitted worker owns a pinned mirror or a registry session. Locators
//! select untrusted manifests. The pure verifiers bind their layers to the
//! signed bytes. Large blobs remain private until length and digest checks
//! pass. A partial read requires its own independently authenticated pin.

pub(super) mod cases;
use std::{
    io::{
        Read,
        Seek,
        Write,
    },
    path::PathBuf,
    sync::{
        Arc,
        OnceLock,
    },
    time::{
        Duration,
        Instant,
    },
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use aws_lc_rs::digest::{
    Context as Sha256,
    SHA256,
};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use super::{
    MAX_CATALOG,
    SignedOfficialManifest,
    Trust,
    directory::{
        Current,
        MAX_SUCCESSORS,
        PAGE_BYTES,
        Snapshot,
    },
    offline::Root,
    online::{
        EXCHANGES_PER_READ,
        Object,
        Registry,
        Session,
    },
    record::{
        Pin,
        VerifiedRecord,
        oci::{
            self,
            Address,
            Layer,
            Payload,
        },
    },
    valid_hash,
};
use crate::{
    contracts::official::{
        Checkpoint,
        Name,
        ResolvedSnapshot,
        SnapshotPin,
    },
    evaluator_companions::CompanionLimits,
    operations::datasets::AssetLimits,
};

const MANIFEST_BYTES: u64 = 1 << 20;
const DIRECTORY: &str = "directory";

/// Count one logical read per manifest (including its locator) or blob.
/// Byte reservations include locator contents and are never refunded.
#[derive(Clone, Copy)]
pub(super) struct Budget {
    pub reads: u64,
    pub bytes: u64,
    pub deadline: Instant,
}
impl Budget {
    pub fn check(&self, cancel: &CancellationToken) -> Result<()> {
        ensure!(!cancel.is_cancelled(), "evaluator source read cancelled");
        ensure!(
            Instant::now() < self.deadline,
            "evaluator source deadline exceeded"
        );
        Ok(())
    }
}

pub(super) struct Repository(String);
impl Repository {
    pub fn evaluator(name: &str) -> Result<Self> {
        let name = Name::parse(name)?;
        Ok(Self(format!(
            "evaluator-{}",
            blake3::hash(name.as_str().as_bytes())
        )))
    }
}

#[derive(Clone)]
enum Location {
    Local(PathBuf, String),
    Remote(Registry, Option<String>),
}
enum Backend {
    Local(Root),
    Remote(Session),
}

#[derive(Clone)]
pub(crate) struct Reader {
    pub(super) accepted: Option<Checkpoint>,
    location: Location,
    slots: Arc<Semaphore>,
    limits: CompanionLimits,
}

impl Reader {
    pub(crate) fn offline(
        root: PathBuf,
        pin: String,
        limits: CompanionLimits,
        assets: AssetLimits,
    ) -> Result<Self> {
        SnapshotPin::parse(&pin)?;
        limits.validate(assets)?;
        Ok(Self {
            accepted: None,
            location: Location::Local(root, pin),
            slots: Arc::new(Semaphore::new(limits.transfer.concurrency)),
            limits,
        })
    }

    pub(crate) fn official(tls: &crate::tls::ClientPolicy) -> Result<Self> {
        Self::online(
            Registry::official(tls, u64::MAX)?,
            None,
            Default::default(),
            Default::default(),
        )
    }

    pub(crate) fn with_checkpoint(&self, accepted: Checkpoint) -> Self {
        Self {
            accepted: Some(accepted),
            ..self.clone()
        }
    }

    pub(super) fn pinned(&self) -> bool {
        !matches!(self.location, Location::Remote(_, None))
    }

    pub(super) fn online(
        registry: Registry,
        pin: Option<String>,
        limits: CompanionLimits,
        assets: AssetLimits,
    ) -> Result<Self> {
        if let Some(pin) = &pin {
            SnapshotPin::parse(pin)?;
        }
        limits.validate(assets)?;
        Ok(Self {
            accepted: None,
            location: Location::Remote(registry, pin),
            slots: Arc::new(Semaphore::new(limits.transfer.concurrency)),
            limits,
        })
    }

    /// Bind a continuation before any I/O. Clones share the admission pool
    /// and client. Neither a configured pin nor a tighter cap can be overridden.
    pub(super) fn scoped(&self, requested: Option<SnapshotPin>, exchanges: u64) -> Result<Self> {
        let mut scoped = self.clone();
        let bound = match &mut scoped.location {
            Location::Local(_, pin) => Some(pin),
            Location::Remote(registry, pin) => {
                let catchup = if self.accepted.is_some() && requested.is_none() && pin.is_none() {
                    (MAX_SUCCESSORS - 1) as u64 * 3 * EXCHANGES_PER_READ
                } else {
                    0
                };
                registry.cap_exchanges(exchanges.saturating_add(catchup));
                if pin.is_none() {
                    *pin = requested.map(|p| p.encode());
                }
                pin.as_mut()
            }
        };
        if let (Some(pin), Some(requested)) = (bound, requested) {
            ensure!(
                SnapshotPin::parse(pin)? == requested,
                "official snapshot conflicts with source"
            );
        }
        Ok(scoped)
    }

    /// The callback sees an authenticated snapshot and may request only
    /// bounded objects. Neither the source nor a staged reader can escape.
    pub(super) async fn read<T: Send + 'static>(
        &self,
        trust: Arc<Trust>,
        budget: Budget,
        cancel: &CancellationToken,
        work: impl FnOnce(&mut Source, Snapshot) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.worker(trust, budget, cancel, false, move |mut source, root, _| {
            let result = work(&mut source, root)?;
            source.check()?;
            Ok(result)
        })
        .await
        .map(|(_, value)| value)
    }

    /// Make the resolved pin available inside the admitted operation so
    /// cursors and failure context refer to exactly the authenticated root.
    pub(super) async fn read_with_pin<T: Send + 'static>(
        &self,
        trust: Arc<Trust>,
        budget: Budget,
        cancel: &CancellationToken,
        work: impl FnOnce(&mut Source, Snapshot, &str) -> Result<T> + Send + 'static,
    ) -> Result<(String, T)> {
        self.admitted(trust, budget, cancel, move |mut source, root, pin| {
            let result = work(&mut source, root, pin)?;
            source.check()?;
            Ok(result)
        })
        .await
    }

    /// Installation may carry this session through sequential blocking reads.
    /// The slot follows the session even if the async owner drops its future.
    pub(super) async fn admitted<T: Send + 'static>(
        &self,
        trust: Arc<Trust>,
        budget: Budget,
        cancel: &CancellationToken,
        work: impl FnOnce(Source, Snapshot, &str) -> Result<T> + Send + 'static,
    ) -> Result<(String, T)> {
        self.worker(trust, budget, cancel, true, work).await
    }

    /// Raw object consumers preserve their exact transport error. Only
    /// snapshot-aware operations expose a continuation on failure.
    async fn worker<T: Send + 'static>(
        &self,
        trust: Arc<Trust>,
        budget: Budget,
        cancel: &CancellationToken,
        report_pin: bool,
        work: impl FnOnce(Source, Snapshot, &str) -> Result<T> + Send + 'static,
    ) -> Result<(String, T)> {
        let observed = Arc::new(OnceLock::new());
        let worker_pin = observed.clone();
        let token = cancel.child_token();
        let guard = token.clone().drop_guard();
        let deadline = budget.deadline;
        let task = async {
            let slot = self.slots.clone().acquire_owned().await?;
            let (location, limits) = (self.location.clone(), self.limits);
            tokio::task::spawn_blocking(move || {
                budget.check(&token)?;
                let (backend, pin) = match location {
                    Location::Local(path, pin) => (
                        Backend::Local(Root::open(&path).context("open evaluator source mirror")?),
                        Some(pin),
                    ),
                    Location::Remote(registry, pin) => (Backend::Remote(registry.session()), pin),
                };
                let mut source = Source {
                    _slot: slot,
                    backend,
                    budget,
                    limits,
                    cancel: token,
                };
                let (snapshot, selected) = match pin {
                    Some(pin) => (source.snapshot(&pin, &trust)?, pin),
                    None => source.discover("current", &trust)?,
                };
                if report_pin {
                    worker_pin
                        .set(SnapshotPin::parse(&selected)?)
                        .expect("one authenticated selection");
                }
                let result = work(source, snapshot, &selected)?;
                Ok((selected, result))
            })
            .await?
        };
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(anyhow::anyhow!("evaluator source read cancelled")),
            _ = tokio::time::sleep_until(deadline.into()) => Err(anyhow::anyhow!("evaluator source deadline exceeded")),
            result = task => result,
        };
        if result.is_ok() {
            guard.disarm();
        }
        result.map_err(|error| match observed.get() {
            Some(pin) => error.context(ResolvedSnapshot(*pin)),
            None => error,
        })
    }
}

pub(super) struct Source {
    _slot: tokio::sync::OwnedSemaphorePermit,
    backend: Backend,
    budget: Budget,
    limits: CompanionLimits,
    cancel: CancellationToken,
}

impl Source {
    pub(super) fn payload_budget(&mut self, count: usize, archives: u64) {
        self.budget.reads = 2 * count as u64;
        self.budget.bytes = archives + count as u64 * MANIFEST_BYTES;
    }

    /// Isolate metadata views and payloads under one immutable deadline.
    pub(super) fn exchange_budget(&mut self, mut next: Budget) -> Budget {
        next.deadline = self.budget.deadline;
        std::mem::replace(&mut self.budget, next)
    }
    #[cfg(feature = "evaluator-oci-services")]
    pub fn remaining(&self) -> (u64, u64, u64) {
        let exchanges = match &self.backend {
            Backend::Local(_) => 0,
            Backend::Remote(session) => session.remaining_exchanges(),
        };
        (self.budget.reads, self.budget.bytes, exchanges)
    }

    pub fn check(&self) -> Result<()> {
        self.budget.check(&self.cancel)
    }

    fn begin(&mut self) -> Result<Instant> {
        self.check()?;
        self.budget.reads = self
            .budget
            .reads
            .checked_sub(1)
            .context("mirror read budget exhausted")?;
        Ok(Instant::now())
    }

    fn open(
        &mut self,
        repo: &str,
        kind: &str,
        key: &str,
        limit: u64,
        exact: bool,
    ) -> Result<(cap_std::fs::File, u64)> {
        self.check()?;
        let Backend::Local(root) = &self.backend else {
            anyhow::bail!("local mirror unavailable")
        };
        let (file, len) = root
            .file(repo, kind, key)
            .with_context(|| format!("open mirror {repo}/{kind}/{key}"))?;
        ensure!(
            (1..=limit).contains(&len) && (!exact || len == limit),
            "invalid mirror {kind} size"
        );
        self.budget.bytes = self
            .budget
            .bytes
            .checked_sub(len)
            .context("mirror byte budget exhausted")?;
        Ok((file, len))
    }

    fn metadata(
        &mut self,
        repo: &str,
        kind: &str,
        digest: &str,
        size: Option<u64>,
        start: Instant,
    ) -> Result<Vec<u8>> {
        let key = hex(digest)?;
        if let Backend::Remote(session) = &mut self.backend {
            let object = if kind == "manifests" {
                Object::Manifest {
                    selector: digest,
                    size,
                }
            } else {
                Object::Blob {
                    digest,
                    size: size.context("missing blob size")?,
                    span: None,
                }
            };
            return session.fetch(
                repo,
                object,
                &mut self.budget,
                self.limits.transfer,
                &self.cancel,
                None,
            );
        }
        let (file, len) = self.open(
            repo,
            kind,
            key,
            size.unwrap_or(MANIFEST_BYTES),
            size.is_some(),
        )?;
        let mut bytes = Vec::with_capacity(len as usize);
        let (sha, _) = self
            .copy(file, &mut bytes, len, start)
            .with_context(|| format!("read mirror {kind} {digest}"))?;
        ensure!(sha == digest, "mirror {kind} digest differs");
        Ok(bytes)
    }

    fn manifest(&mut self, repo: &str, address: &Address) -> Result<Vec<u8>> {
        address.validate()?;
        let start = self.begin()?;
        self.metadata(
            repo,
            "manifests",
            &address.digest,
            Some(address.bytes),
            start,
        )
    }

    fn locate(&mut self, repo: &str, tag: String) -> Result<Vec<u8>> {
        let start = self.begin()?;
        if let Backend::Remote(session) = &mut self.backend {
            return session.fetch(
                repo,
                Object::Manifest {
                    selector: &tag,
                    size: None,
                },
                &mut self.budget,
                self.limits.transfer,
                &self.cancel,
                None,
            );
        }
        let (file, len) = self.open(repo, "locators", &tag, 71, true)?;
        let mut locator = Vec::with_capacity(71);
        self.copy(file, &mut locator, len, start)?;
        self.metadata(
            repo,
            "manifests",
            std::str::from_utf8(&locator)?,
            None,
            start,
        )
    }

    fn blob(&mut self, repo: &str, layer: &Layer) -> Result<Vec<u8>> {
        ensure!(layer.size <= MAX_CATALOG, "oversized mirror metadata");
        let start = self.begin()?;
        self.metadata(repo, "blobs", &layer.digest, Some(layer.size), start)
    }

    fn proof(&mut self, repo: &str, m: &[u8], cap: u64) -> Result<SignedOfficialManifest> {
        let [body, sig] = oci::proof_layers(m, cap)?;
        Ok(SignedOfficialManifest {
            manifest: self.blob(repo, &body)?,
            signature: self.blob(repo, &sig)?,
        })
    }

    pub(super) fn remote(&self) -> bool {
        matches!(self.backend, Backend::Remote(_))
    }
    pub(super) fn discover(&mut self, tag: &str, trust: &Trust) -> Result<(Snapshot, String)> {
        ensure!(
            matches!(self.backend, Backend::Remote(_)),
            "discovery requires online source"
        );
        let m = self.locate(DIRECTORY, tag.to_owned())?;
        let proof = self.proof(DIRECTORY, &m, MANIFEST_BYTES)?;
        let snapshot = Snapshot::authenticate(trust, proof)?;
        let pin = snapshot.manifest_pin(&m)?;
        Ok((snapshot, pin))
    }

    /// Verify current against a caller baseline before reading any directory pages.
    /// The observed root already consumed its ordinary budget. Predecessors have
    /// separate read and transfer allowances under the same slot and deadline.
    pub(super) fn compare_head(
        &mut self,
        head: Snapshot,
        pin: SnapshotPin,
        accepted: Option<Checkpoint>,
        trust: &Trust,
    ) -> Result<(Snapshot, Current)> {
        let distance = accepted.map_or(1, |prior| {
            head.generation().saturating_sub(prior.generation)
        });
        ensure!(
            distance <= MAX_SUCCESSORS as u64,
            "checkpoint gap exceeds catch-up limit"
        );
        let mut chain = vec![head];
        if distance > 1 {
            let extra = distance - 1;
            let catchup = Budget {
                reads: 3 * extra,
                bytes: extra * (2 * MANIFEST_BYTES + super::MAX_SIGNATURE_BYTES),
                deadline: self.budget.deadline,
            };
            let ordinary = std::mem::replace(&mut self.budget, catchup);
            for _ in 0..extra {
                let successor = chain.last().unwrap();
                let prior = self.predecessor(successor, trust)?;
                ensure!(
                    prior.generation() == successor.generation() - 1,
                    "checkpoint generation gap"
                );
                chain.push(prior);
            }
            self.budget = ordinary;
            chain.reverse();
        }
        // Each authenticated body is capped at 1 MiB by discover.
        let current = Current::verify(accepted, &chain, pin)?;
        Ok((chain.pop().unwrap(), current))
    }

    /// Follow one authenticated link. The caller verifies the complete bounded
    /// chain with directory::evaluate before advancing a checkpoint.
    pub fn predecessor(&mut self, snapshot: &Snapshot, trust: &Trust) -> Result<Snapshot> {
        let expected = snapshot.previous().context("no previous generation")?;
        let (prior, _) = self.discover(&format!("root-{expected}"), trust)?;
        ensure!(
            blake3::hash(&prior.proof().manifest).to_hex().as_str() == expected,
            "predecessor digest differs"
        );
        Ok(prior)
    }

    pub(super) fn snapshot(&mut self, pin: &str, trust: &Trust) -> Result<Snapshot> {
        let digest = SnapshotPin::parse(pin)?.manifest;
        let start = self.begin()?;
        let m = self.metadata(
            DIRECTORY,
            "manifests",
            &oci::digest_text(&digest),
            None,
            start,
        )?;
        let root = Snapshot::authenticate(trust, self.proof(DIRECTORY, &m, MANIFEST_BYTES)?)?;
        root.check_pin(pin, &m)?;
        Ok(root)
    }

    pub fn page(&mut self, pin: &Pin) -> Result<Vec<u8>> {
        pin.validate(PAGE_BYTES)?;
        let m = self.locate(DIRECTORY, format!("page-{}", pin.blake3))?;
        let page = self.blob(DIRECTORY, &oci::directory_page(&m, pin.bytes)?)?;
        pin.check(&page)?;
        Ok(page)
    }

    /// Return the exact evidence for History::authenticate. Only that check
    /// establishes the original release authority.
    pub fn original(
        &mut self,
        repo: &Repository,
        address: &Address,
    ) -> Result<(Vec<u8>, SignedOfficialManifest)> {
        let m = self.manifest(&repo.0, address)?;
        let proof = self.proof(&repo.0, &m, MAX_CATALOG)?;
        Ok((m, proof))
    }

    pub fn payload(&mut self, repo: &Repository, address: &Address) -> Result<Vec<u8>> {
        self.manifest(&repo.0, address)
    }

    pub fn archive<T>(
        &mut self,
        repo: &Repository,
        payload: &Payload,
        pin: &Pin,
        max_bytes: u64,
        consume: impl FnOnce(&mut dyn Read) -> Result<T>,
    ) -> Result<T> {
        pin.validate(max_bytes)?;
        self.staged(repo, payload.archive_layer(), pin, None, consume)
    }

    /// Fetch only one authenticated member. Group and offset are relative to
    /// the verified record and the selected descriptor page respectively.
    pub fn member<T>(
        &mut self,
        repo: &Repository,
        record: &VerifiedRecord,
        payload: &Payload,
        group: usize,
        offset: usize,
        consume: impl FnOnce(&mut dyn Read) -> Result<T>,
    ) -> Result<T> {
        let page = self.blob(&repo.0, payload.descriptor(group)?)?;
        let pins = record.verify_group(payload, group, &page)?;
        let pin = pins.get(offset).context("unknown group member")?;
        // The first object is the inventory. All other objects are volumes
        // or fixed-width index pages whose signed lengths were checked above.
        let cap = if (group, offset) == (0, 0) {
            self.limits.inventory_bytes
        } else {
            self.limits.volume_bytes
        };
        pin.validate(cap)?;
        let m = self.locate(&repo.0, format!("group-{}", blake3::hash(&page)))?;
        let layer = oci::member(&m, &pins, offset)?;
        self.staged(repo, &layer, pin, None, consume)
    }

    /// Only complete independently pinned subobjects may use a range.
    pub fn range<T>(
        &mut self,
        repo: &Repository,
        layer: &Layer,
        offset: u64,
        pin: &Pin,
        consume: impl FnOnce(&mut dyn Read) -> Result<T>,
    ) -> Result<T> {
        pin.validate(self.limits.volume_bytes)?;
        ensure!(
            matches!(self.backend, Backend::Remote(_))
                && offset
                    .checked_add(pin.bytes)
                    .is_some_and(|end| end <= layer.size),
            "invalid online range"
        );
        self.staged(repo, layer, pin, Some(offset), consume)
    }

    fn staged<T>(
        &mut self,
        repo: &Repository,
        layer: &Layer,
        pin: &Pin,
        offset: Option<u64>,
        consume: impl FnOnce(&mut dyn Read) -> Result<T>,
    ) -> Result<T> {
        let mut scratch = tempfile::tempfile()?;
        self.stage_into(repo, layer, pin, offset, &mut scratch)?;
        consume(&mut Staged {
            file: scratch,
            source: self,
        })
    }

    pub(super) fn scorer(
        &mut self,
        repo: &Repository,
        payload: &Payload,
        pin: &Pin,
    ) -> Result<tempfile::NamedTempFile> {
        let mut file = tempfile::NamedTempFile::new()?;
        self.stage_into(repo, payload.archive_layer(), pin, None, file.as_file_mut())?;
        Ok(file)
    }
    fn stage_into(
        &mut self,
        repo: &Repository,
        layer: &Layer,
        pin: &Pin,
        offset: Option<u64>,
        scratch: &mut std::fs::File,
    ) -> Result<()> {
        let start = self.begin()?;
        ensure!(
            (offset.is_some() || layer.size == pin.bytes)
                && pin.bytes
                    <= self.limits.transfer.disk_bytes / self.limits.transfer.concurrency as u64,
            "invalid mirror scratch size"
        );

        if let Backend::Remote(session) = &mut self.backend {
            let object = Object::Blob {
                digest: &layer.digest,
                size: layer.size,
                span: offset.map(|start| (start, pin.bytes)),
            };
            session.fetch(
                &repo.0,
                object,
                &mut self.budget,
                self.limits.transfer,
                &self.cancel,
                Some((scratch, pin)),
            )?;
        } else {
            let (file, len) = self.open(&repo.0, "blobs", hex(&layer.digest)?, layer.size, true)?;

            let (sha, b3) = self
                .copy(file, &mut *scratch, len, start)
                .with_context(|| format!("stage mirror blob {}", layer.digest))?;
            ensure!(
                sha == layer.digest && b3.to_hex().as_str() == pin.blake3,
                "mirror blob digest differs"
            );
        }
        scratch.rewind()?;
        self.check()
    }
    fn copy(
        &self,
        mut file: impl Read,
        mut out: impl Write,
        len: u64,
        start: Instant,
    ) -> Result<(String, blake3::Hash)> {
        let mut sha = Sha256::new(&SHA256);
        let mut b3 = blake3::Hasher::new();
        let mut remaining = len;
        let mut buf = vec![0; self.limits.transfer.buffer_bytes.min(len as usize)];
        let mut last = start;
        loop {
            self.check()?;
            let cap = buf.len().min(remaining as usize + 1);
            let n = file.read(&mut buf[..cap])?;
            ensure!(n as u64 <= remaining, "mirror file grew during read");
            if n > 0 {
                out.write_all(&buf[..n])?;
                sha.update(&buf[..n]);
                b3.update(&buf[..n]);
                remaining -= n as u64;
            }
            self.check()?;
            ensure!(
                start.elapsed() < Duration::from_secs(self.limits.transfer.request_seconds)
                    && last.elapsed() < Duration::from_secs(self.limits.transfer.idle_seconds),
                "mirror read timed out"
            );
            if n == 0 {
                break;
            }
            last = Instant::now();
        }
        ensure!(remaining == 0, "mirror file truncated during read");
        Ok((
            oci::digest_text(sha.finish().as_ref().try_into()?),
            b3.finalize(),
        ))
    }
}

/// The consumer can outlive the async caller while unwinding blocking work.
/// Keep checking the operation even after integrity verification has finished.
struct Staged<'a> {
    file: std::fs::File,
    source: &'a Source,
}
impl Read for Staged<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.source.check().map_err(std::io::Error::other)?;
        let n = self.file.read(buf)?;
        self.source.check().map_err(std::io::Error::other)?;
        Ok(n)
    }
}

fn hex(digest: &str) -> Result<&str> {
    digest
        .strip_prefix("sha256:")
        .filter(|key| valid_hash(key))
        .context("invalid mirror digest")
}
