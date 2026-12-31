//! Bounded reads for signed official discovery and release evidence.
//! Only typed repository and object identities become mirror paths. Locators
//! select untrusted manifests. The pure verifiers bind their layers to the
//! signed bytes. Large blobs remain private until length and both digests pass.

use std::{
    io::{
        Read,
        Seek,
        Write,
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
use tokio_util::sync::CancellationToken;

use super::{
    MAX_CATALOG,
    SignedOfficialManifest,
    Trust,
    directory::{
        PAGE_BYTES,
        Snapshot,
    },
    offline::Root,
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
    contracts::evaluator_ref::{
        MAX_REFERENCE_BYTES,
        validate_identity,
    },
    evaluator_companions::CompanionLimits,
};

const MANIFEST_BYTES: u64 = 1 << 20;
const DIRECTORY: &str = "directory";

/// Count one logical read per manifest (including its locator) or blob.
/// Byte reservations include locator contents and are never refunded.
pub(super) struct Budget {
    pub reads: u64,
    pub bytes: u64,
    pub deadline: Instant,
}
impl Budget {
    pub fn check(&self, cancel: &CancellationToken) -> Result<()> {
        ensure!(!cancel.is_cancelled(), "offline evaluator read cancelled");
        ensure!(
            Instant::now() < self.deadline,
            "offline evaluator deadline exceeded"
        );
        Ok(())
    }
}

pub(super) struct Repository(String);
impl Repository {
    pub fn evaluator(name: &str) -> Result<Self> {
        ensure!(
            name.len() <= MAX_REFERENCE_BYTES - "vigilo/:0.0.0".len(),
            "official name too long"
        );
        validate_identity(name, "0.0.0")?;
        Ok(Self(format!("evaluator-{}", blake3::hash(name.as_bytes()))))
    }
}

pub(super) struct Source {
    root: Root,
    budget: Budget,
    limits: CompanionLimits,
    cancel: CancellationToken,
}

impl Source {
    pub fn new(
        root: Root,
        budget: Budget,
        limits: CompanionLimits,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            root,
            budget,
            limits,
            cancel,
        }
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
        let (file, len) = self
            .root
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

    pub fn snapshot(&mut self, pin: &str, trust: &Trust) -> Result<Snapshot> {
        let (digest, _) = Snapshot::selector(pin)?;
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
        self.staged(repo, payload.archive_layer(), pin, consume)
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
        self.staged(repo, &layer, pin, consume)
    }

    fn staged<T>(
        &mut self,
        repo: &Repository,
        layer: &Layer,
        pin: &Pin,
        consume: impl FnOnce(&mut dyn Read) -> Result<T>,
    ) -> Result<T> {
        let start = self.begin()?;
        ensure!(
            layer.size == pin.bytes
                && layer.size
                    <= self.limits.transfer.disk_bytes / self.limits.transfer.concurrency as u64,
            "invalid mirror scratch size"
        );
        let (file, len) = self.open(&repo.0, "blobs", hex(&layer.digest)?, layer.size, true)?;
        let mut scratch = tempfile::tempfile()?;
        let (sha, b3) = self
            .copy(file, &mut scratch, len, start)
            .with_context(|| format!("stage mirror blob {}", layer.digest))?;
        ensure!(
            sha == layer.digest && b3.to_hex().as_str() == pin.blake3,
            "mirror blob digest differs"
        );
        scratch.rewind()?;
        self.check()?;
        consume(&mut Staged {
            file: scratch,
            source: self,
        })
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
