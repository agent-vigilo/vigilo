//! Confine reads to opened directory handles. The only dynamic names are
//! ordinal numbers and volume names derived by the verified inventory parser.
use std::{
    collections::BTreeSet,
    io::{
        self,
        Read,
    },
    path::Path,
    sync::Arc,
    time::{
        Duration,
        Instant,
    },
};

use anyhow::{
    Result,
    ensure,
};
use cap_fs_ext::{
    DirExt,
    FollowSymlinks,
    MetadataExt,
    OpenOptionsFollowExt,
};
use cap_std::fs::{
    Dir,
    File,
    OpenOptions,
};
use tokio_util::sync::CancellationToken;

use crate::dataset_ingestion::sources::CaseFiles;

#[derive(Clone)]
pub(super) struct Budget {
    token: CancellationToken,
    deadline: Instant,
    // Every opened file inherits the import slot. A blocking copy can outlive
    // both its async caller and the other members of a failed upload batch.
    _admission: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
}
impl Budget {
    pub(super) fn new(
        token: &CancellationToken,
        seconds: u64,
        admission: Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Self {
        Self {
            token: token.clone(),
            _admission: admission.map(Arc::new),
            deadline: Instant::now() + Duration::from_secs(seconds),
        }
    }
    pub(super) fn check(&self) -> io::Result<()> {
        if self.token.is_cancelled() {
            // Interrupted would cause read_to_end and copy to retry forever.
            return Err(io::Error::other("transfer verification cancelled"));
        }
        if Instant::now() >= self.deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(())
    }
}

pub(super) struct Directory {
    handle: Dir,
    budget: Budget,
}

impl Directory {
    pub(super) fn root(path: &Path, budget: Budget) -> Result<Self> {
        budget.check()?;
        let name = path
            .file_name()
            .ok_or_else(|| anyhow::anyhow!("expected a named transfer directory"))?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = Dir::open_ambient_dir(parent, cap_std::ambient_authority())?;
        Ok(Self {
            handle: parent.open_dir_nofollow(name)?,
            budget,
        })
    }
    pub(super) fn child(&self, name: &str) -> Result<Self> {
        self.budget.check()?;
        Ok(Self {
            handle: self.handle.open_dir_nofollow(name)?,
            budget: self.budget.clone(),
        })
    }
    pub(super) fn exact(&self, names: impl IntoIterator<Item = String>) -> Result<()> {
        let mut pending = BTreeSet::new();
        for name in names {
            ensure!(pending.insert(name), "duplicate expected transfer member");
        }
        for entry in self.handle.entries()? {
            self.budget.check()?;
            let name = entry?.file_name();
            ensure!(
                name.to_str().is_some_and(|n| pending.remove(n)),
                "unexpected transfer member"
            );
        }
        ensure!(pending.is_empty(), "missing transfer member");
        Ok(())
    }
    pub(super) fn file(&self, name: &str) -> io::Result<CheckedFile> {
        self.budget.check()?;
        if !self.handle.symlink_metadata(name)?.is_file() {
            return Err(io::Error::other("expected regular transfer file"));
        }
        let mut opts = OpenOptions::new();
        opts.read(true).follow(FollowSymlinks::No);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            opts.custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32);
        }
        let file = self.handle.open_with(name, &opts)?;
        let meta = file.metadata()?;
        if !meta.is_file() || meta.nlink() != 1 {
            return Err(io::Error::other(
                "expected single-link regular transfer file",
            ));
        }
        Ok(CheckedFile {
            file,
            len: meta.len(),
            budget: self.budget.clone(),
        })
    }
    pub(super) fn read(&self, name: &str, cap: u64) -> Result<Vec<u8>> {
        let file = self.file(name)?;
        let len = file.len;
        ensure!((1..=cap).contains(&len), "invalid transfer metadata size");
        let mut out = Vec::with_capacity(len as usize);
        file.take(len + 1).read_to_end(&mut out)?;
        ensure!(out.len() as u64 == len, "transfer file changed during read");
        Ok(out)
    }
}

pub(super) struct CheckedFile {
    file: File,
    pub len: u64,
    budget: Budget,
}
impl Read for CheckedFile {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.budget.check()?;
        self.file.read(buf)
    }
}

pub(super) struct Cases {
    pub root: Directory,
    pub volumes: Directory,
}
impl CaseFiles for Cases {
    fn open(&self, path: &str) -> io::Result<Box<dyn Read + Send>> {
        let file = match path {
            "inventory.jsonl" => self.root.file(path)?,
            _ => {
                let name = path
                    .strip_prefix("volumes/")
                    .filter(|s| !s.contains(['/', '\\']) && !matches!(*s, "." | ".."))
                    .ok_or(io::ErrorKind::InvalidInput)?;
                self.volumes.file(name)?
            }
        };
        Ok(Box::new(file))
    }
}
