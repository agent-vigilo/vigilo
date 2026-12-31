//! Read only an explicitly pinned local mirror. Each operation owns an opened
//! directory capability and a shared admission slot until its blocking work
//! and private scratch files are gone. No HTTP client or discovery fallback
//! participates in this path.

use std::{
    path::{
        Path,
        PathBuf,
    },
    sync::Arc,
};

use anyhow::{
    Context,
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
    OpenOptions,
};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use super::{
    Trust,
    directory::Snapshot,
    source::{
        Budget,
        Source,
    },
};
use crate::{
    evaluator_companions::CompanionLimits,
    operations::datasets::AssetLimits,
};

pub(super) struct Offline {
    root: PathBuf,
    pin: String,
    slots: Arc<Semaphore>,
    limits: CompanionLimits,
}

impl Offline {
    pub fn new(
        root: PathBuf,
        pin: String,
        limits: CompanionLimits,
        assets: AssetLimits,
    ) -> Result<Self> {
        Snapshot::selector(&pin)?;
        limits.validate(assets)?;
        Ok(Self {
            root,
            pin,
            slots: Arc::new(Semaphore::new(limits.transfer.concurrency)),
            limits,
        })
    }

    /// The callback sees an authenticated snapshot and may request only
    /// bounded objects. Neither the source nor a staged reader can escape.
    pub async fn read<T: Send + 'static>(
        &self,
        trust: Arc<Trust>,
        budget: Budget,
        cancel: &CancellationToken,
        work: impl FnOnce(&mut Source, Snapshot) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let token = cancel.child_token();
        let _guard = token.clone().drop_guard();
        let deadline = budget.deadline;
        let task = async {
            let slot = self.slots.clone().acquire_owned().await?;
            let (path, pin, limits) = (self.root.clone(), self.pin.clone(), self.limits);
            tokio::task::spawn_blocking(move || {
                let _slot = slot;
                budget.check(&token)?;
                let root = Root::open(&path).context("open offline evaluator mirror")?;
                let mut source = Source::new(root, budget, limits, token);
                let snapshot = source.snapshot(&pin, &trust)?;
                let result = work(&mut source, snapshot)?;
                source.check()?;
                Ok(result)
            })
            .await?
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => anyhow::bail!("offline evaluator read cancelled"),
            _ = tokio::time::sleep_until(deadline.into()) => anyhow::bail!("offline evaluator deadline exceeded"),
            result = task => result,
        }
    }
}

pub(super) struct Root(Dir);

impl Root {
    fn open(path: &Path) -> Result<Self> {
        let name = path
            .file_name()
            .context("expected named mirror directory")?;
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let dir = Dir::open_ambient_dir(parent, cap_std::ambient_authority())?;
        Ok(Self(dir.open_dir_nofollow(name)?))
    }

    /// Never open an arbitrary joined path. Check the actual handle too, in
    /// case the directory entry changed between inspection and open.
    pub(super) fn file(
        &self,
        repo: &str,
        kind: &str,
        key: &str,
    ) -> Result<(cap_std::fs::File, u64)> {
        let dir = self.0.open_dir_nofollow(repo)?.open_dir_nofollow(kind)?;
        ensure!(
            dir.symlink_metadata(key)?.is_file(),
            "expected regular mirror file"
        );
        let mut opts = OpenOptions::new();
        opts.read(true).follow(FollowSymlinks::No);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            opts.custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32);
        }
        let file = dir.open_with(key, &opts)?;
        let meta = file.metadata()?;
        ensure!(
            meta.is_file() && meta.nlink() == 1,
            "expected single-link regular mirror file"
        );
        Ok((file, meta.len()))
    }
}
