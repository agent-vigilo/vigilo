//! Read only an explicitly pinned local mirror. Each operation owns an opened
//! directory capability and a shared admission slot until its blocking work
//! and private scratch files are gone. No HTTP client or discovery fallback
//! participates in this path.

use std::path::Path;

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
pub(super) struct Root(Dir);

impl Root {
    pub(super) fn open(path: &Path) -> Result<Self> {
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
        Self::regular(&dir, key)
    }
    pub(super) fn flat(path: &Path, key: &str) -> Result<cap_std::fs::File> {
        let root = Self::open(path)?;
        Ok(Self::regular(&root.0, key)?.0)
    }
    fn regular(dir: &Dir, key: &str) -> Result<(cap_std::fs::File, u64)> {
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
