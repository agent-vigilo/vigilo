//! Stage under a host-selected parent. The final rename must atomically
//! refuse an existing destination, even if another writer just created it.
use std::{
    io,
    path::Path,
};

use tempfile::TempDir;

pub(super) fn stage(destination: &Path) -> io::Result<TempDir> {
    if destination.file_name().is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a new directory name",
        ));
    }
    match destination.symlink_metadata() {
        Ok(_) => return Err(io::Error::from(io::ErrorKind::AlreadyExists)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    builder.prefix(".vigilo-export-").tempdir_in(parent)
}

pub(super) fn commit(dir: TempDir, destination: &Path) -> io::Result<()> {
    rename(dir.path(), destination)?;
    // Do not remove a different object that may later occupy the scratch path.
    let _ = dir.keep();
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
fn rename(src: &Path, dst: &Path) -> io::Result<()> {
    use rustix::fs::{
        CWD,
        RenameFlags,
        renameat_with,
    };
    Ok(renameat_with(CWD, src, CWD, dst, RenameFlags::NOREPLACE)?)
}

#[cfg(windows)]
fn rename(src: &Path, dst: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    fn wide(path: &Path) -> io::Result<Vec<u16>> {
        let mut units: Vec<_> = path.as_os_str().encode_wide().collect();
        if units.contains(&0) {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        }
        units.push(0);
        Ok(units)
    }
    let src = wide(src)?;
    let dst = wide(dst)?;
    // SAFETY: both terminated buffers live through this call. No replacement
    // or cross-volume copy is permitted without the corresponding flags.
    let ok = unsafe {
        windows_sys::Win32::Storage::FileSystem::MoveFileExW(src.as_ptr(), dst.as_ptr(), 0)
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_vendor = "apple",
    windows
)))]
fn rename(_src: &Path, _dst: &Path) -> io::Result<()> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn late_destination_is_preserved_and_owned_scratch_removed() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let target = root.path().join("bundle");
        let dir = stage(&target)?;
        std::fs::write(dir.path().join("inventory.json"), b"complete")?;
        std::fs::create_dir(&target)?;
        assert!(commit(dir, &target).is_err());
        assert_eq!(target.read_dir()?.count(), 0);
        assert_eq!(root.path().read_dir()?.count(), 1);
        Ok(())
    }

    #[test]
    fn competing_exports_never_mix_files() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let target = root.path().join("bundle");
        let first = stage(&target)?;
        let second = stage(&target)?;
        std::fs::write(first.path().join("one"), b"one")?;
        std::fs::write(second.path().join("two"), b"two")?;
        commit(first, &target)?;
        assert!(commit(second, &target).is_err());
        assert_eq!(std::fs::read(target.join("one"))?, b"one");
        assert_eq!(target.read_dir()?.count(), 1);
        assert_eq!(root.path().read_dir()?.count(), 1);
        Ok(())
    }
}
