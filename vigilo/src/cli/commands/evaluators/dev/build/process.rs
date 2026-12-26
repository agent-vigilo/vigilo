//! Supervise frozen Cargo subprocesses. Both pipes must drain concurrently,
//! even after the diagnostic limit. Keep the process group alive until the
//! readers finish so a cancelled build cannot leave rustc holding a pipe.

use std::{
    env,
    future::Future,
    path::Path,
    process::Stdio,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use tokio::{
    io::{
        AsyncRead,
        AsyncReadExt,
    },
    process::{
        ChildStdout,
        Command,
    },
};

const DIAGNOSTIC_LIMIT: usize = 1024 * 1024;

fn cargo(root: &Path) -> Command {
    let mut cmd = Command::new("cargo");
    cmd.current_dir(root)
        .env_clear()
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for name in [
        "PATH",
        "HOME",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "RUSTUP_TOOLCHAIN",
        "USERPROFILE",
        "SystemRoot",
        "TEMP",
        "TMP",
        "TMPDIR",
    ] {
        if let Some(value) = env::var_os(name) {
            cmd.env(name, value);
        }
    }
    cmd.env("RUSTUP_AUTO_INSTALL", "0")
        .env("CARGO_NET_OFFLINE", "true");
    cmd
}

async fn diagnostics(mut input: impl AsyncRead + Unpin) -> Result<String> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 8192];
    let mut truncated = false;
    loop {
        let n = input.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        let keep = n.min(DIAGNOSTIC_LIMIT - buffer.len());
        buffer.extend_from_slice(&chunk[..keep]);
        truncated |= keep < n;
    }
    let mut text = String::from_utf8_lossy(&buffer).into_owned();
    if truncated {
        text.push_str("\n[Cargo diagnostics truncated]");
    }
    Ok(text)
}

pub(super) async fn run<T, F: Future<Output = Result<T>>>(
    root: &Path,
    manifest: &Path,
    args: &[&str],
    read: impl FnOnce(ChildStdout) -> F,
) -> Result<T> {
    let mut cmd = cargo(root);
    cmd.args(args)
        .args(["--frozen", "--manifest-path"])
        .arg(manifest);
    #[cfg(unix)]
    cmd.process_group(0);
    let mut child = cmd
        .spawn()
        .context("start frozen Cargo (install Cargo and wasm32-wasip2 first)")?;
    let group = Group::attach(&child)?;
    let stdout = child.stdout.take().context("missing Cargo stdout")?;
    let stderr = child.stderr.take().context("missing Cargo stderr")?;
    let (output, errors) = tokio::try_join!(read(stdout), diagnostics(stderr))?;
    let status = child.wait().await.context("wait for Cargo")?;
    group.finished();
    ensure!(
        status.success(),
        "cargo {} --frozen failed ({status}): {errors}",
        args[0]
    );
    Ok(output)
}

#[cfg(unix)]
struct Group(Option<rustix::process::Pid>);

#[cfg(unix)]
impl Group {
    fn attach(child: &tokio::process::Child) -> Result<Self> {
        let pid = child.id().context("missing Cargo process ID")?;
        Ok(Self(Some(
            rustix::process::Pid::from_raw(pid as i32).context("invalid Cargo process ID")?,
        )))
    }
    fn finished(mut self) {
        // Never signal a numeric ID after wait has released it for reuse.
        self.0 = None;
    }
}

#[cfg(unix)]
impl Drop for Group {
    fn drop(&mut self) {
        if let Some(pid) = self.0 {
            let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
        }
    }
}

#[cfg(windows)]
struct Group {
    _job: std::os::windows::io::OwnedHandle,
}

#[cfg(windows)]
impl Group {
    fn attach(child: &tokio::process::Child) -> Result<Self> {
        use std::os::windows::io::{
            FromRawHandle,
            OwnedHandle,
        };

        use windows_sys::Win32::System::JobObjects::*;
        let process = child.raw_handle().context("missing Cargo handle")?;
        // SAFETY: the unnamed job has a single owner. Cargo remains borrowed
        // during assignment and all pointers refer to live, sized values.
        unsafe {
            let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
            if job.is_null() {
                return Err(std::io::Error::last_os_error().into());
            }
            let owned = OwnedHandle::from_raw_handle(job);
            let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            if SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                (&raw const info).cast(),
                size_of_val(&info) as u32,
            ) == 0
                || AssignProcessToJobObject(job, process) == 0
            {
                return Err(std::io::Error::last_os_error().into());
            }
            Ok(Self { _job: owned })
        }
    }
    // Closing the job also cleans up any remaining descendants.
    fn finished(self) {}
}

#[tokio::test]
async fn drains_diagnostics_even_after_the_limit() {
    for size in [DIAGNOSTIC_LIMIT, DIAGNOSTIC_LIMIT + 1] {
        let input = vec![b'x'; size];
        let mut reader = input.as_slice();
        let output = diagnostics(&mut reader).await.unwrap();
        assert!(reader.is_empty());
        assert!(output.starts_with(&"x".repeat(DIAGNOSTIC_LIMIT)));
        assert_eq!(output.contains("truncated"), size > DIAGNOSTIC_LIMIT);
    }
}
