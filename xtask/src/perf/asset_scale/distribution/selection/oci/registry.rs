//! One loopback-only Distribution registry per campaign. All blobs and
//! uploads live in a size-limited tmpfs owned by a randomly labelled
//! container. No user-supplied endpoints, volumes or registry credentials.
use std::{
    path::Path,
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

use crate::perf::process::{
    self,
    ProcessSpec,
};

pub(super) const IMAGE: &str =
    "registry@sha256:5899cc96578f6bebce9d7cf8a910ced5f15b42ca5914544d2552ba8e89cfb92a";

fn docker(args: &[&str]) -> Result<String> {
    let args = ["--host", "unix:///var/run/docker.sock"]
        .into_iter()
        .chain(args.iter().copied())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let output = process::execute(&ProcessSpec {
        program: Path::new("docker"),
        args: &args,
        current_dir: None,
        env: &[],
        timeout: Duration::from_secs(60),
        stdout_limit: 4096,
        stderr_limit: 4096,
    })?;
    ensure!(
        output.exit_code == Some(0) && !output.timed_out && !output.stdout.truncated,
        "registry command failed: {}",
        output.stderr.text()
    );
    Ok(output.stdout.text().trim().into())
}

struct Owned(String);
impl Owned {
    fn ids(&self) -> Result<String> {
        docker(&[
            "ps",
            "-aq",
            "--no-trunc",
            "--filter",
            &format!("label={}", self.0),
        ])
    }
    fn cleanup(&self) -> Result<()> {
        let id = self.ids()?;
        if !id.is_empty() {
            ensure!(
                id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()),
                "ambiguous registry ownership"
            );
            docker(&["rm", "--force", "--volumes", &id])?;
        }
        ensure!(self.ids()?.is_empty(), "registry survived teardown");
        Ok(())
    }
    fn start(&self) -> Result<u16> {
        let id = docker(&[
            "run",
            "--detach",
            "--pull=never",
            "--label",
            &self.0,
            "--publish",
            "127.0.0.1::5000",
            "--tmpfs",
            "/var/lib/registry:rw,noexec,nosuid,size=4g",
            "--env",
            "REGISTRY_LOG_LEVEL=error",
            "--env",
            "REGISTRY_HTTP_RELATIVEURLS=true",
            IMAGE,
        ])?;
        ensure!(!id.is_empty() && self.ids()? == id);
        let port = docker(&["port", &id, "5000/tcp"])?;
        let port = port
            .strip_prefix("127.0.0.1:")
            .context("unexpected registry binding")?
            .parse::<u16>()?;
        let deadline = Instant::now() + Duration::from_secs(20);
        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(1))
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        while Instant::now() < deadline {
            if client
                .get(format!("http://127.0.0.1:{port}/v2/"))
                .send()
                .is_ok_and(|r| r.status() == 200)
            {
                return Ok(port);
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        anyhow::bail!("registry startup timed out")
    }
}

pub(super) fn run<T>(work: impl FnOnce(u16) -> Result<T>) -> Result<T> {
    let owner = Owned(format!("vigilo.perf.oci={:032x}", rand::random::<u128>()));
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        owner.start().and_then(work)
    }));
    owner
        .cleanup()
        .with_context(|| format!("check registry label {}", owner.0))?;
    result.unwrap_or_else(|p| std::panic::resume_unwind(p))
}
