//! Publishes the repository's example into a Compose-only local registry.
//!
//! PostgreSQL capability, peer identity, socket, namespace, and object gateway
//! are fixed by dev tooling. The release CLI handles ordinary signed publication.

use std::{
    env,
    fs,
    path::Path,
    time::Duration,
};

use anyhow::{
    Context as _,
    Result,
    ensure,
};
use postgres::{
    Client,
    NoTls,
};
use serde::Deserialize;
use url::Url;

use crate::{
    evaluator_signing::{
        self,
        Signer,
    },
    perf::process::{
        ProcessSpec,
        execute_isolated,
    },
};

const SOCKET: &str = "/var/run/postgresql";
const ROLE: &str = "vigilo_local_bootstrap";
const DATABASE: &str = "agent_vigilo";
const WORKSPACE: &str = "/workspace";
const EVALUATOR: &str = "evaluators/sentiment-basic-en";

#[derive(Deserialize)]
struct Package {
    name: String,
    version: String,
    publication_id: String,
}

#[derive(Deserialize)]
struct PackageOutput {
    data: Package,
}

/// Checks the dev database gate before preparing or uploading evaluator bytes.
pub(crate) fn run() -> Result<()> {
    let mut control = Client::configure()
        .host_path(SOCKET)
        .port(5432)
        .user(ROLE)
        .dbname(DATABASE)
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=5000")
        .connect(NoTls)
        .context("connect to the provisioned dev PostgreSQL socket")?;
    check_capability(&mut control)?;

    let workspace = Path::new(WORKSPACE);
    let binary = env::current_exe()?.with_file_name("vigilo");
    let mut child_env = Vec::new();
    for name in [
        "PATH",
        "HOME",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "DEV_S3_ACCESS_KEY_ID",
        "DEV_S3_SECRET_ACCESS_KEY",
    ] {
        if let Some(value) = env::var_os(name) {
            child_env.push((
                name.to_owned(),
                value
                    .into_string()
                    .map_err(|_| anyhow::anyhow!("invalid {name}"))?,
            ));
        }
    }
    child_env.push((
        "VIGILO_EVALUATOR_REGISTRY_ENDPOINT".into(),
        "http://ceph:3900".into(),
    ));
    let invoke = |args: Vec<String>| -> Result<Vec<u8>> {
        let outcome = execute_isolated(&ProcessSpec {
            program: &binary,
            args: &args,
            current_dir: Some(workspace),
            env: &child_env,
            timeout: Duration::from_secs(360),
            stdout_limit: 64 * 1024,
            stderr_limit: 64 * 1024,
        })?;
        ensure!(
            outcome.exit_code == Some(0) && !outcome.timed_out && !outcome.stdout.truncated,
            "local evaluator command failed (exit {:?}): {}",
            outcome.exit_code,
            outcome.stderr.text()
        );
        Ok(outcome.stdout.data)
    };
    let scratch = tempfile::tempdir_in("/tmp")?;
    let archive = scratch.path().join("package.tar.gz");
    let archive_path = archive.to_string_lossy().into_owned();
    let packed: PackageOutput = serde_json::from_slice(&invoke(vec![
        "evaluator".into(),
        "package".into(),
        EVALUATOR.into(),
        "--release".into(),
        "--output".into(),
        archive_path.clone(),
    ])?)?;
    let Package {
        name,
        version,
        publication_id,
    } = packed.data;
    let evaluator = format!("local/{name}:{version}");

    let existing = control.query_opt(
        "SELECT publication_id FROM public.evaluator_package_releases
          WHERE namespace='local' AND name=$1 AND version=$2",
        &[&name, &version],
    )?;
    if let Some(existing) = existing {
        let stored: &str = existing.get(0);
        ensure!(
            stored == publication_id,
            "{evaluator} already exists with different content"
        );
        println!("Reused {evaluator}");
        return Ok(());
    }

    let signer = Signer::generate()?;
    let key_id = blake3::hash(&signer.public_der).to_hex().to_string();
    let signature = scratch.path().join("signature");
    fs::write(&signature, signer.sign(&evaluator, &archive)?)?;
    let mut connection = Url::parse(&format!("postgresql://{ROLE}@localhost/{DATABASE}"))?;
    connection
        .query_pairs_mut()
        .append_pair("host", SOCKET)
        .append_pair("sslmode", "disable")
        .append_pair("options[vigilo_dev_bootstrap.key_id]", &key_id)
        .append_pair(
            "options[vigilo_dev_bootstrap.public_key]",
            &evaluator_signing::hex(&signer.public_der),
        );
    drop(signer);

    invoke(vec![
        "--config".into(),
        "System.toml".into(),
        "--database-url".into(),
        connection.into(),
        "--database-max-connections".into(),
        "1".into(),
        "evaluator".into(),
        "publish".into(),
        archive_path,
        "--namespace".into(),
        "local".into(),
        "--publisher-key".into(),
        key_id,
        "--signature".into(),
        signature.to_string_lossy().into_owned(),
    ])?;
    println!("Ready: {evaluator}");
    Ok(())
}

fn check_capability(control: &mut Client) -> Result<()> {
    let granted: bool = control
        .query_one("SELECT vigilo_dev_bootstrap.ready()", &[])
        .context("local bootstrap capability is absent; provision it through dev Compose")?
        .get(0);
    ensure!(
        granted,
        "local bootstrap capability refused the PostgreSQL connection"
    );
    Ok(())
}
