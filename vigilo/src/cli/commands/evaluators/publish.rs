//! Evaluator publish command implementation.
//!
//! This module resolves the requested manifest profile, prepares the evaluator
//! Wasm artifact, and inserts it into the built-in Vigilo registry namespace.
//! Accepts source directories and portable package directories or archives.
//! Source profiles select prebuilt artifacts; portable packages are self-contained.

use tokio::io::AsyncReadExt;

use super::*;
use crate::operations::evaluators::PublisherSignature;

pub(super) async fn read_signature(
    key: Option<String>,
    path: Option<PathBuf>,
) -> anyhow::Result<PublisherSignature> {
    let (Some(key), Some(path)) = (key, path) else {
        anyhow::bail!("evaluator publish requires --publisher-key and --signature");
    };
    let mut signature = Vec::new();
    tokio::fs::File::open(path)
        .await?
        .take(4628)
        .read_to_end(&mut signature)
        .await?;
    Ok(PublisherSignature::new(&key, &signature)?)
}

pub(super) async fn exec(
    context: Context,
    evaluator_path: PathBuf,
    release: bool,
    profile: Option<String>,
    limits: crate::evaluator_package::PackageLimits,
    namespace: &str,
    signature: PublisherSignature,
) -> anyhow::Result<()> {
    info!("publishing evaluator: {}", evaluator_path.display());

    let profile = get_manifest_profile(release, profile);
    let outcome = crate::evaluators::publish_vigilo_evaluator(
        &context,
        evaluator_path,
        profile,
        limits,
        namespace,
        signature,
    )
    .await?;
    let evaluator = outcome.evaluator;
    info!(
        "finished evaluator publish for {}/{}:{}",
        evaluator.namespace, evaluator.name, evaluator.version,
    );

    Ok(())
}
