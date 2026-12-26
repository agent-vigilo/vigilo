//! Compile one trusted evaluator library with the local Cargo cache. Metadata
//! identifies the package and target. Only a successful build that reports
//! exactly that artifact can supply bytes to local evaluator execution.

mod process;

use std::{
    fs,
    path::Path,
    time::Duration,
};

use anyhow::{
    Context,
    Result,
    bail,
    ensure,
};
use cargo_metadata::{
    Message,
    Metadata,
    PackageId,
    Target,
};
use tokio::io::{
    AsyncBufReadExt,
    AsyncRead,
    AsyncReadExt,
    BufReader,
};

use crate::{
    context::wasm,
    contracts::evaluator_abi::{
        EvaluatorAbiIdentity,
        MAX_WASM_ARTIFACT_BYTES,
    },
    evaluator_package,
    manifest::Manifest,
    operations::evaluators::EvaluatorId,
};

const TARGET: &str = "wasm32-wasip2";
const TIMEOUT: Duration = Duration::from_secs(600);
const METADATA_LIMIT: u64 = 16 * 1024 * 1024;
const MESSAGE_LIMIT: u64 = 1024 * 1024;

pub(super) struct Component {
    pub id: EvaluatorId,
    pub abi: EvaluatorAbiIdentity,
    pub bytes: Vec<u8>,
    pub digest: String,
    pub fresh: bool,
}

async fn metadata(input: impl AsyncRead + Unpin) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    input
        .take(METADATA_LIMIT + 1)
        .read_to_end(&mut bytes)
        .await?;
    ensure!(
        bytes.len() as u64 <= METADATA_LIMIT,
        "Cargo metadata exceeds 16 MiB"
    );
    Ok(bytes)
}

/// Consume messages incrementally. A cache hit is valid only when reported by
/// this build. Defer missing-artifact errors until Cargo's exit status is known.
async fn messages(
    input: impl AsyncRead + Unpin,
    package: &PackageId,
    target: &Target,
    expected: &Path,
) -> Result<Option<bool>> {
    let mut input = BufReader::new(input);
    let mut line = Vec::new();
    let mut fresh = None;
    let mut finished = None;
    loop {
        line.clear();
        let n = (&mut input)
            .take(MESSAGE_LIMIT + 1)
            .read_until(b'\n', &mut line)
            .await?;
        if n == 0 {
            break;
        }
        ensure!(n as u64 <= MESSAGE_LIMIT, "Cargo message exceeds 1 MiB");
        ensure!(
            finished.is_none(),
            "unexpected message after Cargo build finished"
        );
        match serde_json::from_slice::<Message>(&line).context("invalid Cargo build message")? {
            Message::CompilerArtifact(a) if a.package_id == *package && a.target == *target => {
                ensure!(
                    !a.profile.test && fresh.is_none(),
                    "unexpected or duplicate evaluator artifact"
                );
                let mut paths = a.filenames.iter().filter(|p| p.extension() == Some("wasm"));
                ensure!(
                    paths.next().is_some_and(|p| p.as_std_path() == expected)
                        && paths.next().is_none(),
                    "Cargo artifact path does not match Vigilo.toml profile: {}",
                    expected.display()
                );
                fresh = Some(a.fresh);
            }
            Message::BuildFinished(done) => finished = Some(done.success),
            _ => {}
        }
    }
    Ok(fresh.filter(|_| finished == Some(true)))
}

pub(super) async fn compile(
    source: &Path,
    manifest: &Manifest,
    profile: &str,
    namespace: &str,
) -> Result<Component> {
    let root = source
        .canonicalize()
        .context("resolve evaluator source directory")?;
    let configured = &manifest.get_profile(profile)?.wasm;
    evaluator_package::assets::member_path(configured)?;
    evaluator_package::assets::member_path(&manifest.package.manifest)?;
    let cargo = root
        .join(&manifest.package.manifest)
        .canonicalize()
        .context("resolve evaluator Cargo.toml")?;
    ensure!(
        cargo.starts_with(&root) && cargo.file_name().is_some_and(|n| n == "Cargo.toml"),
        "expected a local Cargo.toml inside the evaluator source"
    );
    let abi = wasm::source_abi(&root, manifest.wit.as_ref())?;
    let build = async {
        let bytes = process::run(
            &root,
            &cargo,
            &["metadata", "--format-version", "1", "--no-deps"],
            metadata,
        )
        .await?;
        let meta: Metadata = serde_json::from_slice(&bytes).context("invalid Cargo metadata")?;
        let package = meta
            .packages
            .iter()
            .find(|p| {
                p.manifest_path.as_std_path() == cargo
                    || (cfg!(windows)
                        && p.manifest_path
                            .canonicalize()
                            .is_ok_and(|path| path == cargo))
            })
            .context("Cargo.toml must identify an evaluator package")?;
        let version = package.version.to_string();
        evaluator_package::validate_identity(&package.name, &version)?;
        let id = EvaluatorId::parse(&format!("{namespace}/{}:{version}", package.name))?;
        let target = package
            .targets
            .iter()
            .find(|t| t.is_cdylib())
            .context("evaluator requires a cdylib library target")?;
        let path = meta.target_directory.as_std_path().join(configured);
        let fresh = process::run(
            &root,
            &cargo,
            &[
                "build",
                "--package",
                id.name(),
                "--lib",
                "--target",
                TARGET,
                "--profile",
                profile,
                "--message-format=json-render-diagnostics",
            ],
            |input| messages(input, &package.id, target, &path),
        )
        .await?
        .context("Cargo did not confirm a successful evaluator artifact")?;
        Ok::<_, anyhow::Error>((id, path, fresh))
    };
    let (id, path, fresh) = tokio::select! {
        biased;
        _ = crate::runtime::shutdown_signal() => bail!("local evaluator build cancelled"),
        result = tokio::time::timeout(TIMEOUT, build) => {
            result.context("local evaluator build exceeded 600 seconds")??
        }
    };
    ensure!(
        path.symlink_metadata()?.is_file(),
        "evaluator artifact must be a regular file"
    );
    let (bytes, digest) = wasm::read_source_wasm(
        fs::File::open(path)?,
        id.name(),
        id.version(),
        MAX_WASM_ARTIFACT_BYTES,
    )?;
    Ok(Component {
        id,
        abi,
        bytes,
        digest,
        fresh,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn require_one_matching_artifact_and_final_success() {
        let target = json!({"name":"demo","kind":["cdylib"],"src_path":"src/lib.rs"});
        let artifact = json!({
            "reason":"compiler-artifact","package_id":"demo","target":target,
            "profile":{"opt_level":"0","debug_assertions":true,"overflow_checks":true,"test":false},
            "filenames":["demo.wasm"],"fresh":true,"features":[],"executable":null
        });
        let done = json!({"reason":"build-finished","success":true});
        let failed = json!({"reason":"build-finished","success":false});
        let mut dependency = artifact.clone();
        dependency["package_id"] = json!("other");
        let mut other = artifact.clone();
        other["target"]["name"] = json!("other");
        let package = serde_json::from_value(json!("demo")).unwrap();
        let target = serde_json::from_value(target).unwrap();
        let parse = async |text: String| {
            messages(text.as_bytes(), &package, &target, Path::new("demo.wasm")).await
        };
        assert_eq!(
            parse(format!("{dependency}\n{other}\n{artifact}\n{done}"))
                .await
                .unwrap(),
            Some(true)
        );
        for stream in [
            format!("{dependency}\n{other}\n{done}"),
            artifact.to_string(),
            format!("{artifact}\n{failed}"),
        ] {
            assert!(parse(stream).await.unwrap().is_none());
        }
        for stream in [
            format!("{artifact}\n{artifact}\n{done}"),
            format!("{done}\n{artifact}"),
            "invalid".into(),
            "x".repeat(MESSAGE_LIMIT as usize + 1),
        ] {
            assert!(parse(stream).await.is_err());
        }
    }
}
