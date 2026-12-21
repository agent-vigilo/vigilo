//! Evaluator registry commands.
//!
//! This module provides publish, search, inspect, test, and state-management
//! operations for evaluator artifacts stored in the registry.

use std::{
    fs,
    path::PathBuf,
};

use async_trait::async_trait;
use clap::{
    Args,
    Subcommand,
};
use serde_json::json;
use tracing::{
    info,
    warn,
};

use super::{
    Executable,
    args::{
        EvaluatorPackageOptions,
        WasmOptions,
        parsers::{
            parse_dir,
            parse_filepath,
        },
    },
};
use crate::{
    context::Context,
    models::evaluator::EvaluatorState,
};

mod cleanup;
mod publish;
mod publisher_keys;
mod search;
mod set_state;
mod show;
mod test;

const DEFAULT_NAMESPACE: &str = "vigilo";
const DEFAULT_SEARCH_LIMIT: i64 = 10;
const MAX_SEARCH_LIMIT: i64 = 20;

/// Resolves the build profile used when preparing an evaluator package.
///
/// `--release` always maps to `release`; otherwise an explicit profile is used
/// with `dev` fallback.
fn get_manifest_profile(release: bool, profile: Option<String>) -> String {
    match release {
        true => "release".to_string(),
        false => profile.unwrap_or_else(|| "dev".to_string()),
    }
}

#[derive(Debug, Subcommand)]
/// Evaluator command operations.
pub(crate) enum SubCommand {
    /// List evaluator versions in the default namespace
    List,

    /// Publish evaluator version
    Publish {
        #[command(flatten)]
        wasm: WasmOptions,
        #[command(flatten)]
        package_limits: EvaluatorPackageOptions,

        /// Source directory, portable package directory, or .tar.gz archive
        #[arg(value_parser = parse_package_path)]
        evaluator_path: PathBuf,
        /// Evaluator namespace
        #[arg(long, default_value = DEFAULT_NAMESPACE)]
        namespace: String,
        /// Registered publisher key fingerprint
        #[arg(long, requires = "signature")]
        publisher_key: Option<String>,
        /// File containing the raw detached ML-DSA-87 signature
        #[arg(long, requires = "publisher_key", value_parser = parse_filepath)]
        signature: Option<PathBuf>,

        /// Publish evaluator built in release mode, with optimizations
        #[arg(short, long)]
        release: bool,

        /// Publish evaluator built with the specified profile
        #[arg(long, value_name = "PROFILE", conflicts_with = "release")]
        profile: Option<String>,
    },
    /// Verify local archive and case bytes, optionally against a trusted publisher key
    Verify {
        #[command(flatten)]
        package_limits: EvaluatorPackageOptions,
        #[arg(value_parser = parse_filepath)]
        archive: PathBuf,
        #[arg(long, requires_all=["signature","namespace"])]
        public_key: Option<PathBuf>,
        #[arg(long, requires = "public_key")]
        signature: Option<PathBuf>,
        #[arg(long, requires = "public_key")]
        namespace: Option<String>,
    },
    /// Create a portable release archive from a prebuilt source package
    Package {
        #[command(flatten)]
        wasm: WasmOptions,
        #[command(flatten)]
        package_limits: EvaluatorPackageOptions,
        /// Evaluator source directory containing Vigilo.toml
        #[arg(value_parser = parse_dir)]
        evaluator_path: PathBuf,
        /// Destination archive; existing files are never overwritten
        #[arg(long)]
        output: PathBuf,
        #[arg(short, long)]
        release: bool,
        #[arg(long, conflicts_with = "release")]
        profile: Option<String>,
    },
    /// Reclaim abandoned registry uploads in bounded passes
    Cleanup {
        #[command(subcommand)]
        command: cleanup::Command,
    },
    /// Manage public signing keys for an evaluator namespace
    PublisherKeys {
        /// Evaluator namespace
        #[arg(long)]
        namespace: String,
        #[command(subcommand)]
        command: publisher_keys::Command,
    },
    /// Reclaim one bounded page of idle Wasm from cell storage
    Evict {
        /// Operator-owned cell storage configuration file
        #[arg(long, required = true)]
        storage_config: Option<PathBuf>,
        #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(u16).range(1..=256))]
        limit: u16,
    },
    /// Show evaluator details
    Show {
        /// Fully qualified evaluator identifier (<namespace>/<name>:<version>)
        #[arg()]
        evaluator: String,
    },
    /// Search evaluators
    Search {
        /// Evaluator namespace
        #[arg(long, value_name = "NAMESPACE", default_value = DEFAULT_NAMESPACE)]
        namespace: String,

        /// Max results to return
        #[arg(long, value_name = "LIMIT", default_value_t = DEFAULT_SEARCH_LIMIT, value_parser = clap::value_parser!(i64).range(1..=MAX_SEARCH_LIMIT as i64))]
        limit: i64,

        /// Optional text query (matches name, description, tags, metadata)
        #[arg()]
        query: Option<String>,
    },
    /// Execute a single evaluator with canonical test input
    Test {
        #[command(flatten)]
        wasm: WasmOptions,

        /// Fully qualified evaluator identifier (<namespace>/<name>:<version>)
        #[arg()]
        evaluator: String,

        /// Input JSON string
        #[arg(
            long,
            value_name = "JSON",
            conflicts_with = "input_file",
            required_unless_present = "input_file",
            alias = "request"
        )]
        input: Option<String>,

        /// Path to input JSON file
        #[arg(
            long,
            value_name = "FILE",
            value_parser = parse_filepath,
            conflicts_with = "input",
            required_unless_present = "input",
            alias = "request-file"
        )]
        input_file: Option<PathBuf>,
    },
    /// Restore a hidden evaluator version without changing its publication
    Restore {
        evaluator: String,
        #[arg(long)]
        reason: String,
    },
    /// Read a page of removal and restoration events, newest first
    VisibilityHistory {
        evaluator: String,
        #[arg(long,default_value_t=20,value_parser=clap::value_parser!(u16).range(1..=100))]
        limit: u16,
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Set evaluator state
    SetState {
        /// Fully qualified evaluator identifier (<namespace>/<name>:<version>)
        #[arg()]
        evaluator: String,

        /// Evaluator state
        #[arg(value_name = "STATE", value_enum)]
        state: EvaluatorState,

        /// Reason for the change. Required for removed
        #[arg(long, value_name = "TEXT")]
        state_reason: Option<String>,
    },
}

#[async_trait]
impl Executable for SubCommand {
    /// Executes one evaluator operation against runtime + persistence context.
    async fn exec(self, context: Context) -> anyhow::Result<()> {
        match self {
            SubCommand::List => list(context).await,
            SubCommand::Cleanup { command } => command.exec(context).await,
            SubCommand::PublisherKeys { namespace, command } => {
                command.exec(context, &namespace).await
            }
            SubCommand::Evict {
                storage_config,
                limit,
            } => {
                let owner = context.run_storage_owner(storage_config.as_deref()).await?;
                let outcome = crate::operations::evaluators::evict_cell(
                    context.dbr().await?.control().await?,
                    &owner,
                    limit,
                    &tokio_util::sync::CancellationToken::new(),
                )
                .await?;
                context
                    .out()
                    .await?
                    .write_value(&json!({"data": outcome}))?;
                Ok(())
            }
            SubCommand::Publish {
                wasm: _,
                package_limits,
                evaluator_path,
                namespace,
                publisher_key,
                signature,
                release,
                profile,
            } => {
                let signature = publish::read_signature(publisher_key, signature).await?;
                publish::exec(
                    context,
                    evaluator_path,
                    release,
                    profile,
                    package_limits.limits(),
                    &namespace,
                    signature,
                )
                .await
            }
            SubCommand::Verify {
                package_limits,
                archive,
                public_key,
                signature,
                namespace,
            } => {
                use crate::operations::evaluators::{
                    LocalSignature,
                    verify_local_package,
                };
                let companion = context.companions();
                let assets = context.dataset_limits().assets;
                let result = tokio::task::spawn_blocking(move || {
                    let key = public_key
                        .map(|p| crate::evaluator_package::read_file(&p, 16384))
                        .transpose()?;
                    let sig = signature
                        .map(|p| crate::evaluator_package::read_file(&p, 4627))
                        .transpose()?;
                    let proof = match (key.as_deref(), sig.as_deref(), namespace.as_deref()) {
                        (Some(public_key_pem), Some(signature), Some(namespace)) => {
                            Some(LocalSignature {
                                public_key_pem,
                                signature,
                                namespace,
                            })
                        }
                        (None, None, None) => None,
                        _ => anyhow::bail!("expected a publisher key, signature and namespace"),
                    };
                    verify_local_package(
                        &archive,
                        package_limits.limits(),
                        companion,
                        assets,
                        proof,
                    )
                })
                .await??;
                context.out().await?.write_value(&json!({"data":result}))?;
                Ok(())
            }
            SubCommand::Package {
                wasm: _,
                package_limits,
                evaluator_path,
                output,
                release,
                profile,
            } => {
                let limits = package_limits.limits();
                let wasm = context.wasm().await?.clone();
                let companion = context.companions();
                let assets = context.dataset_limits().assets;
                let (summary, output) = tokio::task::spawn_blocking(move || {
                    crate::evaluator_companions::check_destination(&output)?;
                    let (component, files, cases) = wasm.prepare_packaging(
                        evaluator_path.clone(),
                        get_manifest_profile(release, profile),
                        limits,
                    )?;
                    let stage = cases
                        .map(|decl| {
                            crate::evaluator_companions::stage(
                                &evaluator_path,
                                &output,
                                decl,
                                &files,
                                companion,
                                assets,
                            )
                        })
                        .transpose()?;
                    let summary = crate::evaluator_package::write_package(
                        &output,
                        crate::evaluator_package::PackageInput {
                            name: component.name,
                            version: component.version,
                            description: component.description,
                            tags: component.tags,
                            metadata: component.metadata,
                            abi: component.abi,
                            wasm: component.wasm_bytes,
                        },
                        files,
                        limits,
                        stage,
                    )?;
                    Ok::<_, anyhow::Error>((summary, output))
                })
                .await??;
                context
                    .out()
                    .await?
                    .write_value(&json!({"data": summary}))?;
                info!("created evaluator package: {}", output.display());
                Ok(())
            }
            SubCommand::Show { evaluator } => show::exec(context, evaluator).await,
            SubCommand::Search {
                namespace,
                limit,
                query,
            } => search::exec(context, namespace, limit, query).await,
            SubCommand::Test {
                wasm: _,
                evaluator,
                input,
                input_file,
            } => test::exec(context, evaluator, input, input_file).await,
            SubCommand::Restore { evaluator, reason } => {
                set_state::restore(context, evaluator, reason).await
            }
            SubCommand::VisibilityHistory {
                evaluator,
                limit,
                cursor,
            } => set_state::history(context, evaluator, limit, cursor).await,
            SubCommand::SetState {
                evaluator,
                state,
                state_reason,
            } => set_state::exec(context, evaluator, state, state_reason).await,
        }
    }
}

impl SubCommand {
    pub(crate) fn wasm_options(&self) -> Option<WasmOptions> {
        match self {
            Self::Publish { wasm, .. } | Self::Package { wasm, .. } | Self::Test { wasm, .. } => {
                Some(*wasm)
            }
            _ => None,
        }
    }
}

async fn list(context: Context) -> anyhow::Result<()> {
    let client =
        crate::operations::evaluators::EvaluatorClient::operator(context, DEFAULT_NAMESPACE)
            .await?;
    let mut cursor = None;
    let mut count = 0;
    loop {
        let page = client
            .search(
                DEFAULT_NAMESPACE,
                None,
                crate::operations::evaluators::PageLimits::new(20, 8 * 1024 * 1024)?,
                cursor.as_ref(),
            )
            .await?;
        for evaluator in page.items {
            count += 1;
            info!(
                "{}/{}:{} state={:?}",
                evaluator.namespace, evaluator.name, evaluator.version, evaluator.state
            );
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    if count == 0 {
        warn!("no evaluators found");
    }

    Ok(())
}

#[derive(Debug, Args)]
/// Arguments for `vigilo evaluator`.
pub(crate) struct CanonicalCommand {
    #[command(subcommand)]
    pub command: SubCommand,
}

#[async_trait]
impl Executable for CanonicalCommand {
    async fn exec(self, context: Context) -> anyhow::Result<()> {
        self.command.exec(context).await
    }
}

#[derive(Debug, Args)]
/// Deprecated `vigilo evaluators` compatibility command.
pub(crate) struct Command {
    #[command(subcommand)]
    pub command: Option<SubCommand>,
}

#[async_trait]
impl Executable for Command {
    async fn exec(self, context: Context) -> anyhow::Result<()> {
        warn!("`vigilo evaluators` is deprecated; use `vigilo evaluator`");
        match self.command {
            Some(subcommand) => subcommand.exec(context).await,
            None => list(context).await,
        }
    }
}

/// Accepts only an existing directory or archive file; package validation follows.
fn parse_package_path(value: &str) -> Result<PathBuf, String> {
    let path = PathBuf::from(value);
    if path.is_dir() || path.is_file() {
        Ok(path)
    } else {
        Err(format!("'{value}' is not an evaluator package path"))
    }
}
