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
    operations::evaluators::{
        EvaluatorClient,
        EvaluatorId,
        EvaluatorSelector,
    },
};

mod cleanup;
mod collection;
mod dev;
mod export;
mod official;
mod publish;
mod publisher_keys;
mod search;
mod set_state;
mod show;
mod test;
mod transfer;

/// Shared by the full and isolated parsers. Only actual installation
/// continues to the deployment parser.
#[derive(Debug, Subcommand)]
pub(crate) enum Routed {
    /// Discover and install signed official evaluator releases
    Official(official::Command),
    /// Inspect and test an evaluator from local source without a deployment
    Dev(dev::Command),
    /// Verify a complete evaluator transfer offline without installing it
    VerifyTransfer(transfer::Verify),
}

impl Routed {
    pub(in crate::cli) fn writes(&self) -> bool {
        matches!(self, Self::Official(cmd) if cmd.writes())
    }
    pub(in crate::cli) fn validate(&self) -> anyhow::Result<()> {
        if let Self::Official(cmd) = self {
            cmd.validate()?;
        }
        Ok(())
    }

    pub(in crate::cli) async fn run(
        self,
        format: crate::context::output::OutputFormat,
    ) -> anyhow::Result<()> {
        match self {
            Self::Official(command) => command.read(format).await,
            Self::Dev(command) => command.run(format).await,
            Self::VerifyTransfer(command) => command.run(format).await,
        }
    }
}

pub(super) const DEFAULT_NAMESPACE: &str = "vigilo";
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

    /// Export immutable archives and signing evidence from a locked profile
    Export(export::Args),

    /// Import a complete transfer using existing destination trust and permissions
    Import(transfer::Source),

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
        #[arg(long, default_value = DEFAULT_NAMESPACE, value_parser = parse_namespace)]
        namespace: String,
        /// Lowercase BLAKE3-256 fingerprint of the registered publisher key
        #[arg(long, value_name = "KEY_ID", value_parser = publisher_keys::parse_key)]
        publisher_key: String,
        /// File containing the raw detached ML-DSA-87 signature
        #[arg(long, value_name = "FILE", value_parser = parse_filepath)]
        signature: PathBuf,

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
        /// Write verified UUID and task ordinals for official distribution
        #[arg(long)]
        case_index: Option<PathBuf>,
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
    /// Manage registry-wide signing key incidents across all namespaces
    SigningKey {
        #[arg(value_parser=publisher_keys::parse_key)]
        key_id: String,
        #[command(subcommand)]
        command: publisher_keys::RegistryCommand,
    },
    /// Manage public signing keys for an evaluator namespace
    #[command(
        override_usage = "vigilo evaluator publisher-key [KEY_ID] --namespace <NAMESPACE> <COMMAND>"
    )]
    PublisherKey {
        /// Lowercase BLAKE3-256 fingerprint of the registered publisher key
        #[arg(value_parser=publisher_keys::parse_key)]
        key_id: Option<String>,
        /// Evaluator namespace
        #[arg(long, value_parser = parse_namespace)]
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
    #[command(override_usage = "vigilo evaluator <NAMESPACE/NAME:VERSION> show [OPTIONS]")]
    Show,
    /// Discover cases on an exact release. Put the evaluator ID before collection.
    #[command(
        override_usage = "vigilo evaluator <NAMESPACE/NAME:VERSION> collection [NAME] <COMMAND>"
    )]
    Collection(collection::Command),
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
    #[command(
        override_usage = "vigilo evaluator <NAMESPACE/NAME:VERSION> test [OPTIONS] (--input <JSON> | --input-file <FILE>)"
    )]
    Test {
        #[command(flatten)]
        wasm: WasmOptions,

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
    #[command(flatten)]
    Routed(Routed),
    /// Restore a hidden evaluator version without changing its publication
    #[command(
        override_usage = "vigilo evaluator <NAMESPACE/NAME:VERSION> restore [OPTIONS] --reason <REASON>"
    )]
    Restore {
        #[arg(long,value_parser=required_reason)]
        reason: String,
    },
    /// Read a page of removal and restoration events, newest first
    #[command(
        override_usage = "vigilo evaluator <NAMESPACE/NAME:VERSION> visibility-history [OPTIONS]"
    )]
    VisibilityHistory {
        #[arg(long,default_value_t=20,value_parser=clap::value_parser!(u16).range(1..=100))]
        limit: u16,
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Set evaluator state
    #[command(
        override_usage = "vigilo evaluator <NAMESPACE/NAME:VERSION> set-state [OPTIONS] <STATE>"
    )]
    SetState {
        /// Evaluator state
        #[arg(value_name = "STATE", value_enum)]
        state: EvaluatorState,

        /// Reason for the change. Required for removed
        #[arg(long, value_name = "TEXT", required_if_eq("state", "removed"))]
        state_reason: Option<String>,
    },
}

#[async_trait]
impl Executable for Command {
    async fn exec(self, context: Context) -> anyhow::Result<()> {
        let release = if let Some(selector) = self.release {
            let client = EvaluatorClient::operator(context.clone(), DEFAULT_NAMESPACE).await?;
            client.resolve_selectors(&[selector]).await?.pop()
        } else {
            None
        };
        let selected = || release.ok_or_else(|| anyhow::anyhow!("missing evaluator ID"));
        match self.command {
            SubCommand::Routed(Routed::Official(cmd)) => cmd.install(context).await,
            SubCommand::Routed(_) => {
                anyhow::bail!("local evaluator cannot use a deployment context")
            }
            SubCommand::Export(args) => args.exec(context).await,
            SubCommand::Import(args) => args.import(context).await,
            SubCommand::List => list(context).await,
            SubCommand::Cleanup { command } => command.exec(context).await,
            SubCommand::SigningKey { key_id, command } => command.exec(context, &key_id).await,
            SubCommand::PublisherKey {
                namespace,
                key_id,
                command,
            } => command.exec(context, &namespace, key_id.as_deref()).await,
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
                let signature = publish::read_signature(&publisher_key, signature).await?;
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
                case_index,
                public_key,
                signature,
                namespace,
            } => {
                use crate::operations::evaluators::LocalSignature;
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
                    crate::evaluator_companions::verify_with_index(
                        &archive,
                        package_limits.limits(),
                        companion,
                        assets,
                        proof,
                        case_index.as_deref(),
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
                let (summary, output) = crate::evaluators::package_local(
                    &context,
                    evaluator_path,
                    get_manifest_profile(release, profile),
                    limits,
                    output,
                )
                .await?;
                context
                    .out()
                    .await?
                    .write_value(&json!({"data": summary}))?;
                info!("created evaluator package: {}", output.display());
                Ok(())
            }
            SubCommand::Show => show::exec(context, selected()?).await,
            SubCommand::Collection(cmd) => cmd.exec(context, selected()?).await,
            SubCommand::Search {
                namespace,
                limit,
                query,
            } => search::exec(context, namespace, limit, query).await,
            SubCommand::Test {
                wasm: _,
                input,
                input_file,
            } => test::exec(context, selected()?, input, input_file).await,
            SubCommand::Restore { reason } => {
                set_state::restore(context, selected()?, reason).await
            }
            SubCommand::VisibilityHistory { limit, cursor } => {
                set_state::history(context, selected()?, limit, cursor).await
            }
            SubCommand::SetState {
                state,
                state_reason,
            } => set_state::exec(context, selected()?, state, state_reason).await,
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
pub(crate) struct Command {
    /// Exact evaluator release for item operations
    #[arg(value_name = "NAMESPACE/NAME:VERSION", value_parser=EvaluatorSelector::parse)]
    pub release: Option<EvaluatorSelector>,
    #[command(subcommand)]
    pub command: SubCommand,
}

impl Command {
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        let item = matches!(
            self.command,
            SubCommand::Show
                | SubCommand::Collection(_)
                | SubCommand::Test { .. }
                | SubCommand::Restore { .. }
                | SubCommand::SetState { .. }
                | SubCommand::VisibilityHistory { .. }
        );
        super::selector(
            self.release.is_some(),
            item,
            "evaluator <namespace>/<name>:<version>",
        )?;
        match &self.command {
            SubCommand::Export(args) => args.validate(),
            SubCommand::SetState {
                state: EvaluatorState::Removed,
                state_reason,
                ..
            } => {
                anyhow::ensure!(
                    state_reason
                        .as_ref()
                        .is_some_and(|reason| !reason.trim().is_empty()),
                    "removal requires a nonblank --state-reason"
                );
                Ok(())
            }
            SubCommand::Routed(cmd) if cmd.writes() => cmd.validate(),
            // The standalone route has already handled every legal local invocation.
            SubCommand::Routed(_) => {
                anyhow::bail!("deployment options are invalid for standalone evaluator commands")
            }
            SubCommand::Collection(cmd) => cmd.validate(),
            SubCommand::PublisherKey {
                command,
                key_id,
                namespace,
            } => command.validate(namespace, key_id.is_some()),
            _ => Ok(()),
        }
    }
}

fn parse_namespace(raw: &str) -> Result<String, crate::operations::Error> {
    crate::operations::evaluators::namespace(raw)?;
    Ok(raw.to_owned())
}

fn required_reason(raw: &str) -> Result<String, String> {
    if raw.trim().is_empty() {
        return Err("a nonblank reason is required".into());
    }
    Ok(raw.to_owned())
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
