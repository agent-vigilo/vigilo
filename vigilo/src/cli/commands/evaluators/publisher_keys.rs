//! CLI adapter for separate registry and namespace signing authorities.

use anyhow::Context as _;
use tokio::io::AsyncReadExt;

use super::*;
use crate::operations::evaluators::{
    CompromiseScope,
    PublisherTrust,
    publisher_trust::MAX_PUBLIC_KEY_PEM_BYTES,
};

fn parse_reason(value: &str) -> Result<String, crate::operations::Error> {
    crate::operations::evaluators::signing_keys::validate_reason(value)?;
    Ok(value.into())
}

#[derive(Debug, Subcommand)]
pub(crate) enum RegistryCommand {
    /// Permanently block a compromised signing fingerprint throughout this registry
    ContainCompromise {
        /// Private incident reason, up to 64 KiB
        #[arg(long,value_parser=parse_reason)]
        reason: String,
    },
}

impl RegistryCommand {
    pub(super) async fn exec(self, context: Context, key_id: &str) -> anyhow::Result<()> {
        let Self::ContainCompromise { reason } = self;
        let keys = crate::operations::evaluators::RegistrySigningKeys::operator(context.clone());
        let incident = keys.contain_compromise(key_id, &reason).await?;
        context
            .out()
            .await?
            .write_value(&json!({"data":incident}))?;
        Ok(())
    }
}

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Register a public ML-DSA-87 signing key
    Register {
        /// PEM file containing one public signing key
        #[arg(value_parser = parse_filepath)]
        public_key: PathBuf,
        /// Authorize sharing or rotation for an existing registry publisher owner
        #[arg(long)]
        owner_id: Option<uuid::Uuid>,
    },
    /// List public key fingerprints and their status
    List {
        /// Continue after the fingerprint from the previous page
        #[arg(long, value_parser=parse_key)]
        after: Option<String>,
    },
    /// Revoke a registered signing key by fingerprint
    #[command(
        override_usage = "vigilo evaluator publisher-key <KEY_ID> --namespace <NAMESPACE> revoke [OPTIONS]"
    )]
    Revoke,
    /// Revoke a compromised key and disable the affected evaluator versions
    #[command(
        override_usage = "vigilo evaluator publisher-key <KEY_ID> --namespace <NAMESPACE> contain-compromise --reason <REASON> (--all-versions | --version <EVALUATOR_ID>...)"
    )]
    ContainCompromise {
        /// Reason recorded with newly contained versions
        #[arg(long,value_parser=parse_reason)]
        reason: String,
        /// Contain every evaluator version published with the key
        #[arg(
            long,
            required_unless_present = "versions",
            conflicts_with = "versions"
        )]
        all_versions: bool,
        /// Select up to 64 distinct evaluator IDs in the publisher namespace (repeat per version)
        #[arg(long = "version", value_name = "EVALUATOR_ID",value_parser=EvaluatorSelector::parse)]
        versions: Vec<EvaluatorSelector>,
    },
}

pub(super) fn parse_key(raw: &str) -> Result<String, crate::operations::Error> {
    crate::operations::evaluators::publisher_trust::validate_id(raw)?;
    Ok(raw.to_owned())
}

impl Command {
    pub(super) fn validate(&self, namespace: &str, selected: bool) -> anyhow::Result<()> {
        super::super::selector(
            selected,
            matches!(self, Self::Revoke | Self::ContainCompromise { .. }),
            "publisher key ID",
        )?;
        if let Self::Register {
            owner_id: Some(id), ..
        } = self
        {
            anyhow::ensure!(!id.is_nil(), "publisher owner ID cannot be nil");
        }
        if let Self::ContainCompromise {
            all_versions: false,
            versions,
            ..
        } = self
        {
            anyhow::ensure!(
                (1..=64).contains(&versions.len()),
                "select between 1 and 64 evaluator versions"
            );
            let mut unique = std::collections::HashSet::new();
            for version in versions {
                anyhow::ensure!(
                    unique.insert(version)
                        && (version.publication_id().is_some()
                            || version
                                .reference()
                                .split_once('/')
                                .is_some_and(|(ns, _)| ns == namespace)),
                    "select distinct evaluator versions in the publisher namespace"
                );
            }
        }
        Ok(())
    }

    pub(super) async fn exec(
        self,
        context: Context,
        namespace: &str,
        key_id: Option<&str>,
    ) -> anyhow::Result<()> {
        let selected = || key_id.context("missing publisher key ID");
        let trust = PublisherTrust::operator(context.clone(), namespace)?;
        let result = match self {
            Self::Register {
                public_key,
                owner_id,
            } => {
                let mut pem = Vec::new();
                tokio::fs::File::open(public_key)
                    .await?
                    .take(MAX_PUBLIC_KEY_PEM_BYTES + 1)
                    .read_to_end(&mut pem)
                    .await
                    .context("read evaluator publisher public key")?;
                let key = match owner_id {
                    Some(id) => trust.register_for_owner(&pem, id).await?,
                    None => trust.register(&pem).await?,
                };
                json!({"data": key})
            }
            Self::List { after } => json!({"data": trust.list(after.as_deref()).await?}),
            Self::Revoke => json!({"data": trust.revoke(selected()?).await?}),
            Self::ContainCompromise {
                reason,
                all_versions,
                versions,
            } => {
                let versions = if all_versions {
                    Vec::new()
                } else {
                    EvaluatorClient::operator(context.clone(), namespace)
                        .await?
                        .resolve_selectors(&versions)
                        .await?
                };
                let scope = if all_versions {
                    CompromiseScope::AllVersions
                } else {
                    CompromiseScope::Versions(&versions)
                };
                json!({"data": trust.contain_compromise(selected()?, scope, &reason).await?})
            }
        };
        context.out().await?.write_value(&result)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::Command;

    #[derive(Parser)]
    struct Args {
        #[command(subcommand)]
        command: Command,
    }

    #[test]
    fn containment_requires_a_reason_and_one_explicit_scope() {
        let parse = |args: &[&str]| {
            Args::try_parse_from(
                ["publisher-key", "contain-compromise"]
                    .into_iter()
                    .chain(args.iter().copied()),
            )
        };
        assert!(parse(&["--all-versions"]).is_err());
        assert!(parse(&["--reason", "incident"]).is_err());
        assert!(
            parse(&[
                "--reason",
                "incident",
                "--all-versions",
                "--version",
                "alpha/score:1.0.0"
            ])
            .is_err()
        );
        assert!(matches!(
            parse(&["--reason", "incident", "--all-versions"])
                .unwrap()
                .command,
            Command::ContainCompromise {
                all_versions: true,
                ..
            }
        ));
        let args = parse(&[
            "--reason",
            "incident",
            "--version",
            "alpha/score:1.0.0",
            "--version",
            "alpha/score:2.0.0",
        ])
        .unwrap();
        assert!(
            matches!(args.command, Command::ContainCompromise { all_versions: false, versions, .. } if versions.len() == 2)
        );
    }
}
