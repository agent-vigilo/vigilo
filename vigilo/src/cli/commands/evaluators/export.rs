//! Adapt local profile input, destination and cancellation to the registry export.
use std::path::PathBuf;

use anyhow::ensure;
use tokio_util::sync::CancellationToken;

use super::{
    DEFAULT_NAMESPACE,
    EvaluatorClient,
    EvaluatorSelector,
    parse_filepath,
};
use crate::{
    context::Context,
    operations::evaluators::ExportRequest,
};

#[derive(Debug, clap::Args)]
pub(crate) struct Args {
    /// Locked profile YAML/JSON inline string
    #[arg(long,value_name="YAML_OR_JSON",conflicts_with="profile_file",required_unless_present_any=["profile_file","case_source"])]
    profile: Option<String>,
    /// Path to a locked profile in YAML or JSON
    #[arg(long,value_name="FILE",value_parser=parse_filepath,conflicts_with="profile",required_unless_present_any=["profile","case_source"])]
    profile_file: Option<PathBuf>,
    /// Pinned case source. Companion transfer is unavailable.
    #[arg(long,value_name="PINNED_SELECTOR",value_parser=pinned,requires="include_cases")]
    case_source: Vec<EvaluatorSelector>,
    /// Explicit consent for case data. Case-bearing exports currently fail closed.
    #[arg(long)]
    include_cases: bool,
    /// New directory for the complete export
    #[arg(long, value_name = "DIR")]
    to_dir: PathBuf,
}

fn pinned(s: &str) -> Result<EvaluatorSelector, String> {
    EvaluatorSelector::parse(s)
        .ok()
        .filter(|v| v.publication_id().is_some())
        .ok_or_else(|| "expected a pinned evaluator selector".into())
}

impl Args {
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            self.case_source.len() <= 64,
            "at most 64 case sources are allowed"
        );
        Ok(())
    }

    pub(super) async fn exec(self, context: Context) -> anyhow::Result<()> {
        let profile = if self.profile.is_some() || self.profile_file.is_some() {
            Some(super::super::run::profile_bytes(
                self.profile,
                self.profile_file,
            )?)
        } else {
            None
        };
        let client = EvaluatorClient::operator(context.clone(), DEFAULT_NAMESPACE).await?;
        let request = ExportRequest {
            profile: profile.as_deref(),
            case_sources: &self.case_source,
            include_cases: self.include_cases,
        };
        let token = CancellationToken::new();
        let export = client.export_evaluators(request, &self.to_dir, &token);
        tokio::pin!(export);
        let receipt = tokio::select! {
            result=&mut export=>result?,
            _=tokio::signal::ctrl_c()=>{token.cancel(); export.await?}
        };
        context
            .out()
            .await?
            .write_value(&serde_json::json!({"data":receipt}))?;
        Ok(())
    }
}
