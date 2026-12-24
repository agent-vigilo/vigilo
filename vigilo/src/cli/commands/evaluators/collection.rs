//! Metadata-only collection commands. The registry authorizes every page
//! and returns warnings and immutable release pins in the structured output.
use clap::{
    Args,
    Subcommand,
};

use crate::{
    context::Context,
    operations::evaluators::{
        EvaluatorClient,
        EvaluatorId,
        PageLimits,
    },
};

#[derive(Debug, Args)]
pub(crate) struct Command {
    name: Option<String>,
    /// Specify a collection whose name matches a command such as list
    #[arg(long = "name", conflicts_with = "name", value_name = "NAME")]
    explicit_name: Option<String>,
    #[command(subcommand)]
    action: Action,
}

#[derive(Debug, Subcommand)]
enum Action {
    /// List collections in declaration order
    #[command(
        override_usage = "vigilo evaluator <NAMESPACE/NAME:VERSION> collection list [OPTIONS]"
    )]
    List(Page),
    /// Inspect a named collection
    #[command(
        override_usage = "vigilo evaluator <NAMESPACE/NAME:VERSION> collection <NAME> show [OPTIONS]"
    )]
    Show,
    /// Discover case identifiers without reading case bodies
    #[command(
        override_usage = "vigilo evaluator <NAMESPACE/NAME:VERSION> collection <NAME> case <COMMAND>"
    )]
    Case {
        #[command(subcommand)]
        command: Case,
    },
}
#[derive(Debug, Subcommand)]
enum Case {
    /// List case IDs from the selected collection
    #[command(
        override_usage = "vigilo evaluator <NAMESPACE/NAME:VERSION> collection <NAME> case list [OPTIONS]"
    )]
    List(Page),
}

#[derive(Debug, Args)]
struct Page {
    #[arg(long,default_value_t=10,value_parser=clap::value_parser!(u32).range(1..=20))]
    limit: u32,
    #[arg(long)]
    cursor: Option<String>,
}
impl Page {
    fn limits(&self) -> anyhow::Result<PageLimits> {
        Ok(PageLimits::new(self.limit, 8 * 1024 * 1024)?)
    }
}
impl Command {
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        let name = self.name.as_ref().or(self.explicit_name.as_ref());
        super::super::selector(
            name.is_some(),
            !matches!(self.action, Action::List(_)),
            "collection name",
        )?;
        anyhow::ensure!(
            name.is_none_or(|n| !n.trim().is_empty()),
            "empty collection name"
        );
        Ok(())
    }

    pub(super) async fn exec(self, context: Context, id: EvaluatorId) -> anyhow::Result<()> {
        let client = EvaluatorClient::operator(context.clone(), id.namespace()).await?;
        let data = match (self.name.or(self.explicit_name), self.action) {
            (None, Action::List(p)) => serde_json::to_value(
                client
                    .list_collections(&id, p.limits()?, p.cursor.as_deref())
                    .await?,
            )?,
            (Some(n), Action::Show) => {
                serde_json::to_value(client.inspect_collection(&id, &n).await?)?
            }
            (
                Some(n),
                Action::Case {
                    command: Case::List(p),
                },
            ) => serde_json::to_value(
                client
                    .list_collection_cases(&id, &n, p.limits()?, p.cursor.as_deref())
                    .await?,
            )?,
            _ => anyhow::bail!(
                "expected collection list, collection <name> show or collection <name> case list"
            ),
        };
        if let Some(w) = data["release"]["warning"].as_str() {
            tracing::warn!("{w}");
        }
        context
            .out()
            .await?
            .write_value(&serde_json::json!({"data":data}))?;
        Ok(())
    }
}
