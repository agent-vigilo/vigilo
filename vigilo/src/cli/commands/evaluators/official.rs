//! Official discovery and installation share one command tree. Resolve arguments
//! before opening a deployment. Only a non-dry install receives an operator
//! context and it reports the original selection even after partial failure.
use std::path::PathBuf;

use anyhow::{
    Context as _,
    Result,
    ensure,
};
use clap::{
    Args,
    Subcommand,
};
use serde_json::json;
use tokio_util::sync::CancellationToken;

use super::{
    DEFAULT_NAMESPACE,
    EvaluatorClient,
    EvaluatorPackageOptions,
};
use crate::{
    context::{
        Context,
        output::{
            Buffer,
            OutputFormat,
        },
    },
    operations::evaluators::official::{
        Authorities,
        Client,
        Exact,
        Name,
        PageRequest,
        Query,
        Search,
        Selection,
        SnapshotPin,
        check_sizes,
    },
    tls::ClientPolicy,
};

#[derive(Debug, Args)]
pub(crate) struct Command {
    /// Stable vigilo/name:version for show or exact installation
    #[arg(value_name="ID",value_parser=Exact::parse)]
    id: Option<Exact>,
    #[command(subcommand)]
    action: Action,
}

#[derive(Debug, Subcommand)]
enum Action {
    /// Browse official evaluator names
    List(Page),
    /// Search names, task types and collection names
    Search {
        #[arg(value_parser=Search::parse)]
        text: Search,
        #[command(flatten)]
        page: Page,
    },
    /// Browse release history
    Version {
        #[command(subcommand)]
        command: Version,
    },
    /// Verify the original signing evidence for an exact release
    #[command(override_usage = "vigilo evaluator official <ID> show [OPTIONS]")]
    Show(Source),
    /// Install an exact ID, the latest compatible release of a name, or all active names
    #[command(
        override_usage = "vigilo evaluator official <ID> install [OPTIONS]\n       vigilo evaluator official install (--latest-compatible <NAME> | --all) [OPTIONS]"
    )]
    Install(Install),
}

#[derive(Debug, Subcommand)]
enum Version {
    /// List releases of an unqualified official name
    List {
        #[arg(long,value_parser=Name::parse)]
        name: Name,
        #[command(flatten)]
        page: Page,
    },
}

#[derive(Debug, Args)]
struct Source {
    /// Select an immutable signed snapshot
    #[arg(long,value_name="PIN",value_parser=SnapshotPin::parse)]
    snapshot: Option<SnapshotPin>,
    /// Read only this local mirror. Requires --snapshot
    #[arg(long, value_name = "DIR", requires = "snapshot")]
    from_dir: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct Page {
    #[command(flatten)]
    source: Source,
    /// Page size from 1 to 200 (default 50)
    #[arg(long)]
    limit: Option<usize>,
    /// Continue the same query on its original snapshot
    #[arg(long)]
    cursor: Option<String>,
}

#[derive(Debug, Args)]
struct Install {
    #[command(flatten)]
    source: Source,
    /// Select the latest compatible active release of an unqualified name
    #[arg(long, value_name = "NAME", conflicts_with = "all")]
    latest_compatible: Option<String>,
    /// Select one compatible release per active name
    #[arg(long)]
    all: bool,
    /// Verify metadata and compatibility without downloading packages or connecting to a deployment
    #[arg(long)]
    dry_run: bool,
    #[command(flatten)]
    package: EvaluatorPackageOptions,
}

impl Source {
    fn client(&self) -> Result<Client> {
        let trust = Authorities::bundled()?;
        match &self.from_dir {
            Some(dir) => Client::offline(
                dir.clone(),
                self.snapshot
                    .ok_or_else(|| anyhow::anyhow!("missing snapshot"))?,
                trust,
            ),
            None => Client::online(&ClientPolicy::new(Default::default(), None)?, trust),
        }
    }
}

impl Page {
    fn request(&self, query: Query) -> Result<PageRequest> {
        PageRequest::new(
            query,
            self.limit,
            self.source.snapshot,
            self.cursor.as_deref(),
        )
    }
}

impl Install {
    fn selection(&self, id: Option<&Exact>) -> Result<Selection> {
        self.package.limits().validate()?;
        Selection::parse(
            id.map(Exact::as_str),
            self.latest_compatible.as_deref(),
            self.all,
        )
    }
}

impl Command {
    pub(super) fn writes(&self) -> bool {
        matches!(&self.action, Action::Install(i) if !i.dry_run)
    }

    fn browse(&self) -> Result<Option<(&Source, PageRequest)>> {
        let (page, query) = match &self.action {
            Action::List(page) => (page, Query::List),
            Action::Search { text, page } => (page, Query::Search(text.clone())),
            Action::Version {
                command: Version::List { name, page },
            } => (page, Query::Versions(name.clone())),
            _ => return Ok(None),
        };
        ensure!(self.id.is_none(), "unexpected evaluator ID");
        Ok(Some((&page.source, page.request(query)?)))
    }

    pub(super) fn validate(&self) -> Result<()> {
        match &self.action {
            Action::Show(_) => ensure!(
                self.id.is_some(),
                "show requires an exact official evaluator ID"
            ),
            Action::Install(i) => {
                i.selection(self.id.as_ref())?;
            }
            _ => {
                self.browse()?;
            }
        }
        Ok(())
    }

    pub(super) async fn read(self, format: OutputFormat) -> Result<()> {
        let cancel = CancellationToken::new();
        let work = self.discover(&cancel);
        tokio::pin!(work);
        let data = tokio::select! {
            result=&mut work=>result?,
            _=tokio::signal::ctrl_c()=>{cancel.cancel();work.await?}
        };
        let out = Buffer::new(format);
        out.write_value(&data)?;
        out.flush()
    }

    async fn discover(&self, cancel: &CancellationToken) -> Result<serde_json::Value> {
        if let Some((source, request)) = self.browse()? {
            return Ok(json!({"data":source.client()?.browse(request,cancel).await?}));
        }
        match (&self.action, &self.id) {
            (Action::Show(source), Some(id)) => {
                Ok(json!({"data":source.client()?.show(source.snapshot,id.clone(),cancel).await?}))
            }
            (Action::Install(i), id) if i.dry_run => {
                let plan = i
                    .source
                    .client()?
                    .resolve(i.source.snapshot, i.selection(id.as_ref())?, cancel)
                    .await?;
                let limits = i.package.limits();
                for item in plan.result.releases() {
                    check_sizes(&item.release, limits)
                        .with_context(|| format!("snapshot {}", plan.snapshot.encode()))?;
                }
                Ok(json!({"data":plan}))
            }
            _ => anyhow::bail!("invalid official discovery command"),
        }
    }

    pub(super) async fn install(self, context: Context) -> Result<()> {
        let Action::Install(i) = self.action else {
            anyhow::bail!("expected installation")
        };
        ensure!(!i.dry_run, "dry-run cannot use a deployment");
        let selection = i.selection(self.id.as_ref())?;
        let source = i.source.client()?;
        let operator = EvaluatorClient::operator_with_limits(
            context.clone(),
            DEFAULT_NAMESPACE,
            i.package.limits(),
        )
        .await?;
        let cancel = CancellationToken::new();
        let work = operator.install_official(&source, i.source.snapshot, selection, &cancel);
        tokio::pin!(work);
        let result = tokio::select! {
            result=&mut work=>result,
            _=tokio::signal::ctrl_c()=>{cancel.cancel();work.await}
        };
        let progress = match &result {
            Ok(p) => p,
            Err(failure) => &failure.progress,
        };
        let out = context.out().await?;
        out.write_value(&json!({"data":progress}))?;
        out.flush()?;
        result.map(drop).map_err(Into::into)
    }
}
