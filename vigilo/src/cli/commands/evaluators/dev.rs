//! Standalone evaluator source commands. Select the local route before constructing
//! the deployment parser, loading System.toml or creating a runtime context.
//! Only process presentation options are shared with the deployment entry point.

mod build;
mod discovery;
mod fixtures;

use std::path::PathBuf;

use anyhow::{
    Context,
    Result,
};
use clap::Args;

use super::{
    DEFAULT_NAMESPACE,
    WasmOptions,
    get_manifest_profile,
    parse_dir,
    parse_filepath,
    parse_namespace,
};
use crate::{
    context::output::{
        Buffer,
        OutputFormat,
    },
    evaluator_package::companions,
    manifest::read_manifest,
};

// Shared by the evaluator menu and the isolated parser. The variant owns the
// description so flattened Wasm options cannot replace it.
#[derive(Debug, clap::Subcommand)]
pub(crate) enum Local {
    /// Inspect and test an evaluator from local source without a deployment
    Dev(Command),
}

#[derive(Debug, Args)]
#[command(group(clap::ArgGroup::new("selection").args(["input","input_file","collection","all_collections"])))]
pub(crate) struct Command {
    /// Local evaluator crate containing Vigilo.toml
    #[arg(value_name="SOURCE",value_parser=parse_dir)]
    source: PathBuf,
    /// Canonical evaluator input JSON
    #[arg(long, value_name = "JSON")]
    input: Option<String>,
    /// File containing canonical evaluator input JSON
    #[arg(long,value_name="FILE",value_parser=parse_filepath)]
    input_file: Option<PathBuf>,
    /// Select a declared case collection
    #[arg(long,value_name="NAME",value_parser=collection_name)]
    collection: Option<String>,
    /// Select all declared collections in declaration order
    #[arg(long)]
    all_collections: bool,
    /// List case IDs and source locations without building or running the evaluator
    #[arg(long,requires="selection",conflicts_with_all=["input","input_file"])]
    list_cases: bool,
    /// Maximum number of cases to list per page
    #[arg(long,requires="list_cases",value_parser=clap::value_parser!(u32).range(1..=20),default_value_t=10)]
    limit: u32,
    /// Continue a local listing with its next cursor
    #[arg(long, requires = "list_cases")]
    cursor: Option<String>,
    /// Use the release build profile
    #[arg(long, conflicts_with = "profile")]
    release: bool,
    /// Select a named build profile
    #[arg(long,value_name="NAME",value_parser=clap::builder::NonEmptyStringValueParser::new())]
    profile: Option<String>,
    /// Expected evaluator namespace
    #[arg(long,default_value=DEFAULT_NAMESPACE,value_parser=parse_namespace)]
    namespace: String,
    #[command(flatten)]
    wasm: WasmOptions,
}

fn collection_name(value: &str) -> Result<String, String> {
    companions::collection(value, None).map_err(|e| e.to_string())?;
    Ok(value.into())
}

impl Command {
    pub(in crate::cli) async fn run(self, format: OutputFormat) -> Result<()> {
        let manifest = read_manifest(&self.source).context("read local Vigilo.toml")?;
        if self.list_cases {
            let declarations = manifest
                .cases
                .context("Vigilo.toml declares no case collections")?;
            let page = discovery::scan(
                &self.source,
                &declarations,
                self.collection.as_deref(),
                discovery::Mode::List {
                    limit: self.limit,
                    cursor: self.cursor.as_deref(),
                },
            )
            .await?;
            let out = Buffer::new(format);
            out.write_value(&serde_json::json!({"data":page}))?;
            return out.flush();
        }
        let profile = get_manifest_profile(self.release, self.profile);
        let config = self.wasm.config();
        config.validate()?;
        let component = build::compile(&self.source, &manifest, &profile, &self.namespace).await?;
        tracing::debug!(
            evaluator = %component.id,
            fresh = component.fresh,
            bytes = component.bytes.len(),
            digest = %component.digest,
            abi = %component.abi.version,
            "local evaluator component ready"
        );
        let id = component.id.to_string();
        let invoke = async {
            let evaluator = crate::operations::evaluators::local::LocalEvaluator::prepare(
                config,
                component.id,
                component.abi,
                component.bytes,
                component.digest,
            )
            .await?;
            if self.all_collections || self.collection.is_some() {
                let declarations = manifest
                    .cases
                    .context("Vigilo.toml declares no case collections")?;
                let mut runner = fixtures::Runner::new(&self.source, &evaluator)?;
                let result = discovery::scan(
                    &self.source,
                    &declarations,
                    self.collection.as_deref(),
                    discovery::Mode::Run(&mut runner),
                )
                .await;
                // Never echo fixture contents, guest errors or raw evidence on failure.
                let complete = result.is_ok();
                return Ok::<_, anyhow::Error>((runner.summary(complete), complete));
            }
            let file = match (&self.input, self.input_file) {
                (None, None) => Some(self.source.join("example-input.json")),
                (_, file) => file,
            };
            let input = super::test::read_input(self.input, file).context(
                "read local evaluator input (--input, --input-file or example-input.json)",
            )?;
            let output = evaluator.evaluate(input).await?;
            Ok((serde_json::json!({"output":output}), true))
        };
        let (mut data, complete) = tokio::select! {
            biased;
            _ = crate::runtime::shutdown_signal() => anyhow::bail!("local evaluation cancelled"),
            result = invoke => result.context("run local evaluator")?,
        };
        data["local"] = true.into();
        data["evaluator"] = id.into();
        data["profile"] = profile.into();
        let out = Buffer::new(format);
        out.write_value(&serde_json::json!({"data":data}))?;
        out.flush()?;
        anyhow::ensure!(complete, "local collection failed");
        Ok(())
    }
}
