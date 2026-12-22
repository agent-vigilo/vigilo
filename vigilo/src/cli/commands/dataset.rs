//! Foreground dataset upload, explicit resume, inspection and exact cleanup.
//!
//! Operators/job schedulers retain the original input and retry `resume` after a
//! crash. No coordinator claims local files. Ctrl-C cancels preparation/storage;
//! the lease is yielded where possible, and durable object ownership survives.
//! Credentials live in a separate owner-config file through environment names.
use std::path::PathBuf;

use anyhow::Result;
use async_trait::async_trait;
use clap::{
    Args,
    Subcommand,
};
use serde_json::json;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    blob_storage::config::OwnerConfig,
    cli::Executable,
    context::Context,
    contracts::case_storage::FormatLimits,
    dataset_ingestion::input::InputFormat,
    db::workflows::dataset_upload as ledger,
    operations::datasets::{
        DatasetClient,
        ListSourcesRequest,
        PreparedDataset,
        workflow,
    },
};

#[derive(Debug, Args)]
pub(crate) struct Command {
    #[command(subcommand)]
    operation: Operation,
}
#[derive(Debug, Args)]
struct Source {
    #[arg(long)]
    input_file: PathBuf,
    #[arg(long, value_enum)]
    input_format: InputFormat,
    #[arg(long, required = true)]
    storage_config: Option<PathBuf>,
}
#[derive(Debug, Subcommand)]
enum Operation {
    /// Show effective case asset publication limits without connecting to services
    Limits,
    /// Validate and store an immutable dataset; output its finalized reference
    Upload {
        #[command(flatten)]
        source: Source,
        #[arg(long)]
        upload_id: Option<Uuid>,
        #[arg(long,default_value_t=100,value_parser=clap::value_parser!(u32).range(1..=65536))]
        segment_cases: u32,
        #[arg(long,default_value_t=8*1024*1024,value_parser=clap::value_parser!(u32).range(256..=67108864))]
        segment_bytes: u32,
    },
    /// Resume the exact logical input under the upload's recorded segmentation policy
    Resume {
        upload_id: Uuid,
        #[command(flatten)]
        source: Source,
    },
    /// List the named case files in publication order
    Sources {
        upload_id: Uuid,
        #[arg(long)]
        storage_config: PathBuf,
        #[arg(long,default_value_t=50,value_parser=clap::value_parser!(u16).range(1..=100))]
        page_size: u16,
        #[arg(long)]
        cursor: Option<String>,
    },
    /// Write a verified, editable JSONL dataset with resolved UUIDs
    Download {
        upload_id: Uuid,
        #[arg(long)]
        storage_config: PathBuf,
        #[arg(long)]
        output_file: PathBuf,
        /// Export only this exact cases.files path as headerless JSONL
        #[arg(long, allow_hyphen_values = true)]
        source: Option<String>,
    },
    /// Inspect compact upload progress and its finalized catalog reference
    Status { upload_id: Uuid },
    /// Revoke upload authority; finalized datasets cannot be aborted
    Abort { upload_id: Uuid },
    /// Expire one bounded page of abandoned uploads; suitable for a job scheduler
    Expire,
    /// Remove one bounded page of an aborted/expired upload's exact owned keys
    Cleanup {
        upload_id: Uuid,
        #[arg(long, required = true)]
        storage_config: Option<PathBuf>,
        #[arg(long,default_value_t=100,value_parser=clap::value_parser!(u32).range(1..=256))]
        limit: u32,
    },
}
impl Command {
    pub(super) fn is_local(&self) -> bool {
        matches!(self.operation, Operation::Limits)
    }
}

#[async_trait]
impl Executable for Command {
    async fn exec(self, context: Context) -> Result<()> {
        let cancel = CancellationToken::new();
        let signal = cancel.clone();
        let task = tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                signal.cancel();
            }
        });
        let result = exec(self.operation, context, &cancel).await;
        task.abort();
        result
    }
}
async fn exec(operation: Operation, context: Context, cancel: &CancellationToken) -> Result<()> {
    let output = context.out().await?;
    let db = async { context.dbr().await?.control().await };
    match operation {
        Operation::Limits => {
            output.write_value(&json!({"data":{"assets":context.asset_report()?}}))?
        }
        Operation::Status { upload_id } => {
            let (row, catalog) = workflow::inspect(db.await?.into(), upload_id).await?;
            output.write_value(&json!({"data":row,"catalog":catalog}))?;
        }
        Operation::Sources {
            upload_id,
            storage_config,
            page_size,
            cursor,
        } => {
            let owner = context.run_storage_owner(Some(&storage_config)).await?;
            let client = DatasetClient::operator(db.await?.clone(), owner);
            let page = client
                .list_sources(upload_id, ListSourcesRequest { page_size, cursor }, cancel)
                .await?;
            output.write_value(&json!({"data":page}))?;
        }
        Operation::Download {
            source,
            upload_id,
            storage_config,
            output_file,
        } => {
            let owner = context.run_storage_owner(Some(&storage_config)).await?;
            let client = DatasetClient::operator(db.await?.clone(), owner);
            let parent = output_file
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(std::path::Path::new("."));
            let temp = tempfile::NamedTempFile::new_in(parent)?;
            let mut writer = tokio::io::BufWriter::new(tokio::fs::File::from_std(temp.reopen()?));
            let identity = match source {
                Some(path) => {
                    client
                        .download_source(upload_id, &path, &mut writer, cancel)
                        .await?
                }
                None => client.download(upload_id, &mut writer, cancel).await?,
            };
            drop(writer);
            temp.persist_noclobber(output_file)?;
            output.write_value(&json!({"data":identity}))?;
        }
        Operation::Abort { upload_id } => {
            ledger::abort(db.await?, upload_id).await?;
            output.write_value(&json!({"data":{"upload_id":upload_id,"status":"aborted"}}))?;
        }
        Operation::Expire => {
            output.write_value(
                &json!({"data":{"expired_upload_ids":ledger::expire(db.await?).await?}}),
            )?;
        }
        Operation::Cleanup {
            upload_id,
            storage_config,
            limit,
        } => {
            let owner = context.run_storage_owner(storage_config.as_deref()).await?;
            let client = DatasetClient::operator(db.await?.clone(), owner);
            let result = client.cleanup(upload_id, limit, cancel).await?;
            output.write_value(&json!({"data":result}))?;
        }
        Operation::Upload {
            source,
            upload_id,
            segment_cases,
            segment_bytes,
        } => {
            let mut limits = context.dataset_limits();
            limits.segment.max_cases = segment_cases as usize;
            limits.segment.max_bytes = segment_bytes as usize;
            limits.resident_segment_bytes = limits.segment.max_bytes * limits.resident_segments;
            let owner = context
                .run_storage_owner(source.storage_config.as_deref())
                .await?;
            upload(
                db.await?,
                output,
                source,
                owner,
                upload_id,
                limits,
                crate::operations::evaluators::EvaluatorClient::operator(context.clone(), "vigilo")
                    .await?,
                cancel,
            )
            .await?;
        }
        Operation::Resume { upload_id, source } => {
            let owner = context
                .run_storage_owner(source.storage_config.as_deref())
                .await?;
            let client = DatasetClient::operator(db.await?.clone(), owner);
            let result = client
                .resume_file(
                    crate::operations::evaluators::EvaluatorClient::operator(
                        context.clone(),
                        "vigilo",
                    )
                    .await?,
                    upload_id,
                    source.input_file,
                    source.input_format,
                    cancel,
                )
                .await?;
            write_publication(output, &result)?;
        }
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
async fn upload(
    db: &sqlx::PgPool,
    output: &crate::context::output::Buffer,
    source: Source,
    owner: OwnerConfig,
    upload_id: Option<Uuid>,
    limits: FormatLimits,
    registry: crate::operations::evaluators::EvaluatorClient,
    cancel: &CancellationToken,
) -> Result<()> {
    owner.validate(&limits)?;
    let prepared = PreparedDataset::file_with_sources(
        source.input_file,
        source.input_format,
        limits,
        Some(registry),
        cancel,
    )
    .await?;
    let client = DatasetClient::operator(db.clone(), owner);
    let result = client.upload_inner(prepared, upload_id, cancel).await?;
    write_publication(output, &result)
}
fn write_publication(
    output: &crate::context::output::Buffer,
    result: &crate::operations::datasets::workflow::Published,
) -> Result<()> {
    let value = json!({"data":{"id":result.catalog.id,"manifest":result.catalog.manifest,"dataset_id":result.identity.dataset_id,"dataset_version_id":result.identity.dataset_version_id},"meta":{"case_count":result.identity.case_count,"reused":result.reused}});
    output.write_value(&value)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use crate::cli::App;
    fn parse(arguments: &[&str]) -> bool {
        let mut args = vec!["vigilo", "--database-url", "postgresql://unused", "dataset"];
        args.extend_from_slice(arguments);
        App::try_parse_from(args).is_ok()
    }
    #[test]
    fn dataset_commands_parse_without_resolving_storage_or_services() {
        let id = "018f1111-1111-7111-8111-111111111111";
        for op in ["status", "abort"] {
            assert!(parse(&[op, id]));
        }
        assert!(parse(&["expire"]));
        assert!(parse(&[
            "cleanup",
            id,
            "--storage-config",
            "storage.toml",
            "--limit",
            "1"
        ]));
        for format in ["json", "yaml", "jsonl"] {
            assert!(parse(&[
                "upload",
                "--input-file",
                "cases",
                "--input-format",
                format,
                "--storage-config",
                "storage.toml"
            ]));
        }
        assert!(parse(&[
            "resume",
            id,
            "--input-file",
            "cases.jsonl",
            "--input-format",
            "jsonl",
            "--storage-config",
            "storage.toml"
        ]));
    }
    #[test]
    fn dataset_cli_rejects_missing_inputs_and_unbounded_overrides() {
        assert!(!parse(&["upload"]));
        assert!(!parse(&[
            "upload",
            "--input-file",
            "cases.jsonl",
            "--input-format",
            "unknown",
            "--storage-config",
            "storage.toml"
        ]));
        for (flag, value) in [
            ("--segment-cases", "0"),
            ("--segment-cases", "65537"),
            ("--segment-bytes", "255"),
            ("--segment-bytes", "67108865"),
        ] {
            assert!(!parse(&[
                "upload",
                "--input-file",
                "cases.jsonl",
                "--input-format",
                "jsonl",
                "--storage-config",
                "storage.toml",
                flag,
                value
            ]));
        }
        assert!(!parse(&[
            "cleanup",
            "018f1111-1111-7111-8111-111111111111",
            "--storage-config",
            "storage.toml",
            "--limit",
            "0"
        ]));
    }
}
