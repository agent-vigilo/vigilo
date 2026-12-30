//! Directory transfer commands share the inventory selector. Only import
//! receives a deployment context. Offline trust comes from explicit key
//! files and the bundled official authority, never from the inventory.

use std::path::PathBuf;

use anyhow::{
    Result,
    ensure,
};
use clap::Args;
use serde_json::json;
use tokio_util::sync::CancellationToken;

use super::{
    DEFAULT_NAMESPACE,
    parse_namespace,
};
use crate::{
    context::{
        Context,
        output::{
            Buffer,
            OutputFormat,
        },
    },
    contracts::{
        evaluator_abi::MAX_DEPENDENCIES,
        evaluator_publication::digest,
    },
    evaluator_package,
    operations::evaluators::{
        EvaluatorClient,
        TransferVerification,
        verify_transfer,
    },
};

#[derive(Debug, Args)]
pub(crate) struct Source {
    /// Directory containing the exported inventory and all referenced files
    #[arg(long, value_name = "DIR")]
    from_dir: PathBuf,
    /// Independently obtained lowercase BLAKE3-256 digest of inventory.json
    #[arg(long,value_name="HEX",value_parser=parse_digest)]
    expected_digest: String,
}

fn parse_digest(value: &str) -> Result<String, String> {
    digest(value).map_err(|e| e.to_string())?;
    Ok(value.to_owned())
}

impl Source {
    pub(super) async fn import(self, context: Context) -> Result<()> {
        let client = EvaluatorClient::operator(context.clone(), DEFAULT_NAMESPACE).await?;
        let token = CancellationToken::new();
        let import = client.import_as_operator(&self.from_dir, &self.expected_digest, &token);
        tokio::pin!(import);
        let result = tokio::select! {
            result=&mut import=>result,
            _=tokio::signal::ctrl_c()=>{token.cancel(); import.await}
        };
        let progress = result.map_err(|failure| {
            let ordinal = failure.ordinal;
            let error = anyhow::Error::new(failure);
            match ordinal {
                Some(i) => error.context(format!("transfer failed at publication ordinal {i}")),
                None => error,
            }
        })?;
        context
            .out()
            .await?
            .write_value(&json!({"data":progress}))?;
        Ok(())
    }
}

#[derive(Debug, Args)]
pub(crate) struct Verify {
    #[command(flatten)]
    source: Source,
    /// Trust an independent publisher public key for one namespace (repeatable, up to 256)
    #[arg(long,value_name="NAMESPACE=PEM_FILE",value_parser=parse_key)]
    publisher_key: Vec<(String, PathBuf)>,
}

fn parse_key(value: &str) -> Result<(String, PathBuf), String> {
    let (name, path) = value
        .split_once('=')
        .filter(|(_, p)| !p.is_empty())
        .ok_or("expected NAMESPACE=PEM_FILE")?;
    Ok((
        parse_namespace(name).map_err(|e| e.to_string())?,
        path.into(),
    ))
}

impl Verify {
    pub(super) async fn run(self, format: OutputFormat) -> Result<()> {
        ensure!(
            self.publisher_key.len() <= MAX_DEPENDENCIES,
            "expected at most 256 publisher keys"
        );
        let token = CancellationToken::new();
        let cancel = token.clone();
        let mut work = tokio::task::spawn_blocking(move || -> Result<_> {
            let keys = self
                .publisher_key
                .into_iter()
                .map(|(name, path)| Ok((name, evaluator_package::read_file(&path, 16384)?)))
                .collect::<Result<Vec<_>>>()?;
            let publisher_keys = keys
                .iter()
                .map(|(n, k)| (n.as_str(), k.as_slice()))
                .collect::<Vec<_>>();
            verify_transfer(
                &self.source.from_dir,
                &self.source.expected_digest,
                &TransferVerification {
                    publisher_keys: &publisher_keys,
                    ..Default::default()
                },
                &cancel,
            )
        });
        let entries = tokio::select! {
            result=&mut work=>result??,
            _=tokio::signal::ctrl_c()=>{token.cancel();work.await??}
        };
        let publications: Vec<_> = entries
            .into_iter()
            .map(|entry| {
                json!({
                    "evaluator_ref":entry.evaluator_ref,
                    "publication_id":entry.publication_id,
                    "archive_blake3":entry.archive_blake3,
                    "collection_count":entry.collection_count,
                })
            })
            .collect();
        let out = Buffer::new(format);
        out.write_value(
            &json!({"data":{"verified":publications.len(),"publications":publications}}),
        )?;
        out.flush()
    }
}
