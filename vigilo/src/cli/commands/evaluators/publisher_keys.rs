//! CLI adapter for namespace-scoped publisher trust maintenance.

use anyhow::Context as _;
use tokio::io::AsyncReadExt;

use super::*;
use crate::operations::evaluators::{
    PublisherTrust,
    publisher_trust::MAX_PUBLIC_KEY_PEM_BYTES,
};

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Register a public ML-DSA-87 signing key
    Register {
        /// PEM file containing one public signing key
        #[arg(value_parser = parse_filepath)]
        public_key: PathBuf,
    },
    /// List public key fingerprints and their status
    List {
        /// Continue after the fingerprint from the previous page
        #[arg(long)]
        after: Option<String>,
    },
    /// Revoke a registered signing key by fingerprint
    Revoke { key_id: String },
}

impl Command {
    pub(super) async fn exec(self, context: Context, namespace: &str) -> anyhow::Result<()> {
        let trust = PublisherTrust::operator(context.clone(), namespace)?;
        let result = match self {
            Self::Register { public_key } => {
                let mut pem = Vec::new();
                tokio::fs::File::open(public_key)
                    .await?
                    .take(MAX_PUBLIC_KEY_PEM_BYTES + 1)
                    .read_to_end(&mut pem)
                    .await
                    .context("read evaluator publisher public key")?;
                json!({"data": trust.register(&pem).await?})
            }
            Self::List { after } => json!({"data": trust.list(after.as_deref()).await?}),
            Self::Revoke { key_id } => json!({"data": trust.revoke(&key_id).await?}),
        };
        context.out().await?.write_value(&result)?;
        Ok(())
    }
}
