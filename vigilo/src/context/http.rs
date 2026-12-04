//! Lazy shared HTTP client context.
//!
//! Runtime paths use this client for outbound agent calls. Keep transport-wide
//! configuration here; request shape, timeout semantics, and response
//! normalization belong in `agent_client`.

use std::path::PathBuf;

use tokio::sync::OnceCell;

use crate::{
    agent_client::transport::Client,
    tls::{
        self,
        Minimum,
    },
};

#[derive(Default)]
pub(crate) struct Context {
    pub(crate) minimum: Minimum,
    pub(crate) ca_file: Option<PathBuf>,
    cell: OnceCell<Client>,
}

impl Context {
    pub(crate) async fn get(&self) -> anyhow::Result<&Client> {
        self.cell
            .get_or_try_init(|| async {
                let roots = if let Some(ca_file) = self.ca_file.clone() {
                    tokio::task::spawn_blocking(move || tls::agent_roots(Some(&ca_file))).await??
                } else {
                    tls::agent_roots(None)?
                };
                Client::new(self.minimum, roots)
            })
            .await
    }
}
