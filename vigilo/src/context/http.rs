//! Lazy outbound TLS policy shared by agents, evaluators, and standalone
//! credential-service clients. Transports own request rules and I/O budgets.

use std::{
    path::PathBuf,
    sync::Arc,
};

use tokio::sync::OnceCell;

use crate::{
    agent_client::transport::Client,
    tls::{
        ClientPolicy,
        Minimum,
    },
};

#[derive(Default)]
pub(crate) struct Context {
    tls: Arc<PolicySource>,
    agent: OnceCell<Client>,
}

#[derive(Default)]
struct PolicySource {
    minimum: Minimum,
    ca_file: Option<PathBuf>,
    policy: OnceCell<Arc<ClientPolicy>>,
}

impl Context {
    pub(crate) fn new(minimum: Minimum, ca_file: Option<PathBuf>) -> Self {
        Self {
            tls: Arc::new(PolicySource {
                minimum,
                ca_file,
                ..PolicySource::default()
            }),
            agent: OnceCell::new(),
        }
    }

    /// Share immutable trust policy across authority views with separate agent pools.
    pub(crate) fn authority_view(&self) -> Self {
        Self {
            tls: self.tls.clone(),
            agent: OnceCell::new(),
        }
    }

    pub(crate) async fn policy(&self) -> anyhow::Result<Arc<ClientPolicy>> {
        self.tls
            .policy
            .get_or_try_init(|| async {
                if let Some(ca_file) = self.tls.ca_file.clone() {
                    let minimum = self.tls.minimum;
                    let policy = tokio::task::spawn_blocking(move || {
                        ClientPolicy::new(minimum, Some(&ca_file))
                    })
                    .await??;
                    Ok(Arc::new(policy))
                } else if self.tls.minimum == Minimum::default() {
                    ClientPolicy::public_default().map_err(anyhow::Error::msg)
                } else {
                    Ok(Arc::new(ClientPolicy::new(self.tls.minimum, None)?))
                }
            })
            .await
            .cloned()
    }

    pub(crate) async fn get(&self) -> anyhow::Result<&Client> {
        self.agent
            .get_or_try_init(|| async { Ok(Client::new(self.policy().await?)) })
            .await
    }
}
