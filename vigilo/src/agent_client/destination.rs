//! Authorizes socket candidates for a single agent HTTP exchange. The request
//! keeps its original URL for TLS and HTTP authority while the client connects
//! only to the authorized addresses. DNS and host callbacks share bounded
//! admission across the runtime.

use std::{
    collections::BTreeMap,
    net::{
        SocketAddr,
        ToSocketAddrs,
    },
    sync::Arc,
    time::Duration,
};

use reqwest::{
    Client,
    Url,
    dns::{
        Addrs,
        Name,
        Resolve,
        Resolving,
    },
};
use tokio::{
    sync::Semaphore,
    time::Instant,
};
use uuid::Uuid;
use vigilo::operations::resources::{
    AgentDestination,
    AgentDestinationPolicy,
    Error,
};

use super::failure::{
    Failure,
    Kind,
};

const MAX_ADDRESSES: usize = 64;
const TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) struct Guard {
    policy: Arc<dyn AgentDestinationPolicy>,
    permits: Arc<Semaphore>,
    #[cfg(test)]
    pub(crate) lookup: fn(&str, u16) -> std::io::Result<Vec<SocketAddr>>,
    #[cfg(test)]
    pub(crate) trusted_root: Option<reqwest::Certificate>,
}

impl Guard {
    pub(crate) fn new(policy: Arc<dyn AgentDestinationPolicy>) -> Self {
        Self {
            policy,
            permits: Arc::new(Semaphore::new(64)),
            #[cfg(test)]
            lookup: resolve,
            #[cfg(test)]
            trusted_root: None,
        }
    }

    /// Build an exchange-local client after every candidate is approved. A new
    /// exchange performs its own lookup and cannot reuse an earlier socket or
    /// DNS decision. Construct this client before looking up agent credentials.
    pub(crate) async fn client(
        &self,
        url: &str,
        headers: &BTreeMap<String, String>,
        tenant_id: Option<Uuid>,
        run_id: Uuid,
        deadline: Instant,
    ) -> Result<Client, Failure> {
        let tenant_id = tenant_id
            .filter(|id| !id.is_nil())
            .ok_or_else(|| configuration("agent destination policy requires a verified tenant"))?;
        let url = Url::parse(url).map_err(|_| configuration("invalid agent destination URL"))?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || headers.keys().any(|name| name.eq_ignore_ascii_case("host"))
        {
            return Err(configuration("invalid agent destination authority"));
        }
        let host = url
            .host_str()
            .ok_or_else(|| configuration("agent destination host is missing"))?
            .trim_matches(['[', ']']);
        let port = url
            .port_or_known_default()
            .ok_or_else(|| configuration("agent destination port is missing"))?;
        let origin = url.origin().ascii_serialization();
        let deadline = deadline.min(Instant::now() + TIMEOUT);
        tokio::time::timeout_at(deadline, async {
            let permit = self
                .permits
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| unavailable())?;
            let (addresses, _permit) = if let Ok(ip) = host.parse::<std::net::IpAddr>() {
                (vec![SocketAddr::new(ip, port)], permit)
            } else {
                let host = host.to_owned();
                #[cfg(test)]
                let lookup = self.lookup;
                #[cfg(not(test))]
                let lookup = resolve;
                // OS lookup can outlive the request deadline. Keep capacity
                // reserved until the blocking job has actually finished.
                tokio::task::spawn_blocking(move || {
                    let addresses = lookup(&host, port).map_err(|_| unavailable())?;
                    Ok::<_, Failure>((addresses, permit))
                })
                .await
                .map_err(|_| unavailable())??
            };
            if addresses.is_empty() {
                return Err(unavailable());
            }
            if addresses.len() > MAX_ADDRESSES {
                return Err(configuration("too many agent destination addresses"));
            }
            for &address in &addresses {
                self.policy
                    .authorize(AgentDestination {
                        tenant_id,
                        run_id,
                        origin: &origin,
                        address,
                    })
                    .await
                    .map_err(|error| match error {
                        Error::Denied => {
                            Failure::terminal(Kind::DestinationDenied, "agent destination denied")
                        }
                        Error::Unavailable => unavailable(),
                        _ => configuration("invalid agent destination policy result"),
                    })?;
            }
            if Instant::now() >= deadline {
                return Err(unavailable());
            }
            let client = Client::builder()
                .no_gzip()
                .no_brotli()
                .no_deflate()
                .no_zstd()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .dns_resolver(Arc::new(PinnedAddresses {
                    host: host.to_owned(),
                    addresses,
                }));
            #[cfg(test)]
            let client = match &self.trusted_root {
                Some(root) => client.add_root_certificate(root.clone()),
                None => client,
            };
            client
                .build()
                .map_err(|_| configuration("agent destination client initialization failed"))
        })
        .await
        .unwrap_or_else(|_| Err(unavailable()))
    }
}

/// Fail closed if the HTTP connector asks for a name other than the one
/// authorized for this client. No secondary DNS lookup is possible.
struct PinnedAddresses {
    host: String,
    addresses: Vec<SocketAddr>,
}

impl Resolve for PinnedAddresses {
    fn resolve(&self, name: Name) -> Resolving {
        if !self.host.eq_ignore_ascii_case(name.as_str()) {
            return Box::pin(async {
                Err(std::io::Error::other("agent DNS name was not authorized").into())
            });
        }
        let addresses: Addrs = Box::new(self.addresses.clone().into_iter());
        Box::pin(async { Ok(addresses) })
    }
}

fn resolve(host: &str, port: u16) -> std::io::Result<Vec<SocketAddr>> {
    Ok((host, port)
        .to_socket_addrs()?
        .take(MAX_ADDRESSES + 1)
        .collect())
}

fn configuration(message: &str) -> Failure {
    Failure::terminal(Kind::Configuration, message)
}

fn unavailable() -> Failure {
    let mut failure = Failure::terminal(
        Kind::DestinationUnavailable,
        "agent destination check unavailable",
    );
    failure.retryable = true;
    failure
}

#[cfg(test)]
mod tests {
    use vigilo::operations::resources::Resolution;

    use super::*;

    struct Policy;

    impl AgentDestinationPolicy for Policy {
        fn authorize<'a>(&'a self, candidate: AgentDestination<'a>) -> Resolution<'a, ()> {
            Box::pin(async move {
                match candidate.address.port() {
                    81 => std::future::pending().await,
                    82 => Err(Error::Unavailable),
                    _ if candidate.address.ip().is_loopback() => Ok(()),
                    _ => Err(Error::Denied),
                }
            })
        }
    }

    #[tokio::test]
    async fn destination_failures_release_capacity_and_require_all_addresses() {
        let mut guard = Guard::new(Arc::new(Policy));
        guard.lookup = |_, port| {
            Ok(vec![
                ([127, 0, 0, 1], port).into(),
                ([192, 0, 2, 1], port).into(),
            ])
        };
        guard.permits = Arc::new(Semaphore::new(1));
        let headers = BTreeMap::new();
        let client = |url, tenant, budget| {
            guard.client(
                url,
                &headers,
                tenant,
                Uuid::from_u128(2),
                Instant::now() + budget,
            )
        };
        let tenant = Some(Uuid::from_u128(1));
        let budget = Duration::from_secs(2);
        let missing_scope = client("http://127.0.0.1", None, budget).await.unwrap_err();
        assert_eq!(missing_scope.kind, Kind::Configuration);
        for (url, budget) in [
            ("http://127.0.0.1:81", Duration::from_millis(10)),
            ("http://127.0.0.1:82", budget),
        ] {
            let failure = client(url, tenant, budget).await.unwrap_err();
            assert_eq!(failure.kind, Kind::DestinationUnavailable);
            assert!(failure.retryable);
        }
        let mixed = client("http://mixed.invalid", tenant, budget)
            .await
            .unwrap_err();
        assert_eq!(mixed.kind, Kind::DestinationDenied);
        assert!(!mixed.retryable);
        assert!(client("http://127.0.0.1", tenant, budget).await.is_ok());
    }
}
