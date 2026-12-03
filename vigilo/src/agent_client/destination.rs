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

    #[tokio::test]
    async fn destination_rejects_invalid_authority_before_policy_and_preserves_ipv6_origin() {
        use std::sync::Mutex;

        #[derive(Default)]
        struct Recorded(Mutex<Vec<(String, SocketAddr)>>);
        impl AgentDestinationPolicy for Recorded {
            fn authorize<'a>(&'a self, candidate: AgentDestination<'a>) -> Resolution<'a, ()> {
                Box::pin(async move {
                    self.0
                        .lock()
                        .unwrap()
                        .push((candidate.origin.to_owned(), candidate.address));
                    Ok(())
                })
            }
        }
        let policy = Arc::new(Recorded::default());
        let mut guard = Guard::new(policy.clone());
        guard.lookup = |_, _| panic!("invalid authorities and IP literals must not use DNS");
        let tenant = Some(Uuid::from_u128(1));
        let run = Uuid::from_u128(2);
        let deadline = || Instant::now() + Duration::from_secs(2);
        let empty = BTreeMap::new();
        let override_host = BTreeMap::from([("hOsT".into(), "other.invalid".into())]);
        for (url, headers) in [
            ("not a URL", &empty),
            ("ftp://agent.invalid", &empty),
            ("https://user:secret@agent.invalid", &empty),
            ("https://agent.invalid", &override_host),
        ] {
            let failure = guard
                .client(url, headers, tenant, run, deadline())
                .await
                .unwrap_err();
            assert_eq!(failure.kind, Kind::Configuration, "{url}");
            assert!(!failure.retryable);
        }
        assert!(policy.0.lock().unwrap().is_empty());

        guard
            .client(
                "https://[::1]:8443/request?token=private",
                &empty,
                tenant,
                run,
                deadline(),
            )
            .await
            .unwrap();
        assert_eq!(
            *policy.0.lock().unwrap(),
            vec![("https://[::1]:8443".into(), "[::1]:8443".parse().unwrap())]
        );
    }

    #[tokio::test]
    async fn destination_bounds_dns_results_and_categorizes_lookup_failure() {
        use std::sync::atomic::{
            AtomicUsize,
            Ordering,
        };

        #[derive(Default)]
        struct Counted(AtomicUsize);
        impl AgentDestinationPolicy for Counted {
            fn authorize<'a>(&'a self, _: AgentDestination<'a>) -> Resolution<'a, ()> {
                Box::pin(async move {
                    self.0.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                })
            }
        }
        let policy = Arc::new(Counted::default());
        let mut guard = Guard::new(policy.clone());
        guard.lookup = |host, port| {
            let count = match host {
                "empty.invalid" => 0,
                "limit.invalid" => MAX_ADDRESSES,
                "excess.invalid" => MAX_ADDRESSES + 1,
                _ => return Err(std::io::Error::other("lookup failed")),
            };
            Ok((1..=count)
                .map(|i| ([192, 0, 2, i as u8], port).into())
                .collect())
        };
        let headers = BTreeMap::new();
        let client = |url| {
            guard.client(
                url,
                &headers,
                Some(Uuid::from_u128(1)),
                Uuid::from_u128(2),
                Instant::now() + Duration::from_secs(2),
            )
        };
        for (host, kind, retryable) in [
            ("http://empty.invalid", Kind::DestinationUnavailable, true),
            ("http://failed.invalid", Kind::DestinationUnavailable, true),
            ("http://excess.invalid", Kind::Configuration, false),
        ] {
            let failure = client(host).await.unwrap_err();
            assert_eq!(failure.kind, kind);
            assert_eq!(failure.retryable, retryable);
        }
        assert_eq!(policy.0.load(Ordering::Relaxed), 0);
        assert!(client("http://limit.invalid").await.is_ok());
        assert_eq!(policy.0.load(Ordering::Relaxed), MAX_ADDRESSES);
    }
}
