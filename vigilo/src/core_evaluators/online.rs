//! Pull-only OCI transport for official evaluator reads. A registry session
//! belongs to one bounded operation. Each logical GET owns its retry loop,
//! including token exchange and approved blob redirects. The verifier retains
//! authority over all downloaded bytes. No client credentials or ambient proxy
//! configuration are used here.

mod response;
#[cfg(test)]
mod tests;
use std::{
    fs::File,
    io::Seek,
    sync::Arc,
    time::Duration,
};

use anyhow::{
    Context,
    Result,
    bail,
    ensure,
};
use reqwest::{
    Client,
    Response,
    StatusCode,
    Url,
    header::{
        ACCEPT,
        ACCEPT_ENCODING,
        LOCATION,
        RANGE,
        WWW_AUTHENTICATE,
    },
};
use response::{
    Transient,
    single,
};
use tokio_util::sync::CancellationToken;

use super::{
    record::{
        Pin,
        oci,
    },
    source::Budget,
    valid_hash,
};
use crate::evaluator_companions::TransferLimits;

/// Three attempts, each with challenge, token, replay and up to two redirects.
pub(super) const EXCHANGES_PER_READ: u64 = 3 * 5;

/// Only trusted host configuration selects the endpoints. Never derive an
/// endpoint, scope or repository from a response or signed package URL.
struct Policy {
    registry: Url,
    realm: Url,
    service: String,
    redirects: Vec<url::Origin>,
}
#[cfg(test)]
pub(super) static CLIENT_BUILDS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[derive(Clone)]
pub(super) struct Registry {
    policy: Arc<Policy>,
    client: Client,
    exchanges: u64,
}
impl Registry {
    /// No hosted redirect origins are enabled until separately qualified.
    pub fn official(tls: &crate::tls::ClientPolicy, exchanges: u64) -> Result<Self> {
        let policy = Policy {
            registry: Url::parse("https://ghcr.io/")?,
            realm: Url::parse("https://ghcr.io/token")?,
            service: "ghcr.io".into(),
            redirects: vec![],
        };
        Self::build(
            policy,
            Client::builder()
                .https_only(true)
                .use_preconfigured_tls((*tls.config()).clone()),
            exchanges,
        )
    }

    #[cfg(feature = "evaluator-oci-services")]
    pub fn loopback(ports: [u16; 3], exchanges: u64) -> Result<Self> {
        let origin = |port| Url::parse(&format!("http://127.0.0.1:{port}/"));
        let policy = Policy {
            registry: origin(ports[0])?,
            realm: origin(ports[1])?.join("token")?,
            service: "fixture".into(),
            redirects: vec![origin(ports[2])?.origin()],
        };
        Self::build(policy, Client::builder(), exchanges)
    }

    fn build(policy: Policy, builder: reqwest::ClientBuilder, exchanges: u64) -> Result<Self> {
        ensure!(exchanges > 0, "empty OCI exchange budget");
        #[cfg(test)]
        CLIENT_BUILDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let client = builder
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .referer(false)
            .connect_timeout(Duration::from_secs(10))
            .user_agent(concat!("vigilo/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Self {
            policy: Arc::new(policy),
            client,
            exchanges,
        })
    }

    pub fn cap_exchanges(&mut self, max: u64) {
        self.exchanges = self.exchanges.min(max);
    }

    pub fn session(self) -> Session {
        Session { registry: self }
    }
}

pub(super) struct Session {
    registry: Registry,
}

#[derive(Clone, Copy)]
pub(super) enum Object<'a> {
    Manifest {
        selector: &'a str,
        size: Option<u64>,
    },
    Blob {
        digest: &'a str,
        size: u64,
        span: Option<(u64, u64)>,
    },
}
impl Object<'_> {
    fn path(&self) -> Result<String> {
        match self {
            Self::Manifest { selector, .. } => {
                ensure!(
                    *selector == "current"
                        || ["sha256:", "root-", "page-", "group-"]
                            .iter()
                            .any(|p| selector.strip_prefix(p).is_some_and(valid_hash)),
                    "invalid OCI manifest locator"
                );
                Ok(format!("manifests/{selector}"))
            }
            Self::Blob { digest, span, size } => {
                ensure!(
                    digest.strip_prefix("sha256:").is_some_and(valid_hash),
                    "invalid OCI blob address"
                );
                if let Some((start, len)) = span {
                    ensure!(
                        *len > 0 && start.checked_add(*len).is_some_and(|end| end <= *size),
                        "invalid OCI range"
                    );
                }
                Ok(format!("blobs/{digest}"))
            }
        }
    }
}

struct Fetch<'a> {
    session: &'a mut Session,
    object: Object<'a>,
    url: Url,
    scope: String,
    budget: &'a mut Budget,
    limits: TransferLimits,
    scratch: Option<(&'a mut File, &'a Pin)>,
}

impl Session {
    #[cfg(feature = "evaluator-oci-services")]
    pub fn remaining_exchanges(&self) -> u64 {
        self.registry.exchanges
    }

    /// Called only by the admitted blocking worker. Network waits run on the
    /// caller's Tokio runtime, so cancellation also interrupts a stalled body.
    pub fn fetch(
        &mut self,
        repo: &str,
        object: Object<'_>,
        budget: &mut Budget,
        limits: TransferLimits,
        cancel: &CancellationToken,
        scratch: Option<(&mut File, &Pin)>,
    ) -> Result<Vec<u8>> {
        ensure!(
            repo == "directory" || repo.strip_prefix("evaluator-").is_some_and(valid_hash),
            "invalid OCI repository"
        );
        let path = object.path()?;
        let name = format!("agent-vigilo/{repo}");
        let url = self
            .registry
            .policy
            .registry
            .join(&format!("v2/{name}/{path}"))?;
        let deadline = budget.deadline;
        let mut work = Fetch {
            session: self,
            object,
            url,
            scope: format!("repository:{name}:pull"),
            budget,
            limits,
            scratch,
        };
        tokio::runtime::Handle::current()
            .block_on(async {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled()=>bail!("OCI read cancelled"),
                    _ = tokio::time::sleep_until(deadline.into())=>bail!("OCI deadline exceeded"),
                    result=work.run()=>result,
                }
            })
            .with_context(|| format!("read OCI {name}/{path}"))
    }
}
impl Fetch<'_> {
    async fn run(&mut self) -> Result<Vec<u8>> {
        for attempt in 1..=self.limits.attempts {
            if let Some((file, _)) = &mut self.scratch {
                file.set_len(0)?;
                file.rewind()?;
            }
            let timeout = Duration::from_secs(self.limits.request_seconds);
            let result = tokio::time::timeout(timeout, self.attempt())
                .await
                .unwrap_or_else(|_| Err(Transient::timeout().into()));
            let error = match result {
                Ok(data) => return Ok(data),
                Err(e) => e,
            };
            let Some(retry) = error
                .downcast_ref::<Transient>()
                .filter(|_| attempt < self.limits.attempts)
            else {
                return Err(error).with_context(|| format!("OCI attempt {attempt}"));
            };
            let delay = retry
                .delay
                .unwrap_or_else(|| Duration::from_millis(100 << (attempt - 1)));
            ensure!(
                delay
                    < self
                        .budget
                        .deadline
                        .saturating_duration_since(std::time::Instant::now()),
                "OCI retry exceeds deadline"
            );
            tokio::time::sleep(delay).await;
        }
        bail!("empty attempt budget")
    }

    async fn send(&mut self, req: reqwest::RequestBuilder) -> Result<Response> {
        let remaining = &mut self.session.registry.exchanges;
        *remaining = remaining
            .checked_sub(1)
            .context("OCI exchange budget exhausted")?;
        let response =
            response::wait(self.limits, req.header(ACCEPT_ENCODING, "identity").send()).await?;
        response::status(&response)?;
        Ok(response)
    }

    async fn token(&mut self, challenge: &str) -> Result<String> {
        let registry = &self.session.registry;
        let policy = &registry.policy;
        validate_challenge(challenge, policy, &self.scope)?;
        let req = registry
            .client
            .get(policy.realm.clone())
            .query(&[("service", &policy.service), ("scope", &self.scope)]);
        let response = self.send(req).await?;
        ensure!(response.status() == StatusCode::OK, "OCI token denied");
        response::token(response, self.budget, self.limits).await
    }

    async fn attempt(&mut self) -> Result<Vec<u8>> {
        let mut url = self.url.clone();
        let mut bearer = None;
        let mut redirects = 0;
        loop {
            let mut req = self.session.registry.client.get(url.clone());
            if let Some(ref token) = bearer {
                req = req.bearer_auth(token);
            }
            match self.object {
                Object::Manifest { .. } => req = req.header(ACCEPT, oci::MANIFEST),
                Object::Blob {
                    span: Some((start, len)),
                    ..
                } => req = req.header(RANGE, format!("bytes={start}-{}", start + len - 1)),
                _ => {}
            }
            let response = self.send(req).await?;
            match response.status() {
                StatusCode::UNAUTHORIZED if bearer.is_none() && redirects == 0 => {
                    let challenge = single(response.headers(), WWW_AUTHENTICATE)?
                        .context("missing OCI challenge")?
                        .to_owned();
                    drop(response);
                    bearer = Some(self.token(&challenge).await?);
                }
                StatusCode::FOUND
                | StatusCode::TEMPORARY_REDIRECT
                | StatusCode::PERMANENT_REDIRECT => {
                    ensure!(
                        matches!(self.object, Object::Blob { .. }) && redirects < 2,
                        "OCI redirect denied"
                    );
                    let location =
                        single(response.headers(), LOCATION)?.context("missing redirect target")?;
                    url = self.session.registry.policy.redirect(location)?;
                    redirects += 1;
                    bearer = None;
                }
                _ => return self.receive(response).await,
            }
        }
    }
}
impl Policy {
    fn redirect(&self, location: &str) -> Result<Url> {
        let url = Url::parse(location).map_err(|_| anyhow::anyhow!("invalid OCI redirect"))?;
        ensure!(
            url.scheme() == self.registry.scheme()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
                && self.redirects.contains(&url.origin()),
            "unapproved OCI redirect"
        );
        Ok(url)
    }
}

/// Accept exactly one quoted value for each expected field. Unknown,
/// escaped and repeated parameters cannot change the configured request.
fn validate_challenge(value: &str, policy: &Policy, scope: &str) -> Result<()> {
    let (scheme, fields) = value.split_once(' ').context("invalid OCI challenge")?;
    ensure!(
        scheme.eq_ignore_ascii_case("Bearer"),
        "unexpected OCI authentication scheme"
    );
    let mut required = [
        ("realm", policy.realm.as_str()),
        ("service", &policy.service),
        ("scope", scope),
    ];
    for field in fields.split(',') {
        let (name, value) = field
            .trim()
            .split_once('=')
            .context("malformed OCI challenge")?;
        let (_, expected) = required
            .iter_mut()
            .find(|(k, _)| name.trim().eq_ignore_ascii_case(k))
            .context("unexpected OCI challenge parameter")?;
        ensure!(
            !expected.is_empty()
                && value
                    .trim()
                    .strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                    == Some(*expected),
            "OCI challenge mismatch"
        );
        *expected = "";
    }
    ensure!(
        required.iter().all(|(_, v)| v.is_empty()),
        "incomplete OCI challenge"
    );
    Ok(())
}
