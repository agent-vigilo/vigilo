//! Pooled Hyper transport for agent exchanges. Direct and proxy-enabled traffic
//! have separate pools. Destination-checked exchanges use a fresh connector with
//! only approved addresses, while TLS always verifies the original authority.

use std::sync::Arc;

use base64::{
    Engine as _,
    engine::general_purpose::STANDARD,
};
use http::{
    HeaderValue,
    Method,
    Request,
    Response,
    Uri,
    header,
    request::Builder,
};
use hyper::body::Incoming;
use hyper_util::client::proxy::matcher::Matcher;
use tokio::time::Instant;
use tower::{
    ServiceExt,
    service_fn,
};
use tower_http::follow_redirect::{
    FollowRedirect,
    policy::{
        Action,
        Attempt,
        Policy,
    },
};

use super::failure::{
    Failure,
    Kind,
};
pub(crate) use crate::http_transport::Body;
use crate::{
    http_transport::{
        Client as Pool,
        Connector,
        Pinned,
    },
    tls::{
        self,
        Minimum,
    },
};

/// The runtime-owned pools and immutable TLS minimum.
pub(crate) struct Client {
    policy: Arc<tls::ClientPolicy>,
    open: Exchange,
    direct: Exchange,
}

impl Client {
    pub(crate) fn new(policy: Arc<tls::ClientPolicy>) -> Self {
        Self::with_proxy(policy, Matcher::from_system())
    }

    pub(crate) fn with_proxy(policy: Arc<tls::ClientPolicy>, matcher: Matcher) -> Self {
        let direct = Connector::new(policy.clone());
        let matcher = Arc::new(matcher);
        let open = direct.clone().with_proxy(matcher.clone());
        Self {
            open: Exchange {
                minimum: policy.minimum(),
                pool: open.client(),
                proxies: Some(matcher),
            },
            direct: Exchange {
                minimum: policy.minimum(),
                pool: direct.client(),
                proxies: None,
            },
            policy,
        }
    }

    /// Prepare a bounded request without resolving its address or opening a socket.
    pub(crate) fn request(&self, method: Method, url: &str) -> Result<Builder, Failure> {
        let mut url =
            reqwest::Url::parse(url).map_err(|_| configuration("invalid agent HTTP URL"))?;
        let basic_auth = if !url.username().is_empty() || url.password().is_some() {
            let decode = |part: &str| {
                percent_encoding::percent_decode_str(part)
                    .decode_utf8_lossy()
                    .into_owned()
            };
            let user = decode(url.username());
            let password = decode(url.password().unwrap_or_default());
            let _ = url.set_username("");
            let _ = url.set_password(None);
            let mut value = HeaderValue::from_str(&format!(
                "Basic {}",
                STANDARD.encode(format!("{user}:{password}"))
            ))
            .map_err(|_| configuration("invalid agent HTTP URL authorization"))?;
            value.set_sensitive(true);
            Some(value)
        } else {
            None
        };
        url.set_fragment(None);
        let uri = url
            .as_str()
            .parse::<Uri>()
            .map_err(|_| configuration("invalid agent HTTP authority"))?;
        validate_uri(self.policy.minimum(), &uri)?;
        let builder = Request::builder().method(method).uri(uri);
        Ok(match basic_auth {
            Some(value) => builder.header(header::AUTHORIZATION, value),
            None => builder,
        })
    }

    /// Select a direct or ambient-proxy pool, or isolate a checked destination.
    pub(crate) fn exchange(&self, pin: Option<Pinned>, restricted: bool) -> Exchange {
        if let Some(pin) = pin {
            let pool = Connector::new(self.policy.clone()).pinned(pin).client();
            Exchange {
                pool,
                minimum: self.policy.minimum(),
                proxies: None,
            }
        } else if restricted {
            self.direct.clone()
        } else {
            self.open.clone()
        }
    }
}

/// A client with fixed destination and redirect rules for one exchange.
#[derive(Clone)]
pub(crate) struct Exchange {
    minimum: Minimum,
    pool: Pool,
    proxies: Option<Arc<Matcher>>,
}

impl Exchange {
    /// Keep native coordination data at the participating recipient even when
    /// the selected pool uses an ambient proxy. Never replay a native envelope.
    pub(crate) async fn execute_once(
        &self,
        request: Request<Body>,
        deadline: Instant,
    ) -> Result<Response<Incoming>, Failure> {
        tokio::time::timeout_at(deadline, self.send(request))
            .await
            .unwrap_or_else(|_| Err(Failure::timeout("agent HTTP deadline exceeded")))
    }

    /// Execute through response headers by the invocation's absolute deadline.
    pub(crate) async fn execute(
        &self,
        request: Request<Body>,
        deadline: Instant,
    ) -> Result<Response<Incoming>, Failure> {
        if self.proxies.is_none() {
            return self.execute_once(request, deadline).await;
        }
        tokio::time::timeout_at(deadline, async {
            let policy = Redirects {
                remaining: 10,
                minimum: self.minimum,
                previous: None,
            };
            FollowRedirect::with_policy(service_fn(|request| self.send(request)), policy)
                .oneshot(request)
                .await
        })
        .await
        .unwrap_or_else(|_| Err(Failure::timeout("agent HTTP deadline exceeded")))
    }

    async fn send(&self, mut request: Request<Body>) -> Result<Response<Incoming>, Failure> {
        validate_uri(self.minimum, request.uri())?;
        request
            .headers_mut()
            .entry(header::ACCEPT)
            .or_insert(HeaderValue::from_static("*/*"));
        if request.uri().scheme_str() == Some("http")
            && let Some(proxy) = self
                .proxies
                .as_ref()
                .and_then(|matcher| matcher.intercept(request.uri()))
            && let Some(auth) = proxy.basic_auth()
        {
            request
                .headers_mut()
                .entry(header::PROXY_AUTHORIZATION)
                .or_insert_with(|| auth.clone());
        }
        self.pool
            .request(request)
            .await
            .map_err(|_| Failure::network("agent HTTP request failed", None))
    }
}

#[derive(Clone)]
struct Redirects {
    remaining: u8,
    minimum: Minimum,
    previous: Option<Uri>,
}

impl Policy<Body, Failure> for Redirects {
    fn redirect(&mut self, attempt: &Attempt<'_>) -> Result<Action, Failure> {
        validate_uri(self.minimum, attempt.location())?;
        if self.remaining == 0 {
            return Err(configuration("too many agent HTTP redirects"));
        }
        self.remaining -= 1;
        self.previous = Some(attempt.previous().clone());
        Ok(Action::Follow)
    }

    fn on_request(&mut self, request: &mut Request<Body>) {
        if let Some(previous) = &self.previous {
            let next = request.uri();
            let origin_changes = next.scheme() != previous.scheme()
                || next.host() != previous.host()
                || port(next) != port(previous);
            let downgrade =
                previous.scheme_str() == Some("https") && next.scheme_str() == Some("http");
            let headers = request.headers_mut();
            // Opt-in covers only the configured endpoint, even on same-origin redirects.
            headers.remove(super::diagnostics::REQUEST_ID_HEADER);
            if origin_changes {
                headers.remove(header::AUTHORIZATION);
                headers.remove(header::COOKIE);
                headers.remove("cookie2");
                headers.remove(header::PROXY_AUTHORIZATION);
                headers.remove(header::WWW_AUTHENTICATE);
            }
            if downgrade {
                headers.remove(header::REFERER);
            } else if let Ok(referer) = HeaderValue::from_str(&previous.to_string()) {
                headers.insert(header::REFERER, referer);
            }
        }
    }

    fn clone_body(&self, body: &Body) -> Option<Body> {
        match body {
            Body::Buffered(b) => Some(Body::Buffered(b.clone())),
            Body::Stream { .. } => None,
        }
    }
}

fn configuration(message: &str) -> Failure {
    Failure::terminal(Kind::Configuration, message)
}

fn port(uri: &Uri) -> u16 {
    uri.port_u16().unwrap_or_else(|| {
        if uri.scheme_str() == Some("https") {
            443
        } else {
            80
        }
    })
}

fn validate_uri(minimum: Minimum, uri: &Uri) -> Result<(), Failure> {
    if uri
        .authority()
        .is_some_and(|authority| authority.as_str().contains('@'))
    {
        return Err(configuration("invalid agent HTTP authority"));
    }
    match uri.scheme_str().zip(uri.host()) {
        Some(("https", _)) => Ok(()),
        Some(("http", _)) if minimum.allows_http() => Ok(()),
        Some(("http", _)) => Err(configuration("agent TLS minimum requires HTTPS")),
        _ => Err(configuration("invalid agent HTTP authority")),
    }
}
