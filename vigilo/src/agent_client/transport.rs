//! Pooled Hyper transport for agent exchanges. Direct and proxy-enabled traffic
//! have separate pools. Destination-checked exchanges use a fresh connector with
//! only approved addresses, while TLS always verifies the original authority.

use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{
        Context,
        Poll,
    },
    time::Duration,
};

use base64::{
    Engine as _,
    engine::general_purpose::STANDARD,
};
use bytes::Bytes;
use http::{
    HeaderValue,
    Method,
    Request,
    Response,
    Uri,
    header,
    request::Builder,
};
use http_body_util::Full;
use hyper::{
    body::Incoming,
    rt::{
        Read,
        ReadBufCursor,
        Write,
    },
};
use hyper_util::{
    client::{
        legacy::{
            Client as HyperClient,
            connect::{
                Connected,
                Connection,
                HttpConnector,
                dns::{
                    GaiResolver,
                    Name,
                },
                proxy::Tunnel,
            },
        },
        proxy::matcher::Matcher,
    },
    rt::{
        TokioExecutor,
        TokioIo,
        TokioTimer,
    },
};
use rustls::{
    ClientConfig,
    RootCertStore,
    pki_types::ServerName,
};
use tokio::{
    io::{
        AsyncRead,
        AsyncWrite,
    },
    net::TcpStream,
    time::Instant,
};
use tokio_rustls::{
    TlsConnector,
    client::TlsStream,
};
use tokio_util::either::Either;
use tower::{
    Service,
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
use crate::tls::{
    self,
    Minimum,
    Negotiation,
};

type Pool = HyperClient<Connector, Full<Bytes>>;
type BoxFuture<T> = Pin<Box<dyn Future<Output = io::Result<T>> + Send>>;
type Hop = Either<TcpStream, TlsStream<TcpStream>>;
type Wire = TokioIo<Either<Hop, TlsStream<Hop>>>;
pub(crate) type Body = Full<Bytes>;

/// An approved origin and candidate addresses for exactly one exchange.
#[derive(Clone, Debug)]
pub(crate) struct Pinned {
    pub(super) origin: String,
    pub(super) host: String,
    pub(super) addresses: Vec<SocketAddr>,
}

/// The runtime-owned pools and immutable TLS minimum.
pub(crate) struct Client {
    minimum: Minimum,
    open: Exchange,
    direct: Exchange,
}

impl Client {
    pub(crate) fn new(minimum: Minimum, roots: RootCertStore) -> anyhow::Result<Self> {
        Self::with_proxy(minimum, roots, Matcher::from_system())
    }

    pub(crate) fn with_proxy(
        minimum: Minimum,
        roots: RootCertStore,
        proxies: Matcher,
    ) -> anyhow::Result<Self> {
        let policy = Arc::new(tls::client_config(minimum, roots)?);
        let mut proxy_tls = ClientConfig::clone(&policy);
        proxy_tls.alpn_protocols.clear();
        let direct = Connector {
            minimum,
            tls: policy,
            pin: None,
            proxies: None,
            proxy_tls: Arc::new(proxy_tls),
        };
        let open = Connector {
            proxies: Some(Arc::new(proxies)),
            ..direct.clone()
        };
        Ok(Self {
            minimum,
            open: Exchange::new(open, true),
            direct: Exchange::new(direct, false),
        })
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
        validate_uri(self.minimum, &uri)?;
        let builder = Request::builder().method(method).uri(uri);
        Ok(match basic_auth {
            Some(value) => builder.header(header::AUTHORIZATION, value),
            None => builder,
        })
    }

    /// Select a direct or ambient-proxy pool, or isolate a checked destination.
    pub(crate) fn exchange(&self, pin: Option<Pinned>, restricted: bool) -> Exchange {
        if let Some(pin) = pin {
            let connector = Connector {
                pin: Some(pin),
                ..self.direct.connector.clone()
            };
            Exchange::new(connector, false)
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
    connector: Connector,
    pool: Pool,
    follow_redirects: bool,
}

impl Exchange {
    fn new(connector: Connector, follow_redirects: bool) -> Self {
        let mut builder = HyperClient::builder(TokioExecutor::new());
        // The worker owns retries, including when a pooled socket closes.
        builder
            .retry_canceled_requests(false)
            .pool_timer(TokioTimer::new());
        if connector.pin.is_some() {
            builder.pool_max_idle_per_host(0);
        }
        Self {
            pool: builder.build(connector.clone()),
            connector,
            follow_redirects,
        }
    }

    /// Execute through response headers by the invocation's absolute deadline.
    pub(crate) async fn execute(
        &self,
        request: Request<Body>,
        deadline: Instant,
    ) -> Result<Response<Incoming>, Failure> {
        tokio::time::timeout_at(deadline, async {
            if self.follow_redirects {
                let policy = Redirects {
                    remaining: 10,
                    minimum: self.connector.minimum,
                    previous: None,
                };
                FollowRedirect::with_policy(service_fn(|request| self.send(request)), policy)
                    .oneshot(request)
                    .await
            } else {
                self.send(request).await
            }
        })
        .await
        .unwrap_or_else(|_| Err(Failure::timeout("agent HTTP deadline exceeded")))
    }

    async fn send(&self, mut request: Request<Body>) -> Result<Response<Incoming>, Failure> {
        validate_uri(self.connector.minimum, request.uri())?;
        request
            .headers_mut()
            .entry(header::ACCEPT)
            .or_insert(HeaderValue::from_static("*/*"));
        if request.uri().scheme_str() == Some("http")
            && let Some(proxy) = self
                .connector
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
        Some(body.clone())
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
        Some(("http", _)) if minimum == Minimum::Classical12 => Ok(()),
        Some(("http", _)) => Err(configuration("agent TLS minimum requires HTTPS")),
        _ => Err(configuration("invalid agent HTTP authority")),
    }
}

#[derive(Clone)]
struct Connector {
    minimum: Minimum,
    tls: Arc<ClientConfig>,
    pin: Option<Pinned>,
    proxies: Option<Arc<Matcher>>,
    proxy_tls: Arc<ClientConfig>,
}

impl Service<Uri> for Connector {
    type Response = Stream;
    type Error = io::Error;
    type Future = BoxFuture<Stream>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        Box::pin(self.clone().connect(uri))
    }
}

impl Connector {
    async fn connect(self, uri: Uri) -> io::Result<Stream> {
        if let Some(pin) = &self.pin {
            let origin = format!(
                "{}://{}",
                uri.scheme_str().unwrap_or_default(),
                uri.authority()
                    .ok_or_else(|| io::Error::other("missing agent authority"))?
            );
            if origin != pin.origin {
                return Err(io::Error::other("agent authority was not approved"));
            }
        }
        let https = uri.scheme_str() == Some("https");
        let proxy = self
            .proxies
            .as_ref()
            .and_then(|matcher| matcher.intercept(&uri));
        let proxied = proxy.is_some();
        let socket = if let Some(proxy) = proxy {
            let proxy_tls = self.proxy_tls.clone();
            let mut dial = service_fn(move |uri: Uri| -> BoxFuture<TokioIo<Hop>> {
                Box::pin(connect_proxy(uri, proxy_tls.clone()))
            });
            if https {
                let mut tunnel = Tunnel::new(proxy.uri().clone(), dial);
                if let Some(auth) = proxy.basic_auth() {
                    tunnel = tunnel.with_auth(auth.clone());
                }
                tunnel.call(uri.clone()).await.map_err(io::Error::other)?
            } else {
                dial.call(proxy.uri().clone()).await?
            }
        } else {
            TokioIo::new(Either::Left(
                connect_tcp(uri.clone(), self.pin.clone()).await?,
            ))
        };
        let (io, negotiation, h2) = if https {
            let (result, signature) =
                tls::observe_handshake(connect_tls(&uri, socket.into_inner(), self.tls.clone())?)
                    .await;
            let stream = result?;
            let session = stream.get_ref().1;
            let negotiation = Negotiation::from_session(session, signature)?;
            let h2 = session.alpn_protocol() == Some(b"h2");
            (TokioIo::new(Either::Right(stream)), Some(negotiation), h2)
        } else {
            (TokioIo::new(Either::Left(socket.into_inner())), None, false)
        };
        Ok(Stream {
            io,
            negotiation,
            h2,
            proxied: proxied && !https,
        })
    }
}

async fn connect_proxy(uri: Uri, tls: Arc<ClientConfig>) -> io::Result<TokioIo<Hop>> {
    let socket = match uri.scheme_str() {
        Some("http" | "https") => connect_tcp(uri.clone(), None).await?,
        _ => return Err(io::Error::other("unsupported agent HTTP proxy scheme")),
    };
    if uri.scheme_str() == Some("https") {
        let stream = connect_tls(&uri, socket, tls)?.await?;
        Ok(TokioIo::new(Either::Right(stream)))
    } else {
        Ok(TokioIo::new(Either::Left(socket)))
    }
}

fn connect_tls<IO: AsyncRead + AsyncWrite + Unpin>(
    uri: &Uri,
    socket: IO,
    config: Arc<ClientConfig>,
) -> io::Result<tokio_rustls::Connect<IO>> {
    let host = uri
        .host()
        .ok_or_else(|| io::Error::other("missing agent TLS host"))?;
    let name =
        ServerName::try_from(host.trim_matches(['[', ']']).to_owned()).map_err(io::Error::other)?;
    Ok(TlsConnector::from(config).connect(name, socket))
}

async fn connect_tcp(uri: Uri, pin: Option<Pinned>) -> io::Result<TcpStream> {
    let mut tcp = HttpConnector::new_with_resolver(Resolver {
        dns: GaiResolver::new(),
        pin,
    });
    tcp.enforce_http(false);
    tcp.set_nodelay(true);
    tcp.set_keepalive(Some(Duration::from_secs(15)));
    tcp.set_keepalive_interval(Some(Duration::from_secs(15)));
    tcp.set_keepalive_retries(Some(3));
    #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
    tcp.set_tcp_user_timeout(Some(Duration::from_secs(30)));
    let socket = tcp
        .oneshot(uri)
        .await
        .map_err(io::Error::other)?
        .into_inner();
    Ok(socket)
}

#[derive(Clone)]
struct Resolver {
    dns: GaiResolver,
    pin: Option<Pinned>,
}

impl Service<Name> for Resolver {
    type Response = std::vec::IntoIter<SocketAddr>;
    type Error = io::Error;
    type Future = BoxFuture<Self::Response>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, name: Name) -> Self::Future {
        if let Some(pin) = &self.pin {
            let addresses = if pin.host.eq_ignore_ascii_case(name.as_str()) {
                Ok(pin.addresses.clone().into_iter())
            } else {
                Err(io::Error::other("agent DNS name was not approved"))
            };
            Box::pin(async { addresses })
        } else {
            let lookup = self.dns.call(name);
            Box::pin(async { Ok(lookup.await?.collect::<Vec<_>>().into_iter()) })
        }
    }
}

struct Stream {
    io: Wire,
    negotiation: Option<Negotiation>,
    h2: bool,
    proxied: bool,
}

impl Connection for Stream {
    fn connected(&self) -> Connected {
        let mut connected = Connected::new().proxy(self.proxied);
        if let Some(negotiation) = &self.negotiation {
            connected = connected.extra(negotiation.clone());
        }
        if self.h2 {
            connected = connected.negotiated_h2();
        }
        connected
    }
}

impl Read for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl Write for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
