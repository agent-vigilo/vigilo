//! Shared HTTP connection establishment for agent, evaluator, and credential transports.
//!
//! The caller authorizes a destination and supplies approved addresses. Each
//! pinned connector dials those addresses directly and verifies the original
//! authority. Negotiation evidence follows the physical connection to its responses.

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

use bytes::Bytes;
use http::Uri;
use http_body_util::Full;
use hyper::rt::{
    Read,
    ReadBufCursor,
    Write,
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
    pki_types::ServerName,
};
use tokio::{
    io::{
        AsyncRead,
        AsyncWrite,
    },
    net::TcpStream,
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

use crate::tls::{
    self,
    ClientPolicy,
    Negotiation,
};

/// Buffered requests remain replayable for ordinary redirect policy. Streaming
/// requests own their readers and reservations and cannot be cloned.
pub(crate) enum Body {
    Buffered(Full<Bytes>),
    Stream {
        chunks: Pin<Box<dyn futures_util::Stream<Item = io::Result<Bytes>> + Send>>,
        remaining: u64,
        complete: Arc<std::sync::atomic::AtomicBool>,
    },
}
impl Body {
    /// An early HTTP success must not authorize scoring an incomplete upload.
    pub(crate) fn completion(&self) -> Option<Arc<std::sync::atomic::AtomicBool>> {
        match self {
            Self::Buffered(_) => None,
            Self::Stream { complete, .. } => Some(complete.clone()),
        }
    }
}
impl From<Bytes> for Body {
    fn from(bytes: Bytes) -> Self {
        Self::Buffered(Full::new(bytes))
    }
}
impl Default for Body {
    fn default() -> Self {
        Bytes::new().into()
    }
}
impl hyper::body::Body for Body {
    type Data = Bytes;
    type Error = io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, io::Error>>> {
        match self.as_mut().get_mut() {
            Self::Buffered(body) => Pin::new(body)
                .poll_frame(cx)
                .map_err(|never| match never {}),
            Self::Stream {
                chunks,
                remaining,
                complete,
            } => match std::task::ready!(chunks.as_mut().poll_next(cx)) {
                Some(Ok(bytes)) if bytes.len() as u64 <= *remaining => {
                    *remaining -= bytes.len() as u64;
                    if *remaining == 0 {
                        complete.store(true, std::sync::atomic::Ordering::Release);
                    }
                    Poll::Ready(Some(Ok(hyper::body::Frame::data(bytes))))
                }
                Some(Err(e)) => Poll::Ready(Some(Err(e))),
                None if *remaining == 0 => Poll::Ready(None),
                _ => Poll::Ready(Some(Err(io::Error::other("invalid request stream length")))),
            },
        }
    }
    fn is_end_stream(&self) -> bool {
        match self {
            Self::Buffered(b) => b.is_end_stream(),
            Self::Stream { remaining, .. } => *remaining == 0,
        }
    }
    fn size_hint(&self) -> hyper::body::SizeHint {
        match self {
            Self::Buffered(b) => b.size_hint(),
            Self::Stream { remaining, .. } => hyper::body::SizeHint::with_exact(*remaining),
        }
    }
}
pub(crate) type Client = HyperClient<Connector, Body>;
type BoxFuture<T> = Pin<Box<dyn Future<Output = io::Result<T>> + Send>>;
type Hop = Either<TcpStream, TlsStream<TcpStream>>;
type Wire = TokioIo<Either<Hop, TlsStream<Hop>>>;

/// One approved origin and the complete set of authorized candidate addresses.
#[derive(Clone, Debug)]
pub(crate) struct Pinned {
    origin: String,
    host: String,
    addresses: Vec<SocketAddr>,
}

impl Pinned {
    pub(crate) fn new(url: &reqwest::Url, addresses: Vec<SocketAddr>) -> Self {
        Self {
            origin: url.origin().ascii_serialization(),
            host: url
                .host_str()
                .unwrap_or_default()
                .trim_matches(['[', ']'])
                .to_owned(),
            addresses,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Connector {
    tls: Arc<ClientPolicy>,
    pin: Option<Pinned>,
    proxy: Option<(Arc<Matcher>, Arc<ClientConfig>)>,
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
    pub(crate) fn new(tls: Arc<ClientPolicy>) -> Self {
        Self {
            tls,
            pin: None,
            proxy: None,
        }
    }

    pub(crate) fn with_proxy(mut self, matcher: Arc<Matcher>) -> Self {
        let mut tls = (*self.tls.config()).clone();
        tls.alpn_protocols.clear();
        self.proxy = Some((matcher, Arc::new(tls)));
        self
    }

    /// Consume an approved address set. A pinned connector always dials directly.
    pub(crate) fn pinned(mut self, pin: Pinned) -> Self {
        self.pin = Some(pin);
        self.proxy = None;
        self
    }

    /// Create a client with worker-owned retries and no idle pooling for pinned requests.
    pub(crate) fn client(self) -> Client {
        let mut builder = HyperClient::builder(TokioExecutor::new());
        builder
            .retry_canceled_requests(false)
            .pool_timer(TokioTimer::new());
        if self.pin.is_some() {
            builder.pool_max_idle_per_host(0);
        }
        builder.build(self)
    }

    async fn connect(self, uri: Uri) -> io::Result<Stream> {
        if let Some(pin) = &self.pin {
            let origin = format!(
                "{}://{}",
                uri.scheme_str().unwrap_or_default(),
                uri.authority()
                    .ok_or_else(|| io::Error::other("missing HTTP authority"))?
            );
            if origin != pin.origin {
                return Err(io::Error::other("HTTP authority was not approved"));
            }
        }
        let https = uri.scheme_str() == Some("https");
        let proxy = self
            .proxy
            .as_ref()
            .and_then(|(matcher, tls)| matcher.intercept(&uri).map(|proxy| (proxy, tls.clone())));
        let proxied = proxy.is_some();
        let socket = if let Some((proxy, proxy_tls)) = proxy {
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
                tls::observe_handshake(connect_tls(&uri, socket.into_inner(), self.tls.config())?)
                    .await;
            let stream = result?;
            let session = stream.get_ref().1;
            let negotiation = Negotiation::from_session(session, signature, self.tls.minimum())?;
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
        _ => return Err(io::Error::other("unsupported HTTP proxy scheme")),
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
        .ok_or_else(|| io::Error::other("missing TLS host"))?;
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
                Err(io::Error::other("HTTP DNS name was not approved"))
            };
            Box::pin(async { addresses })
        } else {
            let lookup = self.dns.call(name);
            Box::pin(async { Ok(lookup.await?.collect::<Vec<_>>().into_iter()) })
        }
    }
}

pub(crate) struct Stream {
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
