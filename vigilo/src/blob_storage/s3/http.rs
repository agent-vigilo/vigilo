//! Applies Vigilo's handshake policy to the SDK's actual object requests.
//!
//! The SDK still owns signing and request construction. Hyper pools connections
//! under one immutable trust and algorithm policy and streams response bodies.

use std::time::Duration;

use aws_smithy_runtime_api::client::{
    http::{
        HttpConnector,
        HttpConnectorFuture,
        SharedHttpClient,
        SharedHttpConnector,
        http_client_fn,
    },
    orchestrator::HttpRequest,
    result::ConnectorError,
};
use aws_smithy_types::body::SdkBody;
use hyper_rustls::{
    HttpsConnectorBuilder,
    MaybeHttpsStream,
};
use hyper_util::{
    client::legacy::{
        Client,
        connect::HttpConnector as TcpConnector,
    },
    rt::{
        TokioExecutor,
        TokioIo,
        TokioTimer,
    },
};

type ClientConnector = tower::util::BoxCloneSyncService<
    ::http::Uri,
    MaybeHttpsStream<TokioIo<tokio::net::TcpStream>>,
    tower::BoxError,
>;

#[derive(Debug)]
struct Connector {
    client: Client<ClientConnector, SdkBody>,
    read_timeout: Option<Duration>,
}

pub(super) fn client(policy: &crate::tls::ClientPolicy, allow_http: bool) -> SharedHttpClient {
    let mut tls = (*policy.config()).clone();
    // Hyper sets ALPN according to the HTTP versions enabled on its connector.
    tls.alpn_protocols.clear();
    let builder = HttpsConnectorBuilder::new().with_tls_config(tls);
    let builder = if allow_http && policy.minimum().allows_http() {
        builder.https_or_http()
    } else {
        builder.https_only()
    };
    let mut tcp = TcpConnector::new();
    tcp.enforce_http(false);
    let tls = builder.enable_http1().enable_http2().wrap_connector(tcp);
    // This bounds DNS, TCP and the TLS handshake independently of response time.
    let client = Client::builder(TokioExecutor::new())
        .pool_timer(TokioTimer::new())
        .build(ClientConnector::new(tower::timeout::Timeout::new(
            tls,
            super::CONNECT_TIMEOUT,
        )));
    http_client_fn(move |settings, _| {
        SharedHttpConnector::new(Connector {
            client: client.clone(),
            read_timeout: settings.read_timeout(),
        })
    })
}

impl HttpConnector for Connector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let client = self.client.clone();
        let read_timeout = self.read_timeout;
        HttpConnectorFuture::new(async move {
            let request = request
                .try_into_http1x()
                .map_err(|e| ConnectorError::user(e.into()))?;
            let response = client.request(request);
            let result = match read_timeout {
                Some(timeout) => tokio::time::timeout(timeout, response)
                    .await
                    .map_err(|e| ConnectorError::timeout(e.into()))?,
                None => response.await,
            };
            result
                .map_err(|e| ConnectorError::io(e.into()))?
                .map(SdkBody::from_body_1_x)
                .try_into()
                .map_err(|e: aws_smithy_runtime_api::http::HttpError| ConnectorError::io(e.into()))
        })
    }
}
