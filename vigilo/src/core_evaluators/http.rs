//! HTTPS requests for official evaluator release discovery and downloads.
//!
//! The caller chooses which origins may receive release API credentials.

use std::time::Duration;

use anyhow::Context as _;

pub(super) fn client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .https_only(true)
        .user_agent(concat!("vigilo/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(120))
}

pub(super) async fn response(
    client: &reqwest::Client,
    url: reqwest::Url,
    token: Option<&str>,
) -> anyhow::Result<reqwest::Response> {
    let mut request = client.get(url);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    Ok(request
        .send()
        .await
        .context("request official evaluator release")?
        .error_for_status()?)
}
