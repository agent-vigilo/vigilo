//! Fixed-origin HTTPS for case files referenced by historical signed catalogs.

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
) -> anyhow::Result<reqwest::Response> {
    Ok(client
        .get(url)
        .send()
        .await
        .context("request official evaluator release")?
        .error_for_status()?)
}
