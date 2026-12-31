//! Validate untrusted HTTP framing before consuming a body. Transport errors
//! never retain request URLs, token material or provider response text.
//! Only explicitly transient failures enter the enclosing attempt loop.

use std::{
    future::Future,
    io::Write,
    time::{
        Duration,
        SystemTime,
    },
};

use anyhow::{
    Context,
    Result,
    bail,
    ensure,
};
use aws_lc_rs::digest::{
    Context as Sha256,
    SHA256,
};
use reqwest::{
    Response,
    StatusCode,
    header::{
        CONTENT_ENCODING,
        CONTENT_LENGTH,
        CONTENT_RANGE,
        CONTENT_TYPE,
        HeaderMap,
        HeaderName,
        RETRY_AFTER,
    },
};

use super::{
    Budget,
    Fetch,
    Object,
    TransferLimits,
    oci,
};

#[derive(Debug, thiserror::Error)]
#[error("{reason}")]
pub(super) struct Transient {
    reason: &'static str,
    pub delay: Option<Duration>,
}
impl Transient {
    pub(super) fn timeout() -> Self {
        Self {
            reason: "OCI request timed out",
            delay: None,
        }
    }
}

pub(super) fn single(headers: &HeaderMap, key: HeaderName) -> Result<Option<&str>> {
    let mut values = headers.get_all(key).iter();
    let value = values
        .next()
        .map(|h| h.to_str())
        .transpose()
        .context("invalid OCI header")?;
    ensure!(values.next().is_none(), "duplicate OCI header");
    Ok(value)
}

/// reqwest wraps a premature response EOF as a decode error. Inspect
/// typed causes so malformed headers and TLS policy failures stay terminal.
fn interrupted(error: &reqwest::Error) -> bool {
    use std::{
        error::Error,
        io::ErrorKind,
    };
    let mut cause = error.source();
    while let Some(e) = cause {
        if e.downcast_ref::<hyper::Error>()
            .is_some_and(|v| v.is_incomplete_message() || v.is_closed())
            || e.downcast_ref::<std::io::Error>().is_some_and(|v| {
                matches!(
                    v.kind(),
                    ErrorKind::UnexpectedEof
                        | ErrorKind::ConnectionAborted
                        | ErrorKind::ConnectionReset
                        | ErrorKind::ConnectionRefused
                        | ErrorKind::BrokenPipe
                        | ErrorKind::TimedOut
                )
            })
        {
            return true;
        }
        cause = e.source();
    }
    false
}

pub(super) async fn wait<T>(
    limits: TransferLimits,
    f: impl Future<Output = reqwest::Result<T>>,
) -> Result<T> {
    match tokio::time::timeout(Duration::from_secs(limits.idle_seconds), f).await {
        Ok(Ok(v)) => Ok(v),
        Err(_) => Err(Transient::timeout().into()),
        Ok(Err(e)) if e.is_timeout() => Err(Transient::timeout().into()),
        Ok(Err(e)) if interrupted(&e) => Err(Transient {
            reason: "OCI connection interrupted",
            delay: None,
        }
        .into()),
        _ => bail!("invalid OCI transport response"),
    }
}

pub(super) fn status(r: &Response) -> Result<()> {
    if matches!(r.status().as_u16(), 429 | 500 | 502 | 503 | 504) {
        let delay = single(r.headers(), RETRY_AFTER)?
            .map(|value| {
                if let Ok(n) = value.parse::<u64>() {
                    return Ok(Duration::from_secs(n));
                }
                httpdate::parse_http_date(value)
                    .map(|d| d.duration_since(SystemTime::now()).unwrap_or_default())
                    .context("invalid OCI retry delay")
            })
            .transpose()?;
        return Err(Transient {
            reason: "transient OCI response",
            delay,
        }
        .into());
    }
    ensure!(
        single(r.headers(), CONTENT_ENCODING)?.is_none_or(|v| v.eq_ignore_ascii_case("identity")),
        "unexpected OCI encoding"
    );
    Ok(())
}

fn length(r: &Response, max: u64, exact: bool) -> Result<Option<u64>> {
    let len = single(r.headers(), CONTENT_LENGTH)?
        .map(str::parse::<u64>)
        .transpose()
        .context("invalid OCI length")?;
    if let Some(n) = len {
        ensure!(n <= max && (!exact || n == max), "unexpected OCI length");
    }
    Ok(len)
}

/// Charge every consumed chunk before hashing, buffering or staging it.
/// Failed attempts keep their charges and cannot extend the operation.
async fn body(
    mut r: Response,
    budget: &mut Budget,
    limits: TransferLimits,
    max: u64,
    exact: bool,
    mut write: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    let expected = length(&r, max, exact)?;
    ensure!(
        expected.unwrap_or(if exact { max } else { 1 }) <= budget.bytes,
        "OCI byte budget exhausted"
    );
    let mut count = 0;
    while let Some(chunk) = wait(limits, r.chunk()).await? {
        let n = chunk.len() as u64;
        budget.bytes = budget
            .bytes
            .checked_sub(n)
            .context("OCI byte budget exhausted")?;
        ensure!(n <= max - count, "oversized OCI body");
        count += n;
        for part in chunk.chunks(limits.buffer_bytes) {
            write(part)?;
        }
    }
    ensure!(
        count > 0 && (!exact || count == max) && expected.is_none_or(|n| n == count),
        "short OCI body"
    );
    Ok(())
}

pub(super) async fn token(
    r: Response,
    budget: &mut Budget,
    limits: TransferLimits,
) -> Result<String> {
    #[derive(serde::Deserialize)]
    struct Grant {
        #[serde(alias = "access_token")]
        token: String,
    }
    let mut data = Vec::new();
    body(r, budget, limits, 16 << 10, false, |b| {
        data.extend_from_slice(b);
        Ok(())
    })
    .await?;
    let Grant { token } =
        serde_json::from_slice(&data).map_err(|_| anyhow::anyhow!("invalid OCI token response"))?;
    ensure!(
        !token.is_empty()
            && token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._~+/=".contains(&b)),
        "invalid OCI bearer token"
    );
    Ok(token)
}

impl Fetch<'_> {
    pub(super) async fn receive(&mut self, r: Response) -> Result<Vec<u8>> {
        let headers = r.headers();
        let range = single(headers, CONTENT_RANGE)?;
        let reported =
            single(headers, HeaderName::from_static("docker-content-digest"))?.map(str::to_owned);
        let (max, exact, expected, partial) = match self.object {
            Object::Manifest { selector, size } => {
                ensure!(
                    single(headers, CONTENT_TYPE)? == Some(oci::MANIFEST),
                    "unexpected OCI manifest type"
                );
                (
                    size.unwrap_or(1 << 20),
                    size.is_some(),
                    selector.starts_with("sha256:").then_some(selector),
                    false,
                )
            }
            Object::Blob {
                digest,
                size,
                span: None,
            } => (size, true, Some(digest), false),
            Object::Blob {
                digest,
                size,
                span: Some((start, len)),
            } => {
                ensure!(
                    self.scratch.is_some()
                        && r.status() == StatusCode::PARTIAL_CONTENT
                        && range
                            == Some(format!("bytes {start}-{}/{size}", start + len - 1).as_str()),
                    "incorrect OCI range"
                );
                (len, true, Some(digest), true)
            }
        };
        if !partial {
            ensure!(
                r.status() == StatusCode::OK && range.is_none(),
                "unexpected OCI status or range"
            );
        }
        if let (Some(header), Some(digest)) = (&reported, expected) {
            ensure!(header == digest, "OCI response digest differs");
        }
        let mut sha = Sha256::new(&SHA256);
        let mut b3 = blake3::Hasher::new();
        let mut data = Vec::new();
        let scratch = &mut self.scratch;
        body(r, self.budget, self.limits, max, exact, |bytes| {
            if !partial {
                sha.update(bytes);
            }
            if let Some((file, _)) = scratch {
                file.write_all(bytes)?;
                b3.update(bytes);
            } else {
                data.extend_from_slice(bytes);
            }
            Ok(())
        })
        .await?;
        if !partial {
            let actual = oci::digest_text(sha.finish().as_ref().try_into()?);
            ensure!(
                expected.is_none_or(|d| d == actual) && reported.is_none_or(|d| d == actual),
                "OCI digest differs"
            );
        }
        if let Some((_, pin)) = scratch {
            ensure!(
                b3.finalize().to_hex().as_str() == pin.blake3,
                "OCI signed content differs"
            );
        }
        Ok(data)
    }
}
