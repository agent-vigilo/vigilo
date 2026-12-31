//! Minimal OCI distribution client for synthetic fixtures. SHA-256 is
//! confined to OCI descriptors. Verify the signed BLAKE3 commitments for
//! Vigilo content independently. No redirects or non-loopback requests.
use std::{
    fs::File,
    io::Read,
    path::Path,
    time::{
        Duration,
        Instant,
    },
};

use anyhow::{
    Context as _,
    Result,
    ensure,
};
use aws_lc_rs::digest::{
    Context,
    SHA256,
};
use reqwest::{
    blocking::{
        Body,
        Client,
        Response,
    },
    header::{
        ACCEPT,
        CONTENT_RANGE,
        CONTENT_TYPE,
        LOCATION,
        RANGE,
    },
    redirect::Policy,
};
use serde::{
    Deserialize,
    Serialize,
};
use serde_json::{
    Value,
    json,
};

use crate::evaluator_signing::hex;

const MIME: &str = "application/vnd.oci.image.manifest.v1+json";
const LIMIT: u64 = 1 << 20;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Descriptor {
    pub media_type: String,
    pub digest: String,
    pub size: u64,
}

fn finish(ctx: Context) -> String {
    format!("sha256:{}", hex(ctx.finish().as_ref()))
}
fn sha(data: &[u8]) -> String {
    let mut ctx = Context::new(&SHA256);
    ctx.update(data);
    finish(ctx)
}
impl Descriptor {
    pub fn bytes(media: &str, data: &[u8]) -> Self {
        Self {
            media_type: media.into(),
            digest: sha(data),
            size: data.len() as u64,
        }
    }
    pub fn file(media: &str, path: &Path) -> Result<Self> {
        let mut f = File::open(path)?;
        let mut ctx = Context::new(&SHA256);
        let mut buf = vec![0; 256 << 10];
        let mut size = 0;
        loop {
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            ctx.update(&buf[..n]);
            size += n as u64;
        }
        Ok(Self {
            media_type: media.into(),
            digest: finish(ctx),
            size,
        })
    }
    pub fn verify(&self, data: &[u8]) -> Result<()> {
        ensure!(
            self.size == data.len() as u64 && self.digest == sha(data),
            "OCI digest mismatch"
        );
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Manifest {
    schema_version: u8,
    media_type: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    artifact_type: String,
    config: Descriptor,
    pub layers: Vec<Descriptor>,
}
impl Manifest {
    pub fn new(layers: Vec<Descriptor>) -> Self {
        Self {
            schema_version: 2,
            media_type: MIME.into(),
            artifact_type: "application/vnd.vigilo.fixture.v1".into(),
            config: Descriptor::bytes("application/vnd.oci.empty.v1+json", b"{}"),
            layers,
        }
    }
    /// The frozen proof manifest has sorted keys and no synthetic artifact type.
    pub fn frozen(layers: Vec<Descriptor>) -> Self {
        Self {
            artifact_type: String::new(),
            ..Self::new(layers)
        }
    }
    fn encode(&self) -> Result<Vec<u8>> {
        if self.artifact_type.is_empty() {
            let mut value = serde_json::to_value(self)?;
            value.sort_all_objects();
            return Ok(serde_json::to_vec(&value)?);
        }
        Ok(serde_json::to_vec(self)?)
    }
    pub fn descriptor(&self) -> Result<Descriptor> {
        Ok(Descriptor::bytes(MIME, &self.encode()?))
    }
}

#[derive(Default, Serialize)]
struct Counts {
    head: u64,
    post: u64,
    put: u64,
    get: u64,
    sent: u64,
    received: u64,
    reused: u64,
}

pub(super) struct Origin {
    client: Client,
    base: String,
    counts: Counts,
}
impl Origin {
    pub fn new(port: u16) -> Result<Self> {
        Ok(Self {
            client: Client::builder()
                .no_proxy()
                .redirect(Policy::none())
                .timeout(Duration::from_secs(60))
                .build()?,
            base: format!("http://127.0.0.1:{port}"),
            counts: Counts::default(),
        })
    }
    /// Account for application bodies only. A failed partial read records
    /// bytes delivered to the consumer, excluding kernel read-ahead.
    pub fn timed<T>(
        &mut self,
        stats: &mut Value,
        name: &str,
        work: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        self.counts = Counts::default();
        let start = Instant::now();
        let result = work(self)?;
        stats[name] = json!({"seconds":start.elapsed().as_secs_f64(),"io":self.counts});
        Ok(result)
    }
    fn url(&self, repo: &str, path: &str) -> String {
        format!("{}/v2/{repo}/{path}", self.base)
    }
    fn head(&mut self, repo: &str, path: &str, d: &Descriptor) -> Result<bool> {
        self.counts.head += 1;
        let r = self
            .client
            .head(self.url(repo, path))
            .header(ACCEPT, MIME)
            .send()?;
        if r.status() == 404 {
            return Ok(false);
        }
        ensure!(
            r.status() == 200
                && r.headers()
                    .get("docker-content-digest")
                    .is_some_and(|v| v == d.digest.as_str()),
            "published identity conflict"
        );
        Ok(true)
    }
    pub fn blob(
        &mut self,
        repo: &str,
        d: &Descriptor,
        body: impl FnOnce() -> Result<Body>,
    ) -> Result<()> {
        if self.head(repo, &format!("blobs/{}", d.digest), d)? {
            self.counts.reused += d.size;
            return Ok(());
        }
        self.counts.post += 1;
        let r = self.client.post(self.url(repo, "blobs/uploads/")).send()?;
        ensure!(r.status() == 202, "upload refused: {}", r.status());
        let location = r
            .headers()
            .get(LOCATION)
            .context("upload location")?
            .to_str()?;
        let target = upload_url(&self.base, repo, location, &d.digest)?;
        self.counts.put += 1;
        self.counts.sent += d.size;
        let r = self
            .client
            .put(target)
            .header(CONTENT_TYPE, "application/octet-stream")
            .body(body()?)
            .send()?;
        ensure!(
            r.status() == 201
                && r.headers()
                    .get("docker-content-digest")
                    .is_some_and(|v| v == d.digest.as_str()),
            "blob upload failed: {}",
            r.status()
        );
        Ok(())
    }
    /// The synthetic publisher is serialized. An existing tag must match
    /// exactly. This check is not a concurrency guarantee on a shared host.
    pub fn publish(
        &mut self,
        repo: &str,
        tag: &str,
        m: &Manifest,
        body: impl Fn(usize) -> Result<Body>,
    ) -> Result<Descriptor> {
        let d = m.descriptor()?;
        let path = format!("manifests/{tag}");
        if self.head(repo, &path, &d)? {
            return Ok(d);
        }
        self.blob(repo, &m.config, || Ok(Body::from("{}")))?;
        for (i, l) in m.layers.iter().enumerate() {
            self.blob(repo, l, || body(i))?;
        }
        self.counts.put += 1;
        self.counts.sent += d.size;
        let r = self
            .client
            .put(self.url(repo, &path))
            .header(CONTENT_TYPE, MIME)
            .body(m.encode()?)
            .send()?;
        ensure!(
            r.status() == 201
                && r.headers()
                    .get("docker-content-digest")
                    .is_some_and(|v| v == d.digest.as_str()),
            "manifest upload failed: {}",
            r.status()
        );
        Ok(d)
    }

    pub fn manifest(&mut self, repo: &str, d: &Descriptor) -> Result<Manifest> {
        ensure!(d.size <= LIMIT && d.media_type == MIME);
        self.counts.get += 1;
        let r = self
            .client
            .get(self.url(repo, &format!("manifests/{}", d.digest)))
            .header(ACCEPT, MIME)
            .send()?;
        ensure!(r.status() == 200 && r.headers().get(CONTENT_TYPE).is_some_and(|v| v == MIME));
        let mut bytes = vec![];
        r.take(d.size + 1).read_to_end(&mut bytes)?;
        self.counts.received += bytes.len() as u64;
        d.verify(&bytes)?;
        Ok(serde_json::from_slice(&bytes)?)
    }
    /// A BLAKE3 page pin needs an OCI locator. Treat the tag as untrusted
    /// routing data and require the caller to verify the signed pin.
    pub fn locate_page(&mut self, repo: &str, pin: &str) -> Result<Descriptor> {
        ensure!(pin.len() == 64 && pin.bytes().all(|b| b.is_ascii_hexdigit()));
        self.counts.get += 1;
        let r = self
            .client
            .get(self.url(repo, &format!("manifests/page-{pin}")))
            .header(ACCEPT, MIME)
            .send()?;
        ensure!(r.status() == 200 && r.headers().get(CONTENT_TYPE).is_some_and(|v| v == MIME));
        let mut bytes = vec![];
        r.take(LIMIT + 1).read_to_end(&mut bytes)?;
        self.counts.received += bytes.len() as u64;
        ensure!(bytes.len() as u64 <= LIMIT);
        let m: Manifest = serde_json::from_slice(&bytes)?;
        ensure!(m.layers.len() == 1 && m.encode()? == bytes);
        Ok(m.layers.into_iter().next().unwrap())
    }

    pub fn small(&mut self, repo: &str, d: &Descriptor) -> Result<Vec<u8>> {
        ensure!(d.size <= LIMIT);
        let mut out = vec![];
        self.transfer(repo, d, None, &mut |b| {
            out.extend(b);
            Ok(())
        })?;
        Ok(out)
    }
    pub fn transfer(
        &mut self,
        repo: &str,
        d: &Descriptor,
        range: Option<(u64, u64)>,
        accept: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        let (start, len) = range.unwrap_or((0, d.size));
        let end = start.checked_add(len).context("range overflow")?;
        ensure!(len > 0 && end <= d.size && d.size <= 256 << 20);
        let mut request = self
            .client
            .get(self.url(repo, &format!("blobs/{}", d.digest)));
        if range.is_some() {
            request = request.header(RANGE, format!("bytes={start}-{}", end - 1));
        }
        self.counts.get += 1;
        let mut r = request.send()?;
        validate_range(&r, d.size, range)?;
        let mut hash = Context::new(&SHA256);
        let mut buf = vec![0; 256 << 10];
        let mut received = 0;
        loop {
            let n = r.read(&mut buf)?;
            if n == 0 {
                break;
            }
            received += n as u64;
            self.counts.received += n as u64;
            ensure!(received <= len, "excess body");
            if range.is_none() {
                hash.update(&buf[..n]);
            }
            accept(&buf[..n])?;
        }
        ensure!(
            received == len && (range.is_some() || finish(hash) == d.digest),
            "invalid blob"
        );
        Ok(())
    }
}

fn validate_range(r: &Response, size: u64, range: Option<(u64, u64)>) -> Result<()> {
    if let Some((start, len)) = range {
        let expected = format!("bytes {start}-{}/{size}", start + len - 1);
        ensure!(
            r.status() == 206
                && r.content_length() == Some(len)
                && r.headers()
                    .get(CONTENT_RANGE)
                    .is_some_and(|h| h == expected.as_str()),
            "incorrect range response: {}",
            r.status()
        );
    } else {
        ensure!(
            r.status() == 200 && r.content_length() == Some(size),
            "wrong blob length"
        );
    }
    Ok(())
}

fn upload_url(base: &str, repo: &str, location: &str, digest: &str) -> Result<url::Url> {
    let origin = url::Url::parse(base)?;
    let mut dest = origin.join(location)?;
    ensure!(
        dest.origin() == origin.origin()
            && dest
                .path()
                .starts_with(&format!("/v2/{repo}/blobs/uploads/"))
            && dest.username().is_empty()
            && dest.password().is_none(),
        "foreign upload location"
    );
    dest.query_pairs_mut().append_pair("digest", digest);
    Ok(dest)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reject_relocated_uploads_and_altered_blobs() {
        for loc in [
            "//example.invalid/v2/a/blobs/uploads/id",
            "/v2/b/blobs/uploads/id",
            "/v2/a/blobs/uploads/../x",
        ] {
            assert!(upload_url("http://127.0.0.1:5000", "a", loc, "digest").is_err());
        }
        let d = Descriptor::bytes("fixture", b"original");
        assert!(d.verify(b"modified").is_err());
        assert!(d.verify(b"original").is_ok());
    }
}
