//! Raw and multipart Direct Probe POST bodies. Only explicitly selected,
//! verified grants enter the encoder. Count the complete wire representation
//! before authorization, then pull one block at a time under HTTP backpressure.
//! No storage key, source filename or case descriptor crosses this boundary.
use std::{
    collections::{
        BTreeMap,
        BTreeSet,
        VecDeque,
    },
    io,
    sync::Arc,
};

use bytes::Bytes;
use tokio::io::{
    AsyncRead,
    AsyncReadExt,
};
use vigilo::invocation::payload::Request;

use super::{
    Failure,
    Kind,
    TestCase,
    encode::select,
    transport::Body,
};

pub(crate) type Reader = Box<dyn AsyncRead + Unpin + Send>;

/// A request can reopen verified local bytes at offset zero. Holding this
/// capability also keeps the backing storage and worker reservations alive.
#[allow(
    clippy::double_must_use,
    reason = "async_trait adds must_use to its already-must-use boxed futures"
)]
#[async_trait::async_trait]
pub(crate) trait Assets: Send + Sync {
    fn info(&self, role: &str, name: &str) -> Option<(&str, u64)>;
    async fn open(&self, role: &str, name: &str) -> io::Result<Reader>;
}

pub(super) fn handles(request: &Request) -> bool {
    matches!(request,Request::Generic{media_type:Some(m),..} if m=="multipart/form-data")
        || request.assets().next().is_some()
}

const BLOCK: usize = 64 * 1024;
enum Part {
    Literal(Bytes),
    File(String, String, u64),
}
struct Upload {
    parts: VecDeque<Part>,
    current: Option<(Reader, u64)>,
    assets: Option<Arc<dyn Assets>>,
    remaining: u64,
}
impl Upload {
    fn push(&mut self, part: Part) -> Result<(), Failure> {
        let length = match &part {
            Part::Literal(b) => b.len() as u64,
            Part::File(_, _, n) => *n,
        };
        self.remaining = self.remaining.checked_sub(length).ok_or_else(|| {
            Failure::terminal(
                Kind::BodyLimit,
                "asset request exceeds agent HTTP body limit",
            )
        })?;
        if length != 0 {
            self.parts.push_back(part);
        }
        Ok(())
    }
    fn literal(&mut self, b: impl Into<Bytes>) -> Result<(), Failure> {
        self.push(Part::Literal(b.into()))
    }
    fn file(
        &mut self,
        role: &str,
        name: &str,
        raw: Option<&str>,
        field: Option<(&str, &str)>,
    ) -> Result<(), Failure> {
        let (media, length) = self
            .assets
            .as_ref()
            .and_then(|a| a.info(role, name))
            .ok_or_else(|| invalid("missing verified asset"))?;
        if !vigilo::response::valid_media_type(media) || length == 0 {
            return Err(invalid("invalid verified asset"));
        }
        if raw.is_some_and(|m| {
            !m.eq_ignore_ascii_case(media) && !m.eq_ignore_ascii_case("application/octet-stream")
        }) {
            return Err(invalid("asset media type mismatch"));
        }
        if let Some((boundary, key)) = field {
            self.literal(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"; filename=\"file\"\r\nContent-Type: {media}\r\n\r\n"))?;
        }
        self.push(Part::File(role.into(), name.into(), length))
    }

    async fn next(mut self) -> io::Result<Option<(Bytes, Self)>> {
        loop {
            if let Some((reader, left)) = &mut self.current {
                let n = (*left).min(BLOCK as u64) as usize;
                let mut data = vec![0; n];
                reader.read_exact(&mut data).await?;
                *left -= n as u64;
                if *left == 0 {
                    self.current = None;
                }
                return Ok(Some((Bytes::from(data), self)));
            }
            match self.parts.pop_front() {
                None => return Ok(None),
                Some(Part::Literal(b)) => return Ok(Some((b, self))),
                Some(Part::File(role, name, n)) => {
                    let assets = self
                        .assets
                        .as_ref()
                        .ok_or_else(|| io::Error::other("asset grant missing"))?;
                    self.current = Some((assets.open(&role, &name).await?, n));
                }
            }
        }
    }
}
fn invalid(reason: &str) -> Failure {
    Failure::terminal(Kind::Configuration, format!("harness.request {reason}"))
}

/// Check even a delimiter split across local read boundaries. A collision
/// aborts before any bytes are sent. No file-sized copy is needed.
async fn check_boundary(reader: &mut Reader, boundary: &[u8]) -> Result<(), Failure> {
    let mut block = vec![0; BLOCK + boundary.len()];
    let mut kept = 0;
    loop {
        let n = reader
            .read(&mut block[kept..])
            .await
            .map_err(|_| Failure::network("verified asset read failed", None))?;
        if n == 0 {
            return Ok(());
        }
        let end = kept + n;
        if block[..end].windows(boundary.len()).any(|w| w == boundary) {
            return Err(invalid("multipart boundary collision"));
        }
        kept = end.min(boundary.len() - 1);
        block.copy_within(end - kept..end, 0);
    }
}

pub(super) async fn encode(
    request: &Request,
    case: &TestCase,
    forward: bool,
    assets: Option<Arc<dyn Assets>>,
    max: u64,
) -> Result<(String, Body), Failure> {
    let Request::Generic {
        media_type: Some(media),
        source,
        mapping,
    } = request
    else {
        return Err(invalid("requires explicit media type"));
    };
    let mut upload = Upload {
        parts: VecDeque::new(),
        current: None,
        assets,
        remaining: max,
    };
    let content_type = if media == "multipart/form-data" {
        let boundary = format!("{:032x}", rand::random::<u128>());
        let mut files = BTreeSet::new();
        // Repeated selections count each time on the wire, but share their bytes.
        let mut texts = BTreeMap::<&str, Bytes>::new();
        for (key, path) in mapping
            .as_ref()
            .ok_or_else(|| invalid("requires multipart mapping"))?
            .iter()
        {
            if let Some((role, name)) = path.asset() {
                upload.file(role, name, None, Some((&boundary, key)))?;
                files.insert((role, name));
            } else {
                let text = select(case, path, forward)
                    .map_err(invalid)?
                    .as_str()
                    .ok_or_else(|| invalid("multipart text requires a string"))?;
                upload.literal(format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{key}\"\r\nContent-Type: text/plain\r\n\r\n"))?;
                if text.len() as u64 > upload.remaining {
                    return Err(Failure::terminal(
                        Kind::BodyLimit,
                        "multipart text exceeds request limit",
                    ));
                }
                let bytes = match texts.entry(text) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.get().clone(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        if text.contains(&boundary) {
                            return Err(invalid("multipart boundary collision"));
                        }
                        entry
                            .insert(Bytes::copy_from_slice(text.as_bytes()))
                            .clone()
                    }
                };
                upload.literal(bytes)?;
            }
            upload.literal("\r\n")?;
        }
        upload.literal(format!("--{boundary}--\r\n"))?;
        if let Some(assets) = &upload.assets {
            for (role, name) in files {
                let mut reader = assets
                    .open(role, name)
                    .await
                    .map_err(|_| Failure::network("cannot open verified asset", None))?;
                check_boundary(&mut reader, boundary.as_bytes()).await?;
            }
        }
        format!("{media}; boundary={boundary}")
    } else {
        let (role, name) = source
            .as_ref()
            .and_then(|s| s.asset())
            .ok_or_else(|| invalid("requires one asset"))?;
        upload.file(role, name, Some(media), None)?;
        media.clone()
    };
    let remaining = max - upload.remaining;
    Ok((
        content_type,
        Body::Stream {
            complete: Default::default(),
            remaining,
            chunks: Box::pin(futures_util::stream::try_unfold(upload, Upload::next)),
        },
    ))
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;
    use hyper::body::Body as _;
    use serde_json::json;

    use super::*;

    struct Fixture;
    #[async_trait::async_trait]
    impl Assets for Fixture {
        fn info(&self, role: &str, name: &str) -> Option<(&str, u64)> {
            assert_eq!((role, name), ("input", "original"));
            Some(("image/png", 4))
        }
        async fn open(&self, role: &str, name: &str) -> io::Result<Reader> {
            self.info(role, name);
            Ok(Box::new(io::Cursor::new([0, 255, 128, 42])))
        }
    }
    fn case() -> TestCase {
        serde_json::from_value(json!({"id":"case","task_type":"image","input":{"prompt":"rotate"},"tags":[],"metadata":{}})).unwrap()
    }
    #[tokio::test]
    async fn file_request_charges_every_part_and_all_framing() {
        let request=serde_json::from_value(json!({"media_type":"multipart/form-data","mapping":{"first":"assets.input.original","second":"assets.input.original","text":"input.prompt"}})).unwrap();
        let assets = Some(Arc::new(Fixture) as Arc<dyn Assets>);
        let (_, body) = encode(&request, &case(), false, assets.clone(), 4096)
            .await
            .unwrap();
        let total = body.size_hint().exact().unwrap();
        let bytes = body.collect().await.unwrap().to_bytes();
        assert_eq!(bytes.len() as u64, total);
        assert_eq!(
            bytes.windows(4).filter(|b| *b == [0, 255, 128, 42]).count(),
            2
        );
        assert!(bytes.windows(6).any(|b| b == b"rotate"));
        assert!(
            encode(&request, &case(), false, assets.clone(), total)
                .await
                .is_ok()
        );
        assert!(matches!(
            encode(&request, &case(), false, assets, total - 1).await,
            Err(Failure {
                kind: Kind::BodyLimit,
                ..
            })
        ));
        assert!(encode(&request, &case(), false, None, total).await.is_err());
    }
    #[tokio::test]
    async fn file_request_incomplete_read_cannot_report_completion() {
        let upload = Upload {
            parts: VecDeque::new(),
            current: Some((Box::new(io::Cursor::new(vec![1; BLOCK])), BLOCK as u64 + 1)),
            assets: None,
            remaining: 0,
        };
        let body = Body::Stream {
            chunks: Box::pin(futures_util::stream::try_unfold(upload, Upload::next)),
            remaining: BLOCK as u64 + 1,
            complete: Default::default(),
        };
        let complete = body.completion().unwrap();
        assert!(body.collect().await.is_err());
        assert!(!complete.load(std::sync::atomic::Ordering::Acquire));
    }

    #[tokio::test]
    async fn file_request_detects_delimiters_across_blocks() {
        let mut data = vec![0; BLOCK - 1];
        data.extend_from_slice(b"--abc");
        let mut reader: Reader = Box::new(io::Cursor::new(data));
        assert!(check_boundary(&mut reader, b"--abc").await.is_err());
    }
}
