//! Private decoded response spools. Four permits bound live files (including
//! evaluator clones) to 64 MiB. An unfinished transfer cannot produce a handle.
//! Each reader seeks under the same lock, so independent evaluator offsets never
//! depend on a shared cursor. The final owner closes the anonymous file.

use std::{
    io::{
        Read,
        Seek,
        SeekFrom,
    },
    sync::{
        Arc,
        Mutex,
    },
};

use tokio::{
    io::{
        AsyncSeekExt,
        AsyncWriteExt,
    },
    sync::{
        Semaphore,
        SemaphorePermit,
    },
};
pub(crate) use vigilo::invocation::profile::MAX_STREAMED_RESPONSE_BYTES as MAX_BYTES;
static FILES: Semaphore = Semaphore::const_new(4);

#[derive(Clone)]
pub(crate) struct StreamedBody(Arc<Complete>);
struct Complete {
    file: Mutex<std::fs::File>,
    length: u64,
    digest: String,
    media: String,
    _slot: SemaphorePermit<'static>,
}
impl std::fmt::Debug for StreamedBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamedBody")
            .field("length", &self.len())
            .finish_non_exhaustive()
    }
}
impl StreamedBody {
    pub(crate) fn len(&self) -> u64 {
        self.0.length
    }
    pub(crate) fn digest(&self) -> &str {
        &self.0.digest
    }
    pub(crate) fn media(&self) -> &str {
        &self.0.media
    }
    pub(crate) fn read(&self, offset: u64, count: usize) -> std::io::Result<Vec<u8>> {
        if count > 65536
            || offset
                .checked_add(count as u64)
                .is_none_or(|end| end > self.len())
        {
            return Err(std::io::ErrorKind::InvalidInput.into());
        }
        let mut file = self
            .0
            .file
            .lock()
            .map_err(|_| std::io::Error::other("response file unavailable"))?;
        file.seek(SeekFrom::Start(offset))?;
        let mut bytes = vec![0; count];
        file.read_exact(&mut bytes)?;
        Ok(bytes)
    }
}

/// Reserve before sending the request. Dropping the writer discards partial data.
pub(crate) struct Writer {
    slot: SemaphorePermit<'static>,
    file: tokio::fs::File,
    digest: blake3::Hasher,
    length: u64,
    limit: u64,
    media: String,
}
impl Writer {
    pub(crate) async fn start(media: &str, limit: u64) -> std::io::Result<Self> {
        if !(1..=MAX_BYTES).contains(&limit) || !matches!(media, "image/png" | "video/mp4") {
            return Err(std::io::ErrorKind::InvalidInput.into());
        }
        let slot = FILES.acquire().await.map_err(std::io::Error::other)?;
        let file = tokio::task::spawn_blocking(tempfile::tempfile).await??;
        Ok(Self {
            slot,
            file: tokio::fs::File::from_std(file),
            digest: blake3::Hasher::new(),
            length: 0,
            limit,
            media: media.into(),
        })
    }
    pub(crate) fn media(&self) -> &str {
        &self.media
    }
    pub(crate) async fn append(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        if bytes.len() as u64 > self.limit - self.length {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.file.write_all(bytes).await?;
        self.digest.update(bytes);
        self.length += bytes.len() as u64;
        Ok(())
    }
    pub(crate) async fn finish(mut self) -> std::io::Result<StreamedBody> {
        if self.length == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        self.file.flush().await?;
        self.file.rewind().await?;
        Ok(StreamedBody(Arc::new(Complete {
            file: Mutex::new(self.file.into_std().await),
            length: self.length,
            digest: self.digest.finalize().to_hex().to_string(),
            media: self.media,
            _slot: self.slot,
        })))
    }
}
