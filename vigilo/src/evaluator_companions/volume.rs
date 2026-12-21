//! Write canonical USTAR members without ever collecting a volume in RAM.
//! During verification the sink only hashes the regenerated wire bytes.
use std::io::{
    self,
    BufWriter,
};

use flate2::{
    Compression,
    GzBuilder,
    write::GzEncoder,
};

use super::*;

struct Wire {
    file: Option<tempfile::NamedTempFile>,
    hash: blake3::Hasher,
    bytes: u64,
    cap: u64,
}
impl Write for Wire {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() as u64 > self.cap - self.bytes {
            return Err(io::Error::other("companion wire budget exceeded"));
        }
        if let Some(file) = &mut self.file {
            file.write_all(data)?;
        }
        self.hash.update(data);
        self.bytes += data.len() as u64;
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        if let Some(f) = &mut self.file {
            f.flush()?;
        }
        Ok(())
    }
}

enum Sink {
    Media(BufWriter<Wire>),
    Text(GzEncoder<Wire>, Vec<u8>),
}
impl Write for Sink {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        match self {
            Self::Media(w) => w.write(b),
            Self::Text(w, buf) => {
                let n = b.len().min(65536 - buf.len());
                buf.extend_from_slice(&b[..n]);
                if buf.len() == 65536 {
                    w.write_all(buf)?;
                    buf.clear();
                }
                Ok(n)
            }
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Media(w) => w.flush(),
            Self::Text(_, _) => Ok(()),
        }
    }
}

pub(super) struct Writer {
    archive: tar::Builder<Sink>,
    owners: Vec<usize>,
    members: usize,
    expanded: u64,
}
impl Writer {
    pub fn new(text: bool, owners: Vec<usize>, out: Option<&Path>, cap: u64) -> Result<Self> {
        let wire = Wire {
            file: out.map(tempfile::NamedTempFile::new_in).transpose()?,
            hash: blake3::Hasher::new(),
            bytes: 0,
            cap,
        };
        let sink = if text {
            Sink::Text(
                GzBuilder::new()
                    .mtime(0)
                    .operating_system(255)
                    .write(wire, Compression::new(6)),
                Vec::with_capacity(65536),
            )
        } else {
            Sink::Media(BufWriter::new(wire))
        };
        Ok(Self {
            archive: tar::Builder::new(sink),
            owners,
            members: 0,
            expanded: 1024,
        })
    }
    pub fn expanded(&self) -> u64 {
        self.expanded
    }
    pub fn push(&mut self, size: u64, reader: impl Read) -> Result<u64> {
        ensure!(self.members < 100_000_000 && size > 0, "invalid tar member");
        let mut h = tar::Header::new_ustar();
        h.set_mode(0o644);
        h.set_size(size);
        h.set_path(format!("m{:08}", self.members))?;
        h.set_entry_type(tar::EntryType::Regular);
        h.set_cksum();
        let offset = self.expanded - 512;
        let mut bounded = reader.take(size);
        self.archive.append(&h, &mut bounded)?;
        ensure!(bounded.limit() == 0, "truncated member");
        self.expanded += framed(size);
        self.members += 1;
        Ok(offset)
    }
    pub fn finish(self, previous: &[Volume]) -> Result<Volume> {
        ensure!(self.members > 0, "empty volume");
        let (wire, kind) = match self.archive.into_inner()? {
            Sink::Text(mut gz, buf) => {
                gz.write_all(&buf)?;
                (gz.finish()?, "jsonl")
            }
            Sink::Media(w) => (w.into_inner().map_err(|e| e.into_error())?, "media"),
        };
        let result = Volume {
            kind: kind.into(),
            owners: self.owners,
            expanded: self.expanded,
            bytes: wire.bytes,
            blake3: wire.hash.finalize().to_hex().to_string(),
        };
        if let Some(f) = wire.file {
            let dest = f
                .path()
                .parent()
                .unwrap()
                .join("volumes")
                .join(result.name()?);
            // Identical case files produce the same volume. Let the UUID
            // check report both source locations before rejecting them.
            if let Err(e) = f.persist_noclobber(dest)
                && !(kind == "jsonl"
                    && e.error.kind() == std::io::ErrorKind::AlreadyExists
                    && previous.iter().any(|v| v.blake3 == result.blake3))
            {
                return Err(e.into());
            }
        }
        Ok(result)
    }
}

pub(super) struct Volumes<'a> {
    pub limits: CompanionLimits,
    pub out: Option<&'a Path>,
    pub tables: Tables,
    pub wire: u64,
    pub current: Option<Writer>,
}
impl Volumes<'_> {
    pub fn expanded(&self) -> u64 {
        self.current.as_ref().map_or(1024, Writer::expanded)
    }
    pub fn get(&mut self, text: bool, owners: &[usize]) -> Result<&mut Writer> {
        ensure!(
            self.tables.volumes.len() < self.limits.max_volumes,
            "companion max_volumes exceeded"
        );
        if self.current.is_none() {
            self.current = Some(Writer::new(
                text,
                owners.to_vec(),
                self.out,
                self.limits
                    .volume_bytes
                    .min(self.limits.total_bytes - self.wire),
            )?);
        }
        Ok(self.current.as_mut().unwrap())
    }
    pub fn close(&mut self) -> Result<()> {
        if let Some(w) = self.current.take() {
            let v = w.finish(&self.tables.volumes)?;
            ensure!(
                v.expanded <= self.limits.volume_bytes,
                "expanded companion volume exceeds limit"
            );
            self.wire += v.bytes;
            self.tables.volumes.push(v);
        }
        Ok(())
    }
}
