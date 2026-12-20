//! Fixture-only portable volumes. All layouts preserve the exact JSONL rows
//! without the upload header. Tar optionally compresses each volume. Indexed
//! volumes concatenate members and authenticate their offsets and lengths.
use std::{
    fs::{
        self,
        File,
    },
    io::{
        self,
        BufRead,
        BufReader,
        BufWriter,
        Read,
        Write,
    },
    path::Path,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use flate2::{
    Compression,
    read::GzDecoder,
    write::GzEncoder,
};
use serde::{
    Deserialize,
    Serialize,
};

use super::super::fixture::{
    Fixture,
    path,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Layout {
    GzipTar,
    PlainTar,
    Indexed,
    IndexedTextGzip,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Part {
    pub bytes: u64,
    pub digest: String,
    pub(super) members: Vec<Member>,
}
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Member {
    pub(super) name: String,
    pub(super) bytes: usize,
    pub(super) digest: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) range: Option<(u64, u64)>,
}

pub(super) fn digest(file: &Path) -> Result<String> {
    let mut h = blake3::Hasher::new();
    io::copy(&mut File::open(file)?, &mut h)?;
    Ok(h.finalize().to_hex().to_string())
}

type Output = BufWriter<File>;
enum Sink {
    Archive(tar::Builder<GzEncoder<Output>>),
    Plain(tar::Builder<Output>),
    Direct(Output),
}

pub(super) struct Volume {
    sink: Sink,
    members: Vec<Member>,
    raw: usize,
    offset: u64,
}

fn append_tar(out: &mut tar::Builder<impl Write>, name: &str, bytes: &[u8]) -> Result<()> {
    let mut header = tar::Header::new_ustar();
    header.set_size(bytes.len() as u64);
    header.set_mode(0o644);
    out.append_data(&mut header, name, bytes)?;
    Ok(())
}

impl Volume {
    pub(super) fn new(dest: &Path, layout: Layout) -> Result<Self> {
        let writer = BufWriter::with_capacity(256 << 10, File::create_new(dest)?);
        let sink = match layout {
            Layout::PlainTar => Sink::Plain(tar::Builder::new(writer)),
            Layout::GzipTar => Sink::Archive(tar::Builder::new(GzEncoder::new(
                writer,
                Compression::fast(),
            ))),
            _ => Sink::Direct(writer),
        };
        Ok(Self {
            sink,
            members: vec![],
            raw: 0,
            offset: 0,
        })
    }

    pub(super) fn append(&mut self, name: String, bytes: &[u8], gzip: bool) -> Result<()> {
        let range = match &mut self.sink {
            Sink::Archive(out) => {
                append_tar(out, &name, bytes)?;
                None
            }
            Sink::Plain(out) => {
                append_tar(out, &name, bytes)?;
                None
            }
            Sink::Direct(out) => {
                let n = if gzip {
                    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
                    encoder.write_all(bytes)?;
                    let compressed = encoder.finish()?;
                    out.write_all(&compressed)?;
                    compressed.len() as u64
                } else {
                    out.write_all(bytes)?;
                    bytes.len() as u64
                };
                let start = self.offset;
                self.offset += n;
                Some((start, n))
            }
        };
        self.raw += bytes.len();
        self.members.push(Member {
            name,
            range,
            bytes: bytes.len(),
            digest: blake3::hash(bytes).to_hex().to_string(),
        });
        Ok(())
    }

    pub(super) fn finish(self, dest: &Path) -> Result<Part> {
        match self.sink {
            Sink::Plain(t) => t.into_inner()?.flush()?,
            Sink::Archive(t) => t.into_inner()?.finish()?.flush()?,
            Sink::Direct(mut out) => out.flush()?,
        }
        Ok(Part {
            bytes: dest.metadata()?.len(),
            digest: digest(dest)?,
            members: self.members,
        })
    }
}

/// The cap counts uncompressed payload. Never split a record or asset.
pub(super) fn encode(
    source: &Path,
    dir: &Path,
    f: &Fixture,
    layout: Layout,
    cap: usize,
) -> Result<Vec<Part>> {
    let file = |i: usize| dir.join(i.to_string());
    let mut parts = vec![];
    let mut volume = Volume::new(&file(0), layout)?;
    let mut append = |name: String, bytes: &[u8], text: bool| -> Result<()> {
        ensure!(
            !bytes.is_empty() && bytes.len() <= cap,
            "member outside budget"
        );
        if volume.raw + bytes.len() > cap {
            let next = Volume::new(&file(parts.len() + 1), layout)?;
            let old = std::mem::replace(&mut volume, next);
            parts.push(old.finish(&file(parts.len()))?);
        }
        volume.append(name, bytes, text && layout == Layout::IndexedTextGzip)
    };
    let mut input = BufReader::new(File::open(source.join("cases.jsonl"))?);
    input.skip_until(b'\n')?;
    let mut page = Vec::new();
    for i in 0..f.count() {
        ensure!(
            input.read_until(b'\n', &mut page)? > 0
                && page.last() == Some(&b'\n')
                && page.len() <= 8 << 20,
            "invalid case page"
        );
        if (i + 1) % 100 == 0 || i + 1 == f.count() {
            append(format!("rows/{}", i / 100), &page, true)?;
            page.clear();
        }
    }
    ensure!(input.fill_buf()?.is_empty(), "unexpected cases");
    for i in 0..f.digests.len() {
        let name = path(i);
        append(name.clone(), &fs::read(source.join(name))?, false)?;
    }
    parts.push(volume.finish(&file(parts.len()))?);
    Ok(parts)
}

/// Consume only already verified objects. Never extract archive paths.
/// Names and complete membership are checked against fixture positions.
pub(super) struct Restore<'a> {
    pub first: Option<std::time::Instant>,
    root: &'a Path,
    rows: BufWriter<File>,
    pages: usize,
    files: usize,
    expected: &'a Fixture,
}

impl<'a> Restore<'a> {
    pub fn new(root: &'a Path, f: &'a Fixture) -> Result<Self> {
        let mut rows = BufWriter::new(File::create_new(root.join("cases.jsonl"))?);
        writeln!(
            rows,
            "{}",
            serde_json::json!({"schema":"vigilo/dataset-upload/v1","fields":{"dataset_id":f.id}})
        )?;
        Ok(Self {
            first: None,
            root,
            rows,
            pages: 0,
            files: 0,
            expected: f,
        })
    }
    fn stage(&mut self, member: &Member, reader: impl Read) -> Result<()> {
        ensure!((1..=8 << 20).contains(&member.bytes), "invalid size");
        let mut b = Vec::with_capacity(member.bytes);
        reader.take(member.bytes as u64 + 1).read_to_end(&mut b)?;
        ensure!(
            b.len() == member.bytes && blake3::hash(&b).to_hex().as_str() == member.digest,
            "member mismatch"
        );
        if self.pages < self.expected.count().div_ceil(100) {
            ensure!(member.name == format!("rows/{}", self.pages), "page order");
            if self.pages == 0 {
                let row: serde_json::Value = serde_json::from_slice(
                    b.split(|v| *v == b'\n')
                        .next()
                        .context("missing first case")?,
                )?;
                ensure!(row == self.expected.case(0), "first case");
                self.first = Some(std::time::Instant::now());
            }
            self.rows.write_all(&b)?;
            self.pages += 1;
        } else {
            ensure!(
                self.files < self.expected.digests.len() && member.name == path(self.files),
                "asset order"
            );
            let dest = self.root.join(path(self.files));
            if self.files.is_multiple_of(1024) {
                fs::create_dir_all(dest.parent().unwrap())?;
            }
            File::create_new(dest)?.write_all(&b)?;
            self.files += 1;
        }
        Ok(())
    }

    pub fn read(&mut self, file: &Path, part: &Part, layout: Layout) -> Result<()> {
        let mut input = BufReader::with_capacity(256 << 10, File::open(file)?);
        if matches!(layout, Layout::GzipTar | Layout::PlainTar) {
            let stream: Box<dyn Read> = if layout == Layout::GzipTar {
                Box::new(GzDecoder::new(input))
            } else {
                Box::new(input)
            };
            let mut tar = tar::Archive::new(stream);
            let mut entries = tar.entries()?;
            for m in &part.members {
                let entry = entries.next().context("missing member")??;
                ensure!(
                    entry.header().entry_type().is_file()
                        && entry.path()?.as_ref() == Path::new(&m.name)
                        && entry.size() == m.bytes as u64
                        && m.range.is_none(),
                    "wrong archive member"
                );
                self.stage(m, entry)?;
            }
            ensure!(entries.next().is_none(), "extra archive member");
        } else {
            let mut offset = 0;
            for m in &part.members {
                let (start, len) = m.range.context("missing range")?;
                ensure!(
                    start == offset && len > 0 && len <= part.bytes - offset,
                    "bad range"
                );
                let mut block = (&mut input).take(len);
                if layout == Layout::IndexedTextGzip && m.name.starts_with("rows/") {
                    self.stage(m, GzDecoder::new(&mut block))?;
                } else {
                    self.stage(m, &mut block)?;
                }
                ensure!(block.limit() == 0, "short range");
                offset += len;
            }
            ensure!(
                offset == part.bytes && input.fill_buf()?.is_empty(),
                "trailing bytes"
            );
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<()> {
        self.rows.flush()?;
        ensure!(
            self.files == self.expected.digests.len()
                && self.pages == self.expected.count().div_ceil(100),
            "missing members"
        );
        Ok(())
    }
}
