//! Model a digest cache scoped to one disposable import. Check every
//! retained member on reopen, stage only complete verified bytes, and
//! never interpret a member name as a local extraction path.
use std::{
    collections::BTreeSet,
    fs::File,
    io::{
        BufReader,
        BufWriter,
        Read,
        Write,
    },
    path::Path,
    time::Instant,
};

use anyhow::{
    Context,
    Result,
    bail,
    ensure,
};
use serde_json::{
    Value,
    json,
};

use super::{
    super::codec::{
        Member,
        Part,
    },
    Format,
    Reader,
    Release,
    digest,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    Whole,
    Ranges,
}

/// Combine consecutive misses, including intervening tar framing. Never
/// bridge cached members, which would conceal sparse read amplification.
fn spans(part: &Part, known: &BTreeSet<String>, mode: Mode) -> Vec<std::ops::Range<usize>> {
    let mut result: Vec<std::ops::Range<usize>> = vec![];
    for (i, m) in part.members.iter().enumerate() {
        if known.contains(&m.digest) {
            continue;
        }
        if mode == Mode::Whole {
            result.push(0..part.members.len());
            break;
        }
        if let Some(last) = result.last_mut().filter(|last| last.end == i) {
            last.end += 1;
        } else {
            result.push(i..i + 1);
        }
    }
    result
}

fn bounds(m: &Member, total: u64) -> Result<(u64, u64)> {
    let (start, len) = m.range.context("no range")?;
    let end = start.checked_add(len).context("range overflow")?;
    ensure!(
        len > 0 && len == m.bytes as u64 && end <= total,
        "invalid member bounds"
    );
    Ok((start, end))
}

pub(super) struct Cache {
    pub dir: tempfile::TempDir,
    pub mode: Mode,
}
impl Cache {
    pub fn new(root: &Path, mode: Mode) -> Result<Self> {
        Ok(Self {
            dir: tempfile::tempdir_in(root)?,
            mode,
        })
    }
    fn stage(&self, m: &Member, input: impl Read, known: &mut BTreeSet<String>) -> Result<()> {
        ensure!((1..=3 << 20).contains(&m.bytes));
        let mut bytes = Vec::with_capacity(m.bytes);
        input.take(m.bytes as u64).read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() == m.bytes && blake3::hash(&bytes).to_hex().as_str() == m.digest,
            "member mismatch"
        );
        if known.insert(m.digest.clone()) {
            let mut tmp = tempfile::NamedTempFile::new_in(self.dir.path())?;
            tmp.write_all(&bytes)?;
            tmp.persist(self.dir.path().join(&m.digest))?;
        }
        Ok(())
    }
    fn unpack(
        &self,
        format: Format,
        part: &Part,
        input: impl Read,
        known: &mut BTreeSet<String>,
    ) -> Result<()> {
        let reader: Box<dyn Read + '_> = if format == Format::Gzip {
            Box::new(flate2::read::GzDecoder::new(input))
        } else {
            Box::new(input)
        };
        if format == Format::Indexed {
            let mut input = reader;
            for m in &part.members {
                self.stage(m, &mut input, known)?;
            }
            ensure!(input.read(&mut [0])? == 0);
        } else {
            let mut archive = tar::Archive::new(reader);
            let mut entries = archive.entries()?;
            for m in &part.members {
                let entry = entries.next().context("missing member")??;
                ensure!(
                    entry.header().entry_type().is_file()
                        && entry.path_bytes().as_ref() == m.name.as_bytes()
                        && entry.size() == m.bytes as u64
                );
                self.stage(m, entry, known)?;
            }
            ensure!(entries.next().is_none());
        }
        Ok(())
    }

    /// Interrupt the second request after a partial body. The first verified
    /// volume survives. Dropping the temporary file discards untrusted bytes.
    pub fn read(
        &self,
        release: &Release,
        mask: u8,
        origin: Option<&Reader>,
        interrupt: bool,
    ) -> Result<Value> {
        self.receive(release, mask, interrupt, |receipt, range, accept| {
            origin
                .context("incomplete offline selection")?
                .transfer(receipt, range, accept)
        })
    }

    /// Both origins use the same verified member cache and range planner.
    pub(super) fn receive<B>(
        &self,
        release: &Release<B>,
        mask: u8,
        interrupt: bool,
        mut fetch: impl FnMut(&B, Option<(u64, u64)>, &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()>,
    ) -> Result<Value> {
        let start = Instant::now();
        ensure!(
            release.inventory.parts.len() == release.objects.len(),
            "missing volume"
        );
        let mut peak = 0u64;
        let cpu = super::super::cpu()?;
        let inv = &release.inventory;
        let wanted: BTreeSet<_> = inv
            .paths
            .values()
            .filter(|(owners, _)| owners & mask != 0)
            .map(|(_, d)| d.clone())
            .collect();
        let mut known = BTreeSet::new();
        let mut retained = 0;
        let mut corrupt = 0;
        for hash in &wanted {
            let file = self.dir.path().join(hash);
            if file.try_exists()? {
                retained += file.metadata()?.len();
                if digest(&file)? == *hash {
                    known.insert(hash.clone());
                } else {
                    corrupt += 1;
                }
            }
        }
        let verify_seconds = start.elapsed().as_secs_f64();
        let mut gets = 0;
        let mut bytes = 0u64;
        let mut stopped = false;
        'volumes: for ((owners, part), receipt) in inv.parts.iter().zip(&release.objects) {
            if owners & mask == 0 {
                continue;
            }
            // Companion text pages are whole gzip archives, even on range reads.
            let text = inv.format == Format::Companion
                && matches!(part.members.as_slice(), [member] if member.range.is_none());
            let mode = if text { Mode::Whole } else { self.mode };
            for span in spans(part, &known, mode) {
                let members = &part.members[span];
                let range = if mode == Mode::Ranges {
                    let first = bounds(&members[0], part.bytes)?.0;
                    let last = bounds(members.last().context("empty range")?, part.bytes)?.1;
                    Some((first, last.checked_sub(first).context("inverted range")?))
                } else {
                    None
                };
                let tmp = tempfile::NamedTempFile::new_in(self.dir.path())?;
                let mut writer = BufWriter::new(tmp.as_file());
                gets += 1;
                let mut staged = 0;
                let result = fetch(receipt, range, &mut |chunk| {
                    staged += chunk.len() as u64;
                    peak = peak.max(staged);
                    if interrupt && gets == 2 {
                        let prefix = &chunk[..chunk.len().min(1024)];
                        writer.write_all(prefix)?;
                        bytes += prefix.len() as u64;
                        stopped = true;
                        bail!("interrupted");
                    }
                    bytes += chunk.len() as u64;
                    writer.write_all(chunk)?;
                    Ok(())
                });
                if stopped {
                    ensure!(result.is_err());
                    break 'volumes;
                }
                result?;
                writer.flush()?;
                drop(writer);
                let mut input = BufReader::new(File::open(tmp.path())?);
                if let Some((mut offset, _)) = range {
                    for m in members {
                        let (pos, end) = bounds(m, part.bytes)?;
                        let skip = pos.checked_sub(offset).context("overlap")?;
                        ensure!(
                            skip <= 1024
                                && std::io::copy(
                                    &mut (&mut input).take(skip),
                                    &mut std::io::sink()
                                )? == skip
                        );
                        self.stage(m, &mut input, &mut known)?;
                        offset = end;
                    }
                } else {
                    self.unpack(
                        if text { Format::Gzip } else { inv.format },
                        part,
                        input,
                        &mut known,
                    )?;
                }
                tmp.close()?;
            }
        }
        ensure!(
            stopped == interrupt
                && if stopped {
                    !known.is_empty() && known.is_subset(&wanted) && known != wanted
                } else {
                    known == wanted
                },
            "incorrect selection"
        );
        Ok(
            json!({"peak_response_bytes":peak,"gets":gets,"bytes":bytes,"retained_checked":retained,"corrupt":corrupt,"seconds":start.elapsed().as_secs_f64(),"cpu_ns":super::super::cpu()?-cpu,"verify_seconds":verify_seconds,"members":known.len()}),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn refuse_unverified_bytes_and_only_request_missing_spans() -> Result<()> {
        let root = tempfile::tempdir()?;
        let cache = Cache::new(root.path(), Mode::Ranges)?;
        let mut part = Part {
            bytes: 4,
            digest: String::new(),
            members: (0..4)
                .map(|i| Member {
                    name: i.to_string(),
                    bytes: 1,
                    range: Some((i, 1)),
                    digest: blake3::hash(&[i as u8]).to_hex().to_string(),
                })
                .collect(),
        };
        let mut known = BTreeSet::new();
        let m = &part.members[1];
        ensure!(cache.stage(m, &[0u8][..], &mut known).is_err());
        ensure!(cache.stage(m, &[][..], &mut known).is_err());
        ensure!(known.is_empty() && std::fs::read_dir(cache.dir.path())?.count() == 0);
        cache.stage(m, &[1u8][..], &mut known)?;
        ensure!(spans(&part, &known, Mode::Ranges) == vec![0..1, 2..4]);
        let whole = spans(&part, &known, Mode::Whole);
        ensure!(whole.len() == 1 && whole[0] == (0..4));
        for invalid in [None, Some((4, 1)), Some((0, 2)), Some((u64::MAX, 1))] {
            part.members[0].range = invalid;
            ensure!(bounds(&part.members[0], 4).is_err());
        }
        cache.dir.close()?;
        root.close()?;
        Ok(())
    }
}
