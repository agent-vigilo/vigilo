//! Canonical one-line root and independently authenticated JSON array pages.
//! Page payloads are spooled so the leading directory can be emitted last.
use std::io::{
    Seek,
    Write,
};

use serde::de::DeserializeOwned;

use super::*;
use crate::contracts::case_storage::identity::canonical_json;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RootIndex {
    format: String,
    target_bytes: u64,
    volume_bytes: u64,
    page_bytes: u64,
    pages: Vec<Page>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    table: String,
    first: usize,
    count: usize,
    bytes: u64,
    blake3: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Volume {
    pub kind: String,
    pub owners: Vec<usize>,
    pub expanded: u64,
    pub bytes: u64,
    pub blake3: String,
}
impl Volume {
    pub fn name(&self) -> Result<String> {
        validate_digest(&self.blake3)?;
        let suffix = match self.kind.as_str() {
            "media" => ".tar",
            "jsonl" => ".tar.gz",
            _ => anyhow::bail!("unknown companion kind"),
        };
        Ok(format!("{}{suffix}", self.blake3))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SourceFile {
    pub collection: usize,
    pub path: String,
    pub first: i32,
    pub count: i32,
    pub bytes: u64,
    pub blake3: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Fragment {
    pub file: usize,
    pub first: i32,
    pub count: i32,
    pub volume: usize,
    pub offset: u64,
    pub bytes: u64,
    pub blake3: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Asset {
    pub path: String,
    pub media_type: String,
    pub volume: usize,
    pub offset: u64,
    pub bytes: u64,
    pub blake3: String,
}
#[derive(Default)]
pub(super) struct Tables {
    pub volumes: Vec<Volume>,
    pub files: Vec<SourceFile>,
    pub fragments: Vec<Fragment>,
    pub assets: Vec<Asset>,
}

fn compact<T: Serialize>(v: &T) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&canonical_json(&serde_json::to_value(
        v,
    )?))?)
}

struct Pages {
    root: RootIndex,
    spool: File,
    bytes: u64,
    cap: u64,
}
impl Pages {
    fn table<T: Serialize>(&mut self, table: &str, rows: &[T]) -> Result<()> {
        let mut page = vec![b'['];
        let mut first = 0;
        for (i, row) in rows.iter().enumerate() {
            let raw = compact(row)?;
            let limit = self.root.page_bytes as usize;
            ensure!(
                raw.len() + 3 <= limit,
                "{table} row exceeds companion page_bytes"
            );
            if page.len() + raw.len() + 3 > limit && i > first {
                self.flush(table, first, i - first, &mut page)?;
                first = i;
            }
            if i != first {
                page.push(b',');
            }
            page.extend(raw);
        }
        if first < rows.len() {
            self.flush(table, first, rows.len() - first, &mut page)?;
        }
        Ok(())
    }
    fn flush(&mut self, table: &str, first: usize, count: usize, page: &mut Vec<u8>) -> Result<()> {
        page.extend(b"]\n");
        self.bytes += page.len() as u64;
        ensure!(
            self.bytes <= self.cap && self.root.pages.len() < 4096,
            "companion inventory exceeds byte or page limit"
        );
        self.root.pages.push(Page {
            table: table.into(),
            first,
            count,
            bytes: page.len() as u64,
            blake3: hash(page),
        });
        self.spool.write_all(page)?;
        page.clear();
        page.push(b'[');
        Ok(())
    }
}

impl Tables {
    pub fn commit(
        &self,
        limits: CompanionLimits,
        out: Option<&Path>,
        mut summary: Summary,
    ) -> Result<Summary> {
        let wire = self.volumes.iter().map(|v| v.bytes).sum::<u64>();
        let mut pages = Pages {
            root: RootIndex {
                format: FORMAT.into(),
                target_bytes: limits.target_bytes,
                volume_bytes: limits.volume_bytes,
                page_bytes: limits.page_bytes,
                pages: vec![],
            },
            spool: tempfile::tempfile()?,
            bytes: 0,
            cap: limits
                .inventory_bytes
                .min(limits.total_bytes.saturating_sub(wire)),
        };
        pages.table("volumes", &self.volumes)?;
        pages.table("files", &self.files)?;
        pages.table("fragments", &self.fragments)?;
        pages.table("assets", &self.assets)?;
        let mut root = compact(&pages.root)?;
        root.push(b'\n');
        summary.root_bytes = root.len() as u64;
        summary.root_blake3 = hash(&root);
        summary.inventory_bytes = summary.root_bytes + pages.bytes;
        ensure!(
            summary.root_bytes <= MIB && summary.inventory_bytes <= pages.cap,
            "companion root or total byte limit exceeded"
        );
        pages.spool.rewind()?;
        let mut dest = out
            .map(|dir| File::create_new(dir.join("inventory.jsonl")))
            .transpose()?;
        let mut digest = blake3::Hasher::new();
        let mut reader = root.as_slice().chain(pages.spool);
        let mut buf = vec![0; 65536];
        loop {
            let n = reader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            digest.update(&buf[..n]);
            if let Some(f) = &mut dest {
                f.write_all(&buf[..n])?;
            }
        }
        summary.inventory_blake3 = digest.finalize().to_hex().to_string();
        summary.validate(limits.inventory_bytes.min(limits.total_bytes))?;
        Ok(summary)
    }
}

fn parse<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let v = strict_json(bytes)?;
    ensure!(
        bytes.last() == Some(&b'\n') && compact(&v)? == bytes[..bytes.len() - 1],
        "noncanonical inventory page"
    );
    Ok(serde_json::from_value(v)?)
}

fn append<T: DeserializeOwned>(
    rows: &mut Vec<T>,
    p: &Page,
    bytes: &[u8],
    max: usize,
) -> Result<()> {
    ensure!(
        p.first == rows.len() && p.count > 0 && p.count <= max.saturating_sub(rows.len()),
        "invalid {} page span",
        p.table
    );
    let items: Vec<T> = parse(bytes)?;
    ensure!(items.len() == p.count, "wrong page count");
    rows.extend(items);
    Ok(())
}

pub(super) fn read(
    mut file: impl Read,
    s: &Summary,
    mut limits: CompanionLimits,
    assets: AssetLimits,
) -> Result<(Tables, CompanionLimits)> {
    s.validate(limits.inventory_bytes.min(limits.total_bytes))?;
    let mut bytes = vec![0; s.root_bytes as usize];
    file.read_exact(&mut bytes)?;
    ensure!(
        hash(&bytes) == s.root_blake3,
        "companion root digest mismatch"
    );
    let root: RootIndex = parse(&bytes)?;
    ensure!(
        root.format == FORMAT
            && (1..=4096).contains(&root.pages.len())
            && root.volume_bytes <= limits.volume_bytes
            && root.page_bytes <= limits.page_bytes,
        "invalid companion root or packing limits"
    );
    limits.target_bytes = root.target_bytes;
    limits.volume_bytes = root.volume_bytes;
    limits.page_bytes = root.page_bytes;
    limits.validate(assets)?;
    let mut t = Tables::default();
    let mut digest = blake3::Hasher::new();
    digest.update(&bytes);
    let mut left = s.inventory_bytes - s.root_bytes;
    for p in root.pages {
        ensure!(
            (1..=left.min(root.page_bytes)).contains(&p.bytes),
            "invalid page length"
        );
        bytes.resize(p.bytes as usize, 0);
        file.read_exact(&mut bytes)?;
        ensure!(hash(&bytes) == p.blake3, "companion page digest mismatch");
        left -= p.bytes;
        digest.update(&bytes);
        match p.table.as_str() {
            "volumes" => {
                append(&mut t.volumes, &p, &bytes, limits.max_volumes)?;
                for v in &t.volumes[p.first..] {
                    v.name()?;
                    ensure!(
                        !v.owners.is_empty()
                            && v.owners.len() <= s.collections.len()
                            && v.owners.windows(2).all(|pair| pair[0] < pair[1])
                            && v.owners.iter().all(|&i| i < s.collections.len()),
                        "invalid companion volume owners"
                    );
                }
            }
            "files" => append(&mut t.files, &p, &bytes, 4096)?,
            "fragments" => append(&mut t.fragments, &p, &bytes, 4096 + limits.max_volumes)?,
            "assets" => {
                append(&mut t.assets, &p, &bytes, assets.max_paths)?;
                for a in &t.assets[p.first..] {
                    validate_digest(&a.blake3)?;
                    validate_source_path(&a.path)?;
                    ensure!(
                        vigilo::response::valid_media_type(&a.media_type)
                            && (1..=assets.max_file_bytes).contains(&a.bytes),
                        "invalid companion asset metadata"
                    );
                }
            }
            _ => anyhow::bail!("unknown companion table"),
        }
    }
    ensure!(
        left == 0
            && file.read(&mut [0])? == 0
            && digest.finalize().to_hex().as_str() == s.inventory_blake3,
        "companion inventory length or digest mismatch"
    );
    Ok((t, limits))
}
