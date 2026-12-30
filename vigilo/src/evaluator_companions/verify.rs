//! Stage only bounded payloads in a private flat spool. Paths from the
//! inventory are map keys, never extraction destinations. Regeneration
//! checks all offsets, boundaries, canonical framing and consumer groups.
use std::{
    io::{
        self,
        BufWriter,
        SeekFrom,
    },
    sync::Arc,
};

use super::*;
use crate::dataset_ingestion::sources::CaseFiles;

pub(super) struct Staged {
    pub(super) spool: tempfile::NamedTempFile,
    pub(super) files: BTreeMap<String, (u64, u64)>,
}
impl CaseFiles for Staged {
    fn open(&self, path: &str) -> io::Result<Box<dyn Read + Send>> {
        let &(pos, len) = self.files.get(path).ok_or(io::ErrorKind::NotFound)?;
        let mut file = self.spool.reopen()?;
        file.seek(SeekFrom::Start(pos))?;
        Ok(Box::new(file.take(len)))
    }
}

fn exact_layout(dir: &Path, mut names: BTreeSet<String>) -> Result<()> {
    ensure!(
        fs::symlink_metadata(dir)?.is_dir() && fs::symlink_metadata(dir.join("volumes"))?.is_dir(),
        "expected a companion directory and regular volumes directory"
    );
    for item in fs::read_dir(dir)? {
        let name = item?.file_name();
        ensure!(
            name == "inventory.jsonl" || name == "volumes",
            "unexpected companion entry"
        );
    }
    for entry in fs::read_dir(dir.join("volumes"))? {
        let entry = entry?;
        ensure!(
            entry.file_type()?.is_file()
                && names.remove(entry.file_name().to_str().context("invalid volume name")?),
            "unexpected companion volume"
        );
    }
    ensure!(names.is_empty(), "missing companion volume");
    Ok(())
}

pub(super) fn expand(
    mut fetch: impl FnMut(usize, &Volume) -> Result<File>,
    selected: impl Fn(usize) -> bool,
    t: &Tables,
    limits: CompanionLimits,
    assets: AssetLimits,
    staged: &mut Staged,
) -> Result<()> {
    let mut out = BufWriter::new(staged.spool.as_file_mut());
    let mut media = BTreeMap::new();
    let mut fragments = t.fragments.iter().filter(|f| selected(f.volume));
    let mut written = 0;
    let mut text_bytes = 0;
    let mut media_bytes = 0;
    for (i, v) in t.volumes.iter().enumerate() {
        ensure!(
            (1..=limits.volume_bytes).contains(&v.bytes)
                && (1..=limits.volume_bytes).contains(&v.expanded),
            "invalid companion volume size"
        );
        if !selected(i) {
            continue;
        }
        let mut file = fetch(i, v)?;
        file.rewind()?;
        let text = v.kind == "jsonl";
        let reader: Box<dyn Read> = if text {
            Box::new(flate2::read::GzDecoder::new(file))
        } else {
            Box::new(file)
        };
        let mut tar = tar::Archive::new(reader.take(v.expanded + 1));
        for (j, entry) in tar.entries()?.raw(true).enumerate() {
            let mut entry = entry?;
            let offset = entry.raw_file_position();
            let n = entry.size();
            ensure!(
                entry.header().entry_type() == tar::EntryType::Regular
                    && entry.path_bytes().as_ref() == format!("m{j:08}").as_bytes()
                    && n > 0
                    && n <= v.expanded.saturating_sub(offset),
                "invalid companion tar member"
            );
            if text {
                let f = fragments.next().context("unexpected case fragment")?;
                ensure!(
                    f.volume == i
                        && f.offset == offset
                        && f.bytes == n
                        && n <= input::SOURCE_CAP - text_bytes,
                    "invalid fragment bounds"
                );
                text_bytes += n;
                let name = &t.files.get(f.file).context("invalid file ordinal")?.path;
                let position = staged.files.entry(name.clone()).or_insert((written, 0));
                ensure!(
                    position.0 + position.1 == written,
                    "noncontiguous case file"
                );
                position.1 += n;
            } else {
                ensure!(
                    media.len() < t.assets.len()
                        && n <= assets
                            .max_file_bytes
                            .min(assets.max_dataset_bytes - media_bytes),
                    "media exceeds asset budget"
                );
                media_bytes += n;
                media.insert((i, offset), (written, n));
            }
            ensure!(
                io::copy(&mut entry, &mut out)? == n,
                "short companion member"
            );
            written += n;
        }
        let mut rest = tar.into_inner();
        io::copy(&mut rest, &mut io::sink())?;
        ensure!(rest.limit() == 1, "invalid expanded archive length");
    }
    out.flush()?;
    ensure!(fragments.next().is_none(), "missing case fragments");
    for a in t.assets.iter().filter(|a| selected(a.volume)) {
        let span = media
            .get(&(a.volume, a.offset))
            .context("unknown media member")?;
        ensure!(
            a.bytes == span.1 && staged.files.insert(a.path.clone(), *span).is_none(),
            "invalid or duplicate asset"
        );
    }
    Ok(())
}

/// Check the local companion against the signed descriptor. The re-encoder
/// has a hash-only destination, so verification never publishes a second copy.
pub(super) fn check(
    dir: &Path,
    summary: &Summary,
    docs: &evaluator_package::Files,
    limits: CompanionLimits,
    assets: AssetLimits,
    index: Option<&mut BufWriter<File>>,
) -> Result<Vec<Member>> {
    ensure!(
        fs::symlink_metadata(dir)?.is_dir(),
        "missing companion or symlink"
    );
    let opener = Opener::new(Root::Manifest, &dir.join("inventory.jsonl"))?;
    check_opened(opener, summary, docs, limits, assets, index, |names| {
        exact_layout(dir, names)
    })
}

/// The caller supplies one confined source and checks its exact layout
/// against names derived exclusively from the authenticated inventory.
pub(crate) fn check_opened(
    mut opener: Opener,
    summary: &Summary,
    docs: &evaluator_package::Files,
    limits: CompanionLimits,
    assets: AssetLimits,
    index: Option<&mut BufWriter<File>>,
    layout: impl FnOnce(BTreeSet<String>) -> Result<()>,
) -> Result<Vec<Member>> {
    limits.validate(assets)?;
    let (tables, limits) =
        inventory::read(opener.open("inventory.jsonl")?, summary, limits, assets)?;
    let mut total = summary.inventory_bytes;
    for v in &tables.volumes {
        total = total
            .checked_add(v.bytes)
            .context("volume bytes overflow")?;
        ensure!(total <= limits.total_bytes, "companion exceeds total_bytes");
    }

    let mut members = vec![Member {
        name: "inventory.jsonl".into(),
        bytes: summary.inventory_bytes,
        digest: blake3::Hash::from_hex(&summary.inventory_blake3)?,
    }];
    let mut names = BTreeSet::new();
    for v in &tables.volumes {
        let name = v.name()?;
        members.push(Member {
            name: format!("volumes/{name}"),
            bytes: v.bytes,
            digest: blake3::Hash::from_hex(&v.blake3)?,
        });
        names.insert(name);
    }
    layout(names)?;
    let mut decl = Declarations {
        collections: summary
            .collections
            .iter()
            .map(|c| Collection {
                name: c.name.clone(),
                description: c.description.clone(),
                files: vec![],
            })
            .collect(),
    };
    for f in &tables.files {
        validate_path(&f.path, docs)?;
        decl.collections
            .get_mut(f.collection)
            .context("invalid collection ordinal")?
            .files
            .push(f.path.clone());
    }
    let mut staged = Staged {
        spool: tempfile::NamedTempFile::new()?,
        files: BTreeMap::new(),
    };
    expand(
        |_, v| {
            let mut file = tempfile::tempfile()?;
            let mut wire = opener
                .open(&format!("volumes/{}", v.name()?))?
                .take(v.bytes + 1);
            let mut reader = DigestReader::new(&mut wire);
            ensure!(
                io::copy(&mut reader, &mut file)? == v.bytes
                    && reader.digest.finalize().to_hex().as_str() == v.blake3,
                "companion volume length or digest mismatch"
            );
            Ok(file)
        },
        |_| true,
        &tables,
        limits,
        assets,
        &mut staged,
    )?;
    drop(tables);
    let rebuilt = pack::build(
        Opener::Host(Arc::new(staged)),
        &decl,
        docs,
        limits,
        assets,
        pack::Output::Verify(index),
    )?;
    ensure!(
        &rebuilt == summary,
        "noncanonical companion or summary mismatch"
    );
    Ok(members)
}
