//! One bounded line and one open fragment at a time. Content hashes identify
//! physical media, while paths and ordered bindings remain release-local.
use std::io::BufWriter;

use super::{
    volume::Volumes,
    *,
};

#[derive(Default)]
struct Media {
    paths: BTreeMap<String, (String, usize)>,
    lookup: BTreeMap<String, usize>,
    unique: Vec<Physical>,
    bytes: u64,
}
struct Physical {
    path: String,
    fp: Fingerprint,
    owners: Vec<usize>,
    volume: usize,
    offset: u64,
}
impl Media {
    fn emit(mut self, opener: &mut Opener, vols: &mut Volumes<'_>) -> Result<()> {
        let mut groups: BTreeMap<Vec<usize>, Vec<usize>> = BTreeMap::new();
        for (i, obj) in self.unique.iter().enumerate() {
            groups.entry(obj.owners.clone()).or_default().push(i);
            ensure!(
                groups.len() <= vols.limits.max_groups,
                "too many companion media groups"
            );
        }
        for (owners, ids) in groups {
            for i in ids {
                let o = &mut self.unique[i];
                let n = o.fp.byte_length;
                if vols.expanded() + framed(n) > vols.limits.volume_bytes {
                    vols.close()?;
                }
                // Recheck the source as it streams into the uncommitted volume.
                let mut reader = DigestReader::new(opener.read(&o.path, false)?);
                o.volume = vols.tables.volumes.len();
                o.offset = vols.get(false, &owners)?.push(n, &mut reader)?;
                ensure!(
                    reader.read(&mut [0])? == 0
                        && reader.digest.finalize().to_hex().as_str() == o.fp.blake3,
                    "asset changed during packaging"
                );
                if vols.expanded() >= vols.limits.target_bytes {
                    vols.close()?;
                }
            }
            vols.close()?;
        }
        for (path, (media_type, index)) in self.paths {
            let obj = &self.unique[index];
            vols.tables.assets.push(Asset {
                path,
                media_type,
                volume: obj.volume,
                offset: obj.offset,
                bytes: obj.fp.byte_length,
                blake3: obj.fp.blake3.clone(),
            });
        }
        Ok(())
    }
}

struct Suite<'a> {
    index: Option<&'a mut BufWriter<File>>,
    vols: Volumes<'a>,
    opener: Opener,
    media: Media,
    validation: SuiteValidation,
    asset_limits: AssetLimits,
    reserved: BTreeSet<&'a str>,
    docs: &'a evaluator_package::Files,
    source_bytes: u64,
}
impl Suite<'_> {
    fn asset(&mut self, path: &str, media_type: &str, owner: usize) -> Result<Fingerprint> {
        let media = &mut self.media;
        let index = if let Some((ty, i)) = media.paths.get(path) {
            ensure!(ty == media_type, "conflicting media types for asset path");
            *i
        } else {
            validate_path(path, self.docs)?;
            ensure!(!self.reserved.contains(path), "asset overlaps case file");
            ensure!(
                media.paths.len() < self.asset_limits.max_paths,
                "too many companion assets"
            );
            let cap = self
                .asset_limits
                .max_file_bytes
                .min(self.asset_limits.max_dataset_bytes - media.bytes);
            let mut digest = blake3::Hasher::new();
            let n = std::io::copy(&mut self.opener.open(path)?.take(cap + 1), &mut digest)?;
            ensure!(
                (1..=cap).contains(&n),
                "empty asset or asset byte budget exceeded"
            );
            media.bytes += n;
            let blake3 = digest.finalize().to_hex().to_string();
            let i = *media.lookup.entry(blake3.clone()).or_insert_with(|| {
                let i = media.unique.len();
                media.unique.push(Physical {
                    path: path.into(),
                    fp: Fingerprint {
                        byte_length: n,
                        blake3,
                    },
                    owners: vec![],
                    volume: 0,
                    offset: 0,
                });
                i
            });
            ensure!(
                media.unique[i].fp.byte_length == n,
                "inconsistent content length"
            );
            media.paths.insert(path.into(), (media_type.into(), i));
            i
        };
        let item = &mut media.unique[index];
        if item.owners.last() != Some(&owner) {
            item.owners.push(owner);
        }
        Ok(item.fp.clone())
    }

    fn row(&mut self, raw: &[u8], owner: usize) -> Result<String> {
        let source = strict_json(raw)?;
        let bindings = assets::resolve(&source, self.asset_limits, |p, t| self.asset(p, t, owner))?;
        let (task, row) = self.validation.push(source, bindings)?;
        if let Some(index) = &mut self.index {
            index.write_all(&row)?;
        }
        Ok(task)
    }

    fn file(&mut self, path: &str, owner: usize, tasks: &mut BTreeSet<String>) -> Result<()> {
        let mut reader = BufReader::new(self.opener.open(path)?);
        let first = self.validation.count;
        let mut total = 0;
        let mut digest = blake3::Hasher::new();
        let mut part = Piece::new(first)?;
        loop {
            let location = || format!("{path}:{}", part.first - first + part.count + 1);
            let raw =
                input::line(&mut reader, input::DOCUMENT_CAP as usize).with_context(location)?;
            if raw.is_empty() {
                break;
            }
            self.source_bytes += raw.len() as u64;
            ensure!(
                self.source_bytes <= input::SOURCE_CAP,
                "case source exceeds 8 GiB"
            );
            let task = self.row(&raw, owner).with_context(location)?;
            tasks.insert(task);
            ensure!(tasks.len() <= 64, "too many task types");
            let len = raw.len() as u64;
            if text_bound(self.vols.expanded() + framed(part.bytes + len))
                > self.vols.limits.volume_bytes
            {
                part.flush(owner, &mut self.vols)?;
                self.vols.close()?;
            }
            ensure!(
                text_bound(self.vols.expanded() + framed(part.bytes + len))
                    <= self.vols.limits.volume_bytes,
                "case cannot fit volume"
            );
            part.out.write_all(&raw)?;
            part.hash.update(&raw);
            part.count += 1;
            part.bytes += len;
            total += len;
            digest.update(&raw);
            if self.vols.expanded() + framed(part.bytes) >= self.vols.limits.target_bytes {
                part.flush(owner, &mut self.vols)?;
                self.vols.close()?;
            }
        }
        ensure!(total > 0, "empty case file {path}");
        part.flush(owner, &mut self.vols)?;
        self.validation.end_file(path);
        self.vols.tables.files.push(SourceFile {
            collection: owner,
            path: path.into(),
            first,
            count: self.validation.count - first,
            bytes: total,
            blake3: digest.finalize().to_hex().to_string(),
        });
        Ok(())
    }
}

struct Piece {
    first: i32,
    count: i32,
    bytes: u64,
    hash: blake3::Hasher,
    out: BufWriter<File>,
}
impl Piece {
    fn new(first: i32) -> Result<Self> {
        Ok(Self {
            first,
            count: 0,
            bytes: 0,
            hash: blake3::Hasher::new(),
            out: BufWriter::new(tempfile::tempfile()?),
        })
    }
    fn flush(&mut self, owner: usize, v: &mut Volumes<'_>) -> Result<()> {
        if self.count == 0 {
            return Ok(());
        }
        self.out.rewind()?;
        let offset = v
            .get(true, &[owner])?
            .push(self.bytes, self.out.get_mut())?;
        v.tables.fragments.push(Fragment {
            file: v.tables.files.len(),
            first: self.first,
            count: self.count,
            volume: v.tables.volumes.len(),
            offset,
            bytes: self.bytes,
            blake3: self.hash.finalize().to_hex().to_string(),
        });
        self.out.rewind()?;
        self.out.get_mut().set_len(0)?;
        self.first += self.count;
        self.count = 0;
        self.bytes = 0;
        self.hash.reset();
        Ok(())
    }
}

pub(super) enum Output<'a> {
    Directory(&'a Path),
    Verify(Option<&'a mut BufWriter<File>>),
}
pub(super) fn build(
    opener: Opener,
    decl: &Declarations,
    docs: &evaluator_package::Files,
    limits: CompanionLimits,
    asset_limits: AssetLimits,
    output: Output,
) -> Result<Summary> {
    ensure!(
        (1..=64).contains(&decl.collections.len()),
        "expected 1..=64 collections"
    );
    let mut names = BTreeSet::new();
    let mut reserved = BTreeSet::new();
    for c in &decl.collections {
        collection(&c.name, c.description.as_deref())?;
        ensure!(
            names.insert(&c.name) && !c.files.is_empty(),
            "duplicate or empty collection"
        );
        for path in &c.files {
            validate_path(path, docs)?;
            ensure!(
                reserved.insert(path.as_str()) && reserved.len() <= 4096,
                "duplicate or excessive case files"
            );
        }
    }
    let (out, index) = match output {
        Output::Directory(p) => (Some(p), None),
        Output::Verify(i) => (None, i),
    };
    let mut suite = Suite {
        index,
        vols: Volumes {
            limits,
            out,
            tables: Tables::default(),
            wire: 0,
            current: None,
        },
        opener,
        media: Media::default(),
        validation: SuiteValidation::new()?,
        asset_limits,
        reserved,
        docs,
        source_bytes: 0,
    };
    let mut all = BTreeSet::new();
    let mut per = vec![];
    for (i, c) in decl.collections.iter().enumerate() {
        let first = suite.validation.count;
        let mut tasks = BTreeSet::new();
        for path in &c.files {
            suite
                .file(path, i, &mut tasks)
                .with_context(|| format!("collection {} file {}", c.name, path))?;
        }
        suite.vols.close()?;
        all.extend(tasks.iter().cloned());
        ensure!(all.len() <= 64, "more than 64 task types");
        per.push((suite.validation.count - first, tasks));
    }
    suite.validation.finish()?;
    suite.media.emit(&mut suite.opener, &mut suite.vols)?;
    let task_types: Vec<_> = all.into_iter().collect();
    let collections = decl
        .collections
        .iter()
        .zip(per)
        .map(|(c, (case_count, tasks))| Selection {
            name: c.name.clone(),
            description: c.description.clone(),
            file_count: c.files.len(),
            case_count,
            tasks: tasks
                .iter()
                .map(|t| task_types.binary_search(t).unwrap())
                .collect(),
        })
        .collect();
    suite.vols.tables.commit(
        limits,
        out,
        Summary {
            task_types,
            collections,
            root_bytes: 0,
            inventory_bytes: 0,
            root_blake3: String::new(),
            inventory_blake3: String::new(),
        },
    )
}
