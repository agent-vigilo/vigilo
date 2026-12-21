//! Measure release payloads independently of native dataset publication.
//! Four ordered collections share either no media or the same last half.
//! A membership mask groups identical dependencies without fetching another
//! collection's private rows. Real Ceph versions back both access modes.
pub(in crate::perf::asset_scale) mod oci;
mod restore;

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    fs::{
        self,
        File,
    },
    path::{
        Path,
        PathBuf,
    },
    time::Instant,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use restore::{
    Cache,
    Mode,
};
use serde::{
    Deserialize,
    Serialize,
};
use serde_json::{
    Value,
    json,
};

use super::{
    Campaign,
    Fixture,
    History,
    ID,
    Lab,
    Layout,
    MIB,
    Part,
    Reader,
    Signer,
    artifact,
    codec::{
        Volume,
        digest,
    },
    path,
    phase,
    storage::{
        self,
        distribution::Receipt,
    },
    verify,
};

const ALL: u8 = 15;
const COUNT: usize = 400;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
enum Format {
    Gzip,
    Separate,
    Shared,
    Companion,
    Indexed,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Inventory {
    format: Format,
    // Equal content can have several distinct logical paths.
    paths: BTreeMap<String, (u8, String)>,
    parts: Vec<(u8, Part)>,
}

fn bind(
    paths: &mut BTreeMap<String, (u8, String)>,
    name: String,
    mask: u8,
    hash: String,
) -> Result<()> {
    let (uses, existing) = paths.entry(name).or_insert_with(|| (0, hash.clone()));
    ensure!(
        *existing == hash,
        "conflicting bytes at the same logical path"
    );
    *uses |= mask;
    Ok(())
}

/// An insert precedes the last collection's first row. Existing IDs, paths
/// and asset contents stay stable even when their physical offsets move.
fn pack(root: &Path, out: &Path, f: &Fixture, format: Format, insert: bool) -> Result<Inventory> {
    pack_bounded(root, out, f, format, insert, usize::MAX)
}

fn pack_bounded(
    root: &Path,
    out: &Path,
    f: &Fixture,
    format: Format,
    insert: bool,
    members_per_volume: usize,
) -> Result<Inventory> {
    let layout = match format {
        Format::Gzip => Layout::GzipTar,
        Format::Indexed => Layout::Indexed,
        _ => Layout::PlainTar,
    };
    let mut paths = BTreeMap::new();
    let mut groups: BTreeMap<u8, Vec<String>> = BTreeMap::new();
    let mut seen = BTreeMap::<String, usize>::new();
    let mut unique = Vec::new();
    for i in 0..4 {
        let mask = 1 << i;
        let page = format!("rows/{i}");
        let mut rows = Vec::new();
        groups.entry(mask).or_default().push(page.clone());
        for n in (insert && i == 3)
            .then_some(COUNT)
            .into_iter()
            .chain(i * 100..i * 100 + 100)
        {
            serde_json::to_writer(&mut rows, &f.case(n))?;
            rows.push(b'\n');
            let name = path(n);
            let hash = f.digests[n].clone();
            bind(&mut paths, name.clone(), mask, hash.clone())?;
            if matches!(format, Format::Shared | Format::Companion | Format::Indexed) {
                let k = *seen.entry(hash).or_insert_with(|| {
                    unique.push((0u8, name));
                    unique.len() - 1
                });
                unique[k].0 |= mask;
            } else {
                groups.entry(mask).or_default().push(name);
            }
        }
        bind(
            &mut paths,
            page.clone(),
            mask,
            blake3::hash(&rows).to_hex().to_string(),
        )?;
        fs::write(root.join(page), rows)?;
    }
    for (mask, name) in unique {
        groups.entry(mask).or_default().push(name);
    }
    let mut parts = vec![];
    for (mask, names) in groups {
        // The authoring fixture has one row page per private collection.
        // Shared media groups contain no row page.
        let mut media = names.as_slice();
        if format == Format::Companion && mask.is_power_of_two() {
            let (page, rest) = media.split_first().context("missing case page")?;
            ensure!(page == &format!("rows/{}", mask.trailing_zeros()));
            let dest = out.join(parts.len().to_string());
            let mut text = Volume::new(&dest, Layout::GzipTar)?;
            text.append(page.clone(), &fs::read(root.join(page))?, false)?;
            parts.push((mask, text.finish(&dest)?));
            media = rest;
        }
        for chunk in media.chunks(members_per_volume) {
            let dest = out.join(parts.len().to_string());
            let mut volume = Volume::new(&dest, layout)?;
            for name in chunk {
                let bytes = fs::read(root.join(name))?;
                volume.append(name.clone(), &bytes, false)?;
            }
            let mut part = volume.finish(&dest)?;
            let cap = if format == Format::Companion { 256 } else { 64 };
            ensure!(part.bytes <= cap * MIB as u64, "fixture volume overflow");
            if matches!(format, Format::Shared | Format::Companion) {
                // Measure optional offsets in standard tar without a second copy.
                let mut archive = tar::Archive::new(File::open(&dest)?);
                let mut entries = archive.entries()?;
                for m in &mut part.members {
                    let e = entries.next().context("short tar")??;
                    ensure!(
                        e.path_bytes().as_ref() == m.name.as_bytes() && e.size() == m.bytes as u64
                    );
                    m.range = Some((e.raw_file_position(), e.size()));
                }
                ensure!(entries.next().is_none());
            }
            parts.push((mask, part));
        }
    }
    Ok(Inventory {
        format,
        paths,
        parts,
    })
}

struct Release<B = Receipt> {
    inventory: Inventory,
    objects: Vec<B>,
}

impl Campaign<'_> {
    /// A fresh release uploads every volume. Count identical files separately
    /// to expose the best case for origins that support cross-release reuse.
    fn publish(
        &self,
        source: &Path,
        f: &Fixture,
        format: Format,
        insert: bool,
        previous: Option<&Release>,
        stats: &mut Value,
    ) -> Result<Release> {
        let out = tempfile::tempdir_in(self.root)?;
        let index = out.path().join("index");
        let (inv, bytes, signature) = phase(stats, "pack", || {
            let inv = pack(source, out.path(), f, format, insert)?;
            let bytes = serde_json::to_vec(&inv)?;
            ensure!(bytes.len() <= MIB);
            fs::write(&index, &bytes)?;
            let signature = self.signer.sign(ID, &index)?;
            Ok((inv, bytes, signature))
        })?;
        let prior: BTreeSet<_> = previous
            .into_iter()
            .flat_map(|p| p.inventory.parts.iter().map(|(_, p)| &p.digest))
            .collect();
        let total = inv.parts.iter().map(|(_, p)| p.bytes).sum::<u64>();
        let changed = inv
            .parts
            .iter()
            .filter(|(_, p)| !prior.contains(&p.digest))
            .map(|(_, p)| p.bytes)
            .sum::<u64>();
        let (objects, manifest) = phase(stats, "upload", || {
            let objects = inv
                .parts
                .iter()
                .enumerate()
                .map(|(i, (_, p))| {
                    self.reader
                        .publish_volume(&out.path().join(i.to_string()), p.bytes, &p.digest)
                })
                .collect::<Result<Vec<_>>>()?;
            Ok((
                objects,
                self.reader.publish_volume(
                    &index,
                    bytes.len() as u64,
                    &blake3::hash(&bytes).to_hex(),
                )?,
            ))
        })?;
        let inventory = phase(stats, "verify", || {
            for r in &objects {
                self.reader.fetch_volume(r, None)?;
            }
            let local = out.path().join("received");
            self.reader.fetch_volume(&manifest, Some(&local))?;
            let data = fs::read(local)?;
            verify(&self.signer, &signature, &data)?;
            let verified: Inventory = serde_json::from_slice(&data)?;
            ensure!(verified == inv, "inventory changed");
            Ok(verified)
        })?;
        stats["payload"] = total.into();
        stats["changed"] = changed.into();
        stats["volumes"] = objects.len().into();
        stats["manifest"] = bytes.len().into();
        stats["identity"] = blake3::hash(&bytes).to_hex().to_string().into();
        out.close()?;
        Ok(Release { inventory, objects })
    }
}

/// Compare staged bytes with original paths and rows, independently of the
/// receiver's choice of volume boundaries or cache keys.
fn check<B>(
    cache: &Cache,
    release: &Release<B>,
    f: &Fixture,
    mask: u8,
    insert: bool,
) -> Result<()> {
    let mut expected = BTreeSet::new();
    for c in 0..4 {
        if mask & (1 << c) == 0 {
            continue;
        }
        let mut rows = vec![];
        for i in (insert && c == 3)
            .then_some(COUNT)
            .into_iter()
            .chain(c * 100..(c + 1) * 100)
        {
            rows.extend(format!("{}\n", f.case(i)).as_bytes());
            let hash = &f.digests[i];
            ensure!(release.inventory.paths[&path(i)] == (1 << c, hash.clone()));
            expected.insert(hash.clone());
        }
        let hash = blake3::hash(&rows).to_hex().to_string();
        ensure!(release.inventory.paths[&format!("rows/{c}")] == (1 << c, hash.clone()));
        expected.insert(hash);
    }
    for hash in expected {
        ensure!(
            digest(&cache.dir.path().join(&hash))? == hash,
            "incorrect restored member"
        );
    }
    Ok(())
}

impl Campaign<'_> {
    fn native(
        &mut self,
        cache: &Cache,
        release: &Release,
        f: &Fixture,
        history: &mut History,
        label: &str,
    ) -> Result<Value> {
        let stage = tempfile::tempdir_in(self.root)?;
        let dest = stage.path();
        let mut rows = format!(
            "{}\n",
            json!({"schema":"vigilo/dataset-upload/v1","fields":{"dataset_id":f.id}})
        )
        .into_bytes();
        for i in 0..4 {
            rows.extend(fs::read(
                cache
                    .dir
                    .path()
                    .join(&release.inventory.paths[&format!("rows/{i}")].1),
            )?);
        }
        fs::write(dest.join("cases.jsonl"), rows)?;
        fs::write(
            dest.join("System.toml"),
            "[stack]\ntls_minimum='classical12'\n",
        )?;
        fs::create_dir_all(dest.join("files/0"))?;
        for (i, hash) in f.digests.iter().enumerate() {
            fs::copy(cache.dir.path().join(hash), dest.join(path(i)))?;
        }
        let mut stats = self.lab.sample(dest, f, history, label)?;
        stats["resolved_reads"] = history.read_assets(&self.reader, f)?;
        stage.close()?;
        Ok(stats)
    }

    fn trial(&mut self, format: Format, shared: bool, size: usize) -> Result<Value> {
        let source = tempfile::tempdir_in(self.root)?;
        let root = source.path();
        let mut f = Fixture::new(COUNT + 1, size, 1, false);
        f.write(root, false)?;
        fs::create_dir(root.join("rows"))?;
        let extra = f.digests.pop().context("missing insert")?;
        f.paths = COUNT;
        if shared {
            for i in 100..COUNT {
                if i % 100 >= 50 {
                    fs::copy(root.join(path(i % 100)), root.join(path(i)))?;
                    f.digests[i] = f.digests[i % 100].clone();
                }
            }
        }
        let mut stats = json!({"format":format,"shared":shared,"size":size});
        let release = self.publish(root, &f, format, false, None, &mut stats["base"])?;
        let modes = if matches!(format, Format::Indexed | Format::Shared) {
            &[Mode::Whole, Mode::Ranges][..]
        } else {
            &[Mode::Whole][..]
        };
        let mut caches = vec![];
        let mut history = History::default();
        for &mode in modes {
            let key = format!("{mode:?}");
            let sample = &mut stats[&key];
            let origin = Some(&self.reader);
            for (name, mask) in [("scorer", 0), ("one", 8), ("two", 10)] {
                let cache = Cache::new(self.root, mode)?;
                sample[name] = cache.read(&release, mask, origin, false)?;
                check(&cache, &release, &f, mask, false)?;
                cache.dir.close()?;
            }
            ensure!(sample["scorer"]["gets"] == 0);
            let cache = Cache::new(self.root, mode)?;
            sample["all"] = cache.read(&release, ALL, origin, false)?;
            check(&cache, &release, &f, ALL, false)?;
            sample["replay"] = cache.read(&release, ALL, origin, false)?;
            ensure!(sample["replay"]["gets"] == 0);
            let resume = Cache::new(self.root, mode)?;
            sample["cancel"] = resume.read(&release, ALL, origin, true)?;
            ensure!(
                fs::read_dir(resume.dir.path())?.count() as u64
                    == sample["cancel"]["members"]
                        .as_u64()
                        .context("no progress")?
            );
            ensure!(
                resume
                    .read(&release, ALL, None, false)
                    .is_err_and(|e| e.to_string() == "incomplete offline selection")
            );
            sample["resume"] = resume.read(&release, ALL, origin, false)?;
            ensure!(
                sample["resume"]["gets"].as_u64().context("resume")? + 1
                    == sample["all"]["gets"].as_u64().context("cold")?
            );
            sample["offline"] = resume.read(&release, ALL, None, false)?;
            let damaged = resume.dir.path().join(&f.digests[0]);
            fs::write(&damaged, vec![0; size])?;
            let now = Instant::now();
            ensure!(
                resume
                    .read(&release, ALL, None, false)
                    .is_err_and(|e| e.to_string() == "incomplete offline selection")
            );
            sample["reject_seconds"] = now.elapsed().as_secs_f64().into();
            sample["repair"] = resume.read(&release, ALL, origin, false)?;
            ensure!(sample["repair"]["corrupt"] == 1 && sample["repair"]["gets"] == 1);
            check(&resume, &release, &f, ALL, false)?;
            resume.dir.close()?;
            if format == Format::Shared && mode == Mode::Whole {
                for label in ["fresh", "unchanged"] {
                    stats[label] = self.native(&cache, &release, &f, &mut history, label)?;
                }
            }
            caches.push(cache);
        }
        f.edit(root, 1)?;
        let edit = self.publish(root, &f, format, false, Some(&release), &mut stats["edit"])?;
        for cache in &caches {
            let key = format!("{:?}", cache.mode);
            stats[&key]["edit"] = cache.read(&edit, ALL, Some(&self.reader), false)?;
            check(cache, &edit, &f, ALL, false)?;
            if format == Format::Shared && cache.mode == Mode::Whole {
                stats["edited"] = self.native(cache, &edit, &f, &mut history, "edited")?;
            }
        }
        f.paths += 1;
        f.digests.push(extra);
        let insert = self.publish(root, &f, format, true, Some(&edit), &mut stats["insert"])?;
        for cache in caches {
            let key = format!("{:?}", cache.mode);
            stats[&key]["insert"] = cache.read(&insert, ALL, Some(&self.reader), false)?;
            check(&cache, &insert, &f, ALL, true)?;
            // Pinned prior versions remain available after both updates.
            stats[&key]["original"] = cache.read(&release, ALL, None, false)?;
            cache.dir.close()?;
        }
        source.close()?;
        Ok(stats)
    }
}

pub(in crate::perf::asset_scale) fn execute(binary: PathBuf, binary_digest: String) -> Result<u8> {
    storage::asset_campaign(
        "evaluator-distribution-selection",
        &[
            include_bytes!("../../asset_scale.rs"),
            include_bytes!("../distribution.rs"),
            include_bytes!("selection.rs"),
            include_bytes!("selection/restore.rs"),
            include_bytes!("codec.rs"),
            include_bytes!("../../storage/distribution.rs"),
            include_bytes!("../fixture.rs"),
            include_bytes!("../measure.rs"),
            include_bytes!("../oracle.rs"),
            include_bytes!("../../process.rs"),
            include_bytes!("../../../evaluator_signing.rs"),
            include_bytes!("../../../../../infra/performance/asset-scale.yml"),
        ],
        |services| {
            let scratch =
                tempfile::tempdir_in(artifact::workspace_root()?.join("target/perf/runs"))?;
            let mut campaign = Campaign {
                root: scratch.path(),
                reader: services.storage_reader()?,
                signer: Signer::generate()?,
                lab: Lab::new(services, binary.clone(), scratch.path())?,
            };
            let mut samples: Vec<Value> = vec![];
            let formats = [
                Format::Gzip,
                Format::Separate,
                Format::Shared,
                Format::Indexed,
            ];
            for format in formats {
                campaign.trial(format, true, 4096)?;
            }
            for round in 1..=2 {
                for n in 0..8 {
                    let pos = if round == 1 { n } else { 7 - n };
                    let format = formats[pos % 4];
                    let shared = pos >= 4;
                    eprintln!("Selection round {round} {format:?} shared={shared}");
                    let mut stats = campaign.trial(format, shared, MIB / 2)?;
                    stats["round"] = round.into();
                    if round == 2 {
                        let original = &samples[pos];
                        for stage in ["base", "edit", "insert"] {
                            ensure!(
                                stats[stage]["identity"] == original[stage]["identity"],
                                "non-deterministic package"
                            );
                        }
                    }
                    samples.push(stats);
                }
            }
            drop(campaign);
            scratch.close()?;
            ensure!(
                binary_digest == artifact::digest_file(&binary)?,
                "binary changed"
            );
            Ok(
                json!({"schema":"evaluator-selection/v1","binary_blake3":binary_digest,"samples":samples}),
            )
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn conflicting_paths_are_rejected_only_within_one_origin() -> Result<()> {
        let mut first = BTreeMap::new();
        bind(&mut first, path(1), 1, "a".into())?;
        bind(&mut first, path(1), 2, "a".into())?;
        ensure!(bind(&mut first, path(1), 4, "b".into()).is_err());
        ensure!(first[&path(1)] == (3, "a".into()));
        bind(&mut BTreeMap::new(), path(1), 4, "b".into())
    }

    #[test]
    fn overlapping_collections_keep_private_members_separate() -> Result<()> {
        let source = tempfile::tempdir()?;
        let root = source.path();
        let mut f = Fixture::new(COUNT + 1, 256, 1, false);
        f.write(root, false)?;
        fs::create_dir(root.join("rows"))?;
        fs::copy(root.join(path(0)), root.join(path(300)))?;
        f.digests[300] = f.digests[0].clone();
        for format in [Format::Shared, Format::Indexed] {
            let dir = tempfile::tempdir_in(root)?;
            let inv = pack(root, dir.path(), &f, format, true)?;
            ensure!(inv.parts.len() == 5 && inv.paths.len() == 405);
            for mask in [1, 2, 4, 8, 10, ALL] {
                let mut actual = BTreeSet::new();
                for (owners, p) in &inv.parts {
                    if owners & mask != 0 {
                        for m in &p.members {
                            ensure!(actual.insert(&m.digest));
                        }
                    }
                }
                let expected = inv
                    .paths
                    .values()
                    .filter_map(|(owner, d)| (owner & mask != 0).then_some(d))
                    .collect::<BTreeSet<_>>();
                ensure!(actual == expected);
            }
            dir.close()?;
        }
        source.close()?;
        Ok(())
    }
}
