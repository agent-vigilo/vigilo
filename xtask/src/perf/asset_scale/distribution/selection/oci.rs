//! Local OCI evaluator transport experiment. A signed directory names 100
//! synthetic scorers by immutable manifest digest. One owns real selection
//! fixtures. Only its changed layers and a new directory need publication.
//! No production signing keys, hosted services, registry login or CLI install.
mod client;
mod layouts;
mod records;
mod registry;

use std::{
    fs::{
        self,
        File,
    },
    path::Path,
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use aws_lc_rs::signature::{
    ML_DSA_87,
    UnparsedPublicKey,
};
use client::{
    Descriptor,
    Manifest,
    Origin,
};
use reqwest::blocking::Body;
use serde::{
    Deserialize,
    Serialize,
};
use serde_json::{
    Value,
    json,
};

use super::{
    ALL,
    COUNT,
    Cache,
    Fixture,
    Format,
    Inventory,
    MIB,
    Mode,
    Release,
    Signer,
    artifact,
    check,
    digest,
    pack_bounded,
    path,
};
use crate::perf::artifact::CampaignLease;

const COUNT_EVALS: usize = 100;
const DIRECTORY: &str = "fixture/directory:1.0.0";
const SCORER: &str = "application/vnd.vigilo.fixture.scorer.v1";
const INDEX: &str = "application/vnd.vigilo.fixture.inventory.v1+json";
const RECORDS: &str = "application/vnd.vigilo.fixture.data.v1";
const LIST: &str = "application/vnd.vigilo.fixture.directory.v1+json";
const SIG: &str = "application/vnd.vigilo.fixture.signature.v1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Entry {
    name: String,
    version: String,
    manifest: Descriptor,
    scorer: String,
    inventory: Option<String>,
}

fn scorer(i: usize) -> Vec<u8> {
    let mut bytes = vec![0; 65536];
    blake3::Hasher::new()
        .update(format!("fixture-{i}").as_bytes())
        .finalize_xof()
        .fill(&mut bytes);
    bytes
}
fn hash(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

/// The fixture signer binds the entire ordered directory, including the
/// OCI descriptor and independent BLAKE3 identity of each scorer and suite.
fn authenticate(signer: &Signer, bytes: &[u8], signature: &[u8]) -> Result<Vec<Entry>> {
    let statement = format!(
        "vigilo/evaluator-publication/v2\n{DIRECTORY}\n{}\n",
        hash(bytes)
    );
    UnparsedPublicKey::new(&ML_DSA_87, &signer.public_der)
        .verify(statement.as_bytes(), signature)
        .map_err(|_| anyhow::anyhow!("bad fixture signature"))?;
    let entries: Vec<Entry> = serde_json::from_slice(bytes)?;
    ensure!(
        entries.len() == COUNT_EVALS
            && entries
                .iter()
                .enumerate()
                .all(|(i, e)| e.name == format!("eval-{i:03}")),
        "wrong directory membership"
    );
    Ok(entries)
}

struct Suite {
    dir: tempfile::TempDir,
    inventory: Inventory,
    index: Vec<u8>,
    layers: Vec<Descriptor>,
}
impl Suite {
    fn prepare(root: &Path, f: &Fixture, layout: Layout) -> Result<Self> {
        let dir = tempfile::tempdir_in(root)?;
        let (format, width) = match layout {
            Layout::Tar => (Format::Shared, usize::MAX),
            Layout::Raw => (Format::Indexed, usize::MAX),
            Layout::Small => (Format::Indexed, 16),
            Layout::Target(mib) => (Format::Companion, tar_width(f.bytes, mib * MIB)?),
        };
        let inventory = pack_bounded(root, dir.path(), f, format, false, width)?;
        let index = serde_json::to_vec(&inventory)?;
        let mut layers = vec![Descriptor::bytes(INDEX, &index)];
        for (i, (_, p)) in inventory.parts.iter().enumerate() {
            let file = dir.path().join(i.to_string());
            let d = Descriptor::file(RECORDS, &file)?;
            ensure!(d.size == p.bytes && digest(&file)? == p.digest);
            layers.push(d);
        }
        Ok(Self {
            dir,
            inventory,
            index,
            layers,
        })
    }
    fn body(&self, i: usize) -> Result<Body> {
        if i == 0 {
            return Ok(Body::from(self.index.clone()));
        }
        Ok(Body::from(File::open(
            self.dir.path().join((i - 1).to_string()),
        )?))
    }
    fn bytes(&self) -> u64 {
        self.layers.iter().map(|d| d.size).sum()
    }
}

fn publish_one(
    origin: &mut Origin,
    prefix: &str,
    i: usize,
    version: &str,
    suite: Option<&Suite>,
) -> Result<Entry> {
    let name = format!("eval-{i:03}");
    let repo = format!("{prefix}/{name}");
    let payload = scorer(i);
    let mut layers = vec![Descriptor::bytes(SCORER, &payload)];
    if let Some(s) = suite {
        layers.extend_from_slice(&s.layers);
    }
    let m = Manifest::new(layers);
    let manifest = origin.publish(&repo, version, &m, |n| {
        if n == 0 {
            Ok(Body::from(payload.clone()))
        } else {
            suite.context("missing suite")?.body(n - 1)
        }
    })?;
    Ok(Entry {
        name,
        version: version.into(),
        manifest,
        scorer: hash(&payload),
        inventory: suite.map(|s| hash(&s.index)),
    })
}

fn directory(
    origin: &mut Origin,
    prefix: &str,
    root: &Path,
    signer: &Signer,
    entries: &[Entry],
    tag: &str,
) -> Result<Descriptor> {
    let bytes = serde_json::to_vec(entries)?;
    let file = root.join("directory");
    fs::write(&file, &bytes)?;
    let sig = signer.sign(DIRECTORY, &file)?;
    ensure!(authenticate(signer, &bytes, &sig)? == entries);
    let m = Manifest::new(vec![
        Descriptor::bytes(LIST, &bytes),
        Descriptor::bytes(SIG, &sig),
    ]);
    origin.publish(&format!("{prefix}/directory"), tag, &m, |i| {
        Ok(Body::from(if i == 0 { bytes.clone() } else { sig.clone() }))
    })
}

fn discover(
    origin: &mut Origin,
    prefix: &str,
    signer: &Signer,
    pin: &Descriptor,
) -> Result<Vec<Entry>> {
    let repo = format!("{prefix}/directory");
    let m = origin.manifest(&repo, pin)?;
    ensure!(m.layers.len() == 2 && m.layers[0].media_type == LIST && m.layers[1].media_type == SIG);
    let bytes = origin.small(&repo, &m.layers[0])?;
    let sig = origin.small(&repo, &m.layers[1])?;
    authenticate(signer, &bytes, &sig)
}

fn install(origin: &mut Origin, prefix: &str, entry: &Entry) -> Result<Manifest> {
    let repo = format!("{prefix}/{}", entry.name);
    let m = origin.manifest(&repo, &entry.manifest)?;
    let layer = m.layers.first().context("missing scorer")?;
    ensure!(
        layer.media_type == SCORER && hash(&origin.small(&repo, layer)?) == entry.scorer,
        "wrong scorer"
    );
    Ok(m)
}

fn resolve(
    origin: &mut Origin,
    repo: &str,
    entry: &Entry,
    m: &Manifest,
    suite: &Suite,
) -> Result<Release<Descriptor>> {
    ensure!(
        m.layers.get(1..) == Some(suite.layers.as_slice()),
        "wrong layer list"
    );
    let index = origin.small(repo, &m.layers[1])?;
    ensure!(Some(hash(&index)) == entry.inventory, "wrong inventory");
    let inventory: Inventory = serde_json::from_slice(&index)?;
    ensure!(inventory == suite.inventory, "inventory changed");
    Ok(Release {
        inventory,
        objects: m.layers[2..].to_vec(),
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    Tar,
    Raw,
    Small,
    Target(usize),
}

/// Each fixture group contains uniform-size media. Close at the first
/// complete member reaching the target, reserving both terminal tar blocks.
fn tar_width(bytes: usize, target: usize) -> Result<usize> {
    const CAP: usize = 256 * MIB;
    ensure!((1..=CAP - 1536).contains(&bytes) && (1..=CAP).contains(&target));
    let framed = 512 + bytes.next_multiple_of(512);
    Ok(target
        .saturating_sub(1024)
        .div_ceil(framed)
        .max(1)
        .min((CAP - 1024) / framed))
}

struct Trial<'a> {
    prefix: String,
    root: &'a Path,
    signer: &'a Signer,
    origin: &'a mut Origin,
}
impl Trial<'_> {
    fn measure(&mut self, layout: Layout, shared: bool, size: usize) -> Result<Value> {
        let source = tempfile::tempdir_in(self.root)?;
        let root = source.path();
        let prefix = &self.prefix;
        let repo = format!("{prefix}/eval-000");
        let mut f = Fixture::new(COUNT, size, 1, false);
        f.write(root, false)?;
        fs::create_dir(root.join("rows"))?;
        if shared {
            for i in 100..COUNT {
                if i % 100 >= 50 {
                    fs::copy(root.join(path(i % 100)), root.join(path(i)))?;
                    f.digests[i] = f.digests[i % 100].clone();
                }
            }
        }
        let mut stats = json!({"layout":format!("{layout:?}"),"shared":shared});
        let suite =
            super::super::phase(&mut stats, "prepare", || Suite::prepare(root, &f, layout))?;
        if let Layout::Target(mib) = layout {
            stats["target_mib"] = mib.into();
            stats["asset_bytes"] = size.into();
            stats["inventory_bytes"] = suite.index.len().into();
            stats["largest_volume"] = suite
                .inventory
                .parts
                .iter()
                .map(|(_, p)| p.bytes)
                .max()
                .into();
        }
        stats["suite_bytes"] = suite.bytes().into();
        stats["inventory"] = hash(&suite.index).into();
        stats["volumes"] = suite.inventory.parts.len().into();
        let origin = &mut *self.origin;
        let (initial, pin) = origin.timed(&mut stats, "publish", |o| {
            let entries = (0..COUNT_EVALS)
                .map(|i| publish_one(o, prefix, i, "1.0.0", (i == 0).then_some(&suite)))
                .collect::<Result<Vec<_>>>()?;
            let pin = directory(o, prefix, root, self.signer, &entries, "1.0.0")?;
            Ok((entries, pin))
        })?;
        let entries = origin.timed(&mut stats, "discover", |o| {
            discover(o, prefix, self.signer, &pin)
        })?;
        ensure!(entries == initial);
        stats["manifest_bytes"] = entries[0].manifest.size.into();
        let m = origin.timed(&mut stats, "scorer", |o| install(o, prefix, &entries[0]))?;
        ensure!(stats["scorer"]["io"]["get"] == 2);
        origin.timed(&mut stats, "all_scorers", |o| {
            for entry in &entries {
                install(o, prefix, entry)?;
            }
            Ok(())
        })?;
        let release = origin.timed(&mut stats, "inventory_get", |o| {
            resolve(o, &repo, &entries[0], &m, &suite)
        })?;
        // A no-change build reconciles every tag against the signed directory.
        origin.timed(&mut stats, "unchanged", |o| {
            for (i, entry) in entries.iter().enumerate() {
                ensure!(&publish_one(o, prefix, i, "1.0.0", (i == 0).then_some(&suite))? == entry);
            }
            Ok(())
        })?;
        ensure!(
            stats["unchanged"]["io"]["put"] == 0 && stats["unchanged"]["io"]["head"] == COUNT_EVALS
        );
        let mut caches = vec![];
        for mode in [Mode::Whole, Mode::Ranges] {
            let sample = &mut stats[format!("{mode:?}")];
            let cache = Cache::new(root, mode)?;
            for (key, mask) in [("one", 8), ("two", 10)] {
                let fresh = Cache::new(root, mode)?;
                read(origin, &repo, &fresh, &release, sample, key, mask)?;
                check(&fresh, &release, &f, mask, false)?;
                fresh.dir.close()?;
            }
            read(origin, &repo, &cache, &release, sample, "all", ALL)?;
            check(&cache, &release, &f, ALL, false)?;
            read(origin, &repo, &cache, &release, sample, "replay", ALL)?;
            ensure!(sample["replay"]["io"]["get"] == 0);
            let partial = Cache::new(root, mode)?;
            read(origin, &repo, &partial, &release, sample, "interrupt", ALL)?;
            ensure!(
                fs::read_dir(partial.dir.path())?.count() as u64
                    == sample["interrupt"]["cache"]["members"]
                        .as_u64()
                        .context("partial")?
            );
            read(origin, &repo, &partial, &release, sample, "resume", ALL)?;
            ensure!(
                sample["resume"]["io"]["get"].as_u64().context("resume")? + 1
                    == release.objects.len() as u64
            );
            check(&partial, &release, &f, ALL, false)?;
            partial.dir.close()?;
            caches.push(cache);
        }
        f.edit(root, 1)?;
        let next = super::super::phase(&mut stats, "prepare_edit", || {
            Suite::prepare(root, &f, layout)
        })?;
        stats["edited_inventory"] = hash(&next.index).into();
        let expected = next
            .layers
            .iter()
            .filter(|d| !suite.layers.contains(d))
            .map(|d| d.size)
            .sum::<u64>();
        stats["new_layer_bytes"] = expected.into();
        let mut changed = entries.clone();
        let updated = origin.timed(&mut stats, "update", |o| {
            changed[0] = publish_one(o, prefix, 0, "1.0.1", Some(&next))?;
            directory(o, prefix, root, self.signer, &changed, "1.0.1")
        })?;
        let versions = origin.timed(&mut stats, "resolve_update", |o| {
            discover(o, prefix, self.signer, &updated)
        })?;
        ensure!(versions == changed && versions[1..] == entries[1..] && versions[0] != entries[0]);
        ensure!(
            stats["update"]["io"]["reused"] == suite.bytes() - expected + 65536 + 4,
            "unexpected layer reuse"
        );
        let edit = origin.timed(&mut stats, "edit_metadata", |o| {
            let new_manifest = o.manifest(&repo, &versions[0].manifest)?;
            ensure!(new_manifest.layers.first() == m.layers.first());
            resolve(o, &repo, &versions[0], &new_manifest, &next)
        })?;
        for cache in caches {
            let sample = &mut stats[format!("{:?}", cache.mode)];
            read(origin, &repo, &cache, &edit, sample, "edit", ALL)?;
            check(&cache, &edit, &f, ALL, false)?;
            ensure!(cache.mode != Mode::Ranges || sample["edit"]["io"]["received"] == 4 * size);
            cache.dir.close()?;
        }
        // Re-open the original pin after publishing the update. Conflicting
        // bytes must be rejected before the old tag can be touched.
        ensure!(discover(origin, prefix, self.signer, &pin)? == initial);
        ensure!(
            publish_one(origin, prefix, 0, "1.0.0", Some(&next))
                .is_err_and(|e| e.to_string() == "published identity conflict")
        );
        ensure!(install(origin, prefix, &entries[0])? == m);
        suite.dir.close()?;
        next.dir.close()?;
        source.close()?;
        Ok(stats)
    }
}

fn read(
    origin: &mut Origin,
    repo: &str,
    cache: &Cache,
    release: &Release<Descriptor>,
    sample: &mut Value,
    key: &str,
    mask: u8,
) -> Result<()> {
    let result = origin.timed(sample, key, |o| {
        cache.receive(release, mask, key == "interrupt", |d, range, accept| {
            o.transfer(repo, d, range, accept)
        })
    })?;
    sample[key]["cache"] = result;
    Ok(())
}

fn campaign(port: Option<u16>, root: &Path) -> Result<Value> {
    let signer = Signer::generate()?;
    let tar = port.is_none();
    let mut origin = port.map(Origin::new).transpose()?;
    let layouts = if tar {
        [8, 64, 256].map(Layout::Target)
    } else {
        [Layout::Tar, Layout::Raw, Layout::Small]
    };
    let mut samples: Vec<Value> = vec![];
    for round in 0..=2 {
        for i in 0..6 {
            let pos = if round == 2 { 5 - i } else { i };
            let layout = layouts[pos % 3];
            let shared = pos >= 3;
            if round == 0 && !shared {
                continue;
            }
            eprintln!("OCI round {round} {layout:?} shared={shared}");
            let measure = |origin: &mut Origin| {
                Trial {
                    prefix: format!("fixture/r{round}-{pos}"),
                    root,
                    signer: &signer,
                    origin,
                }
                .measure(
                    layout,
                    shared,
                    if round == 0 {
                        4096
                    } else if tar {
                        3 * MIB
                    } else {
                        MIB / 2
                    },
                )
            };
            // A single large trial can retain over 2 GiB across both versions.
            let mut row = match &mut origin {
                Some(o) => measure(o)?,
                None => registry::run(|port| measure(&mut Origin::new(port)?))?,
            };
            if round == 0 {
                continue;
            }
            if round == 2 {
                for key in [
                    "inventory",
                    "edited_inventory",
                    "suite_bytes",
                    "new_layer_bytes",
                ] {
                    ensure!(row[key] == samples[pos][key], "unstable fixture");
                }
            }
            row["round"] = round.into();
            samples.push(row);
        }
    }
    #[cfg(target_os = "linux")]
    let peak = crate::perf::process::linux_peak_rss_bytes(std::process::id()).context("no RSS")?;
    #[cfg(not(target_os = "linux"))]
    let peak = 0;
    let mut sources = blake3::Hasher::new();
    for file in [
        include_bytes!("oci.rs").as_slice(),
        include_bytes!("oci/client.rs"),
        include_bytes!("oci/registry.rs"),
        include_bytes!("restore.rs"),
        include_bytes!("../selection.rs"),
        include_bytes!("../codec.rs"),
        include_bytes!("../../distribution.rs"),
        include_bytes!("../../fixture.rs"),
        include_bytes!("../../../process.rs"),
        include_bytes!("../../../../evaluator_signing.rs"),
    ] {
        sources.update(file);
    }
    Ok(
        json!({"schema":"evaluator-oci/v1","repository_count":COUNT_EVALS,"image":registry::IMAGE,"benchmark_blake3":sources.finalize().to_hex().to_string(),"peak_rss":peak,"samples":samples}),
    )
}

pub(in crate::perf) fn execute(tar_volumes: bool, layouts: bool, records: bool) -> Result<u8> {
    ensure!(
        cfg!(target_os = "linux") && !cfg!(debug_assertions),
        "use an optimized Linux harness"
    );
    let root = artifact::workspace_root()?;
    let _lease = CampaignLease::acquire(&root)?;
    let output = artifact::create_run_dir(&root, None, "evaluator-oci")?;
    let scratch = tempfile::tempdir_in(&output)?;
    let result = if records {
        registry::run(records::campaign)
    } else if layouts {
        registry::run(|port| layouts::campaign(port, scratch.path()))
    } else if tar_volumes {
        campaign(None, scratch.path())
    } else {
        registry::run(|port| campaign(Some(port), scratch.path()))
    };
    scratch.close()?;
    let report = output.join(if records {
        "evaluator-records.json"
    } else if layouts {
        "evaluator-layouts.json"
    } else {
        "evaluator-oci.json"
    });
    artifact::atomic_json(&report, &result?)?;
    println!(
        "{} {}",
        artifact::digest_file(&report)?,
        report.strip_prefix(root)?.display()
    );
    Ok(crate::perf::EXIT_PASS)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tar_targets_respect_framing_and_stop_before_the_cap() -> Result<()> {
        ensure!(tar_width(3 * MIB, 8 * MIB)? == 3);
        ensure!(tar_width(3 * MIB, 64 * MIB)? == 22);
        ensure!(tar_width(3 * MIB, 256 * MIB)? == 85);
        ensure!(tar_width(512, 2048)? == 1 && tar_width(513, 2560)? == 1);
        ensure!(tar_width(0, MIB).is_err() && tar_width(MIB, 257 * MIB).is_err());
        ensure!(tar_width(256 * MIB - 1535, MIB).is_err());
        Ok(())
    }

    #[test]
    fn signed_directory_rejects_wrong_key_changed_bytes_and_changed_signature() -> Result<()> {
        let root = tempfile::tempdir()?;
        let signer = Signer::generate()?;
        let entries = (0..COUNT_EVALS)
            .map(|i| Entry {
                name: format!("eval-{i:03}"),
                version: "1.0.0".into(),
                manifest: Descriptor::bytes("fixture", b"data"),
                scorer: hash(b"scorer"),
                inventory: None,
            })
            .collect::<Vec<_>>();
        let mut bytes = serde_json::to_vec(&entries)?;
        let file = root.path().join("directory");
        fs::write(&file, &bytes)?;
        let mut sig = signer.sign(DIRECTORY, &file)?;
        ensure!(authenticate(&signer, &bytes, &sig)? == entries);
        ensure!(authenticate(&Signer::generate()?, &bytes, &sig).is_err());
        bytes.push(b' ');
        ensure!(authenticate(&signer, &bytes, &sig).is_err());
        bytes.pop();
        sig[0] ^= 1;
        ensure!(authenticate(&signer, &bytes, &sig).is_err());
        root.close()?;
        Ok(())
    }
}
