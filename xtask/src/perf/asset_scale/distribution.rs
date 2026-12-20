//! Compare fixture distribution formats through real dataset publication.
//! A disposable signer authenticates a small discovery document referencing
//! the exact inventory. Ceph owns protected versions for the campaign lifetime.
//! Corpus generation, full correctness audits and cleanup are outside timings.
mod codec;
pub(super) mod selection;

use std::{
    fs,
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
use aws_lc_rs::signature::{
    ML_DSA_87,
    UnparsedPublicKey,
};
use codec::{
    Layout,
    Part,
    Restore,
    digest,
    encode,
};
use serde_json::{
    Value,
    json,
};
use uuid::Uuid;

use super::{
    fixture::{
        Fixture,
        path,
    },
    measure::Lab,
    oracle::History,
};
use crate::{
    evaluator_signing::Signer,
    perf::{
        artifact,
        storage::{
            self,
            Reader,
        },
    },
};

const MIB: usize = 1 << 20;
const ID: &str = "fixture/distribution:1.0.0";

#[cfg(target_os = "linux")]
fn cpu() -> Result<i128> {
    let mut usage = std::mem::MaybeUninit::uninit();
    // SAFETY: getrusage initializes the supplied structure on success.
    ensure!(unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } == 0);
    // SAFETY: the call above succeeded.
    let u = unsafe { usage.assume_init() };
    Ok(crate::perf::process::timeval_ns(u.ru_utime) + crate::perf::process::timeval_ns(u.ru_stime))
}
#[cfg(not(target_os = "linux"))]
fn cpu() -> Result<i128> {
    anyhow::bail!("Linux only")
}

fn phase<T>(stats: &mut Value, name: &str, work: impl FnOnce() -> Result<T>) -> Result<T> {
    let before = cpu()?;
    let start = Instant::now();
    let result = work()?;
    stats[name] = json!({"seconds":start.elapsed().as_secs_f64(),"cpu_ns":cpu()?-before});
    Ok(result)
}

fn verify(signer: &Signer, signature: &[u8], root: &[u8]) -> Result<()> {
    let payload = format!(
        "vigilo/evaluator-publication/v2\n{ID}\n{}\n",
        blake3::hash(root).to_hex()
    );
    UnparsedPublicKey::new(&ML_DSA_87, &signer.public_der)
        .verify(payload.as_bytes(), signature)
        .map_err(|_| anyhow::anyhow!("discovery signature mismatch"))
}

fn audit(source: &Path, restored: &Path, f: &Fixture) -> Result<()> {
    ensure!(
        digest(&source.join("cases.jsonl"))? == digest(&restored.join("cases.jsonl"))?,
        "changed JSONL"
    );
    for (i, want) in f.digests.iter().enumerate() {
        ensure!(digest(&restored.join(path(i)))? == *want, "wrong asset {i}");
    }
    Ok(())
}

struct Campaign<'a> {
    root: &'a Path,
    reader: Reader,
    signer: Signer,
    lab: Lab<'a>,
}
impl Campaign<'_> {
    fn sample(&mut self, f: &mut Fixture, layout: Layout, cap: usize) -> Result<Value> {
        let source = tempfile::tempdir_in(self.root)?;
        let output = tempfile::tempdir_in(self.root)?;
        let incoming = tempfile::tempdir_in(self.root)?;
        let stage = tempfile::tempdir_in(self.root)?;
        let dest = stage.path();
        f.id = Uuid::now_v7();
        f.write(source.path(), false)?;
        fs::write(
            dest.join("System.toml"),
            "[stack]\ntls_minimum='classical12'\n",
        )?;
        let bytes = source.path().join("cases.jsonl").metadata()?.len()
            + (f.bytes * f.digests.len()) as u64;
        let mut stats = json!({"layout":layout,"cap_mib":cap,"source_bytes":bytes});
        let index = output.path().join("index");
        let root = output.path().join("root");
        let part = |i: usize| output.path().join(i.to_string());
        let (parts, root_bytes, index_bytes) = phase(&mut stats, "package", || {
            let parts = encode(source.path(), output.path(), f, layout, cap * MIB)?;
            let index_bytes = serde_json::to_vec(&parts)?;
            ensure!(index_bytes.len() <= 8 * MIB, "fixture inventory overflow");
            fs::write(&index, &index_bytes)?;
            let root_bytes = serde_json::to_vec(
                &json!({"layout":layout,"collection":"all","cases":f.count(),"index_bytes":index_bytes.len(),"index_blake3":blake3::hash(&index_bytes).to_hex().to_string()}),
            )?;
            fs::write(&root, &root_bytes)?;
            Ok((parts, root_bytes, index_bytes))
        })?;
        let signature = phase(&mut stats, "sign", || self.signer.sign(ID, &root))?;
        let volumes = parts.len();
        let retained = parts.iter().map(|p| p.bytes).sum::<u64>()
            + (root_bytes.len() + index_bytes.len()) as u64;
        let (receipts, inventory, summary) = phase(&mut stats, "upload", || {
            let receipts = parts
                .iter()
                .enumerate()
                .map(|(i, p)| self.reader.publish_volume(&part(i), p.bytes, &p.digest))
                .collect::<Result<Vec<_>>>()?;
            let publish = |file: &Path, data: &[u8]| {
                self.reader
                    .publish_volume(file, data.len() as u64, &blake3::hash(data).to_hex())
            };
            Ok((
                receipts,
                publish(&index, &index_bytes)?,
                publish(&root, &root_bytes)?,
            ))
        })?;
        phase(&mut stats, "verify", || {
            for r in receipts.iter().chain([&inventory, &summary]) {
                self.reader.fetch_volume(r, None)?;
            }
            Ok(())
        })?;
        let local = incoming.path().join("root");
        let installed = phase(&mut stats, "install", || {
            self.reader.fetch_volume(&summary, Some(&local))?;
            let installed = fs::read(&local)?;
            verify(&self.signer, &signature, &installed)?;
            Ok(installed)
        })?;
        let info: Value = phase(&mut stats, "discover", || {
            Ok(serde_json::from_slice(&installed)?)
        })?;
        ensure!(
            info["cases"] == f.count()
                && info["collection"] == "all"
                && info["layout"] == json!(layout)
        );
        let start = Instant::now();
        let (first, scratch) = phase(&mut stats, "restore", || {
            let index = incoming.path().join("index");
            self.reader.fetch_volume(&inventory, Some(&index))?;
            ensure!(
                info["index_blake3"] == digest(&index)?
                    && info["index_bytes"] == index.metadata()?.len()
            );
            let pinned: Vec<Part> =
                serde_json::from_reader(std::io::BufReader::new(fs::File::open(&index)?))?;
            ensure!(pinned == parts, "inventory mismatch");
            let mut restore = Restore::new(dest, f)?;
            let mut peak = 0;
            for (p, r) in pinned.iter().zip(&receipts) {
                let file = incoming.path().join("part");
                self.reader.fetch_volume(r, Some(&file))?;
                restore.read(&file, p, layout)?;
                peak = peak.max(p.bytes);
                fs::remove_file(file)?;
            }
            let first = restore
                .first
                .context("empty fixture")?
                .duration_since(start)
                .as_secs_f64();
            restore.finish()?;
            Ok((first, peak))
        })?;
        // Logical staging upper bound, excluding the publisher's copy and
        // the later CLI spool. Only one downloaded volume is kept at a time.
        stats["restore_scratch_bound"] =
            (bytes + scratch + (root_bytes.len() + index_bytes.len()) as u64).into();
        stats["first_page_seconds"] = first.into();
        stats["largest_part"] = scratch.into();
        stats["volumes"] = volumes.into();
        stats["inventory_bytes"] = index_bytes.len().into();
        stats["inventory_blake3"] = info["index_blake3"].clone();
        stats["retained_bytes"] = retained.into();
        stats["install_bytes"] = root_bytes.len().into();
        stats["puts"] = (volumes + 2).into();
        stats["gets"] = (2 * (volumes + 2)).into();
        #[cfg(target_os = "linux")]
        {
            stats["campaign_peak_rss"] = json!(crate::perf::process::linux_peak_rss_bytes(
                std::process::id()
            ));
        }
        audit(source.path(), dest, f)?;
        output.close()?;
        incoming.close()?;
        source.close()?;
        stats["import"] = self
            .lab
            .sample(dest, f, &mut History::default(), "distribution")?;
        stage.close()?;
        Ok(stats)
    }
}

pub(super) fn execute(binary: PathBuf, binary_digest: String) -> Result<u8> {
    storage::asset_campaign(
        "evaluator-distribution",
        &[
            include_bytes!("../asset_scale.rs"),
            include_bytes!("distribution.rs"),
            include_bytes!("distribution/codec.rs"),
            include_bytes!("../storage/distribution.rs"),
            include_bytes!("fixture.rs"),
            include_bytes!("measure.rs"),
            include_bytes!("oracle.rs"),
            include_bytes!("../process.rs"),
            include_bytes!("../../evaluator_signing.rs"),
            include_bytes!("../../../../infra/performance/asset-scale.yml"),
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
            let layouts = [
                Layout::GzipTar,
                Layout::PlainTar,
                Layout::Indexed,
                Layout::IndexedTextGzip,
            ];
            for layout in layouts {
                campaign.sample(&mut Fixture::new(102, 32768, 1, false), layout, 1)?;
            }
            let mut text = Fixture::new(8192, 1024, 1, true);
            text.prompt =
                "Summarize these observations and explain their implications. ".repeat(140);
            for (name, mut f, caps, layouts) in [
                ("text", text, &[64][..], &layouts[..]),
                (
                    "tiny",
                    Fixture::new(4096, 4096, 1, false),
                    &[64],
                    &layouts[..3],
                ),
                (
                    "media",
                    Fixture::new(544, 2 * MIB, 1, false),
                    &[64, 256, 1024],
                    &layouts[..3],
                ),
            ] {
                for round in 0..2 {
                    for n in 0..caps.len() * layouts.len() {
                        let pos = if round == 0 {
                            n
                        } else {
                            caps.len() * layouts.len() - 1 - n
                        };
                        let cap = caps[pos / layouts.len()];
                        let layout = layouts[pos % layouts.len()];
                        eprintln!("Verifying {name} {layout:?} {cap} MiB round {}", round + 1);
                        let mut sample = campaign.sample(&mut f, layout, cap)?;
                        sample["fixture"] = name.into();
                        sample["round"] = (round + 1).into();
                        if round == 1 {
                            let other = samples
                                .iter()
                                .find(|s| {
                                    s["fixture"] == name
                                        && s["cap_mib"] == cap
                                        && s["layout"] == json!(layout)
                                })
                                .context("missing first round")?;
                            ensure!(
                                other["inventory_blake3"] == sample["inventory_blake3"],
                                "non-deterministic distribution"
                            );
                        }
                        samples.push(sample);
                    }
                }
            }
            drop(campaign);
            scratch.close()?;
            ensure!(
                binary_digest == artifact::digest_file(&binary)?,
                "binary changed during campaign"
            );
            Ok(
                json!({"schema":"evaluator-distribution/v1","binary_blake3":binary_digest,"samples":samples}),
            )
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn restores_exact_order_and_bytes_across_volume_boundaries() -> Result<()> {
        let source = tempfile::tempdir()?;
        let mut f = Fixture::new(205, 1024, 1, false);
        f.write(source.path(), false)?;
        for layout in [
            Layout::GzipTar,
            Layout::PlainTar,
            Layout::Indexed,
            Layout::IndexedTextGzip,
        ] {
            let dir = tempfile::tempdir()?;
            let parts = encode(source.path(), dir.path(), &f, layout, 32 << 10)?;
            ensure!(parts.len() > 1);
            let output = tempfile::tempdir()?;
            let mut restore = Restore::new(output.path(), &f)?;
            for (i, p) in parts.iter().enumerate() {
                restore.read(&dir.path().join(i.to_string()), p, layout)?;
            }
            restore.finish()?;
            audit(source.path(), output.path(), &f)?;
            let missing = tempfile::tempdir()?;
            let mut restore = Restore::new(missing.path(), &f)?;
            assert!(
                restore
                    .read(&dir.path().join("1"), &parts[1], layout)
                    .is_err()
            );
            assert!(restore.finish().is_err());
        }
        Ok(())
    }
    #[test]
    fn rejects_corrupted_members_wrong_offsets_and_changed_signed_root() -> Result<()> {
        let source = tempfile::tempdir()?;
        let dir = tempfile::tempdir()?;
        let mut f = Fixture::new(2, 1024, 1, false);
        f.write(source.path(), false)?;
        assert!(encode(source.path(), dir.path(), &f, Layout::Indexed, 1).is_err());
        let data = tempfile::tempdir()?;
        let mut index = serde_json::to_value(encode(
            source.path(),
            data.path(),
            &f,
            Layout::Indexed,
            MIB,
        )?)?;
        let file = data.path().join("0");
        for change in ["range", "digest", "truncated"] {
            let out = tempfile::tempdir()?;
            let mut part = index[0].clone();
            match change {
                "range" => part["members"][0]["range"][0] = 1.into(),
                "digest" => part["members"][0]["digest"] = "0".repeat(64).into(),
                _ => fs::OpenOptions::new().write(true).open(&file)?.set_len(8)?,
            }
            assert!(
                Restore::new(out.path(), &f)?
                    .read(&file, &serde_json::from_value(part)?, Layout::Indexed)
                    .is_err()
            );
        }
        let signer = Signer::generate()?;
        let root = dir.path().join("root");
        fs::write(&root, serde_json::to_vec(&index)?)?;
        let sig = signer.sign(ID, &root)?;
        verify(&signer, &sig, &fs::read(root)?)?;
        index[0]["bytes"] = 0.into();
        assert!(verify(&signer, &sig, &serde_json::to_vec(&index)?).is_err());
        Ok(())
    }
}
