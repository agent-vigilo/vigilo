//! Count logical OCI reads against the local publisher's frozen mirror.
//! One locator resolves one manifest GET. Blob reads are separate. This
//! fixture has no registry, implicit cache, filesystem adapter or retry loop.

#[path = "offline.rs"]
mod offline;
use std::collections::HashMap;

use anyhow::{
    Context,
    ensure,
};
#[cfg(feature = "evaluator-abi-fixtures")]
pub(in crate::core_evaluators) use offline::{
    catalog_install,
    native_install,
};

use super::*;
use crate::core_evaluators::record::oci;

const DIRECTORY: &str = "directory";
const JSON: &str = "application/json";
const BINARY: &str = "application/octet-stream";

fn repository(name: &str) -> String {
    format!("evaluator-{}", blake3::hash(name.as_bytes()))
}

struct Mirror {
    files: HashMap<String, Vec<u8>>,
    reads: Vec<String>,
}

impl Mirror {
    fn load() -> Result<Self> {
        let v = vectors();
        let mut files = HashMap::new();
        for (path, value) in read(&file("mirror.json")).as_object().unwrap() {
            let bytes = match value.as_str() {
                Some(s) if path.contains("/locators/") => s.as_bytes().to_vec(),
                Some("historical_archive") => {
                    STANDARD.decode(v["historical_archive"].as_str().unwrap())?
                }
                Some(s) if s.starts_with("package.tar.gz") => {
                    STANDARD.decode(v["files"][s].as_str().unwrap())?
                }
                Some(s) => file(s),
                None if value.get("base64").is_some() => {
                    STANDARD.decode(value["base64"].as_str().unwrap())?
                }
                None => canonical(value.clone()),
            };
            files.insert(path.clone(), bytes);
        }
        Ok(Self {
            files,
            reads: vec![],
        })
    }

    fn get(&mut self, repo: &str, kind: &str, selector: &str) -> Result<Vec<u8>> {
        self.reads.push(format!("{repo}/{kind}/{selector}"));
        let digest = if selector.starts_with("sha256:") {
            selector
        } else {
            ensure!(kind == "manifests");
            std::str::from_utf8(
                self.files
                    .get(&format!("{repo}/locators/{selector}"))
                    .context("missing locator")?,
            )?
        };
        let hex = digest.strip_prefix("sha256:").context("invalid locator")?;
        ensure!(crate::core_evaluators::valid_hash(hex));
        let data = self
            .files
            .get(&format!("{repo}/{kind}/{hex}"))
            .context("missing object")?;
        ensure!(sha(data) == digest, "wrong transport digest");
        Ok(data.clone())
    }

    fn blob(&mut self, repo: &str, layer: &Value) -> Result<Vec<u8>> {
        let bytes = self.get(repo, "blobs", layer["digest"].as_str().context("digest")?)?;
        ensure!(layer["size"] == bytes.len());
        Ok(bytes)
    }

    fn proof(&mut self, repo: &str, selector: &str) -> Result<(Vec<u8>, SignedOfficialManifest)> {
        let bytes = self.get(repo, "manifests", selector)?;
        let layers = layers(&bytes, &[JSON, "application/jose+json"])?;
        let proof = SignedOfficialManifest {
            manifest: self.blob(repo, &layers[0])?,
            signature: self.blob(repo, &layers[1])?,
        };
        oci::proof(&bytes, &proof)?;
        Ok((bytes, proof))
    }

    fn page(&mut self, expected: &Value) -> Result<Vec<u8>> {
        let tag = format!("page-{}", expected["blake3"].as_str().unwrap());
        let m = self.get(DIRECTORY, "manifests", &tag)?;
        let bytes = self.blob(DIRECTORY, &layers(&m, &[JSON])?[0])?;
        ensure!(pin(&bytes) == *expected, "wrong signed page");
        Ok(bytes)
    }

    fn install(&mut self, selector: &str, directory_trust: &Trust, name: &str) -> Result<()> {
        let raw = URL_SAFE_NO_PAD.decode(selector.strip_prefix("v1.").context("pin version")?)?;
        ensure!(raw.len() == 64, "invalid pin length");
        let digest = format!(
            "sha256:{}",
            raw[..32]
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        );
        let (m, proof) = self.proof(DIRECTORY, &digest)?;
        let root = Snapshot::authenticate(directory_trust, proof)?;
        root.check_pin(selector, &m)?;
        let body = read(&root.proof().manifest);
        let page;
        let decoded;
        let (names, entries) = if root.inline().is_empty() {
            page = self.page(&body["pages"][0]["page"])?;
            decoded = root.page(0, &page)?;
            (decoded.as_slice(), read(&page)["names"].clone())
        } else {
            (root.inline(), body["names"].clone())
        };
        let i = entries
            .as_array()
            .unwrap()
            .iter()
            .position(|n| n["name"] == name)
            .context("missing name")?;
        let bytes = self.page(&entries[i]["history"][0]["page"])?;
        let history = names[i].history(0, &bytes)?;
        let row = &read(&bytes)["versions"][0];
        let repo = repository(name);
        let (m, proof) = self.proof(&repo, row["proof"]["manifest"]["digest"].as_str().unwrap())?;
        let original = read(&proof.manifest);
        let trusted = trust();
        let release =
            history.authenticate(&trusted, row["version"].as_str().unwrap(), &m, proof)?;
        assert_eq!(
            self.reads.len(),
            if root.inline().is_empty() { 10 } else { 8 }
        );
        let location = if row["authority"] == "catalog-v3" {
            &row["payload"]
        } else {
            &original["payload"]
        };
        let m = self.get(&repo, "manifests", location["digest"].as_str().unwrap())?;
        let payload = release.payload(&m)?;
        let archive = self.blob(&repo, &read(&m)["layers"][0])?;
        payload.archive(&archive)?;
        let package = crate::evaluator_package::decode(archive.as_slice(), Default::default())?;
        release.verify_package(&package, archive.len() as u64, blake3::hash(&archive))
    }
}

/// Check the exact media sequence before fetching even one layer.
fn layers(bytes: &[u8], types: &[&str]) -> Result<Vec<Value>> {
    ensure!(
        bytes.len() <= 1 << 20 && !types.is_empty() && types.len() <= 256,
        "manifest limit"
    );
    let mut m: Value = serde_json::from_slice(bytes)?;
    let layers = m["layers"].as_array_mut().context("missing layers")?;
    ensure!(
        layers.len() == types.len() && layers.iter().zip(types).all(|(l, t)| l["mediaType"] == *t),
        "wrong manifest purpose"
    );
    Ok(std::mem::take(layers))
}

#[test]
fn pinned_install_reads_only_original_proof_and_scorer() -> Result<()> {
    let v = vectors();
    for (snapshot, name) in [
        ("genesis", "sample"),
        ("current", "sentiment-basic-en"),
        ("third", "sample"),
        ("third", "sentiment-basic-en"),
    ] {
        let mut source = Mirror::load()?;
        source.install(
            v["directories"][snapshot]["pin"].as_str().unwrap(),
            &trust(),
            name,
        )?;
        assert_eq!(source.reads.len(), 10);
        assert!(
            !source
                .reads
                .iter()
                .any(|s| s.ends_with("/current") || s.contains("/group-"))
        );
    }
    Ok(())
}

fn spilled() -> Result<(Mirror, Trust, String)> {
    let mut source = Mirror::load()?;
    // A separately signed branch exercises spill without changing the current head.
    let spill = read(&file("spill.json"));
    let keys = Trust::from_pem(spill["public_key"].as_str().unwrap().as_bytes())?;
    let body = canonical(spill["body"].clone());
    let sig = canonical(spill["signature"].clone());
    let m = manifest(&[(&body, JSON), (&sig, "application/jose+json")]);
    let selector = spill["pin"].as_str().unwrap();
    for (kind, bytes) in [("blobs", body), ("blobs", sig), ("manifests", m)] {
        source
            .files
            .insert(format!("directory/{kind}/{}", &sha(&bytes)[7..]), bytes);
    }
    Ok((source, keys, selector.to_owned()))
}

#[test]
fn spilled_names_cost_one_additional_manifest_and_blob() -> Result<()> {
    let (mut source, keys, selector) = spilled()?;
    source.install(&selector, &keys, "sentiment-basic-en")?;
    assert_eq!(source.reads.len(), 12);
    Ok(())
}

#[test]
fn locator_failures_stop_before_original_proof_or_archive() -> Result<()> {
    let v = vectors();
    let selector = v["directories"]["current"]["pin"].as_str().unwrap();
    let root = read(&file("current.json"));
    let locator = |i: usize| {
        format!(
            "directory/locators/page-{}",
            root["names"][i]["history"][0]["page"]["blake3"]
                .as_str()
                .unwrap()
        )
    };
    for (replacement, reason, count) in [
        (None, "missing locator", 4),
        (Some(locator(1)), "wrong signed page", 5),
        (
            Some("directory/locators/current".into()),
            "wrong manifest purpose",
            4,
        ),
    ] {
        let mut source = Mirror::load()?;
        source.files.remove(&locator(0));
        if let Some(key) = replacement {
            source.files.insert(locator(0), source.files[&key].clone());
        }
        assert_eq!(
            source
                .install(selector, &trust(), "sample")
                .unwrap_err()
                .to_string(),
            reason
        );
        assert_eq!(source.reads.len(), count);
    }
    let mut source = Mirror::load()?;
    let proof = read(&file("sample.json"))["versions"][0]["proof"]["manifest"]["digest"]
        .as_str()
        .unwrap()
        .to_owned();
    source.files.remove(&format!(
        "{}/manifests/{}",
        repository("sample"),
        &proof[7..]
    ));
    assert_eq!(
        source
            .install(selector, &trust(), "sample")
            .unwrap_err()
            .to_string(),
        "missing object"
    );
    assert_eq!(source.reads.len(), 6);
    Ok(())
}

#[test]
fn current_and_predecessors_replay_across_rotation() -> Result<()> {
    let mut source = Mirror::load()?;
    let mut selector = "current".to_owned();
    let mut chain = Vec::new();
    let v = vectors();
    for name in ["third", "current", "genesis"] {
        let (m, p) = source.proof(DIRECTORY, &selector)?;
        let root = Snapshot::authenticate(&trust(), p)?;
        root.check_pin(v["directories"][name]["pin"].as_str().unwrap(), &m)?;
        if let Some(prev) = root.previous() {
            selector = format!("root-{prev}");
        }
        chain.push(root);
    }
    chain.reverse();
    crate::core_evaluators::directory::evaluate(None, &chain, None)?;
    assert_eq!(source.reads.len(), 9);
    Ok(())
}

/// The installed record is already available. A group locator is only a
/// transport hint, so even a replacement with matching sizes needs pin checks.
fn member(source: &mut Mirror, i: usize, offset: usize) -> Result<()> {
    let repo = repository("sentiment-basic-en");
    let p = proof("record");
    let record = read(&p.manifest);
    let verified = VerifiedRecord::authenticate(&trust(), p)?;
    let m = source.get(
        &repo,
        "manifests",
        record["payload"]["digest"].as_str().unwrap(),
    )?;
    let payload = verified.payload(&m)?;
    let page = source.blob(&repo, &read(&m)["layers"][1 + i])?;
    let pins = verified.verify_group(&payload, i, &page)?;
    let group = source.get(
        &repo,
        "manifests",
        &format!("group-{}", blake3::hash(&page)),
    )?;
    let descriptors = layers(&group, &vec![BINARY; pins.len()])?;
    for (pin, layer) in pins.iter().zip(&descriptors) {
        ensure!(layer["size"] == pin.bytes, "wrong member size");
    }
    pins[offset].check(&source.blob(&repo, &descriptors[offset])?)
}

fn substituted_index() -> Result<Mirror> {
    let mut source = Mirror::load()?;
    let repo = repository("sentiment-basic-en");
    let key = format!(
        "{repo}/locators/group-{}",
        read(&file("record.json"))["cases"]["groups"][1]["page"]["blake3"]
            .as_str()
            .unwrap()
    );
    let altered = [0xff; 17];
    let group = manifest(&[(&altered, BINARY)]);
    source.files.insert(key, sha(&group).into_bytes());
    for (kind, data) in [("manifests", group), ("blobs", altered.to_vec())] {
        source
            .files
            .insert(format!("{repo}/{kind}/{}", &sha(&data)[7..]), data);
    }
    Ok(source)
}

#[test]
fn lazy_member_reads_only_its_authenticated_group() -> Result<()> {
    for (group, offset) in [(0, 0), (0, 1), (0, 2), (1, 0)] {
        let mut source = Mirror::load()?;
        member(&mut source, group, offset)?;
        assert_eq!(source.reads.len(), 4);
    }
    let mut source = substituted_index()?;
    assert_eq!(
        member(&mut source, 1, 0).unwrap_err().to_string(),
        "official content pin differs"
    );
    assert_eq!(source.reads.len(), 4);
    Ok(())
}

#[test]
fn every_retained_manifest_and_blob_is_reachable_in_its_repository() -> Result<()> {
    let source = Mirror::load()?;
    let mut remaining: std::collections::HashSet<_> = source.files.keys().cloned().collect();
    for (path, bytes) in &source.files {
        let Some((repo, _)) = path.split_once("/locators/") else {
            continue;
        };
        remaining.remove(path);
        let hex = std::str::from_utf8(bytes)?
            .strip_prefix("sha256:")
            .context("locator digest")?;
        let key = format!("{repo}/manifests/{hex}");
        let manifest = &source.files[&key];
        assert_eq!(sha(manifest).as_bytes(), bytes);
        remaining.remove(&key);
        let value = read(manifest);
        for layer in std::iter::once(&value["config"]).chain(value["layers"].as_array().unwrap()) {
            let digest = layer["digest"].as_str().unwrap();
            let key = format!("{repo}/blobs/{}", &digest[7..]);
            let blob = &source.files[&key];
            assert_eq!(sha(blob), digest);
            assert_eq!(layer["size"], blob.len());
            remaining.remove(&key);
        }
    }
    assert!(remaining.is_empty(), "{remaining:?}");
    Ok(())
}

#[test]
fn payload_and_member_group_have_distinct_layer_budgets() -> Result<()> {
    for n in [162, 163] {
        let mut items = vec![(b"x".as_slice(), JSON); n];
        items[0].1 = "application/gzip";
        let bytes = manifest(&items);
        assert_eq!(
            oci::Payload::parse(&bytes, 1, std::iter::repeat_n(1, n - 1)).is_ok(),
            n == 162
        );
    }
    for n in [256, 257] {
        let bytes = manifest(&vec![(b"x".as_slice(), BINARY); n]);
        assert_eq!(layers(&bytes, &vec![BINARY; n]).is_ok(), n == 256);
    }
    let mut bytes = manifest(&[(b"x", BINARY)]);
    bytes.resize(1 << 20, b' ');
    layers(&bytes, &[BINARY])?;
    bytes.push(b' ');
    assert!(layers(&bytes, &[BINARY]).is_err());
    Ok(())
}
