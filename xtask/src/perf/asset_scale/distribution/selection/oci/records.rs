//! Loopback transport costs of the signed release corpus. Exact frozen bytes
//! are the oracle, including the detached proofs and both OCI manifests.
//! The larger directories use synthetic neighbours around the same real
//! release. This measures lookup and incremental writes, not installation.

mod scale;

use base64::{
    Engine as _,
    engine::general_purpose::{
        STANDARD,
        URL_SAFE_NO_PAD,
    },
};

use super::*;

const JSON: &str = "application/json";
const JWS: &str = "application/jose+json";

fn fixture(name: &str) -> Result<Vec<u8>> {
    Ok(fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../vigilo/fixtures/examples/evaluator-distribution")
            .join(name),
    )?)
}
fn decode(b: &[u8]) -> Result<Value> {
    Ok(serde_json::from_slice(b)?)
}
fn canonical(mut v: Value) -> Result<Vec<u8>> {
    v.sort_all_objects();
    Ok(serde_json::to_vec(&v)?)
}
fn pin(b: &[u8]) -> Value {
    json!({"bytes":b.len(),"blake3":hash(b)})
}
fn address(d: &Descriptor) -> Value {
    json!({"bytes":d.size,"digest":d.digest})
}
fn text(v: &Value) -> Result<&str> {
    v.as_str().context("expected string")
}
fn layer(typ: &str, b: &[u8]) -> Descriptor {
    Descriptor::bytes(typ, b)
}

fn publish(o: &mut Origin, repo: &str, tag: &str, parts: &[(&str, &[u8])]) -> Result<Descriptor> {
    let m = Manifest::frozen(parts.iter().map(|(t, b)| layer(t, b)).collect());
    o.publish(repo, tag, &m, |i| Ok(Body::from(parts[i].1.to_vec())))
}

fn header(kind: &str) -> Result<String> {
    Ok(URL_SAFE_NO_PAD.encode(canonical(
        json!({"alg":"ML-DSA-87","typ":format!("vigilo-evaluator-{kind}+json")}),
    )?))
}

struct Proof {
    body: Vec<u8>,
    signature: Vec<u8>,
    key: Vec<u8>,
    kind: &'static str,
}
impl Proof {
    fn load(v: &Value, name: &str, key: usize, kind: &'static str) -> Result<Self> {
        let k = &v["keys"][key];
        let key = STANDARD.decode(text(&k["der"])?)?;
        ensure!(hash(&key) == k["signer_id"]);
        let p = Self {
            body: fixture(&format!("{name}.json"))?,
            signature: fixture(&format!("{name}.jws"))?,
            key,
            kind,
        };
        p.verify(&p.body, &p.signature)?;
        Ok(p)
    }
    fn verify(&self, body: &[u8], sig: &[u8]) -> Result<Value> {
        ensure!(
            body.len()
                <= if self.kind == "directory-v1" {
                    MIB
                } else {
                    4 * MIB
                }
                && sig.len() <= 8192
        );
        let j = decode(sig)?;
        let protected = header(self.kind)?;
        ensure!(j["protected"] == protected && j.as_object().is_some_and(|m| m.len() == 2));
        let message = format!("{protected}.{}", URL_SAFE_NO_PAD.encode(body));
        let signature = URL_SAFE_NO_PAD.decode(text(&j["signature"])?)?;
        ensure!(
            UnparsedPublicKey::new(&ML_DSA_87, &self.key)
                .verify(message.as_bytes(), &signature)
                .is_ok(),
            "invalid fixture signature"
        );
        ensure!(
            body == self.body && sig == self.signature,
            "unexpected proof bytes"
        );
        decode(body)
    }
    fn publish(&self, o: &mut Origin, repo: &str) -> Result<Descriptor> {
        publish(
            o,
            repo,
            &hash(&self.body),
            &[(JSON, &self.body), (JWS, &self.signature)],
        )
    }
    fn check(&self, d: &Descriptor, expected: &Value) -> Result<()> {
        ensure!(
            expected["body"] == pin(&self.body)
                && expected["signature"] == pin(&self.signature)
                && expected["manifest"] == address(d)
                && expected["signer_id"] == hash(&self.key)
        );
        Ok(())
    }
    fn fetch(&self, o: &mut Origin, repo: &str, d: &Descriptor) -> Result<Value> {
        let m = o.manifest(repo, d)?;
        ensure!(m.layers.len() == 2);
        let b = o.small(repo, &m.layers[0])?;
        let s = o.small(repo, &m.layers[1])?;
        self.verify(&b, &s)
    }
}

fn store_page(o: &mut Origin, repo: &str, page: &[u8]) -> Result<()> {
    publish(o, repo, &format!("page-{}", hash(page)), &[(JSON, page)])?;
    Ok(())
}
fn get_page(
    o: &mut Origin,
    repo: &str,
    expected: &Value,
    locator: Option<&Descriptor>,
) -> Result<Value> {
    let d = match locator {
        Some(d) => d.clone(),
        None => o.locate_page(repo, text(&expected["blake3"])?)?,
    };
    ensure!(d.media_type == JSON && expected["bytes"] == d.size && d.size <= 4 * 1024 * 1024);
    let mut bytes = Vec::new();
    o.transfer(repo, &d, None, &mut |chunk| {
        bytes.extend_from_slice(chunk);
        Ok(())
    })?;
    ensure!(pin(&bytes) == *expected, "wrong page");
    decode(&bytes)
}

struct ReleaseProof {
    name: &'static str,
    page: Vec<u8>,
    proof: Proof,
    archive: Vec<u8>,
    groups: Vec<Vec<u8>>,
}
impl ReleaseProof {
    fn load(v: &Value, historical: bool) -> Result<Self> {
        let (name, proof, archive) = if historical {
            (
                "sample",
                Proof::load(v, "historical", 0, "catalog-v3")?,
                &v["historical_archive"],
            )
        } else {
            (
                "sentiment-basic-en",
                Proof::load(v, "record", 0, "record-v1")?,
                &v["files"]["package.tar.gz"],
            )
        };
        let archive = STANDARD.decode(text(archive)?)?;
        let page = fixture(&format!("{name}.json"))?;
        let row = &decode(&page)?["versions"][0];
        let record = decode(&proof.body)?;
        ensure!(row["archive"] == pin(&archive) && row["authority"] == proof.kind);
        let mut groups = vec![];
        if historical {
            let e = &record["evaluators"][0];
            ensure!(
                e["name"] == name
                    && e["version"] == row["version"]
                    && e["archive_blake3"] == hash(&archive)
                    && e["size_bytes"] == archive.len()
            );
        } else {
            ensure!(
                record["evaluator_ref"] == format!("vigilo/{name}:{}", text(&row["version"])?)
                    && record["archive"] == row["archive"]
                    && record["publication_id"] == row["publication_id"]
                    && record["wit"] == row["wit"]
            );
            groups = companion_pages(v, &record)?;
        }
        Ok(Self {
            name,
            page,
            proof,
            archive,
            groups,
        })
    }
    fn payload(&self, o: &mut Origin, repo: &str) -> Result<Descriptor> {
        let mut layers = vec![("application/gzip", self.archive.as_slice())];
        layers.extend(self.groups.iter().map(|g| (JSON, g.as_slice())));
        let d = publish(o, repo, "payload", &layers)?;
        let expected = if self.groups.is_empty() {
            decode(&self.page)?["versions"][0]["payload"].clone()
        } else {
            decode(&self.proof.body)?["payload"].clone()
        };
        ensure!(address(&d) == expected);
        Ok(d)
    }
}

/// Reconstruct the two canonical pages using the frozen suite's inventory
/// and its one independently verified UUID + task ordinal.
fn companion_pages(v: &Value, r: &Value) -> Result<Vec<Vec<u8>>> {
    let files = &v["files"];
    let inventory = STANDARD.decode(text(&files["package.tar.gz.cases/inventory.jsonl"])?)?;
    let mut members = vec![pin(&inventory)];
    for volume in decode(inventory.split(|b| *b == b'\n').nth(1).context("volumes")?)?
        .as_array()
        .context("volumes")?
    {
        let suffix = if volume["kind"] == "jsonl" {
            "tar.gz"
        } else {
            "tar"
        };
        let path = format!(
            "package.tar.gz.cases/volumes/{}.{suffix}",
            text(&volume["blake3"])?
        );
        let bytes = STANDARD.decode(text(&files[path])?)?;
        ensure!(volume["blake3"] == hash(&bytes) && volume["bytes"] == bytes.len());
        members.push(pin(&bytes));
    }
    let mut index = uuid::Uuid::parse_str("fc77d3bc-a97a-8d17-a48a-14d4bd126f39")?
        .as_bytes()
        .to_vec();
    index.push(0);
    let groups = [("objects", members), ("index", vec![pin(&index)])];
    groups.into_iter().enumerate().map(|(i,(kind,members))|{
        let bytes=canonical(json!({"format":"vigilo/evaluator-descriptors/v1","kind":kind,"first":0,"members":members}))?;
        ensure!(pin(&bytes)==r["cases"]["groups"][i]["page"]);
        Ok(bytes)
    }).collect()
}

fn trial(o: &mut Origin, v: &Value, round: usize, old: bool) -> Result<Value> {
    let release = ReleaseProof::load(v, old)?;
    let name = release.name;
    let dir = format!("r{round}/{name}/dir");
    let repo = format!("r{round}/{name}/payload");
    let mut s = json!({"name":name,"round":round});
    let root = Proof::load(v, "current", 1, "directory-v1")?;
    let row = &decode(&release.page)?["versions"][0];
    let payload = o.timed(&mut s, "publish_payload", |o| release.payload(o, &repo))?;
    let version = o.timed(&mut s, "publish_proof", |o| release.proof.publish(o, &repo))?;
    release.proof.check(&version, &row["proof"])?;
    store_page(
        o,
        &dir,
        &fixture(if old {
            "sentiment-basic-en.json"
        } else {
            "sample.json"
        })?,
    )?;
    let head = o.timed(&mut s, "publish_directory", |o| {
        store_page(o, &dir, &release.page)?;
        root.publish(o, &dir)
    })?;
    root.check(&head, &v["directories"]["current"])?;
    let selector = URL_SAFE_NO_PAD.decode(
        text(&v["directories"]["current"]["pin"])?
            .strip_prefix("v1.")
            .context("selector")?,
    )?;
    ensure!(
        selector.len() == 64
            && head.digest == format!("sha256:{}", crate::evaluator_signing::hex(&selector[..32]))
            && &selector[32..] == blake3::hash(&root.body).as_bytes()
    );
    let locator = layer(JSON, &release.page);
    let lookup = |o: &mut Origin, cached: bool| -> Result<()> {
        let body = root.fetch(o, &dir, &head)?;
        let summary = body["names"]
            .as_array()
            .context("names")?
            .iter()
            .find(|n| n["name"] == name)
            .context("name")?;
        let history = get_page(
            o,
            &dir,
            &summary["history"][0]["page"],
            cached.then_some(&locator),
        )?;
        ensure!(history["name"] == name && history["versions"][0] == *row);
        release
            .proof
            .check(&version, &history["versions"][0]["proof"])?;
        let proof = release.proof.fetch(o, &repo, &version)?;
        ensure!(
            proof["format"]
                == if old {
                    "vigilo/core-evaluators/v3"
                } else {
                    "vigilo/evaluator-record/v1"
                }
        );
        Ok(())
    };
    let mut order = [false, true];
    if round % 4 >= 2 {
        order.reverse();
    }
    for cached in order {
        let label = if cached { "known_locator" } else { "cold" };
        o.timed(&mut s, label, |o| lookup(o, cached))?;
        ensure!(s[label]["io"]["get"] == if cached { 7 } else { 8 });
    }
    o.timed(&mut s, "proof", |o| {
        release.proof.check(&version, &row["proof"])?;
        release.proof.fetch(o, &repo, &version)
    })?;
    o.timed(&mut s, "directory", |o| root.fetch(o, &dir, &head))?;
    ensure!(s["proof"]["io"]["get"] == 3 && s["directory"]["io"]["get"] == 3);
    o.timed(&mut s, "archive", |o| {
        let m = o.manifest(&repo, &payload)?;
        ensure!(o.small(&repo, &m.layers[0])? == release.archive);
        Ok(())
    })?;
    ensure!(s["archive"]["io"]["get"] == 2);
    o.timed(&mut s, "replay", |_| {
        let b = root.verify(&root.body, &root.signature)?;
        ensure!(pin(&release.page) == b["names"][usize::from(!old)]["history"][0]["page"]);
        ensure!(decode(&release.page)?["versions"][0] == *row);
        release.proof.check(&version, &row["proof"])?;
        release
            .proof
            .verify(&release.proof.body, &release.proof.signature)?;
        Ok(())
    })?;
    o.timed(&mut s, "retry", |o| {
        ensure!(
            release.payload(o, &repo)? == payload && release.proof.publish(o, &repo)? == version
        );
        store_page(o, &dir, &release.page)?;
        ensure!(root.publish(o, &dir)? == head);
        Ok(())
    })?;
    ensure!(
        s["retry"]["io"]["head"] == 4
            && s["retry"]["io"]["put"] == 0
            && s["retry"]["io"]["post"] == 0
    );
    let next = Proof::load(v, "third", 1, "directory-v1")?;
    let d = next.publish(o, &dir)?;
    next.check(&d, &v["directories"]["third"])?;
    ensure!(next.fetch(o, &dir, &d)?["previous"] == hash(&root.body));
    o.timed(&mut s, "old_pin", |o| lookup(o, false))?;
    ensure!(s["old_pin"]["io"] == s["cold"]["io"]);
    Ok(s)
}

pub(super) fn campaign(port: u16) -> Result<Value> {
    let mut o = Origin::new(port)?;
    let v = decode(&fixture("vectors.json")?)?;
    let mut samples = vec![];
    let mut updates = vec![];
    for round in 0usize..=8 {
        for old in [round.is_multiple_of(2), !round.is_multiple_of(2)] {
            let sample = trial(&mut o, &v, round, old)?;
            if round > 0 {
                samples.push(sample);
            }
        }
        let mut cases = ["spill", "split", "history"];
        if round % 2 == 1 {
            cases.reverse();
        }
        for case in cases {
            let sample = scale::trial(&mut o, &v, round, case)?;
            if round > 0 {
                updates.push(sample);
            }
        }
    }
    for rows in [&samples, &updates] {
        for sample in rows {
            let first = rows
                .iter()
                .find(|x| x["name"] == sample["name"])
                .context("missing control")?;
            for (label, value) in first.as_object().context("sample")? {
                ensure!(
                    sample[label]["io"] == value["io"],
                    "unstable request counts: {label}"
                );
            }
        }
    }
    let mut sources = blake3::Hasher::new();
    for b in [
        include_bytes!("records.rs").as_slice(),
        include_bytes!("records/scale.rs"),
        include_bytes!("client.rs"),
        include_bytes!("registry.rs"),
        include_bytes!("../oci.rs"),
    ] {
        sources.update(b);
    }
    Ok(
        json!({"schema":"evaluator-records/v1","image":registry::IMAGE,"benchmark_blake3":sources.finalize().to_string(),"vectors_blake3":hash(&fixture("vectors.json")?),"samples":samples,"updates":updates}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frozen_vectors_reject_substituted_keys_wrong_purposes_and_modified_pages() -> Result<()> {
        let v = decode(&fixture("vectors.json")?)?;
        for old in [false, true] {
            let release = ReleaseProof::load(&v, old)?;
            let row = &decode(&release.page)?["versions"][0];
            let p = release.proof;
            let d = Manifest::frozen(vec![layer(JSON, &p.body), layer(JWS, &p.signature)])
                .descriptor()?;
            p.check(&d, &row["proof"])?;
            ensure!(p.verify(&p.body[1..], &p.signature).is_err());
            ensure!(p.verify(&p.body, &p.signature[1..]).is_err());
            let mut bad = row["proof"].clone();
            bad["body"]["bytes"] = 0.into();
            ensure!(p.check(&d, &bad).is_err());
        }
        ensure!(Proof::load(&v, "record", 1, "record-v1").is_err());
        ensure!(Proof::load(&v, "current", 1, "record-v1").is_err());
        let mut record = decode(&fixture("record.json")?)?;
        record["cases"]["groups"][0]["page"]["bytes"] = 0.into();
        ensure!(companion_pages(&v, &record).is_err());
        Ok(())
    }
}
