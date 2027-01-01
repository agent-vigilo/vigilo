//! Frozen, local official proof vectors. Independent signature checks distinguish
//! unsupported evidence from corrupt fixtures. No release keys or network access.

use std::fs;

use anyhow::Result;
use base64::engine::general_purpose::STANDARD;
use serde_json::{
    Value,
    json,
};
use sha2::{
    Digest,
    Sha256,
};

#[path = "checkpoints.rs"]
mod checkpoints;
#[path = "mirror.rs"]
mod mirror;
#[cfg(feature = "evaluator-abi-fixtures")]
pub(in crate::core_evaluators) use mirror::{
    catalog_install,
    native_install,
};
#[path = "verification.rs"]
mod verification;
use super::*;
use crate::core_evaluators::{
    OriginalCatalog,
    OriginalProof,
    SignedOfficialManifest,
    directory::Snapshot,
    record::VerifiedRecord,
};

fn file(name: &str) -> Vec<u8> {
    fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("fixtures/examples/evaluator-distribution")
            .join(name),
    )
    .unwrap()
}

fn read(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

fn vectors() -> Value {
    read(&file("vectors.json"))
}

fn trust_pem() -> String {
    vectors()["keys"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .map(|k| {
            format!(
                "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----\n",
                k["der"].as_str().unwrap()
            )
        })
        .collect::<String>()
}

fn trust() -> Trust {
    Trust::from_pem(trust_pem().as_bytes()).unwrap()
}

fn proof(name: &str) -> SignedOfficialManifest {
    SignedOfficialManifest {
        manifest: file(&format!("{name}.json")),
        signature: file(&format!("{name}.jws")),
    }
}

fn pin(bytes: &[u8]) -> Value {
    json!({"bytes":bytes.len(),"blake3":blake3::hash(bytes).to_string()})
}

fn sha(bytes: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(bytes))
}

fn manifest(layers: &[(&[u8], &str)]) -> Vec<u8> {
    let layer = |b: &[u8], typ: &str| json!({"size":b.len(),"digest":sha(b),"mediaType":typ});
    let layers: Vec<_> = layers.iter().map(|(b, t)| layer(b, t)).collect();
    canonical(
        json!({"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json",
        "config":layer(b"{}","application/vnd.oci.empty.v1+json"),"layers":layers}),
    )
}
fn descriptor(layers: &[(&[u8], &str)]) -> Value {
    let bytes = manifest(layers);
    json!({"bytes":bytes.len(),"digest":sha(&bytes)})
}

fn check_proof(name: &str, typ: &str, key: usize, expected: &Value) -> Result<()> {
    let v = vectors();
    let k = &v["keys"][key];
    let der = STANDARD.decode(k["der"].as_str().unwrap())?;
    let p = proof(name);
    assert_eq!(k["signer_id"], blake3::hash(&der).to_string());
    assert_eq!(expected["signer_id"], k["signer_id"]);
    assert_eq!(expected["body"], pin(&p.manifest));
    assert_eq!(expected["signature"], pin(&p.signature));
    assert_eq!(
        expected["manifest"],
        descriptor(&[
            (&p.manifest, "application/json"),
            (&p.signature, "application/jose+json")
        ])
    );
    let j: Signature<'_> = serde_json::from_slice(&p.signature)?;
    let header = URL_SAFE_NO_PAD.decode(j.protected)?;
    let h: Header<'_> = serde_json::from_slice(&header)?;
    assert_eq!(h.alg, "ML-DSA-87");
    assert_eq!(h.typ, format!("vigilo-evaluator-{typ}+json"));
    let sig = URL_SAFE_NO_PAD.decode(j.signature)?;
    let message = signing_input(j.protected, &p.manifest);
    let public = UnparsedPublicKey::new(&ML_DSA_87, &der);
    assert!(public.verify(message.as_bytes(), &sig).is_ok(), "{name}");
    assert!(public.verify(&message.as_bytes()[1..], &sig).is_err());
    Ok(())
}

#[test]
fn exact_signatures_pages_and_snapshot_pins_survive_key_rotation() -> Result<()> {
    let v = vectors();
    for (name, key) in [("genesis", 0), ("current", 1), ("fork", 1), ("third", 1)] {
        let d = &v["directories"][name];
        check_proof(name, "directory-v1", key, d)?;
        let body = proof(name).manifest;
        let decoded =
            URL_SAFE_NO_PAD.decode(d["pin"].as_str().unwrap().strip_prefix("v1.").unwrap())?;
        assert_eq!(decoded.len(), 64);
        assert_eq!(&decoded[32..], blake3::hash(&body).as_bytes());
        let digest = decoded[..32]
            .iter()
            .map(|x| format!("{x:02x}"))
            .collect::<String>();
        assert_eq!(d["manifest"]["digest"], format!("sha256:{digest}"));
        for summary in read(&body)["names"].as_array().unwrap() {
            let page = file(&format!("{}.json", summary["name"].as_str().unwrap()));
            assert_eq!(summary["history"][0]["page"], pin(&page));
            let history = read(&page);
            let row = &history["versions"][0];
            assert_eq!(history["name"], summary["name"]);
            assert_eq!(row["version"], summary["latest"]);
            let (proof_name, typ) = if summary["name"] == "sample" {
                ("historical", "catalog-v3")
            } else {
                ("record", "record-v1")
            };
            assert_eq!(row["authority"], typ);
            check_proof(proof_name, typ, 0, &row["proof"])?;
        }
    }
    Ok(())
}

fn materialize(dir: &std::path::Path) -> Result<()> {
    for (name, data) in vectors()["files"].as_object().unwrap() {
        assert!(
            std::path::Path::new(name)
                .components()
                .all(|part| matches!(part, std::path::Component::Normal(_)))
        );
        let path = dir.join(name);
        fs::create_dir_all(path.parent().unwrap())?;
        fs::write(path, STANDARD.decode(data.as_str().unwrap())?)?;
    }
    Ok(())
}

#[test]
fn portable_package_reconstructs_both_descriptor_groups_without_oci() -> Result<()> {
    let temp = tempfile::tempdir()?;
    materialize(temp.path())?;
    let path = temp.path().join("package.tar.gz");
    let index = temp.path().join("index");
    let facts = crate::evaluator_companions::verify_with_index(
        &path,
        Default::default(),
        Default::default(),
        Default::default(),
        None,
        Some(&index),
    )?;
    let record = read(&proof("record").manifest);
    let row = read(&file("sentiment-basic-en.json"));
    let row = &row["versions"][0];
    assert_eq!(record["publication_id"], facts["publication_id"]);
    assert_eq!(row["publication_id"], facts["publication_id"]);
    assert_eq!(record["wit"], facts["wit"]);
    assert_eq!(record["artifact"]["blake3"], facts["artifact_blake3"]);
    assert_eq!(record["cases"]["summary"], facts["cases"]);
    let archive = fs::read(&path)?;
    assert_eq!(record["archive"], pin(&archive));
    assert_eq!(row["archive"], pin(&archive));
    let objects: Vec<_> = facts["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| json!({"bytes":m["bytes"],"blake3":m["blake3"]}))
        .collect();
    let mut pages = Vec::new();
    for (i, (kind, members)) in [
        ("objects", objects),
        ("index", vec![pin(&fs::read(index)?)]),
    ]
    .into_iter()
    .enumerate()
    {
        let group = &record["cases"]["groups"][i];
        assert_eq!(group["count"], members.len());
        assert_eq!(group["kind"], kind);
        let page = canonical(
            json!({"format":"vigilo/evaluator-descriptors/v1","kind":kind,"first":0,"members":members}),
        );
        assert_eq!(group["page"], pin(&page));
        pages.push(page);
    }
    assert_eq!(
        record["payload"],
        descriptor(&[
            (&archive, "application/gzip"),
            (&pages[0], "application/json"),
            (&pages[1], "application/json")
        ])
    );
    let release = VerifiedRecord::authenticate(&trust(), proof("record"))?;
    let mut bytes = manifest(&[
        (&archive, "application/gzip"),
        (&pages[0], "application/json"),
        (&pages[1], "application/json"),
    ]);
    let payload = release.payload(&bytes)?;
    payload.archive(&archive)?;
    assert!(payload.archive(&archive[1..]).is_err());
    for (i, page) in pages.iter().enumerate() {
        assert_eq!(
            release.verify_group(&payload, i, page)?.len(),
            read(page)["members"].as_array().unwrap().len()
        );
        assert!(release.verify_group(&payload, i, &pages[1 - i]).is_err());
    }
    bytes.push(b' ');
    assert!(release.payload(&bytes).is_err());
    Ok(())
}

fn canonical(mut value: Value) -> Vec<u8> {
    value.sort_all_objects();
    serde_json::to_vec(&value).unwrap()
}

#[test]
fn historical_archive_preserves_original_signer_and_exact_bytes() -> Result<()> {
    let trust = trust();
    let v = vectors();
    let bytes = STANDARD.decode(v["historical_archive"].as_str().unwrap())?;
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("sample.tar.gz");
    fs::write(&path, &bytes)?;
    let facts = crate::evaluator_companions::verify_local_package(
        &path,
        Default::default(),
        Default::default(),
        Default::default(),
        None,
    )?;
    let history = read(&file("sample.json"));
    let row = &history["versions"][0];
    assert_eq!(facts["publication_id"], row["publication_id"]);
    assert_eq!(row["archive"], pin(&bytes));
    assert_eq!(row["payload"], descriptor(&[(&bytes, "application/gzip")]));
    let digest = row["proof"]["body"]["blake3"].as_str().unwrap();
    let original = |key: usize| {
        OriginalCatalog::from_trust(
            &trust,
            proof("historical"),
            digest,
            v["keys"][key]["signer_id"].as_str().unwrap(),
        )
    };
    assert!(original(1).is_err());
    let verified = original(0)?;
    let archive = blake3::hash(&bytes);
    verified
        .signed
        .verify_archive("vigilo/sample:1.0.0", archive)?;
    assert!(
        verified
            .signed
            .verify_archive("vigilo/sample:1.0.1", archive)
            .is_err()
    );
    assert!(
        verified
            .signed
            .verify_archive("vigilo/sample:1.0.0", blake3::hash(&bytes[1..]))
            .is_err()
    );
    Ok(())
}

#[test]
fn native_release_is_directly_authenticatable_after_rotation() -> Result<()> {
    let p = proof("record");
    let trust = trust();
    let record = VerifiedRecord::authenticate(&trust, p)?;
    assert_eq!(
        record.signer().to_string(),
        vectors()["keys"][0]["signer_id"]
    );
    let original = proof("record");
    assert_eq!(record.proof().manifest, original.manifest);
    assert_eq!(record.proof().signature, original.signature);
    let archive = STANDARD.decode(vectors()["files"]["package.tar.gz"].as_str().unwrap())?;
    let package = crate::evaluator_package::decode(archive.as_slice(), Default::default())?;
    record.verify_package(&package, archive.len() as u64, blake3::hash(&archive))?;
    assert!(
        record
            .verify_package(&package, archive.len() as u64, blake3::hash(&archive[1..]))
            .is_err()
    );
    Ok(())
}

#[test]
fn directory_authenticates_independently_of_original_release() -> Result<()> {
    let snapshot = Snapshot::authenticate(&trust(), proof("current"))?;
    assert_eq!(
        snapshot.signer().to_string(),
        vectors()["keys"][1]["signer_id"]
    );
    assert!(Snapshot::authenticate(&trust(), proof("record")).is_err());
    assert!(VerifiedRecord::authenticate(&trust(), proof("current")).is_err());
    Ok(())
}

/// Build independent signed-release fixtures from the portable writer's
/// verified output. No production descriptor encoder participates.
pub(in crate::core_evaluators) fn suite_record(
    path: &std::path::Path,
    entry: &crate::core_evaluators::Entry,
    package: &crate::evaluator_package::PackageSummary,
) -> Result<Value> {
    Ok(suite_payload(path, entry, package)?.0)
}

fn suite_payload(
    path: &std::path::Path,
    entry: &crate::core_evaluators::Entry,
    package: &crate::evaluator_package::PackageSummary,
) -> Result<(Value, Vec<u8>)> {
    let archive = fs::read(path)?;
    let decoded = crate::evaluator_package::decode(archive.as_slice(), Default::default())?;
    let pins = serde_json::to_value(entry.cases.as_ref().unwrap())?;
    let mut groups = vec![];
    let mut pages = vec![];
    for kind in ["objects", "index"] {
        let members = pins[kind].as_array().unwrap();
        let page = canonical(
            json!({"format":"vigilo/evaluator-descriptors/v1","kind":kind,"first":0,"members":members}),
        );
        groups.push(json!({"kind":kind,"first":0,"count":members.len(),"page":pin(&page)}));
        pages.push(page);
    }
    let envelope = manifest(&[
        (&archive, "application/gzip"),
        (&pages[0], "application/json"),
        (&pages[1], "application/json"),
    ]);
    let payload = json!({"digest":sha(&envelope),"bytes":envelope.len()});
    Ok((
        json!({"format":"vigilo/evaluator-record/v1","evaluator_ref":format!("vigilo/{}:{}",entry.name,entry.version),
    "publication_id":package.publication_id,"source_commit":"a".repeat(40),"wit":package.wit,
    "archive":pin(&archive),"artifact":pin(&decoded.input.wasm),"payload":payload,"documentation":"README.md","license":"evaluators/LICENSE",
    "cases":{"summary":package.cases,"groups":groups}}),
        envelope,
    ))
}

#[test]
fn signed_record_replay_rejects_substituted_claims_and_descriptor_pages() -> Result<()> {
    use crate::{
        core_evaluators::tests::{
            official_suite,
            write_official_transfer,
        },
        operations::evaluators::verify_with,
    };
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("transfer");
    let (catalog, package) = official_suite(temp.path(), &root, b"\0asm\x0d\0\x01\0".to_vec())?;
    let valid = suite_record(
        &root.join("000/package.tar.gz"),
        &catalog.evaluators[0],
        &package,
    )?;
    let (trust, sign) = fixture_for(Purpose::Record);
    let check = |record: Value| -> Result<()> {
        let body = canonical(record);
        let signature = sign(&body);
        let signer = trust
            .verify_for(Purpose::Record, &body, &signature)?
            .to_string();
        let digest =
            write_official_transfer(&root, &catalog, &package, &body, &signature, &signer)?;
        verify_with(
            &root,
            &digest,
            &Default::default(),
            &Default::default(),
            |p, h, k| OriginalProof::from_trust(&trust, p, h, k),
        )?;
        Ok(())
    };
    check(valid.clone())?;
    for (pointer, value, reason) in [
        (
            "/publication_id",
            json!(format!("v1:{}", "0".repeat(64))),
            "verified package differs",
        ),
        ("/artifact/bytes", json!(9), "verified package differs"),
        (
            "/archive/blake3",
            json!("0".repeat(64)),
            "record archive differs",
        ),
        (
            "/cases/groups/0/page/blake3",
            json!("0".repeat(64)),
            "content pin differs",
        ),
        (
            "/cases/groups/1/page/blake3",
            json!("0".repeat(64)),
            "content pin differs",
        ),
    ] {
        let mut altered = valid.clone();
        *altered.pointer_mut(pointer).unwrap() = value;
        let err = check(altered).unwrap_err();
        assert!(format!("{err:#}").contains(reason), "{pointer}: {err:#}");
    }
    fs::write(root.join("000/directory.json"), file("current.json"))?;
    assert!(check(valid).is_err());
    Ok(())
}

#[test]
fn native_offline_transfer_replays_without_a_directory_or_extra_files() -> Result<()> {
    use crate::operations::evaluators::verify_with;
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let dir = root.join("000");
    materialize(&dir)?;
    let p = proof("record");
    let r = read(&p.manifest);
    let signer = &vectors()["keys"][0]["signer_id"];
    let cases = &r["cases"]["summary"];
    let inventory = json!({"format":"vigilo/evaluator-transfer/v1","publications":[{
        "evaluator_ref":r["evaluator_ref"],"publication_id":r["publication_id"],
        "archive_bytes":r["archive"]["bytes"],"archive_blake3":r["archive"]["blake3"],
        "publication_evidence":{"kind":"official","signer_id":signer,"manifest_digest":pin(&p.manifest)["blake3"],"archive_blake3":r["archive"]["blake3"]},
        "cases":{"inventory_bytes":cases["inventory_bytes"],"inventory_blake3":cases["inventory_blake3"],"root_bytes":cases["root_bytes"],"root_blake3":cases["root_blake3"]}
    }]});
    let bytes = serde_json::to_vec(&inventory)?;
    fs::write(root.join("inventory.json"), &bytes)?;
    fs::write(dir.join("manifest.json"), &p.manifest)?;
    fs::write(dir.join("manifest.jws"), &p.signature)?;
    let trust = trust();
    let check = || {
        verify_with(
            root,
            &blake3::hash(&bytes).to_string(),
            &Default::default(),
            &tokio_util::sync::CancellationToken::new(),
            |p, h, k| OriginalProof::from_trust(&trust, p, h, k),
        )
    };
    let result = check()?;
    assert_eq!(result.len(), 1);
    assert_eq!(
        serde_json::to_value(result[0].publication_id)?,
        r["publication_id"]
    );
    assert_eq!(result[0].collection_count, 1);
    fs::write(dir.join("package.tar.gz.cases/inventory.jsonl"), b"changed")?;
    assert!(check().is_err());
    Ok(())
}

#[test]
fn proof_limits_apply_before_parsing_and_directory_cannot_authorize_a_package() {
    let trust = trust();
    let original = |p: SignedOfficialManifest| {
        let digest = blake3::hash(&p.manifest).to_string();
        OriginalProof::from_trust(
            &trust,
            p,
            &digest,
            vectors()["keys"][0]["signer_id"].as_str().unwrap(),
        )
    };
    for body in [false, true] {
        let mut p = proof("historical");
        if body {
            p.manifest.resize(4 * 1024 * 1024 + 1, b' ');
        } else {
            p.signature.resize(8193, b' ');
        }
        assert!(
            original(p)
                .err()
                .unwrap()
                .to_string()
                .contains("exceeds limits")
        );
    }
    let p = proof("current");
    let digest = blake3::hash(&p.manifest).to_string();
    assert!(
        OriginalProof::from_trust(
            &trust,
            p,
            &digest,
            vectors()["keys"][1]["signer_id"].as_str().unwrap()
        )
        .is_err()
    );
    let mut p = proof("historical");
    p.manifest.push(b' ');
    assert!(original(p).is_err());
    let mut p = proof("historical");
    p.signature = proof("record").signature;
    assert!(original(p).is_err());
}

/// Check the independent oracle's inputs before exercising any head store.
/// Both branches carry authentic signatures, including the losing fork.
#[test]
fn checkpoint_vectors_cover_rollback_forks_skips_and_historical_selection() {
    let v = vectors();
    let heads = &v["directories"];
    let root = |name: &str| read(&proof(name).manifest);
    let digest = |name: &str| heads[name]["body"]["blake3"].clone();
    assert_eq!(root("genesis")["generation"], 1);
    assert!(root("genesis").get("previous").is_none());
    for name in ["current", "fork"] {
        assert_eq!(root(name)["generation"], 2);
        assert_eq!(root(name)["previous"], digest("genesis"));
    }
    assert_ne!(digest("current"), digest("fork"));
    assert_eq!(root("third")["generation"], 3);
    assert_eq!(root("third")["previous"], digest("current"));
    assert_ne!(root("third")["previous"], digest("fork"));
    assert_ne!(root("third")["previous"], digest("genesis"));
}

#[test]
fn package_verifier_rejects_the_same_documentation_edit_as_publisher_admission() -> Result<()> {
    let edited = &vectors()["changed_documentation"];
    let bytes = STANDARD.decode(edited["archive"].as_str().unwrap())?;
    assert_eq!(pin(&bytes)["blake3"], edited["blake3"]);
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("sample.tar.gz");
    fs::write(&path, bytes)?;
    let err = crate::evaluator_companions::verify_local_package(
        &path,
        Default::default(),
        Default::default(),
        Default::default(),
        None,
    )
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("file manifest or digest mismatch"),
        "{err:#}"
    );
    Ok(())
}

#[test]
fn spilled_names_preserve_order_range_and_exact_page_commitment() {
    let descriptor = &vectors()["names_range"];
    let bytes = file("names.json");
    let page = read(&bytes);
    let names = page["names"].as_array().unwrap();
    assert_eq!(page["format"], "vigilo/evaluator-names/v1");
    assert_eq!(page["names"], read(&file("current.json"))["names"]);
    assert_eq!(descriptor["count"], names.len());
    assert_eq!(descriptor["first"], names.first().unwrap()["name"]);
    assert_eq!(descriptor["last"], names.last().unwrap()["name"]);
    assert!(
        names
            .windows(2)
            .all(|pair| pair[0]["name"].as_str().unwrap() < pair[1]["name"].as_str().unwrap())
    );
    assert_eq!(pin(&bytes), descriptor["page"]);
    assert_ne!(pin(&bytes[1..]), descriptor["page"]);
    let mut reordered = page;
    reordered["names"].as_array_mut().unwrap().reverse();
    assert_ne!(pin(&canonical(reordered)), descriptor["page"]);
}

#[test]
fn native_scorer_only_replay_requires_original_authority_and_no_sidecar() -> Result<()> {
    use crate::operations::evaluators::verify_with;
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let dir = root.join("000");
    fs::create_dir(&dir)?;
    let archive = STANDARD.decode(vectors()["historical_archive"].as_str().unwrap())?;
    fs::write(dir.join("package.tar.gz"), &archive)?;
    let package = crate::evaluator_package::decode(archive.as_slice(), Default::default())?;
    let body = canonical(
        json!({"format":"vigilo/evaluator-record/v1","evaluator_ref":"vigilo/sample:1.0.0",
        "publication_id":package.summary.publication_id,"source_commit":"a".repeat(40),"wit":package.summary.wit,
        "archive":pin(&archive),"artifact":pin(&package.input.wasm),"payload":descriptor(&[(&archive,"application/gzip")]),
        "documentation":"README.md","license":"evaluators/LICENSE"}),
    );
    let (old, sign) = fixture_for(Purpose::Record);
    let (new, replace) = fixture_for(Purpose::Record);
    let trust = new.with_rotation(&old);
    let signature = sign(&body);
    let signer = trust
        .verify_for(Purpose::Record, &body, &signature)?
        .to_string();
    let inventory = canonical(
        json!({"format":"vigilo/evaluator-transfer/v1","publications":[{
            "evaluator_ref":"vigilo/sample:1.0.0","publication_id":package.summary.publication_id,"cases":null,
            "archive_bytes":archive.len(),"archive_blake3":pin(&archive)["blake3"],
            "publication_evidence":{"kind":"official","signer_id":signer,"manifest_digest":pin(&body)["blake3"],"archive_blake3":pin(&archive)["blake3"]}
        }]}),
    );
    fs::write(root.join("inventory.json"), &inventory)?;
    fs::write(dir.join("manifest.json"), &body)?;
    let path = dir.join("manifest.jws");
    let check = || {
        verify_with(
            root,
            &blake3::hash(&inventory).to_string(),
            &Default::default(),
            &Default::default(),
            |p, h, k| OriginalProof::from_trust(&trust, p, h, k),
        )
    };
    fs::write(&path, &signature)?;
    assert_eq!(check()?[0].collection_count, 0);
    fs::write(&path, replace(&body))?;
    assert!(format!("{:#}", check().unwrap_err()).contains("attribution differs"));
    fs::write(&path, &signature)?;
    fs::create_dir(dir.join("package.tar.gz.cases"))?;
    assert!(check().is_err());
    Ok(())
}
