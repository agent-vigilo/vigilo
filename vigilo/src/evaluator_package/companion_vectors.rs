//! Byte-level conformance examples for the evaluator companion format.
//! Rebuild the two-collection fixture independently of production packaging.
//! Only these tiny vectors are materialized. The component is an empty WASM
//! component header and never enters the evaluator host.
use std::io::Write;

use anyhow::{
    Result,
    ensure,
};
use aws_lc_rs::signature::{
    KeyPair,
    ML_DSA_87,
    ML_DSA_87_SIGNING,
    PqdsaKeyPair,
    UnparsedPublicKey,
};
use flate2::{
    Compression,
    GzBuilder,
};
use serde_json::{
    Value,
    json,
};

use crate::{
    contracts::case_storage::{
        assets::{
            self,
            AssetLimits,
            Fingerprint,
        },
        identity::canonical_json,
        strict_json,
        validate_source_path,
    },
    operations::evaluators::{
        EvaluatorId,
        PublisherSignature,
    },
};

const MANIFEST: &str = include_str!("../../fixtures/examples/evaluator-companions/Vigilo.toml");
const INVENTORY: &[u8] =
    include_bytes!("../../fixtures/examples/evaluator-companions/inventory.jsonl");
const STATEMENT: &[u8] =
    include_bytes!("../../fixtures/examples/evaluator-companions/publication.txt");
const SOURCES: [&[u8]; 2] = [
    include_bytes!("../../fixtures/examples/evaluator-companions/left.jsonl"),
    include_bytes!("../../fixtures/examples/evaluator-companions/right.jsonl"),
];
const MEDIA: &[u8] = &[0, 1, 255, 10];
const WASM: &[u8] = b"\0asm\x0d\0\x01\0";

fn hash(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

fn gzip(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut stream = GzBuilder::new()
        .mtime(0)
        .operating_system(255)
        .write(Vec::new(), Compression::new(6));
    stream.write_all(bytes)?;
    Ok(stream.finish()?)
}

fn archive(members: &[(&str, &[u8])], companion: bool) -> Result<Vec<u8>> {
    let mut out = tar::Builder::new(Vec::new());
    for (name, body) in members {
        let mut h = tar::Header::new_ustar();
        h.set_mode(0o644);
        h.set_path(name)?;
        h.set_size(body.len() as u64);
        if companion {
            h.set_entry_type(tar::EntryType::Regular);
        }
        h.set_cksum();
        out.append(&h, *body)?;
    }
    Ok(out.into_inner()?)
}

fn line(value: Value) -> Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(&canonical_json(&value))?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// Derive the inventory from logical inputs without trusting the reference file.
fn inventory(sources: [&[u8]; 2], media: &[u8]) -> Result<Vec<u8>> {
    let mut volumes = Vec::new();
    let mut files = Vec::new();
    let mut fragments = Vec::new();
    for (i, src) in sources.into_iter().enumerate() {
        ensure!(src.ends_with(b"\n"));
        let row = strict_json(src)?;
        let bindings = assets::resolve(&row, AssetLimits::default(), |path, ty| {
            ensure!(path == "assets/shared.bin" && ty == "application/octet-stream");
            Ok(Fingerprint {
                byte_length: media.len() as u64,
                blake3: hash(media),
            })
        })?;
        ensure!(bindings.len() == 1 && bindings[0].role == "input" && bindings[0].name == "source");
        let name = ["left", "right"][i];
        let raw = archive(&[("m00000000", src)], true)?;
        let wire = gzip(&raw)?;
        volumes.push(json!({
            "kind": "jsonl", "owners": [i], "expanded": raw.len(),
            "bytes": wire.len(), "blake3": hash(&wire)
        }));
        let digest = hash(src);
        files.push(json!({
            "collection": i, "path": format!("cases/{name}.jsonl"),
            "first": i, "count": 1, "bytes": src.len(), "blake3": digest
        }));
        fragments.push(json!({
            "file": i, "first": i, "count": 1, "volume": i,
            "offset": 512, "bytes": src.len(), "blake3": digest
        }));
    }
    let raw = archive(&[("m00000000", media)], true)?;
    volumes.push(json!({
        "kind": "media", "owners": [0, 1], "expanded": raw.len(),
        "bytes": raw.len(), "blake3": hash(&raw)
    }));
    let assets = vec![json!({
        "path": "assets/shared.bin", "media_type": "application/octet-stream",
        "volume": 2, "offset": 512, "bytes": media.len(), "blake3": hash(media)
    })];
    let mut directory = vec![];
    let mut pages = Vec::new();
    for (table, rows) in [
        ("volumes", volumes),
        ("files", files),
        ("fragments", fragments),
        ("assets", assets),
    ] {
        let count = rows.len();
        let page = line(Value::Array(rows))?;
        directory.push(json!({
            "table": table, "first": 0, "count": count,
            "bytes": page.len(), "blake3": hash(&page)
        }));
        pages.extend(page);
    }
    let mut result = line(json!({
        "format": "vigilo/evaluator-cases/v1", "target_bytes": 64 << 20,
        "volume_bytes": 256 << 20, "page_bytes": 1 << 20, "pages": directory
    }))?;
    result.extend(pages);
    Ok(result)
}

fn matches_reference(bytes: &[u8], data: &Value) -> bool {
    data["bytes"] == bytes.len() && data["blake3"] == hash(bytes)
}

#[test]
fn reconstruct_signed_suite_and_reject_substitution() -> Result<()> {
    let original = inventory(SOURCES, MEDIA)?;
    assert_eq!(
        std::str::from_utf8(&original)?,
        std::str::from_utf8(INVENTORY)?
    );
    let doc: toml::Table = toml::from_str(MANIFEST)?;
    let cases = &doc["cases"];
    assert_eq!(
        cases["inventory_bytes"].as_integer(),
        Some(original.len() as i64)
    );
    assert_eq!(cases["inventory_blake3"].as_str().unwrap(), hash(&original));
    let n = cases["root_bytes"].as_integer().unwrap() as usize;
    assert_eq!(cases["root_blake3"].as_str().unwrap(), hash(&original[..n]));
    assert_eq!(doc["artifact"]["blake3"].as_str().unwrap(), hash(WASM));
    let id = EvaluatorId::parse("fixture/sample:1.0.0").unwrap();
    let payload = |manifest: &str| -> Result<_> {
        let bytes = gzip(&archive(
            &[
                ("Vigilo.toml", manifest.as_bytes()),
                ("evaluator.wasm", WASM),
            ],
            false,
        )?)?;
        Ok(PublisherSignature::signing_payload(
            &id,
            blake3::hash(&bytes).as_bytes(),
        ))
    };
    assert_eq!(payload(MANIFEST)?, STATEMENT);
    let key = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let mut signature = [0; 4627];
    assert_eq!(
        key.sign(STATEMENT, &mut signature).unwrap(),
        signature.len()
    );
    let verifier = UnparsedPublicKey::new(&ML_DSA_87, key.public_key().as_ref());
    verifier.verify(STATEMENT, &signature).unwrap();
    let lf = std::str::from_utf8(SOURCES[0])?.replace("\r\n", "\n");
    for changed in [
        inventory([lf.as_bytes(), SOURCES[1]], MEDIA)?,
        inventory(SOURCES, b"changed")?,
    ] {
        let manifest = MANIFEST.replace(&hash(&original), &hash(&changed));
        assert!(verifier.verify(&payload(&manifest)?, &signature).is_err());
    }
    let other = EvaluatorId::parse("fixture/sample:1.0.1").unwrap();
    let digest = blake3::Hash::from_hex(std::str::from_utf8(STATEMENT)?.lines().nth(2).unwrap())?;
    let rebound = PublisherSignature::signing_payload(&other, digest.as_bytes());
    assert!(verifier.verify(&rebound, &signature).is_err());
    signature[0] ^= 1;
    assert!(verifier.verify(STATEMENT, &signature).is_err());
    Ok(())
}

#[test]
fn authenticated_pages_and_ranges_exclude_neighbors() -> Result<()> {
    let mut lines = INVENTORY.split_inclusive(|b| *b == b'\n');
    let root = strict_json(lines.next().unwrap())?;
    let mut tables = vec![];
    for descriptor in root["pages"].as_array().unwrap() {
        let page = lines.next().unwrap();
        ensure!(matches_reference(page, descriptor));
        let rows = strict_json(page)?;
        ensure!(descriptor["count"] == rows.as_array().unwrap().len());
        assert!(!matches_reference(&page[..page.len() - 1], descriptor));
        tables.push(rows);
    }
    ensure!(lines.next().is_none());
    let volume = archive(&[("m00000000", MEDIA)], true)?;
    let asset = &tables[3][0];
    let member = &tables[0][asset["volume"].as_u64().unwrap() as usize];
    ensure!(member["owners"] == json!([0, 1]) && matches_reference(&volume, member));
    let start = asset["offset"].as_u64().unwrap() as usize;
    let len = asset["bytes"].as_u64().unwrap() as usize;
    ensure!(matches_reference(&volume[start..start + len], asset));
    assert!(!matches_reference(
        &volume[start - 1..start + len - 1],
        asset
    ));
    for pos in [0, 156, start, start + len, volume.len() - 1] {
        let mut changed = volume.clone();
        changed[pos] ^= 1;
        assert!(!matches_reference(&changed, member));
    }
    Ok(())
}

#[test]
fn portable_sources_reject_path_escapes_and_ambiguous_declarations() -> Result<()> {
    for path in ["cases/left.jsonl", "cases/right.jsonl", "assets/shared.bin"] {
        validate_source_path(path)?;
    }
    validate_source_path(&"x".repeat(240))?;
    // Long logical paths stay in the inventory. Only short IDs enter USTAR.
    assert!(super::assets::member_path(&"x".repeat(240)).is_err());
    super::assets::member_path("m00000000")?;
    for path in [
        "../case",
        "/case",
        "./case",
        "a//b",
        "a\\b",
        "https://host/file",
        "a/../b",
        &"x".repeat(241),
    ] {
        assert!(validate_source_path(path).is_err());
    }
    for bad in ["../m00000000", "/m00000000", "C:/file", "file.", "a//b"] {
        assert!(super::assets::member_path(bad).is_err());
    }
    assert!(strict_json(br#"{"pages":[{"first":0,"first":1}]}"#).is_err());
    assert!(inventory([&SOURCES[0][..SOURCES[0].len() - 1], SOURCES[1]], MEDIA).is_err());
    assert!(inventory(SOURCES, &[]).is_err());
    Ok(())
}
