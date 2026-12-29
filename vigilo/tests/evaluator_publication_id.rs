//! Offline conformance checks for the proposed publication ID wire format.
//! This reference encoder only checks identity bytes. It grants no authority
//! to import a package, assign a namespace or replace an original signer.

use std::io::Read;

use anyhow::{
    Result,
    ensure,
};
use aws_lc_rs::{
    encoding::AsDer,
    signature::{
        KeyPair,
        ML_DSA_87,
        ML_DSA_87_SIGNING,
        PqdsaKeyPair,
        UnparsedPublicKey,
    },
};
use flate2::read::GzDecoder;
use serde_json::Value;
use vigilo::operations::evaluators::{
    EvaluatorId,
    PublisherSignature,
};

const CONTEXT: &str = "vigilo evaluator publication id";
const VECTORS: &str = include_str!("../fixtures/examples/evaluator-publication-id/vectors.json");

fn digest(hex: &str) -> Result<blake3::Hash> {
    let value = blake3::Hash::from_hex(hex)?;
    ensure!(value.to_hex().as_str() == hex);
    Ok(value)
}

fn encode(reference: &str, key: &str, archive: &str) -> Result<Vec<u8>> {
    let id = EvaluatorId::parse(reference)?;
    ensure!(id.to_string() == reference);
    ensure!(
        id.namespace().len() <= 128
            && id
                .namespace()
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
    );
    ensure!(
        id.name()
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
    );
    cargo_metadata::semver::Version::parse(id.version())?;
    let mut bytes = vec![1];
    bytes.extend(digest(key)?.as_bytes());
    for field in [id.name(), id.version()] {
        bytes.extend(u16::try_from(field.len())?.to_be_bytes());
        bytes.extend(field.as_bytes());
    }
    bytes.extend(digest(archive)?.as_bytes());
    Ok(bytes)
}

fn pin(bytes: &[u8]) -> String {
    let mut hasher = blake3::Hasher::new_derive_key(CONTEXT);
    hasher.update(bytes);
    format!("v1:{}", hasher.finalize().to_hex())
}

fn encode_row(row: &Value) -> Result<Vec<u8>> {
    let field = |name: &str| row[name].as_str().unwrap();
    encode(
        field("signed_reference"),
        field("original_key_id"),
        field("archive_blake3"),
    )
}

#[test]
fn canonical_publication_vectors() -> Result<()> {
    let vectors: Value = serde_json::from_str(VECTORS)?;
    assert_eq!(vectors["context"], CONTEXT);
    let rows = vectors["valid"].as_array().unwrap();
    for row in rows {
        let bytes = encode_row(row)?;
        assert_eq!(pin(&bytes), row["publication_id"], "{}", row["case"]);
        let hex = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        assert_eq!(hex, row["encoded_hex"], "{}", row["case"]);
    }
    for edit in vectors["reject_overrides"].as_array().unwrap() {
        let mut row = rows[0].clone();
        let field = edit["field"].as_str().unwrap();
        assert!(row.get(field).is_some());
        row[field] = edit["value"].clone();
        if field == "publication_id" {
            assert_ne!(pin(&encode_row(&row)?), row[field], "{edit}");
        } else {
            assert!(encode_row(&row).is_err(), "{edit}");
        }
    }
    let boundary = format!("a/{}:1.0.0", "x".repeat(4088));
    let key = "00".repeat(32);
    assert_eq!(encode(&boundary, &key, &key)?.len(), 4162);
    assert!(encode(&format!("x{boundary}"), &key, &key).is_err());
    Ok(())
}

#[test]
fn compressed_framing_changes_publication_identity() -> Result<()> {
    let vectors: Value = serde_json::from_str(VECTORS)?;
    let hex = vectors["archive_hex"].as_str().unwrap();
    let mut archive = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
        .collect::<Result<Vec<_>, _>>()?;
    let mut original = vec![];
    GzDecoder::new(&archive[..]).read_to_end(&mut original)?;
    let rows = &vectors["valid"];
    assert_eq!(
        blake3::hash(&archive).to_hex().as_str(),
        rows[0]["archive_blake3"]
    );
    archive[4] = 1;
    let mut reframed = vec![];
    GzDecoder::new(&archive[..]).read_to_end(&mut reframed)?;
    assert_eq!(original, reframed);
    assert_eq!(
        blake3::hash(&archive).to_hex().as_str(),
        rows[3]["archive_blake3"]
    );
    assert_ne!(rows[0]["publication_id"], rows[3]["publication_id"]);
    Ok(())
}

#[test]
fn repeated_signatures_and_distinct_original_keys() -> Result<()> {
    let original = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let replacement = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let reference = "fixture/sample:1.0.0";
    let archive = blake3::hash(b"fixture bytes");
    let message =
        PublisherSignature::signing_payload(&EvaluatorId::parse(reference)?, archive.as_bytes());
    let signed_id = |signer: &PqdsaKeyPair| -> Result<String> {
        let mut signature = [0; 4627];
        assert_eq!(
            signer.sign(&message, &mut signature).unwrap(),
            signature.len()
        );
        let der = signer.public_key().as_der().unwrap();
        UnparsedPublicKey::new(&ML_DSA_87, der.as_ref())
            .verify(&message, &signature)
            .unwrap();
        let key = blake3::hash(der.as_ref()).to_hex();
        Ok(pin(&encode(reference, &key, &archive.to_hex())?))
    };
    let first = signed_id(&original)?;
    assert_eq!(signed_id(&original)?, first);
    assert_ne!(signed_id(&replacement)?, first);
    Ok(())
}
