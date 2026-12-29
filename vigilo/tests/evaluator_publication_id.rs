//! Exercise the public publication ID and proof contracts against frozen offline vectors.
use std::io::Read;

use anyhow::Result;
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
use base64::{
    Engine as _,
    engine::general_purpose::STANDARD,
};
use flate2::read::GzDecoder;
use serde_json::Value;
use vigilo::operations::evaluators::{
    EvaluatorId,
    PublicationEvidence,
    PublicationId,
    PublisherSignature,
    VerifiedPublication,
};

const VECTORS: &str = include_str!("../fixtures/examples/evaluator-publication-id/vectors.json");

fn derive(row: &Value) -> Result<PublicationId> {
    let field = |name: &str| row[name].as_str().unwrap();
    PublicationId::derive(
        field("signed_reference"),
        field("original_key_id"),
        field("archive_blake3"),
    )
}

#[test]
fn canonical_publication_vectors() -> Result<()> {
    let vectors: Value = serde_json::from_str(VECTORS)?;
    let rows = vectors["valid"].as_array().unwrap();
    assert_eq!(rows.len(), 12);
    for row in rows {
        let pin = derive(row)?;
        let text = row["publication_id"].as_str().unwrap();
        assert_eq!(pin.to_string(), text, "{}", row["case"]);
        assert_eq!(text.parse::<PublicationId>()?, pin);
        assert_eq!(serde_json::to_value(pin)?, text);
        assert_eq!(
            serde_json::from_value::<PublicationId>(row["publication_id"].clone())?,
            pin
        );
    }
    let edits = vectors["reject_overrides"].as_array().unwrap();
    assert_eq!(edits.len(), 23);
    for edit in edits {
        let mut row = rows[0].clone();
        let field = edit["field"].as_str().unwrap();
        assert!(row.get(field).is_some());
        row[field] = edit["value"].clone();
        if field == "publication_id" {
            let expected = derive(&row)?;
            let supplied = row[field].as_str().unwrap().parse::<PublicationId>();
            if rows.iter().any(|known| known[field] == row[field]) {
                assert_ne!(supplied?, expected, "{edit}");
            } else {
                assert!(supplied.is_err(), "{edit}");
                assert!(serde_json::from_value::<PublicationId>(row[field].clone()).is_err());
            }
        } else {
            assert!(derive(&row).is_err(), "{edit}");
        }
    }
    let boundary = format!("a/{}:1.0.0", "x".repeat(4088));
    let key = "00".repeat(32);
    PublicationId::derive(&boundary, &key, &key)?;
    assert!(PublicationId::derive(&format!("x{boundary}"), &key, &key).is_err());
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
    let signed_id = |signer: &PqdsaKeyPair| -> Result<PublicationId> {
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
        let pem = public_pem(signer);
        let proof = VerifiedPublication::verify_publisher(
            reference,
            archive.as_bytes(),
            pem.as_bytes(),
            &signature,
        )?;
        assert_eq!(proof.signed_reference(), reference);
        assert_eq!(
            proof.id(),
            PublicationId::derive(reference, &key, &archive.to_hex())?
        );
        let PublicationEvidence::Publisher {
            key_id,
            payload,
            signature: raw,
        } = proof.evidence()
        else {
            panic!("expected publisher statement")
        };
        assert_eq!(key_id, key.as_str());
        assert_eq!(STANDARD.decode(payload)?, message);
        assert_eq!(STANDARD.decode(raw)?, signature);
        Ok(proof.id())
    };
    let first = signed_id(&original)?;
    assert_eq!(signed_id(&original)?, first);
    assert_ne!(signed_id(&replacement)?, first);
    Ok(())
}

fn public_pem(key: &PqdsaKeyPair) -> String {
    let der = key.public_key().as_der().unwrap();
    format!(
        "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----\n",
        STANDARD.encode(der.as_ref())
    )
}

#[test]
fn proof_is_bound_to_exact_statement_even_when_aliases_share_a_pin() -> Result<()> {
    let key = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let other = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let pem = public_pem(&key);
    let archive = blake3::hash(b"exact archive");
    let sign = |reference| -> Result<_> {
        let message = PublisherSignature::signing_payload(
            &EvaluatorId::parse(reference)?,
            archive.as_bytes(),
        );
        let mut signature = [0; 4627];
        key.sign(&message, &mut signature).unwrap();
        Ok(signature)
    };
    let original = "one/sample:1.0.0+Case";
    let alias = "two/sample:1.0.0+Case";
    let signature = sign(original)?;
    let verify = |reference, signature: &[u8]| {
        VerifiedPublication::verify_publisher(
            reference,
            archive.as_bytes(),
            pem.as_bytes(),
            signature,
        )
    };
    let first = verify(original, &signature)?;
    let second = verify(alias, &sign(alias)?)?;
    assert_eq!(first.id(), second.id());
    assert_ne!(first.signed_reference(), second.signed_reference());
    for changed in [
        alias,
        "one/sample:1.0.0+case",
        "one/other:1.0.0+Case",
        " one/sample:1.0.0+Case",
    ] {
        assert!(verify(changed, &signature).is_err());
    }
    assert!(verify(original, &signature[..4626]).is_err());
    assert!(
        VerifiedPublication::verify_publisher(
            original,
            archive.as_bytes(),
            public_pem(&other).as_bytes(),
            &signature
        )
        .is_err()
    );
    assert!(
        VerifiedPublication::verify_publisher(
            original,
            blake3::hash(b"changed").as_bytes(),
            pem.as_bytes(),
            &signature
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn selector_suffix_is_never_a_signed_reference() -> Result<()> {
    let vectors: Value = serde_json::from_str(VECTORS)?;
    let row = &vectors["valid"][0];
    let bare = row["signed_reference"].as_str().unwrap();
    let selector = format!("{bare}@{}", derive(row)?);
    assert!(
        PublicationId::derive(
            &selector,
            row["original_key_id"].as_str().unwrap(),
            row["archive_blake3"].as_str().unwrap()
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn selector_suffix_is_never_a_bare_evaluator_id() -> Result<()> {
    let bare = "vigilo/image-exact:0.1.0";
    let selector = format!("{bare}@v1:{}", "ab".repeat(32));
    assert_eq!(EvaluatorId::parse(bare)?.to_string(), bare);
    assert!(
        EvaluatorId::parse(&selector).is_err(),
        "selector leaked into bare identity"
    );
    Ok(())
}
