//! Exercise the public publication ID and proof contracts against frozen offline vectors.
use std::{
    fs,
    process::Command,
};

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
use serde_json::Value;
use vigilo::operations::evaluators::{
    EvaluatorId,
    PublicationEvidence,
    PublicationId,
    PublisherSignature,
    VerifiedPublication,
};

const VECTORS: &str = include_str!("../fixtures/examples/evaluator-publication-id/vectors.json");

#[test]
fn canonical_publication_vectors() -> Result<()> {
    let vectors: Value = serde_json::from_str(VECTORS)?;
    let rows = vectors["valid"].as_array().unwrap();
    assert_eq!(rows.len(), 28);
    for row in rows {
        let text = row["publication_id"].as_str().unwrap();
        let pin = text.parse::<PublicationId>()?;
        assert_eq!(pin.to_string(), text);
        assert_eq!(serde_json::to_value(pin)?, text);
        assert_eq!(
            serde_json::from_value::<PublicationId>(row["publication_id"].clone())?,
            pin
        );
    }
    let edits = vectors["reject_overrides"].as_array().unwrap();
    assert_eq!(edits.len(), 23);
    let key = "00".repeat(32);
    let reference = "fixture/sample:1.0.0";
    for edit in edits {
        let value = edit["value"].as_str().unwrap();
        match edit["field"].as_str().unwrap() {
            "publication_id" if rows.iter().any(|row| row["publication_id"] == value) => {
                assert_ne!(
                    value.parse::<PublicationId>()?,
                    rows[0]["publication_id"].as_str().unwrap().parse()?
                );
            }
            "publication_id" => {
                assert!(value.parse::<PublicationId>().is_err(), "{edit}");
                assert!(serde_json::from_value::<PublicationId>(edit["value"].clone()).is_err());
            }
            "signed_reference" => {
                assert!(PublicationId::derive(value, &key, &key).is_err(), "{edit}")
            }
            "original_key_id" => assert!(
                PublicationId::derive(reference, value, &key).is_err(),
                "{edit}"
            ),
            "archive_blake3" => assert!(
                PublicationId::derive(reference, &key, value).is_err(),
                "{edit}"
            ),
            _ => panic!("unknown override {edit}"),
        }
    }
    Ok(())
}

#[test]
fn publication_id_cannot_be_derived_from_a_signer_and_archive_claim() {
    let digest = blake3::hash(b"claim").to_hex();
    assert!(
        PublicationId::derive("fixture/sample:1.0.0", &digest, &digest).is_err(),
        "a reference, signer and archive digest supplied no verified package content"
    );
}

fn sample_archive(vectors: &Value) -> Result<Vec<u8>> {
    let mut tar = tar::Builder::new(flate2::write::GzEncoder::new(
        Vec::new(),
        flate2::Compression::default(),
    ));
    let manifest = vectors["valid"][0]["manifest"].as_str().unwrap().as_bytes();
    for (path, bytes) in [
        ("Vigilo.toml", manifest),
        ("evaluator.wasm", b"\0asm\x0d\0\x01\0".as_slice()),
    ] {
        let mut header = tar::Header::new_ustar();
        header.set_size(bytes.len() as u64);
        header.set_cksum();
        tar.append_data(&mut header, path, bytes)?;
    }
    Ok(tar.into_inner()?.finish()?)
}

#[test]
fn local_verification_reports_one_id_across_signers_handles_and_recompression() -> Result<()> {
    let vectors: Value = serde_json::from_str(VECTORS)?;
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("sample.tar.gz");
    let pem = dir.path().join("key.pem");
    let sig = dir.path().join("signature");
    let mut archive = sample_archive(&vectors)?;
    let verify = |ns: Option<&str>| -> Result<Value> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_vigilo"));
        command
            .env_clear()
            .current_dir(dir.path())
            .args(["-q", "evaluator", "verify"])
            .arg(&file);
        if let Some(namespace) = ns {
            command
                .args(["--namespace", namespace, "--public-key"])
                .arg(&pem)
                .arg("--signature")
                .arg(&sig);
        }
        let result = command.output()?;
        anyhow::ensure!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let data = serde_json::from_slice::<Value>(&result.stdout)?["data"].take();
        assert_eq!(data["signature_verified"], ns.is_some());
        assert_eq!(
            data["archive_blake3"],
            blake3::hash(&fs::read(&file)?).to_hex().as_str()
        );
        Ok(data)
    };
    let original = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let rotated = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let sign = |key: &PqdsaKeyPair, namespace: &str| -> Result<Value> {
        let id = EvaluatorId::parse(&format!("{namespace}/sample:1.0.0"))?;
        let payload =
            PublisherSignature::signing_payload(&id, blake3::hash(&fs::read(&file)?).as_bytes());
        let mut raw = [0; 4627];
        key.sign(&payload, &mut raw).unwrap();
        fs::write(&pem, public_pem(key))?;
        fs::write(&sig, raw)?;
        verify(Some(namespace))
    };
    fs::write(&file, &archive)?;
    let mut results = vec![
        verify(None)?,
        sign(&original, "one")?,
        sign(&original, "one")?,
        sign(&rotated, "one")?,
        sign(&rotated, "two")?,
    ];
    archive[4] ^= 1;
    fs::write(&file, &archive)?;
    assert!(verify(Some("two")).is_err(), "stale signature accepted");
    results.push(sign(&rotated, "two")?);
    assert_ne!(results[4]["archive_blake3"], results[5]["archive_blake3"]);
    for result in results {
        assert_eq!(
            result["publication_id"],
            vectors["valid"][0]["publication_id"]
        );
        assert!(result.get("fingerprint").is_none());
    }
    Ok(())
}

#[test]
fn publisher_evidence_retains_each_exact_statement() -> Result<()> {
    let original = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let replacement = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let reference = "fixture/sample:1.0.0";
    let archive = blake3::hash(b"fixture bytes");
    let message =
        PublisherSignature::signing_payload(&EvaluatorId::parse(reference)?, archive.as_bytes());
    let verify = |signer: &PqdsaKeyPair| -> Result<()> {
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
        Ok(())
    };
    verify(&original)?;
    verify(&original)?;
    verify(&replacement)?;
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
fn proof_is_bound_to_exact_statement_even_when_aliases_share_a_key() -> Result<()> {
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
    let pin = vectors["valid"][0]["publication_id"].as_str().unwrap();
    let bare = format!("a/{}:1.0.0", "x".repeat(4088));
    let key = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let digest = blake3::hash(b"exact archive");
    let verify = |reference: &str| {
        let message = format!("vigilo/evaluator-publication/v2\n{reference}\n{digest}\n");
        let mut signature = [0; 4627];
        key.sign(message.as_bytes(), &mut signature).unwrap();
        VerifiedPublication::verify_publisher(
            reference,
            digest.as_bytes(),
            public_pem(&key).as_bytes(),
            &signature,
        )
    };
    verify(&bare)?;
    assert!(verify(&format!("x{bare}")).is_err());
    assert!(verify(&format!("fixture/sample:1.0.0@{pin}")).is_err());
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
