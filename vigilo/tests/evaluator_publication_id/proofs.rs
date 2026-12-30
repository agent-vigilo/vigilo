//! Authenticated statements prove exact references and archive bytes.
use super::*;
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

pub(super) fn public_pem(key: &PqdsaKeyPair) -> String {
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
    for edit in vectors["reject_overrides"].as_array().unwrap() {
        if edit["field"] == "signed_reference" {
            assert!(verify(edit["value"].as_str().unwrap()).is_err(), "{edit}");
        }
    }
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
