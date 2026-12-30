//! Local client and library agreement across independent invocations.
use super::{
    proofs::public_pem,
    *,
};
#[test]
fn local_verification_reports_one_id_across_signers_handles_and_recompression() -> Result<()> {
    let vectors: Value = serde_json::from_str(VECTORS)?;
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("sample.tar.gz");
    let pem = dir.path().join("key.pem");
    let sig = dir.path().join("signature");
    let mut archive = archive(
        vectors["valid"][0]["manifest"].as_str().unwrap(),
        WASM,
        false,
    )?;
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
    // An exact content match cannot substitute for the caller's trusted key or namespace.
    fs::write(&pem, public_pem(&original))?;
    assert!(verify(Some("two")).is_err(), "untrusted signer accepted");
    fs::write(&pem, public_pem(&rotated))?;
    assert!(
        verify(Some("one")).is_err(),
        "wrong signing namespace accepted"
    );
    assert_eq!(verify(Some("two"))?, results[4]);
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
