//! Deterministic public-boundary checks for content changes and invalid claims.
use super::*;

#[test]
fn generated_packages_preserve_only_equivalent_inputs() -> Result<()> {
    let vectors: Value = serde_json::from_str(VECTORS)?;
    let base = vectors["valid"][0]["manifest"].as_str().unwrap();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("sample.tar.gz");
    let mut seen = std::collections::HashSet::new();
    for index in 0..128 {
        let fields = format!("n={index}\nlabel='東京-{index}'");
        let canonical = base.replace(
            "[package.metadata]",
            &format!("[package.metadata]\n{fields}"),
        );
        let reordered = base
            .replace(
                "[package.metadata]",
                &format!("[package.metadata]\nlabel='東京-{index}'\nn={index} # equivalent"),
            )
            .replace('\n', "\r\n");
        let first = verify(&path, &archive(&canonical, WASM, false)?)?;
        assert_eq!(
            verify(&path, &archive(&reordered, WASM, true)?)?,
            first,
            "case {index}"
        );
        assert!(seen.insert(first), "duplicate case {index}");
        let changed = canonical.replace(&format!("n={index}\n"), &format!("n={index}.0\n"));
        assert!(
            seen.insert(verify(&path, &archive(&changed, WASM, false)?)?),
            "type change {index}"
        );
    }
    Ok(())
}

#[test]
fn stale_or_invalid_commitments_never_produce_a_pin() -> Result<()> {
    let vectors: Value = serde_json::from_str(VECTORS)?;
    let base = vectors["valid"][0]["manifest"].as_str().unwrap();
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("sample.tar.gz");
    let valid = verify(&path, &archive(base, WASM, false)?)?;
    assert_eq!(valid.to_string(), vectors["valid"][0]["publication_id"]);
    for bad in [
        base.replace("package/v1", "package/v3"),
        base.replace("evaluator.wasm", "another.wasm"),
        base.replace("evaluator-world", "another-world"),
        base.replace("vigilo:evaluator", "other:evaluator"),
        base.replace("interface = \"evaluator\"", "interface = \"other\""),
        base.replace("1.0.0", "01.0.0"),
        base.replace("contract_hash = \"", "contract_hash = \"ab"),
        base.replace("tags = []", "tags = []\ntags = []"),
        base.replace("tags = []", "publication_id = 'untrusted'"),
    ] {
        assert!(
            verify(&path, &archive(&bad, WASM, false)?).is_err(),
            "{bad}"
        );
    }
    assert!(verify(&path, &archive(base, b"modified", false)?).is_err());
    Ok(())
}
