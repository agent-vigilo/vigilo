//! Offline transfer contracts. Build the directory independently of export,
//! using signed portable archives and the frozen companion reference bytes.
//! The trusted key and digest always come from outside the transfer directory.

#[path = "evaluator_transfer/fixture.rs"]
mod fixture;
#[path = "support/evaluator_package.rs"]
#[allow(dead_code)]
mod package;
#[path = "support/publisher.rs"]
mod publisher;

use std::{
    fs,
    path::Path,
};

use anyhow::Result;
use fixture::Bundle;
use serde_json::{
    Value,
    json,
};
use vigilo::operations::evaluators::{
    TransferVerification,
    VerifiedTransferEntry,
    verify_local_package,
    verify_transfer,
};

fn verify(
    root: &Path,
    expected_digest: &str,
    trusted_pem: &[u8],
) -> Result<Vec<VerifiedTransferEntry>> {
    verify_transfer(
        root,
        expected_digest,
        &TransferVerification {
            publisher_keys: &[("fixture", trusted_pem)],
            ..Default::default()
        },
        &tokio_util::sync::CancellationToken::new(),
    )
}

#[test]
fn signed_packages_and_complete_suites_verify_without_a_registry() -> Result<()> {
    let b = Bundle::new()?;
    let expected = b.write(&b.inventory)?;
    let checked = b.verify(&expected)?;
    assert_eq!(checked.len(), 2);
    for (report, entry) in checked.iter().zip(b.entries()) {
        assert_eq!(report.publication_id.to_string(), entry["publication_id"]);
        assert_eq!(report.evaluator_ref, entry["evaluator_ref"]);
        assert_eq!(report.archive_blake3, entry["archive_blake3"]);
        assert_eq!(
            serde_json::to_value(&report.publication_evidence)?,
            entry["publication_evidence"]
        );
    }
    assert_eq!(checked[0].collection_count, 0);
    assert_eq!(checked[1].collection_count, 2);
    assert_eq!(
        fs::read(b.path("inventory.json"))?,
        serde_json::to_vec(&b.inventory)?
    );
    Ok(())
}

#[test]
fn trust_is_external_and_every_archive_and_companion_is_rechecked() -> Result<()> {
    let b = Bundle::new()?;
    let expected = b.write(&b.inventory)?;
    let other = publisher::Signer::generate("fixture")?;
    assert!(verify(b.root.path(), &expected, other.public_pem()).is_err());
    let mut altered = b.inventory.clone();
    altered["publications"][1]["publication_evidence"]["signature"] =
        b.entries()[0]["publication_evidence"]["signature"].clone();
    assert!(b.verify(&b.write(&altered)?).is_err());
    assert_eq!(b.write(&b.inventory)?, expected);
    let mut members = vec![
        b.path("000/package.tar.gz"),
        b.path("001/package.tar.gz"),
        b.path("001/package.tar.gz.cases/inventory.jsonl"),
    ];
    for volume in b.path("001/package.tar.gz.cases/volumes").read_dir()? {
        members.push(volume?.path());
    }
    assert_eq!(members.len(), 6);
    for path in members {
        let bytes = fs::read(&path)?;
        fs::remove_file(&path)?;
        assert!(b.verify(&expected).is_err(), "missing {}", path.display());
        fs::write(&path, &bytes[..bytes.len() - 1])?;
        assert!(b.verify(&expected).is_err(), "truncated {}", path.display());
        let mut corrupt = bytes.clone();
        corrupt[0] ^= 1;
        fs::write(&path, corrupt)?;
        assert!(b.verify(&expected).is_err(), "changed {}", path.display());
        fs::write(&path, bytes)?;
        b.verify(&expected)?;
    }
    Ok(())
}

#[test]
fn independent_digest_binds_exact_bytes_including_whitespace() -> Result<()> {
    let b = Bundle::new()?;
    let expected = b.write(&b.inventory)?;
    let mut bytes = fs::read(b.path("inventory.json"))?;
    bytes.push(b'\n');
    let changed = b.write_bytes(&bytes)?;
    assert_ne!(expected, changed);
    b.verify(&changed)?;
    let accepted = [
        expected,
        "0".repeat(64),
        changed.to_uppercase(),
        String::new(),
        format!(" {changed}"),
    ]
    .into_iter()
    .filter(|pin| b.verify(pin).is_ok())
    .count();
    assert_eq!(accepted, 0, "accepted invalid or stale inventory digests");
    Ok(())
}

#[test]
fn claims_must_match_recomputed_content_and_original_publisher_statement() -> Result<()> {
    let b = Bundle::new()?;
    let mut accepted = vec![];
    let first = &b.entries()[0];
    for (pointer, bad) in [
        ("/evaluator_ref", json!("other/sample:1.0.0")),
        ("/evaluator_ref", json!("fixture/sample:1.0.1")),
        ("/evaluator_ref", json!("fixture/different:1.0.0")),
        ("/publication_id", json!(format!("v1:{}", "0".repeat(64)))),
        ("/archive_bytes", json!(1)),
        ("/archive_blake3", first["archive_blake3"].clone()),
        ("/publication_evidence/key_id", json!("0".repeat(64))),
        (
            "/publication_evidence/payload",
            first["publication_evidence"]["payload"].clone(),
        ),
        ("/publication_evidence/kind", json!("official")),
        ("/cases", Value::Null),
        ("/cases/inventory_bytes", json!(1)),
        ("/cases/inventory_blake3", json!("0".repeat(64))),
        ("/cases/root_bytes", json!(1)),
        ("/cases/root_blake3", json!("0".repeat(64))),
    ] {
        let mut inventory = b.inventory.clone();
        let claim = inventory["publications"][1].pointer_mut(pointer).unwrap();
        assert_ne!(*claim, bad);
        *claim = bad;
        // Re-pin each mutation so a digest mismatch cannot mask a bad claim.
        if b.verify(&b.write(&inventory)?).is_ok() {
            accepted.push(pointer);
        }
    }
    assert!(
        accepted.is_empty(),
        "accepted mismatched claims: {accepted:?}"
    );
    Ok(())
}

#[test]
fn strict_inventory_shape_applies_at_every_typed_level() -> Result<()> {
    let b = Bundle::new()?;
    let mut accepted = vec![];
    let original = serde_json::to_string(&b.inventory)?;
    for (path, key) in [
        ("", "format"),
        ("/publications/1", "cases"),
        ("/publications/1/publication_evidence", "payload"),
        ("/publications/1/cases", "root_bytes"),
    ] {
        let object = b.inventory.pointer(path).unwrap();
        let encoded = serde_json::to_string(object)?;
        let repeated = format!("{{\"{key}\":{},{}", object[key], &encoded[1..]);
        let duplicate = original.replacen(&encoded, &repeated, 1);
        assert_ne!(original, duplicate);
        assert_eq!(serde_json::from_str::<Value>(&duplicate)?, b.inventory);
        if b.verify(&b.write_bytes(duplicate.as_bytes())?).is_ok() {
            accepted.push(format!("duplicate {path}/{key}"));
        }
        let mut changed = b.inventory.clone();
        changed.pointer_mut(path).unwrap()["unexpected"] = json!("untrusted");
        if b.verify(&b.write(&changed)?).is_ok() {
            accepted.push(format!("extra {path}"));
        }
        let mut missing = b.inventory.clone();
        missing
            .pointer_mut(path)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove(key)
            .unwrap();
        if b.verify(&b.write(&missing)?).is_ok() {
            accepted.push(format!("missing {path}/{key}"));
        }
    }
    let mut wrong = b.inventory.clone();
    wrong["format"] = json!("vigilo/evaluator-transfer/v2");
    if b.verify(&b.write(&wrong)?).is_ok() {
        accepted.push("unknown format".into());
    }
    assert!(accepted.is_empty(), "accepted invalid schema: {accepted:?}");
    Ok(())
}

#[test]
fn inventory_size_limit_is_inclusive_and_counts_the_supplied_bytes() -> Result<()> {
    let b = Bundle::new()?;
    let mut bytes = serde_json::to_vec(&b.inventory)?;
    bytes.resize(8 * 1024 * 1024, b' ');
    b.verify(&b.write_bytes(&bytes)?)?;
    bytes.push(b' ');
    assert!(
        b.verify(&b.write_bytes(&bytes)?).is_err(),
        "accepted more than 8 MiB"
    );
    Ok(())
}

#[test]
fn complete_directory_rejects_surplus_entries_and_authority_files() -> Result<()> {
    let b = Bundle::new()?;
    let expected = b.write(&b.inventory)?;
    let mut accepted = vec![];
    for name in [
        "extra",
        "publisher.pem",
        "000/manifest.json",
        "000/manifest.jws",
        "001/unexpected",
        "001/package.tar.gz.cases/extra",
        "001/package.tar.gz.cases/volumes/not-a-volume",
    ] {
        let path = b.path(name);
        fs::write(&path, b.signer.public_pem())?;
        if b.verify(&expected).is_ok() {
            accepted.push(name);
        }
        fs::remove_file(path)?;
    }
    for name in ["002", "000/package.tar.gz.cases"] {
        let path = b.path(name);
        fs::create_dir(&path)?;
        if b.verify(&expected).is_ok() {
            accepted.push(name);
        }
        fs::remove_dir(path)?;
    }
    b.verify(&expected)?;
    assert!(
        accepted.is_empty(),
        "accepted unexpected entries: {accepted:?}"
    );
    Ok(())
}

#[test]
fn inventory_requires_nonempty_unique_publications_in_signed_reference_order() -> Result<()> {
    let b = Bundle::new()?;
    let mut accepted = vec![];
    let mut changed = b.inventory.clone();
    let root = b.root.path();
    let outside = tempfile::tempdir_in(root.parent().unwrap())?;
    let left = outside.path().join("left");
    let right = outside.path().join("right");
    fs::rename(b.path("000"), &left)?;
    fs::rename(b.path("001"), &right)?;
    changed["publications"] = json!([]);
    if b.verify(&b.write(&changed)?).is_ok() {
        accepted.push("empty");
    }
    fs::rename(&left, b.path("001"))?;
    fs::rename(&right, b.path("000"))?;
    changed["publications"] = json!([b.entries()[1], b.entries()[0]]);
    if b.verify(&b.write(&changed)?).is_ok() {
        accepted.push("reversed");
    }
    fs::rename(b.path("000"), &right)?;
    fs::create_dir(b.path("000"))?;
    fs::copy(b.path("001/package.tar.gz"), b.path("000/package.tar.gz"))?;
    changed["publications"] = json!([b.entries()[0], b.entries()[0]]);
    if b.verify(&b.write(&changed)?).is_ok() {
        accepted.push("duplicate");
    }
    assert!(
        accepted.is_empty(),
        "accepted invalid publication sets: {accepted:?}"
    );
    Ok(())
}

#[cfg(unix)]
#[test]
fn linked_inventory_ordinals_and_members_are_rejected_even_with_identical_bytes() -> Result<()> {
    let b = Bundle::new()?;
    let expected = b.write(&b.inventory)?;
    let outside = tempfile::tempdir_in(b.root.path().parent().unwrap())?;
    let target = outside.path().join("original");
    let alias = outside.path().join("alias");
    std::os::unix::fs::symlink(b.root.path(), &alias)?;
    assert!(verify(&alias, &expected, b.signer.public_pem()).is_err());
    let mut accepted = vec![];
    for name in [
        "inventory.json",
        "000",
        "001/package.tar.gz",
        "001/package.tar.gz.cases",
        "001/package.tar.gz.cases/inventory.jsonl",
        "001/package.tar.gz.cases/volumes",
    ] {
        let path = b.path(name);
        fs::rename(&path, &target)?;
        std::os::unix::fs::symlink(&target, &path)?;
        if b.verify(&expected).is_ok() {
            accepted.push(name);
        }
        fs::remove_file(&path)?;
        fs::rename(&target, &path)?;
    }
    b.verify(&expected)?;
    assert!(accepted.is_empty(), "accepted symbolic links: {accepted:?}");
    Ok(())
}

#[test]
fn hard_linked_inputs_cannot_share_writable_bytes_with_an_outside_file() -> Result<()> {
    let b = Bundle::new()?;
    let expected = b.write(&b.inventory)?;
    let outside = tempfile::tempdir_in(b.root.path().parent().unwrap())?;
    let other = outside.path().join("shared");
    let mut accepted = vec![];
    for name in [
        "inventory.json",
        "000/package.tar.gz",
        "001/package.tar.gz.cases/inventory.jsonl",
    ] {
        fs::hard_link(b.path(name), &other)?;
        if b.verify(&expected).is_ok() {
            accepted.push(name);
        }
        fs::remove_file(&other)?;
    }
    b.verify(&expected)?;
    assert!(accepted.is_empty(), "accepted hard links: {accepted:?}");
    Ok(())
}

#[test]
fn publication_limit_counts_distinct_signed_entries() -> Result<()> {
    let mut b = Bundle::new()?;
    for i in 2..256 {
        b.append(&format!("score{i:03}"), false)?;
    }
    assert_eq!(b.verify(&b.write(&b.inventory)?)?.len(), 256);
    b.append("score256", false)?;
    assert!(
        b.entries()
            .windows(2)
            .all(|pair| pair[0]["evaluator_ref"].as_str() < pair[1]["evaluator_ref"].as_str())
    );
    let ids = b
        .entries()
        .iter()
        .map(|v| v["publication_id"].as_str().unwrap())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(ids.len(), 257);
    let pin = b.write(&b.inventory)?;
    assert!(fs::metadata(b.path("inventory.json"))?.len() < 8 * 1024 * 1024);
    assert!(b.verify(&pin).is_err(), "accepted 257 signed publications");
    Ok(())
}

#[test]
fn another_valid_archive_cannot_replace_a_pinned_publication() -> Result<()> {
    let mut b = Bundle::new()?;
    b.append("delta", false)?;
    let original = b.entries()[0].clone();
    let replacement = b.entries()[2].clone();
    fs::remove_file(b.path("000/package.tar.gz"))?;
    fs::remove_dir(b.path("000"))?;
    fs::rename(b.path("002"), b.path("000"))?;
    // Keep the replacement's authentic signature, byte count and digest.
    // Only the original content ID disagrees with the valid package.
    let mut changed = b.inventory.clone();
    changed["publications"] = json!([replacement, b.entries()[1]]);
    b.verify(&b.write(&changed)?)?;
    changed["publications"][0]["publication_id"] = original["publication_id"].clone();
    assert!(
        b.verify(&b.write(&changed)?).is_err(),
        "accepted a different signed publication under the original ID"
    );
    Ok(())
}

#[test]
fn independent_grants_are_scoped_and_cancellation_allows_a_clean_retry() -> Result<()> {
    let b = Bundle::new()?;
    let digest = b.write(&b.inventory)?;
    let other = publisher::Signer::generate("fixture")?;
    let key = b.signer.public_pem();
    let keys = [
        ("another", key),
        ("fixture", other.public_pem()),
        ("fixture", key),
    ];
    let token = tokio_util::sync::CancellationToken::new();
    let mut options = TransferVerification::default();
    for n in 0..keys.len() {
        options.publisher_keys = &keys[..n];
        assert!(verify_transfer(b.root.path(), &digest, &options, &token).is_err());
    }
    options.publisher_keys = &keys;
    let largest = b
        .entries()
        .iter()
        .map(|e| e["archive_bytes"].as_u64().unwrap())
        .max()
        .unwrap();
    options.package_limits.archive_bytes = largest - 1;
    assert!(verify_transfer(b.root.path(), &digest, &options, &token).is_err());
    options.package_limits.archive_bytes = largest;
    let cancelled = token.child_token();
    cancelled.cancel();
    let err = verify_transfer(b.root.path(), &digest, &options, &cancelled).unwrap_err();
    assert!(err.to_string().contains("cancelled"));
    assert_eq!(
        verify_transfer(b.root.path(), &digest, &options, &token)?.len(),
        2
    );
    Ok(())
}

#[test]
fn positional_arrays_and_invalid_utf8_are_never_transfer_objects() -> Result<()> {
    let b = Bundle::new()?;
    let e = &b.entries()[1];
    let cases = &e["cases"];
    let mut value = b.inventory.clone();
    value["publications"][1]["cases"] = json!([
        cases["inventory_bytes"],
        cases["inventory_blake3"],
        cases["root_bytes"],
        cases["root_blake3"]
    ]);
    assert!(b.verify(&b.write(&value)?).is_err());
    value["publications"][1] = json!([
        e["evaluator_ref"],
        e["publication_id"],
        e["archive_bytes"],
        e["archive_blake3"],
        e["publication_evidence"],
        cases
    ]);
    assert!(b.verify(&b.write(&value)?).is_err());
    let array = json!([b.inventory["format"], b.inventory["publications"]]);
    assert!(b.verify(&b.write(&array)?).is_err());
    assert!(b.verify(&b.write_bytes(b"{\"format\":\"\xff\"}")?).is_err());
    Ok(())
}

#[test]
fn offline_cli_requires_independent_trust_and_reports_only_verified_facts() -> Result<()> {
    let b = Bundle::new()?;
    let digest = b.write(&b.inventory)?;
    let local = tempfile::tempdir()?;
    fs::write(local.path().join("key.pem"), b.signer.public_pem())?;
    fs::write(local.path().join("System.toml"), "invalid = [")?;
    let run = |expected: &str, args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_vigilo"))
            .current_dir(local.path())
            .env_clear()
            // Keep child coverage in the runner's directory without inheriting deployment settings.
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|path| ("LLVM_PROFILE_FILE", path)))
            .env("VIGILO_SYSTEM_CONFIG", "System.toml")
            .env("TOKIO_WORKER_THREADS", "1")
            .args(["evaluator", "verify-transfer", "--from-dir"])
            .arg(b.root.path())
            .args(["--expected-digest", expected])
            .args(args)
            .output()
    };
    let key = ["--publisher-key", "fixture=key.pem"];
    let output = run(&digest, &key)?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let entries: Vec<_> = b
        .entries()
        .iter()
        .enumerate()
        .map(|(i, e)| {
            json!({
                "evaluator_ref": e["evaluator_ref"], "publication_id":e["publication_id"],
                "archive_blake3":e["archive_blake3"], "collection_count":i*2
            })
        })
        .collect();
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout)?,
        json!({"data":{"verified":2,"publications":entries}})
    );
    let toon = run(&digest, &[key[0], key[1], "-q", "-f", "toon"])?;
    assert!(toon.status.success());
    assert!(String::from_utf8(toon.stdout)?.contains("verified: 2"));
    for output in [
        run(&digest, &[])?,
        run(&digest, &[key[0], "other=key.pem"])?,
        run(&"0".repeat(64), &key)?,
    ] {
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
    }
    Ok(())
}
