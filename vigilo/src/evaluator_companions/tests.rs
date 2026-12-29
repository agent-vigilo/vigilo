//! Production round trips against the independent companion byte vectors.
use aws_lc_rs::{
    encoding::AsDer,
    signature::{
        KeyPair,
        ML_DSA_87_SIGNING,
        PqdsaKeyPair,
    },
};
use base64::{
    Engine as _,
    engine::general_purpose::STANDARD,
};
use evaluator_package::{
    Files,
    PackageInput,
};
use serde_json::json;

use super::*;
use crate::operations::evaluators::{
    EvaluatorId,
    PublisherSignature,
};

const LEFT: &[u8] = include_bytes!("../../fixtures/examples/evaluator-companions/left.jsonl");
const RIGHT: &[u8] = include_bytes!("../../fixtures/examples/evaluator-companions/right.jsonl");
const INDEX: &[u8] = include_bytes!("../../fixtures/examples/evaluator-companions/inventory.jsonl");
const STATEMENT: &[u8] =
    include_bytes!("../../fixtures/examples/evaluator-companions/publication.txt");

fn fixture() -> Result<tempfile::TempDir> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    fs::create_dir(root.join("cases"))?;
    fs::create_dir(root.join("assets"))?;
    fs::write(root.join("cases/left.jsonl"), LEFT)?;
    fs::write(root.join("cases/right.jsonl"), RIGHT)?;
    fs::write(root.join("assets/shared.bin"), [0, 1, 255, 10])?;
    Ok(dir)
}
fn declarations() -> Declarations {
    Declarations {
        collections: ["left", "right"]
            .map(|name| Collection {
                name: name.into(),
                description: None,
                files: vec![format!("cases/{name}.jsonl")],
            })
            .into(),
    }
}
fn input() -> PackageInput {
    PackageInput {
        name: "sample".into(),
        version: "1.0.0".into(),
        description: None,
        tags: json!([]),
        metadata: json!({}),
        abi: crate::evaluator_abi::current_identity(),
        wasm: b"\0asm\x0d\0\x01\0".to_vec(),
    }
}
fn make(root: &Path, name: &str, limits: CompanionLimits) -> Result<PathBuf> {
    let path = root.join(name);
    let stage = stage(
        root,
        &path,
        declarations(),
        &Files::new(),
        limits,
        AssetLimits::default(),
    )?;
    evaluator_package::write_package(
        &path,
        input(),
        Files::new(),
        PackageLimits::default(),
        Some(stage),
    )?;
    Ok(path)
}
fn verify(path: &Path) -> Result<serde_json::Value> {
    verify_local_package(
        path,
        Default::default(),
        Default::default(),
        Default::default(),
        None,
    )
}

#[test]
fn production_matches_reference_and_authenticates_the_exact_archive() -> Result<()> {
    let d = fixture()?;
    let root = d.path();
    let archive = make(root, "example.tar.gz", Default::default())?;
    assert_eq!(fs::read(sidecar(&archive)?.join("inventory.jsonl"))?, INDEX);
    let data = verify(&archive)?;
    let digest = blake3::hash(&fs::read(&archive)?);
    assert_eq!(data["archive_blake3"], digest.to_hex().as_str());
    assert_eq!(data["signature_verified"], false);
    let id = EvaluatorId::parse("fixture/sample:1.0.0").unwrap();
    let payload = PublisherSignature::signing_payload(&id, digest.as_bytes());
    assert_eq!(
        std::str::from_utf8(&payload)?,
        std::str::from_utf8(STATEMENT)?
    );
    let key = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let public = key.public_key().as_der().unwrap();
    let pem = format!(
        "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----",
        STANDARD.encode(public.as_ref())
    );
    let mut signature = [0; 4627];
    key.sign(&payload, &mut signature).unwrap();
    let signed = |p: &Path, ns: &str, sig: &[u8]| {
        verify_local_package(
            p,
            Default::default(),
            Default::default(),
            Default::default(),
            Some(LocalSignature {
                namespace: ns,
                public_key_pem: pem.as_bytes(),
                signature: sig,
            }),
        )
    };
    assert_eq!(
        signed(&archive, "fixture", &signature)?["signature_verified"],
        true
    );
    assert!(signed(&archive, "other", &signature).is_err());
    assert!(signed(&archive, "fixture", &signature[..4626]).is_err());
    assert!(evaluator_package::load_archive(File::open(&archive)?, Default::default()).is_err());
    let again = make(root, "again", Default::default())?;
    assert_eq!(fs::read(&archive)?, fs::read(again)?);
    fs::write(
        root.join("cases/left.jsonl"),
        String::from_utf8_lossy(LEFT).replace("left", "north"),
    )?;
    let changed = make(root, "changed", Default::default())?;
    let newer = verify(&changed)?;
    assert_eq!(data["artifact_blake3"], newer["artifact_blake3"]);
    assert!(signed(&changed, "fixture", &signature).is_err());
    let plain = root.join("plain");
    evaluator_package::write(&plain, input(), Files::new(), Default::default())?;
    assert!(verify(&plain)?.get("cases").is_none());
    let vectors: serde_json::Value = serde_json::from_str(include_str!(
        "../../fixtures/examples/evaluator-publication-id/vectors.json"
    ))?;
    let expected = vectors["valid"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["case"] == "companion")
        .unwrap();
    assert_eq!(data["publication_id"], expected["publication_id"]);
    assert_ne!(data["publication_id"], newer["publication_id"]);
    assert!(data.get("fingerprint").is_none());
    Ok(())
}

#[test]
fn missing_extra_corrupt_and_rebound_objects_fail_closed() -> Result<()> {
    let d = fixture()?;
    let path = make(d.path(), "p", Default::default())?;
    let dir = sidecar(&path)?;
    let vol = dir.join("volumes");
    let extra = vol.join("extra");
    fs::write(&extra, [])?;
    assert!(verify(&path).is_err());
    fs::remove_file(extra)?;
    let body = fs::read_dir(vol)?
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().unwrap() == "tar")
        .unwrap();
    let original = fs::read(&body)?;
    fs::remove_file(&body)?;
    assert!(verify(&path).is_err());
    for pos in [0, 156, 512, 777, 2047] {
        let mut bytes = original.clone();
        bytes[pos] ^= 1;
        fs::write(&body, &bytes)?;
        assert!(verify(&path).is_err());
    }
    fs::write(body, original)?;
    let index = dir.join("inventory.jsonl");
    fs::write(&index, &INDEX[..INDEX.len() - 1])?;
    assert!(verify(&path).is_err());
    fs::write(&index, INDEX)?;
    verify(&path)?;
    Ok(())
}

#[test]
fn multi_page_multi_member_and_record_aligned_splits_round_trip() -> Result<()> {
    let d = fixture()?;
    let root = d.path();
    let mut rows = Vec::new();
    for i in 0..30 {
        let file = format!("assets/{i}.bin");
        fs::write(root.join(&file), [i % 9; 100])?;
        let value = json!({"input":i,"task_type":"example","assets":{"expected":{"reference":{"path":file,"media_type":"application/octet-stream"}}}});
        serde_json::to_writer(&mut rows, &value)?;
        rows.push(b'\n');
    }
    fs::write(root.join("cases/left.jsonl"), &rows)?;
    let path = make(
        root,
        "split",
        CompanionLimits {
            target_bytes: 3072,
            page_bytes: 400,
            ..Default::default()
        },
    )?;
    let index = fs::read(sidecar(&path)?.join("inventory.jsonl"))?;
    ensure!(index.split_inclusive(|c| *c == b'\n').count() > 20);
    let data = verify(&path)?;
    assert_eq!(data["cases"]["collections"][0]["case_count"], 30);
    assert_eq!(fs::read(root.join("cases/left.jsonl"))?, rows);
    Ok(())
}

#[test]
fn invalid_sources_cleanup_and_report_both_duplicate_locations() -> Result<()> {
    let d = fixture()?;
    let root = d.path();
    let left = root.join("cases/left.jsonl");
    for bad in [
        b"".as_slice(),
        b"{}\n",
        b"{}",
        "{\"id\":null,\"input\":{},\"task_type\":\"a\"}\n".as_bytes(),
        b"{\"input\":1,\"input\":2,\"task_type\":\"a\"}\n",
        b"{\"task_type\":\" \",\"input\":{}}\n",
        b"{\"task_type\":\"a\",\"input\":{},\"schema\":\"vigilo/dataset-upload/v1\"}\n",
    ] {
        fs::write(&left, bad)?;
        assert!(make(root, "x", Default::default()).is_err());
        assert!(!root.join("x.cases").exists() && !root.join("x").exists());
    }
    fs::write(&left, RIGHT)?;
    let err = format!("{:#}", make(root, "x", Default::default()).unwrap_err());
    ensure!(
        err.contains("cases/left.jsonl:1") && err.contains("cases/right.jsonl:1"),
        "{err}"
    );
    fs::write(&left, LEFT)?;
    fs::remove_file(root.join("assets/shared.bin"))?;
    assert!(make(root, "x", Default::default()).is_err());
    Ok(())
}

#[test]
fn valid_signatures_do_not_authorize_invalid_structures() -> Result<()> {
    use crate::contracts::case_storage::identity::canonical_json;
    let key = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).unwrap();
    let pem = format!(
        "-----BEGIN PUBLIC KEY-----\n{}\n-----END PUBLIC KEY-----",
        STANDARD.encode(key.public_key().as_der().unwrap().as_ref())
    );
    let id = EvaluatorId::parse("fixture/sample:1.0.0").unwrap();
    for (mutation, expected) in [
        ("owners", "noncanonical companion"),
        ("padding", "noncanonical companion"),
        ("expansion", "invalid expanded archive length"),
        ("offset", "invalid fragment bounds"),
    ] {
        let d = fixture()?;
        let path = d.path().join("sample.tar.gz");
        let (dir, mut summary) = stage(
            d.path(),
            &path,
            declarations(),
            &Files::new(),
            Default::default(),
            Default::default(),
        )?;
        let mut lines = std::str::from_utf8(INDEX)?
            .lines()
            .map(serde_json::from_str::<serde_json::Value>)
            .collect::<serde_json::Result<Vec<_>>>()?;
        match mutation {
            "owners" => lines[1][2]["owners"] = json!([0]),
            "expansion" => lines[1][0]["expanded"] = json!(2047),
            "offset" => lines[3][0]["offset"] = json!(513),
            "padding" => {
                let volumes = dir.path().join("volumes");
                let old = volumes.join(format!("{}.tar", lines[1][2]["blake3"].as_str().unwrap()));
                let mut bytes = fs::read(&old)?;
                bytes[777] = 1;
                let digest = hash(&bytes);
                fs::remove_file(old)?;
                fs::write(volumes.join(format!("{digest}.tar")), bytes)?;
                lines[1][2]["blake3"] = json!(digest);
            }
            _ => unreachable!(),
        }
        let encode = |v: &serde_json::Value| format!("{}\n", canonical_json(v)).into_bytes();
        let mut pages = Vec::new();
        for i in 1..lines.len() {
            let bytes = encode(&lines[i]);
            lines[0]["pages"][i - 1]["bytes"] = json!(bytes.len());
            lines[0]["pages"][i - 1]["blake3"] = json!(hash(&bytes));
            pages.extend(bytes);
        }
        let mut index = encode(&lines[0]);
        summary.root_bytes = index.len() as u64;
        summary.root_blake3 = hash(&index);
        index.extend(pages);
        summary.inventory_bytes = index.len() as u64;
        summary.inventory_blake3 = hash(&index);
        fs::write(dir.path().join("inventory.jsonl"), index)?;
        evaluator_package::write_package(
            &path,
            input(),
            Files::new(),
            Default::default(),
            Some((dir, summary)),
        )?;
        let payload =
            PublisherSignature::signing_payload(&id, blake3::hash(&fs::read(&path)?).as_bytes());
        let mut signature = [0; 4627];
        key.sign(&payload, &mut signature).unwrap();
        let error = verify_local_package(
            &path,
            Default::default(),
            Default::default(),
            Default::default(),
            Some(LocalSignature {
                namespace: "fixture",
                public_key_pem: pem.as_bytes(),
                signature: &signature,
            }),
        )
        .unwrap_err();
        assert!(
            format!("{error:#}").contains(expected),
            "{mutation}: {error:#}"
        );
    }
    Ok(())
}

#[test]
fn companion_limits_apply_at_write_and_read_boundaries() -> Result<()> {
    use limits::GIB;
    let max = CompanionLimits {
        target_bytes: 256 * MIB,
        volume_bytes: GIB,
        page_bytes: 8 * MIB,
        inventory_bytes: GIB,
        total_bytes: 1040 * GIB,
        max_volumes: 8192,
        max_groups: 512,
        transfer: TransferLimits {
            disk_bytes: 8 * GIB,
            ..Default::default()
        },
    };
    max.validate(AssetLimits::MAX)?;
    let value = serde_json::to_value(max)?;
    for (name, limit) in value.as_object().unwrap() {
        if name == "transfer" {
            continue;
        }
        for bad in [0, limit.as_u64().unwrap() + 1] {
            let mut overrides = value.clone();
            overrides[name] = json!(bad);
            assert!(
                serde_json::from_value::<CompanionLimits>(overrides)?
                    .validate(AssetLimits::MAX)
                    .is_err(),
                "{name} = {bad}"
            );
        }
    }
    let d = fixture()?;
    let path = make(d.path(), "p", Default::default())?;
    for limits in [
        CompanionLimits {
            max_volumes: 2,
            ..Default::default()
        },
        CompanionLimits {
            page_bytes: 1,
            ..Default::default()
        },
        CompanionLimits {
            inventory_bytes: 1800,
            page_bytes: 500,
            ..Default::default()
        },
        CompanionLimits {
            inventory_bytes: 2000,
            page_bytes: 500,
            total_bytes: 2000,
            ..Default::default()
        },
    ] {
        assert!(make(d.path(), "bad", limits).is_err());
        assert!(!d.path().join("bad.cases").exists());
        assert!(
            verify_local_package(&path, Default::default(), limits, Default::default(), None)
                .is_err()
        );
    }
    assert!(make(d.path(), "p", Default::default()).is_err());
    verify(&path)?;
    Ok(())
}

#[test]
fn summary_counts_lengths_and_dictionary_are_bounded() -> Result<()> {
    let mut s = Summary {
        root_bytes: MIB,
        inventory_bytes: MIB + 1,
        root_blake3: hash(b"root"),
        inventory_blake3: hash(b"inventory"),
        task_types: (0..64).map(|i| format!("{i:0256}")).collect(),
        collections: (0..64)
            .map(|i| Selection {
                name: format!("x{i:063}"),
                description: Some("x".repeat(512)),
                file_count: 64,
                case_count: 65,
                tasks: vec![i],
            })
            .collect(),
    };
    s.validate(MIB + 1)?;
    assert!(s.validate(MIB).is_err());
    for change in [
        |s: &mut Summary| s.collections[0].name.push('a'),
        |s: &mut Summary| s.collections[0].description.as_mut().unwrap().push('x'),
        |s: &mut Summary| s.task_types[63].push('a'),
        |s: &mut Summary| s.task_types.push("z".into()),
        |s: &mut Summary| s.collections[0].file_count += 1,
        |s: &mut Summary| s.collections[0].case_count = i32::MAX,
        |s: &mut Summary| s.collections[0].tasks = vec![64],
        |s: &mut Summary| s.collections[0].tasks = vec![1],
        |s: &mut Summary| s.collections[0].tasks = vec![0, 0],
        |s: &mut Summary| s.collections.push(s.collections[0].clone()),
        |s: &mut Summary| s.root_bytes += 1,
    ] {
        let mut bad = s.clone();
        change(&mut bad);
        assert!(bad.validate(MIB + 1).is_err());
    }
    s.collections[0].tasks = vec![0, 1];
    s.validate(MIB + 1)
}

#[test]
fn owner_groups_are_bounded_and_logical_aliases_are_charged() -> Result<()> {
    let d = fixture()?;
    let root = d.path();
    let right = String::from_utf8_lossy(RIGHT).replace("shared.bin", "other.bin");
    fs::write(root.join("cases/right.jsonl"), right)?;
    fs::write(root.join("assets/other.bin"), [5, 6])?;
    let limits = CompanionLimits {
        max_groups: 1,
        ..Default::default()
    };
    assert!(
        make(root, "two", limits)
            .unwrap_err()
            .to_string()
            .contains("groups")
    );
    fs::copy(
        root.join("assets/shared.bin"),
        root.join("assets/other.bin"),
    )?;
    let path = make(root, "shared", limits)?;
    verify(&path)?;
    let assets = AssetLimits {
        max_paths: 1,
        ..Default::default()
    };
    assert!(verify_local_package(&path, Default::default(), limits, assets, None).is_err());
    Ok(())
}

#[test]
fn conflicting_types_and_unsafe_or_overlapping_files_never_commit() -> Result<()> {
    let d = fixture()?;
    let root = d.path();
    let output = root.join("out");
    for path in [
        "../left.jsonl",
        "/tmp/left",
        "a//b",
        "README.md",
        "Vigilo.toml",
        "notes.jsonl",
        "cases/right.jsonl",
        "assets/shared.bin",
    ] {
        let mut decl = declarations();
        decl.collections[0].files[0] = path.into();
        let docs = Files::from([("notes.jsonl".into(), LEFT.to_vec())]);
        assert!(
            stage(
                root,
                &output,
                decl,
                &docs,
                Default::default(),
                Default::default()
            )
            .is_err(),
            "{path}"
        );
        assert!(!sidecar(&output)?.exists());
    }
    fs::write(
        root.join("cases/right.jsonl"),
        String::from_utf8_lossy(RIGHT).replace("application/octet-stream", "image/png"),
    )?;
    let err = make(root, "out", Default::default()).unwrap_err();
    assert!(format!("{err:#}").contains("conflicting media types"));
    fs::write(root.join("cases/right.jsonl"), RIGHT)?;
    let mut decl = declarations();
    decl.collections[0].files.push("assets/shared.bin".into());
    let err = stage(
        root,
        &output,
        decl,
        &Files::new(),
        Default::default(),
        Default::default(),
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("overlaps case file"));
    assert!(!output.exists() && !sidecar(&output)?.exists());
    Ok(())
}

#[test]
fn publication_limits_reject_overflow_and_insufficient_scratch() -> Result<()> {
    use limits::GIB;
    let max = TransferLimits {
        concurrency: 8,
        buffer_bytes: 1048576,
        disk_bytes: 8 * GIB,
        attempts: 8,
        idle_seconds: 120,
        request_seconds: 600,
        staging_seconds: 604800,
    };
    let mut limits = CompanionLimits {
        transfer: max,
        volume_bytes: GIB,
        inventory_bytes: GIB,
        ..Default::default()
    };
    limits.validate(AssetLimits::MAX)?;
    let raw = serde_json::to_value(max)?;
    for (name, value) in raw.as_object().unwrap() {
        for invalid in [0, value.as_u64().unwrap() + 1] {
            let mut changed = raw.clone();
            changed[name] = json!(invalid);
            limits.transfer = serde_json::from_value(changed)?;
            assert!(
                limits.validate(AssetLimits::MAX).is_err(),
                "{name}={invalid}"
            );
        }
    }
    limits.transfer = max;
    limits.transfer.disk_bytes -= 1;
    assert!(limits.validate(AssetLimits::MAX).is_err());
    limits.inventory_bytes = u64::MAX;
    assert!(limits.validate(AssetLimits::MAX).is_err());
    Ok(())
}

#[test]
fn selection_reads_only_requested_json_and_shared_media() -> Result<()> {
    let fixture = fixture()?;
    let path = make(fixture.path(), "sample.tar.gz", Default::default())?;
    let output = fixture.path().join("case-index");
    let facts = verify_with_index(
        &path,
        Default::default(),
        Default::default(),
        Default::default(),
        None,
        Some(&output),
    )?;
    let summary: Summary = serde_json::from_value(facts["cases"].clone())?;
    assert_eq!(
        output.metadata()?.len(),
        summary
            .collections
            .iter()
            .map(|c| c.case_count as u64)
            .sum::<u64>()
            * 17
    );
    let mut reads = vec![];
    let selected = selection::read(
        &summary,
        &["right".into()],
        Default::default(),
        Default::default(),
        &mut Default::default(),
        |i, n, d| {
            reads.push(i);
            let obj = &facts["objects"][i];
            assert_eq!(obj["bytes"], n);
            assert_eq!(obj["blake3"], d);
            Ok(File::open(
                sidecar(&path)?.join(obj["name"].as_str().unwrap()),
            )?)
        },
    )?;
    assert_eq!(reads, [0, 2, 3]);
    assert!(selected.provider.open("cases/left.jsonl").is_err());
    let mut bytes = vec![];
    selected
        .provider
        .open("cases/right.jsonl")?
        .read_to_end(&mut bytes)?;
    assert_eq!(bytes, RIGHT);
    bytes.clear();
    selected
        .provider
        .open("assets/shared.bin")?
        .read_to_end(&mut bytes)?;
    assert_eq!(bytes, [0, 1, 255, 10]);
    Ok(())
}

#[test]
fn unreferenced_dev_fixtures_leave_archive_and_companion_bytes_unchanged() -> Result<()> {
    let d = fixture()?;
    let root = d.path();
    let before = make(root, "before.tar.gz", Default::default())?;
    fs::create_dir(root.join("dev"))?;
    fs::write(root.join("dev/left.jsonl"), b"private draft")?;
    fs::write(root.join("dev/shared.bin"), b"private response")?;
    let after = make(root, "after.tar.gz", Default::default())?;
    let before_volumes = sidecar(&before)?.join("volumes");
    let after_volumes = sidecar(&after)?.join("volumes");
    for entry in fs::read_dir(before_volumes)? {
        let entry = entry?;
        assert_eq!(
            fs::read(entry.path())?,
            fs::read(after_volumes.join(entry.file_name()))?
        );
    }
    assert_eq!(fs::read(&before)?, fs::read(&after)?);
    assert_eq!(fs::read(sidecar(&after)?.join("inventory.jsonl"))?, INDEX);
    assert_eq!(verify(&before)?, verify(&after)?);
    Ok(())
}

#[test]
fn source_rejects_dev_collection_files() -> Result<()> {
    let d = fixture()?;
    let root = d.path();
    fs::create_dir(root.join("dev"))?;
    fs::write(root.join("dev/left.jsonl"), LEFT)?;
    let mut decl = declarations();
    decl.collections[0].files[0] = "dev/left.jsonl".into();
    let output = root.join("private.tar.gz");
    let result = stage(
        root,
        &output,
        decl,
        &Files::new(),
        Default::default(),
        Default::default(),
    );
    assert!(result.is_err(), "staged a private development case file");
    assert!(!sidecar(&output)?.exists());
    Ok(())
}

#[test]
fn source_rejects_dev_assets_even_in_publishable_case_files() -> Result<()> {
    let d = fixture()?;
    let root = d.path();
    fs::create_dir(root.join("dev"))?;
    fs::write(root.join("dev/shared.bin"), b"private response")?;
    let mut case = strict_json(LEFT)?;
    case["assets"]["input"]["source"]["path"] = json!("dev/shared.bin");
    fs::write(root.join("cases/left.jsonl"), format!("{case}\n"))?;
    assert!(
        make(root, "private.tar.gz", Default::default()).is_err(),
        "published a private response in a companion"
    );
    assert!(!root.join("private.tar.gz").exists());
    assert!(!sidecar(&root.join("private.tar.gz"))?.exists());
    Ok(())
}

#[test]
fn task_limit_counts_distinct_types_across_the_whole_package() -> Result<()> {
    let dir = fixture()?;
    let root = dir.path();
    let left = root.join("cases/left.jsonl");
    let rows = |n| {
        (0..n)
            .map(|i| format!("{}\n", json!({"task_type":format!("task_{i}"),"input":{}})))
            .collect::<String>()
    };
    // The second collection contributes one additional task type.
    fs::write(&left, rows(63))?;
    verify(&make(root, "full.tar.gz", Default::default())?)?;
    for count in [64, 65] {
        fs::write(&left, rows(count))?;
        let error = make(root, "over.tar.gz", Default::default()).unwrap_err();
        assert!(format!("{error:#}").contains("64 task types"));
        let archive = root.join("over.tar.gz");
        assert!(!archive.exists() && !sidecar(&archive)?.exists());
    }
    Ok(())
}
