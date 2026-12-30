//! Portable package format and integrity checks, independent of external services.
use super::*;

const LIMITS: PackageLimits = PackageLimits::DEFAULT;
const README_PATH: &str = "README.md";
const MAX_WASM: u64 = LIMITS.wasm_bytes;

fn read_archive(path: &Path) -> anyhow::Result<(Vec<u8>, Vec<u8>)> {
    let mut members = archive_members(fs::File::open(path)?, LIMITS)?;
    Ok((
        members.remove(MANIFEST).context("missing manifest")?,
        members.remove(WASM).context("missing Wasm")?,
    ))
}

fn input() -> PackageInput {
    PackageInput {
        name: "example".into(),
        version: "1.2.3".into(),
        description: Some("test".into()),
        tags: serde_json::json!(["test"]),
        metadata: serde_json::json!({"owner":"test"}),
        abi: resolve_declaration("vigilo:evaluator", "evaluator-world", "evaluator", "1.0.0")
            .unwrap()
            .identity()
            .clone(),
        wasm: b"fixture bytes; host compilation is a separate boundary".to_vec(),
    }
}

#[test]
fn archives_are_deterministic_round_trip_exactly_and_never_overwrite() {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first.tar.gz");
    let second = dir.path().join("second.tar.gz");
    write(&first, input(), Files::new(), LIMITS).unwrap();
    write(&second, input(), Files::new(), LIMITS).unwrap();
    let before = fs::read(&first).unwrap();
    assert_eq!(before, fs::read(&second).unwrap());
    let loaded = load(&first, LIMITS).unwrap().unwrap().input;
    assert_eq!(loaded.wasm, input().wasm);
    assert_eq!(loaded.name, "example");
    assert_eq!(loaded.version, "1.2.3");
    assert_eq!(loaded.tags, input().tags);
    assert_eq!(loaded.metadata, input().metadata);
    assert_eq!(loaded.abi, input().abi);
    assert!(write(&first, input(), Files::new(), LIMITS).is_err());
    assert_eq!(fs::read(&first).unwrap(), before);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
}

#[test]
fn unpacked_packages_validate_hashes_identity_and_format_without_source_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("package.tar.gz");
    write(&path, input(), Files::new(), LIMITS).unwrap();
    let (manifest, wasm) = read_archive(&path).unwrap();
    fs::write(dir.path().join(MANIFEST), &manifest).unwrap();
    fs::write(dir.path().join(WASM), &wasm).unwrap();
    assert_eq!(load(dir.path(), LIMITS).unwrap().unwrap().input.wasm, wasm);
    let original = String::from_utf8(manifest).unwrap();
    for (from, to) in [
        (FORMAT, "unknown"),
        ("evaluator.wasm", "../outside.wasm"),
        ("name = \"example\"", "name = \"bad/name\""),
        ("1.2.3", "not-semver"),
        ("evaluator-world", "unknown-world"),
        (input().abi.contract_hash.as_str(), "wrong"),
        (blake3::hash(&wasm).to_hex().as_str(), "wrong"),
    ] {
        fs::write(dir.path().join(MANIFEST), original.replace(from, to)).unwrap();
        assert!(
            load(dir.path(), LIMITS).is_err(),
            "accepted mutation {from}"
        );
    }
    fs::write(
        dir.path().join(MANIFEST),
        format!("unknown = 1\n{original}"),
    )
    .unwrap();
    assert!(load(dir.path(), LIMITS).is_err());
    fs::write(dir.path().join(MANIFEST), original).unwrap();
    fs::write(dir.path().join(WASM), b"tampered").unwrap();
    assert!(load(dir.path(), LIMITS).is_err());
}

#[test]
fn source_directories_remain_distinct_and_reads_are_bounded() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join(MANIFEST),
        "[package]\nmanifest='Cargo.toml'\n",
    )
    .unwrap();
    assert!(load(dir.path(), LIMITS).unwrap().is_none());
    assert_eq!(read_bounded(&b"abcd"[..], 4).unwrap(), b"abcd");
    assert!(read_bounded(&b"abcde"[..], 4).is_err());
    assert!(read_bounded(&b"a"[..], 0).is_err());
    fs::write(
        dir.path().join(MANIFEST),
        vec![b' '; MAX_MANIFEST as usize + 1],
    )
    .unwrap();
    assert!(load(dir.path(), LIMITS).is_err());
}

fn archive(entries: &[(&str, &[u8], u8)], declared_size: Option<u64>) -> Vec<u8> {
    let mut tar = Vec::new();
    for (name, bytes, kind) in entries {
        let mut header = tar::Header::new_ustar();
        header.as_mut_bytes()[..name.len()].copy_from_slice(name.as_bytes());
        header.set_entry_type(tar::EntryType::new(*kind));
        header.set_size(declared_size.unwrap_or(bytes.len() as u64));
        header.set_cksum();
        tar.extend_from_slice(header.as_bytes());
        tar.extend_from_slice(bytes);
        tar.resize(tar.len().div_ceil(512) * 512, 0);
    }
    tar.resize(tar.len() + 1024, 0);
    let mut encoder = GzBuilder::new()
        .mtime(0)
        .write(Vec::new(), Compression::default());
    encoder.write_all(&tar).unwrap();
    encoder.finish().unwrap()
}

#[test]
fn portable_archive_accepts_readme_and_declared_relative_asset() {
    let directory = tempfile::tempdir().unwrap();
    let output = directory.path().join("plain.tar.gz");
    write(&output, input(), Files::new(), LIMITS).unwrap();
    let (manifest, wasm) = read_archive(&output).unwrap();
    let readme = b"See [input](assets/input.json).\n";
    let asset = b"{}\n";
    let manifest = format!(
        "{}\n[files]\n\"README.md\" = \"{}\"\n\"assets/input.json\" = \"{}\"\n",
        String::from_utf8(manifest)
            .unwrap()
            .replace(FORMAT, "vigilo/evaluator-package/v2"),
        blake3::hash(readme).to_hex(),
        blake3::hash(asset).to_hex(),
    );
    let bytes = archive(
        &[
            (MANIFEST, manifest.as_bytes(), b'0'),
            (WASM, &wasm, b'0'),
            ("README.md", readme, b'0'),
            ("assets/input.json", asset, b'0'),
        ],
        None,
    );
    assert_eq!(
        load_archive(bytes.as_slice(), LIMITS).unwrap().input.wasm,
        wasm
    );
}

#[test]
fn a_readme_without_local_dependencies_is_a_complete_documented_package() {
    let root = tempfile::tempdir().unwrap();
    let readme = b"# Evaluator\n\n[Home](https://example.org/)\n";
    fs::write(root.path().join(README_PATH), readme).unwrap();
    let files = read_source(root.path(), LIMITS).unwrap();
    let output = root.path().join("readme.tar.gz");
    let summary = write(&output, input(), files, LIMITS).unwrap();
    let verified = load(&output, LIMITS).unwrap().unwrap();
    assert_eq!(
        verified.files,
        Files::from([(README_PATH.into(), readme.to_vec())])
    );
    assert_eq!(verified.summary.publication_id, summary.publication_id);
    let (manifest, _) = read_archive(&output).unwrap();
    assert!(
        String::from_utf8(manifest)
            .unwrap()
            .contains(DOCUMENTED_FORMAT)
    );
}

#[test]
fn source_packaging_discovers_markdown_links_and_fingerprints_their_exact_bytes() {
    let source = tempfile::tempdir().unwrap();
    fs::create_dir(source.path().join("examples")).unwrap();
    let readme = concat!(
        "# Example\n\n[Example][input] [heading](#example) [site](https://example.org)\n\n",
        "[input]: ./examples/sample%20input.json#data\n\n",
        "`[ignored](missing.txt)`\n",
    )
    .as_bytes();
    fs::write(source.path().join("README.md"), readme).unwrap();
    let asset = source.path().join("examples/sample input.json");
    fs::write(&asset, b"{\"score\":1}").unwrap();
    fs::write(source.path().join("examples/unused.json"), b"{}").unwrap();
    let files = read_source(source.path(), LIMITS).unwrap();
    assert_eq!(
        files.keys().map(String::as_str).collect::<Vec<_>>(),
        ["README.md", "examples/sample input.json"]
    );
    let output = source.path().join("app.tar.gz");
    let first = write(&output, input(), files, LIMITS).unwrap();
    let original = fs::read(&output).unwrap();
    let verified = load_archive(original.as_slice(), LIMITS).unwrap();
    assert_eq!(verified.summary.publication_id, first.publication_id);
    assert_eq!(verified.files["README.md"], readme);
    assert_eq!(
        verified.files["examples/sample input.json"],
        b"{\"score\":1}"
    );

    let (manifest, wasm) = read_archive(&output).unwrap();
    let manifest = format!("# Repacked\n{}", String::from_utf8(manifest).unwrap());
    let repacked = archive(
        &[
            ("examples/sample input.json", b"{\"score\":1}", b'0'),
            ("README.md", readme, b'0'),
            (WASM, &wasm, b'0'),
            (MANIFEST, manifest.as_bytes(), b'0'),
        ],
        None,
    );
    assert_ne!(repacked, original);
    let repacked = load_archive(repacked.as_slice(), LIMITS).unwrap();
    assert_eq!(repacked.summary.publication_id, first.publication_id);
    assert_eq!(repacked.files, verified.files);

    fs::write(asset, b"{\"score\":2}").unwrap();
    let files = read_source(source.path(), LIMITS).unwrap();
    let changed = write(
        &source.path().join("changed.tar.gz"),
        input(),
        files,
        LIMITS,
    )
    .unwrap();
    assert_ne!(changed.publication_id, first.publication_id);
    assert_eq!(changed.artifact_blake3, first.artifact_blake3);
}

#[test]
fn missing_unsafe_or_unsupported_readme_dependencies_fail_closed() {
    let root = tempfile::tempdir().unwrap();
    for link in [
        "missing.json",
        "../private.json",
        "assets/%2e%2e/private.json",
        "assets%2fprivate.json",
        "%2Fprivate.json",
        "assets/%5Cprivate.json",
        "//example.org/private.json",
        "/shared/private.json",
        "httpsx://example.org/",
        "javascript:alert(1)",
        "assets/bad%g0.json",
        "unsupported.mp4",
    ] {
        fs::write(root.path().join("README.md"), format!("[asset]({link})")).unwrap();
        assert!(read_source(root.path(), LIMITS).is_err(), "accepted {link}");
    }
    fs::write(root.path().join("README.md"), [0xFF]).unwrap();
    assert!(read_source(root.path(), LIMITS).is_err());
}

#[cfg(unix)]
#[test]
fn source_and_unpacked_portable_members_reject_symlinks_at_any_depth() {
    use std::os::unix::fs::symlink;

    let target = tempfile::tempdir().unwrap();
    fs::write(target.path().join("file.json"), "{}").unwrap();
    let root = tempfile::tempdir().unwrap();
    let readme = root.path().join("README.md");
    fs::write(&readme, "[file](nested/file.json)").unwrap();
    symlink(target.path(), root.path().join("nested")).unwrap();
    assert!(read_source(root.path(), LIMITS).is_err());
    fs::remove_file(root.path().join("nested")).unwrap();
    fs::create_dir(root.path().join("nested")).unwrap();
    symlink(
        target.path().join("file.json"),
        root.path().join("nested/file.json"),
    )
    .unwrap();
    assert!(read_source(root.path(), LIMITS).is_err());

    let output = root.path().join("verified.tar.gz");
    let files = Files::from([
        (README_PATH.into(), fs::read(&readme).unwrap()),
        ("nested/file.json".into(), b"{}".to_vec()),
    ]);
    write(&output, input(), files, LIMITS).unwrap();
    let (manifest, wasm) = read_archive(&output).unwrap();
    fs::write(root.path().join(MANIFEST), manifest).unwrap();
    fs::write(root.path().join(WASM), wasm).unwrap();
    assert!(load(root.path(), LIMITS).is_err());

    fs::remove_file(&readme).unwrap();
    symlink(target.path().join("file.json"), &readme).unwrap();
    assert!(read_source(root.path(), LIMITS).is_err());
}

#[test]
fn archive_limits_and_declared_file_digests_apply_to_verified_packages() {
    let root = tempfile::tempdir().unwrap();
    let output = root.path().join("valid.tar.gz");
    let readme = b"[file](asset.json)";
    let files = Files::from([
        (README_PATH.into(), readme.to_vec()),
        ("asset.json".into(), b"{}".to_vec()),
    ]);
    write(&output, input(), files.clone(), LIMITS).unwrap();
    let bytes = fs::read(&output).unwrap();
    let exact = PackageLimits {
        archive_bytes: bytes.len() as u64,
        wasm_bytes: input().wasm.len() as u64,
        readme_bytes: readme.len() as u64,
        asset_bytes: 2,
        documentation_bytes: readme.len() as u64 + 2,
        file_count: 4,
    };
    assert!(load_archive(bytes.as_slice(), exact).is_ok());
    for narrow in [
        PackageLimits {
            archive_bytes: exact.archive_bytes - 1,
            ..exact
        },
        PackageLimits {
            wasm_bytes: exact.wasm_bytes - 1,
            ..exact
        },
        PackageLimits {
            readme_bytes: exact.readme_bytes - 1,
            ..exact
        },
        PackageLimits {
            asset_bytes: 1,
            ..exact
        },
        PackageLimits {
            documentation_bytes: exact.documentation_bytes - 1,
            ..exact
        },
        PackageLimits {
            file_count: 3,
            ..exact
        },
        PackageLimits {
            archive_bytes: 0,
            ..exact
        },
        PackageLimits {
            wasm_bytes: u64::MAX,
            ..exact
        },
    ] {
        assert!(
            load_archive(bytes.as_slice(), narrow).is_err(),
            "accepted {narrow:?}"
        );
        let rejected = root.path().join("rejected.tar.gz");
        assert!(write(&rejected, input(), files.clone(), narrow).is_err());
        assert!(!rejected.exists());
    }

    let (manifest, wasm) = read_archive(&output).unwrap();
    let required = [
        (MANIFEST, manifest.as_slice(), b'0'),
        (WASM, wasm.as_slice(), b'0'),
    ];
    for supporting in [
        vec![(README_PATH, readme.as_slice(), b'0')],
        vec![
            (README_PATH, readme.as_slice(), b'0'),
            ("asset.json", b"[]", b'0'),
        ],
        vec![
            (README_PATH, readme.as_slice(), b'0'),
            ("asset.json", b"{}", b'0'),
            ("extra.txt", b"x", b'0'),
        ],
        vec![
            (README_PATH, readme.as_slice(), b'0'),
            ("asset.json", b"{}", b'2'),
        ],
    ] {
        let entries = required.into_iter().chain(supporting).collect::<Vec<_>>();
        assert!(load_archive(archive(&entries, None).as_slice(), LIMITS).is_err());
    }

    let mut expanded_padding = GzBuilder::new()
        .mtime(0)
        .write(Vec::new(), Compression::fast());
    expanded_padding
        .write_all(&vec![0; exact.expanded_bytes().unwrap() as usize])
        .unwrap();
    let mut oversized = bytes;
    oversized.extend(expanded_padding.finish().unwrap());
    let limit = PackageLimits {
        archive_bytes: oversized.len() as u64,
        ..exact
    };
    assert!(load_archive(oversized.as_slice(), limit).is_err());
}

#[test]
fn archives_reject_unsafe_paths_types_duplicates_missing_and_oversized_members() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bad.tar.gz");
    let cases = [
        vec![("../outside", b"".as_slice(), b'0')],
        vec![("/evaluator.wasm", b"".as_slice(), b'0')],
        vec![("nested/evaluator.wasm", b"".as_slice(), b'0')],
        vec![("Vigilo.toml", b"".as_slice(), b'2')],
        vec![("Vigilo.toml", b"".as_slice(), b'1')],
        vec![("Vigilo.toml", b"".as_slice(), b'5')],
        vec![
            ("Vigilo.toml", b"".as_slice(), b'0'),
            ("Vigilo.toml", b"".as_slice(), b'0'),
        ],
        vec![("Vigilo.toml", b"".as_slice(), b'0')],
    ];
    for entries in cases {
        fs::write(&path, archive(&entries, None)).unwrap();
        assert!(read_archive(&path).is_err(), "accepted {entries:?}");
    }
    fs::write(&path, archive(&[(WASM, b"", b'0')], Some(MAX_WASM + 1))).unwrap();
    assert!(
        read_archive(&path)
            .unwrap_err()
            .to_string()
            .contains("byte limit")
    );
    assert!(!dir.path().join("outside").exists());
}

#[test]
fn truncated_corrupt_and_trailing_archives_fail_without_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("package.tar.gz");
    write(&path, input(), Files::new(), LIMITS).unwrap();
    let original = fs::read(&path).unwrap();
    for end in [0, 4, original.len() / 2, original.len() - 1] {
        fs::write(&path, &original[..end]).unwrap();
        assert!(load(&path, LIMITS).is_err());
    }
    let mut corrupted = original.clone();
    let last = corrupted.len() - 1;
    corrupted[last] ^= 1;
    fs::write(&path, corrupted).unwrap();
    assert!(load(&path, LIMITS).is_err());
    let mut trailing = original;
    trailing.extend(archive(&[("extra", b"x", b'0')], None));
    fs::write(&path, trailing).unwrap();
    assert!(load(&path, LIMITS).is_err());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn directory_members_must_be_regular_files_and_invalid_writes_leave_no_artifact() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join(MANIFEST)).unwrap();
    assert!(load(dir.path(), LIMITS).is_err());
    let mut bad = input();
    bad.name = "invalid/name".into();
    let output = dir.path().join("bad.tar.gz");
    assert!(write(&output, bad, Files::new(), LIMITS).is_err());
    assert!(!output.exists());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn host_reader_uses_the_same_exact_archive_and_integrity_contract_as_files() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("portable.tar.gz");
    write(&path, input(), Files::new(), LIMITS).unwrap();
    let bytes = fs::read(&path).unwrap();
    let file = load(&path, LIMITS).unwrap().unwrap().input;
    let reader = load_archive(bytes.as_slice(), LIMITS).unwrap().input;
    assert_eq!(reader.name, file.name);
    assert_eq!(reader.version, file.version);
    assert_eq!(reader.wasm, file.wasm);
    assert_eq!(reader.abi, file.abi);
    assert_eq!(reader.description, file.description);
    assert_eq!(reader.tags, file.tags);
    assert_eq!(reader.metadata, file.metadata);
    for end in [0, 4, bytes.len() / 2, bytes.len() - 1] {
        assert!(
            load_archive(&bytes[..end], LIMITS).is_err(),
            "accepted truncated reader at {end}"
        );
    }
    assert!(
        load_archive(
            archive(&[("../outside", b"", b'0')], None).as_slice(),
            LIMITS
        )
        .is_err()
    );
    assert!(
        load_archive(
            archive(&[(WASM, b"", b'0')], Some(MAX_WASM + 1)).as_slice(),
            LIMITS
        )
        .is_err()
    );
    let mut corrupt = bytes.clone();
    let last = corrupt.len() - 1;
    corrupt[last] ^= 1;
    assert!(load_archive(corrupt.as_slice(), LIMITS).is_err());
    let (manifest, mut wasm) = read_archive(&path).unwrap();
    wasm.push(1);
    assert!(
        load_archive(
            archive(&[(MANIFEST, &manifest, b'0'), (WASM, &wasm, b'0')], None).as_slice(),
            LIMITS
        )
        .is_err()
    );
    assert_eq!(
        fs::read_dir(directory.path()).unwrap().count(),
        1,
        "reader parsing creates no files"
    );
}

#[test]
fn source_rejects_readme_dependencies_in_dev() -> anyhow::Result<()> {
    let source = tempfile::tempdir()?;
    let root = source.path();
    fs::create_dir(root.join("dev"))?;
    fs::write(root.join("dev/sample.json"), b"{}")?;
    fs::write(root.join("README.md"), "No dependencies")?;
    assert_eq!(read_source(root, LIMITS)?.len(), 1);
    for link in ["dev/sample.json", "./%64ev/sample.json#result"] {
        fs::write(root.join("README.md"), format!("[sample]({link})"))?;
        assert!(
            read_source(root, LIMITS).is_err(),
            "packaged private README dependency {link}"
        );
    }
    Ok(())
}

#[test]
fn publication_id_matches_verified_content_vectors() -> anyhow::Result<()> {
    let vectors: serde_json::Value = serde_json::from_str(include_str!(
        "../../fixtures/examples/evaluator-publication-id/vectors.json"
    ))?;
    let mut mismatches = Vec::new();
    for row in vectors["valid"].as_array().unwrap() {
        let case = row["case"].as_str().unwrap();
        let manifest = row["manifest"].as_str().unwrap();
        let mut frame = Vec::new();
        identity::encode(&toml::from_str(manifest)?, |part| {
            frame.extend_from_slice(part)
        })?;
        let hex = frame
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_eq!(hex, row["encoded_hex"], "{case}");
        let hex = row
            .get("wasm_hex")
            .unwrap_or(&vectors["wasm_hex"])
            .as_str()
            .unwrap();
        let wasm = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
            .collect::<Result<Vec<_>, _>>()?;
        let mut members = vec![
            (MANIFEST, manifest.as_bytes(), b'0'),
            (WASM, wasm.as_slice(), b'0'),
        ];
        if let Some(files) = row["files"].as_object() {
            for (name, content) in files {
                members.push((name.as_str(), content.as_str().unwrap().as_bytes(), b'0'));
            }
        }
        let verified =
            decode(archive(&members, None).as_slice(), LIMITS).with_context(|| case.to_string())?;
        let data = serde_json::to_value(verified.summary)?;
        if data["publication_id"] != row["publication_id"] || data.get("fingerprint").is_some() {
            mismatches.push(case);
        }
    }
    assert!(
        mismatches.is_empty(),
        "expected a single canonical publication_id for {mismatches:?}"
    );
    Ok(())
}

#[test]
fn publication_id_manifest_limit_applies_before_ignoring_comments() -> anyhow::Result<()> {
    let vectors: serde_json::Value = serde_json::from_str(include_str!(
        "../../fixtures/examples/evaluator-publication-id/vectors.json"
    ))?;
    let row = &vectors["valid"][0];
    let mut bytes = row["manifest"].as_str().unwrap().as_bytes().to_vec();
    bytes.push(b'#');
    bytes.resize(MAX_MANIFEST as usize, b'x');
    let read = |manifest: &[u8]| {
        let archive = archive(
            &[
                (MANIFEST, manifest, b'0'),
                (WASM, b"\0asm\x0d\0\x01\0", b'0'),
            ],
            None,
        );
        load_archive(archive.as_slice(), LIMITS)
    };
    let summary = serde_json::to_value(read(&bytes)?.summary)?;
    bytes.push(b'x');
    assert!(read(&bytes).is_err());
    assert_eq!(summary["publication_id"], row["publication_id"]);
    Ok(())
}

#[test]
fn publication_id_generated_metadata_corpus() -> anyhow::Result<()> {
    let vectors: serde_json::Value = serde_json::from_str(include_str!(
        "../../fixtures/examples/evaluator-publication-id/vectors.json"
    ))?;
    let mut manifest: Manifest = toml::from_str(vectors["valid"][0]["manifest"].as_str().unwrap())?;
    let mut ids = std::collections::HashSet::new();
    let mut corpus = blake3::Hasher::new();
    for i in 0..4096 {
        let fields = &mut manifest.package.metadata;
        fields.insert("n".into(), toml::Value::Integer(i));
        fields.insert(
            "list".into(),
            toml::Value::Array(vec![
                toml::Value::Boolean(i % 2 == 0),
                toml::Value::String("x".repeat((i % 257) as usize)),
                toml::Value::Float(i as f64 / 16.0),
            ]),
        );
        assert!(
            ids.insert(identity::compute(&manifest)?),
            "duplicate ID at {i}"
        );
        identity::encode(&manifest, |part| {
            corpus.update(part);
        })?;
    }
    // Independent Python struct.pack encoder and b3sum over consecutive frames.
    assert_eq!(
        corpus.finalize().to_hex().as_str(),
        "aed5b52e123c892ff9837bc21b0bbf5335c7678bf9c2672dec6df70144b2d199"
    );
    Ok(())
}

#[test]
fn publication_id_commits_each_companion_field() -> anyhow::Result<()> {
    // Isolate the encoder. Some edits alone would also invalidate the sidecar.
    let source = include_str!("../../fixtures/examples/evaluator-companions/Vigilo.toml");
    let original: Manifest = toml::from_str(source)?;
    let mut ids = std::collections::HashSet::from([identity::compute(&original)?]);
    type Edit = fn(&mut companions::Summary);
    let edits: &[Edit] = &[
        |s| s.inventory_bytes += 1,
        |s| s.inventory_blake3 = "00".repeat(32),
        |s| s.root_bytes += 1,
        |s| s.root_blake3 = "00".repeat(32),
        |s| s.task_types.push("other".into()),
        |s| s.collections.reverse(),
        |s| s.collections[0].name = "other".into(),
        |s| s.collections[0].description = Some(String::new()),
        |s| s.collections[0].case_count += 1,
        |s| s.collections[0].file_count += 1,
        |s| s.collections[0].tasks[0] = 1,
    ];
    for (i, edit) in edits.iter().enumerate() {
        let mut manifest: Manifest = toml::from_str(source)?;
        edit(manifest.cases.as_mut().unwrap());
        assert!(
            ids.insert(identity::compute(&manifest)?),
            "duplicate after edit {i}"
        );
    }
    Ok(())
}

#[test]
fn publication_id_source_metadata_round_trip_and_loss_rejection() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("package.tar.gz");
    let mut source = input();
    for value in ["nan", "inf", "-inf"] {
        let metadata: toml::Table = toml::from_str(&format!("v=[{value}]"))?;
        let mut invalid = input();
        invalid.metadata = serde_json::to_value(metadata)?;
        assert!(write(&path, invalid, Files::new(), LIMITS).is_err());
        assert!(!path.exists());
    }
    let typed: toml::Table = toml::from_str("v=[2024-02-29T01:02:03.123456789-03:30,-0.0]")?;
    source.metadata = serde_json::to_value(typed)?;
    let summary = write(&path, source, Files::new(), LIMITS)?;
    let (manifest, _) = read_archive(&path)?;
    let text = std::str::from_utf8(&manifest)?;
    assert!(text.contains("2024-02-29T01:02:03.123456789-03:30"));
    assert!(text.contains("-0.0"));
    assert_eq!(
        summary.publication_id,
        load(&path, LIMITS)?.unwrap().summary.publication_id
    );
    Ok(())
}
