//! Drive production verification from the frozen corpus. Re-sign semantic
//! mutations with disposable keys so failures reach the intended validator.
use super::*;
use crate::{
    contracts::official::{
        self,
        Position,
    },
    core_evaluators::directory::{
        Change,
        evaluate,
    },
};

pub(super) fn envelope(p: &SignedOfficialManifest) -> Vec<u8> {
    manifest(&[
        (&p.manifest, "application/json"),
        (&p.signature, "application/jose+json"),
    ])
}
fn signed(bytes: Vec<u8>, sign: &impl Fn(&[u8]) -> Vec<u8>) -> SignedOfficialManifest {
    SignedOfficialManifest {
        signature: sign(&bytes),
        manifest: bytes,
    }
}

#[test]
fn verified_chain_decisions_match_every_frozen_checkpoint() -> Result<()> {
    let v = vectors();
    let trust = trust();
    let load = |name: &str| Snapshot::authenticate(&trust, proof(name));
    let cases = read(&file("checkpoints.json"));
    assert_eq!(cases.as_array().unwrap().len(), 10);
    for case in cases.as_array().unwrap() {
        let head = case["head"].as_str().map(|n| load(n).unwrap().head());
        let names = case["chain"].as_array().unwrap();
        let chain = names
            .iter()
            .map(|n| load(n.as_str().unwrap()))
            .collect::<Result<Vec<_>>>()?;
        let name = names[0].as_str().unwrap();
        let manifest = envelope(chain[0].proof());
        let pinned = (case["mode"] == "pinned").then(|| {
            (
                v["directories"][name]["pin"].as_str().unwrap(),
                manifest.as_slice(),
            )
        });
        let (decision, after) = match evaluate(head, &chain, pinned) {
            Ok((change, h)) => (
                match change {
                    Change::Establish => "establish",
                    Change::Advance => "advance",
                    Change::Replay => "replay",
                    Change::Historical => "historical",
                }
                .to_owned(),
                h,
            ),
            Err(e) => (e.to_string(), head),
        };
        assert_eq!(case["result"], decision, "{case}");
        assert_eq!(after, Some(load(case["after"].as_str().unwrap())?.head()));
    }
    Ok(())
}

#[test]
fn snapshot_selectors_and_original_proofs_bind_both_digests() -> Result<()> {
    let v = vectors();
    let t = trust();
    let root = Snapshot::authenticate(&t, proof("current"))?;
    let m = envelope(root.proof());
    let selector = v["directories"]["current"]["pin"].as_str().unwrap();
    root.check_pin(selector, &m)?;
    root.check_name_position(Position::Inline(1))?;
    assert!(root.check_name_position(Position::Inline(2)).is_err());
    assert!(
        root.check_name_position(Position::Page {
            index: 0,
            offset: 0
        })
        .is_err()
    );
    for i in [0, 32] {
        let mut b = URL_SAFE_NO_PAD.decode(&selector[3..])?;
        b[i] ^= 1;
        assert!(
            root.check_pin(&format!("v1.{}", URL_SAFE_NO_PAD.encode(b)), &m)
                .is_err()
        );
    }
    assert!(root.check_pin(&format!("{selector}="), &m).is_err());
    assert!(root.check_pin(selector, &m[1..]).is_err());
    for (i, (name, authority, version)) in [
        ("sample", "historical", "1.0.0"),
        ("sentiment-basic-en", "record", "0.2.0"),
    ]
    .iter()
    .enumerate()
    {
        let page = file(&format!("{name}.json"));
        let n = &root.inline()[i];
        let summary = n.summary()?;
        assert_eq!(summary.name.as_str(), *name);
        assert_eq!(summary.latest, *version);
        n.check_version_position(Position::Page {
            index: 0,
            offset: 0,
        })?;
        for pos in [
            Position::Inline(1),
            Position::Page {
                index: 0,
                offset: 1,
            },
            Position::Page {
                index: 1,
                offset: 0,
            },
        ] {
            assert!(n.check_version_position(pos).is_err());
        }
        assert!(n.history(0, &page[1..]).is_err());
        let h = n.history(0, &page)?;
        let m = envelope(&proof(authority));
        assert!(h.authenticate(&t, "9.9.9", &m, proof(authority)).is_err());
        assert!(
            h.authenticate(&t, version, &m[1..], proof(authority))
                .is_err()
        );
        assert!(h.authenticate(&t, version, &m, proof("current")).is_err());
        let verified = h.authenticate(&t, version, &m, proof(authority))?;
        let row = h.version(0)?;
        assert!(h.version(1).is_err());
        assert_eq!(row.reference.as_str(), format!("vigilo/{name}:{version}"));
        assert!(row.compatible);
        assert_eq!(row.archive_bytes, summary.archive_bytes);
        let detail = verified.detail()?;
        assert_eq!(
            detail.authority,
            if i == 0 {
                official::Authority::Catalog
            } else {
                official::Authority::Record
            }
        );
        assert_eq!(
            detail.artifact_bytes,
            if i == 0 {
                None
            } else {
                read(&file("record.json"))["artifact"]["bytes"].as_u64()
            }
        );
        let limits = crate::evaluator_package::PackageLimits::default();
        use crate::operations::evaluators::official::check_sizes;
        check_sizes(&detail, limits)?;
        assert!(
            check_sizes(
                &detail,
                crate::evaluator_package::PackageLimits {
                    archive_bytes: row.archive_bytes - 1,
                    ..limits
                }
            )
            .is_err()
        );
        assert_eq!(
            check_sizes(
                &detail,
                crate::evaluator_package::PackageLimits {
                    wasm_bytes: 1,
                    ..limits
                }
            )
            .is_err(),
            i != 0
        );
        assert_eq!(detail.proof_manifest_digest, sha(&m));
        assert_eq!(
            detail.signer_id,
            read(&page)["versions"][0]["proof"]["signer_id"]
        );
        assert_eq!(
            serde_json::to_value(&detail.version)?,
            serde_json::to_value(&row)?
        );
        let response = official::AsOf {
            change: Change::Historical,
            snapshot: official::SnapshotPin::parse(selector)?,
            generation: root.generation(),
            result: official::Selection::Exact(row.reference).preflight([Ok(detail)])?,
        };
        let rendered = serde_json::to_value(response)?;
        assert_eq!(rendered["snapshot"], selector);
        assert_eq!(
            rendered["result"]["releases"][0]["release"]["artifact_blake3"],
            if i == 0 {
                read(&file("historical.json"))["evaluators"][0]["artifact_blake3"].clone()
            } else {
                read(&file("record.json"))["artifact"]["blake3"].clone()
            }
        );
        let b = STANDARD.decode(
            if i == 0 {
                &v["historical_archive"]
            } else {
                &v["files"]["package.tar.gz"]
            }
            .as_str()
            .unwrap(),
        )?;
        if i == 0 {
            let payload = manifest(&[(&b, "application/gzip")]);
            verified.payload(&payload)?.archive(&b)?;
            assert!(verified.payload(&payload[1..]).is_err());
        }
        let p = crate::evaluator_package::decode(b.as_slice(), Default::default())?;
        verified.verify_package(&p, b.len() as u64, blake3::hash(&b))?;
        assert!(
            verified
                .verify_package(&p, b.len() as u64 + 1, blake3::hash(&b))
                .is_err()
        );
    }
    Ok(())
}

#[test]
fn valid_signatures_do_not_override_record_constraints() -> Result<()> {
    let (trust, sign) = fixture_for(Purpose::Record);
    let check = |v| VerifiedRecord::authenticate(&trust, signed(canonical(v), &sign));
    let valid = read(&file("record.json"));
    check(valid.clone())?;
    for (path, value) in [
        ("/evaluator_ref", json!("other/name:1.0.0")),
        ("/evaluator_ref", json!("vigilo/name:1.0.0-rc")),
        ("/publication_id", json!("v1:abc")),
        ("/source_commit", json!("A".repeat(40))),
        ("/wit/contract_hash", json!("0".repeat(64))),
        ("/wit/version", json!("9.0.0")),
        ("/archive/bytes", json!(0)),
        ("/artifact/bytes", json!((64 << 20) + 1)),
        ("/cases", Value::Null),
        ("/cases/groups/0/count", json!(257)),
        ("/cases/groups/1/first", json!(1)),
        ("/payload/digest", json!("blake3:invalid")),
        ("/documentation", json!("../README.md")),
    ] {
        let mut v = valid.clone();
        *v.pointer_mut(path).unwrap() = value;
        assert!(check(v).is_err(), "{path}");
    }
    let mut v = valid.clone();
    v["cases"]["summary"]["extra"] = json!(true);
    assert!(check(v).is_err());
    let mut duplicate = br#"{"archive":{},"#.to_vec();
    duplicate.extend_from_slice(&file("record.json")[1..]);
    assert!(VerifiedRecord::authenticate(&trust, signed(duplicate, &sign)).is_err());
    Ok(())
}

#[test]
fn signed_spill_and_page_limits_fail_closed() -> Result<()> {
    let (t, sign) = fixture_for(Purpose::Directory);
    let check = |root| Snapshot::authenticate(&t, signed(canonical(root), &sign));
    let base = read(&file("current.json"));
    let mut root = base.clone();
    root["names"] = json!([]);
    root["pages"] = json!([vectors()["names_range"]]);
    let snapshot = check(root.clone())?;
    let bytes = file("names.json");
    assert_eq!(snapshot.page(0, &bytes)?.len(), 2);
    snapshot.check_name_position(Position::Page {
        index: 0,
        offset: 1,
    })?;
    assert!(
        snapshot
            .check_name_position(Position::Page {
                index: 0,
                offset: 2
            })
            .is_err()
    );
    assert!(snapshot.page(0, &bytes[1..]).is_err());
    let mut wrong = root.clone();
    wrong["pages"][0]["last"] = json!("z");
    assert!(check(wrong)?.page(0, &bytes).is_err());
    let mut overlap = root.clone();
    overlap["names"] = base["names"].clone();
    assert!(check(overlap).is_err());
    for (n, ok) in [(100, true), (101, false)] {
        let mut v = base.clone();
        v["names"] = Value::Array(
            (0..n)
                .map(|i| {
                    let mut row = base["names"][0].clone();
                    row["name"] = format!("a{i:03}").into();
                    row
                })
                .collect(),
        );
        assert_eq!(check(v).is_ok(), ok);
    }
    for count in [200, 201] {
        let mut v = root.clone();
        v["pages"][0]["count"] = json!(count);
        assert_eq!(check(v).is_ok(), count == 200);
    }
    let mut b = canonical(base);
    b.resize(1 << 20, b' ');
    Snapshot::authenticate(&t, signed(b.clone(), &sign))?;
    b.push(b' ');
    assert!(Snapshot::authenticate(&t, signed(b, &sign)).is_err());
    Ok(())
}

#[test]
fn signed_nested_null_is_not_an_omitted_description() -> Result<()> {
    let (t, sign) = fixture_for(Purpose::Record);
    let mut v = read(&file("record.json"));
    v["cases"]["summary"]["collections"][0]["description"] = Value::Null;
    assert!(VerifiedRecord::authenticate(&t, signed(canonical(v), &sign)).is_err());
    Ok(())
}

#[test]
fn history_order_is_numeric_and_known_abi_changes_fail_before_selection() -> Result<()> {
    let (t, sign) = fixture_for(Purpose::Directory);
    let mut page = read(&file("sentiment-basic-en.json"));
    let mut first = page["versions"][0].clone();
    first["version"] = json!("0.10.0");
    first["publication_id"] = read(&file("sample.json"))["versions"][0]["publication_id"].clone();
    page["versions"].as_array_mut().unwrap().insert(0, first);
    let check = |page: &Value| -> Result<()> {
        let mut root = read(&file("current.json"));
        let row = &mut root["names"][1];
        row["latest"] = json!("0.10.0");
        let bytes = canonical(page.clone());
        row["history"][0] = json!({"first":"0.10.0","last":"0.2.0","count":2,"page":pin(&bytes)});
        let snapshot = Snapshot::authenticate(&t, signed(canonical(root), &sign))?;
        snapshot.inline()[1].history(0, &bytes)?;
        Ok(())
    };
    check(&page)?;
    let mut changed = page.clone();
    changed["versions"][0]["wit"]["contract_hash"] = json!("0".repeat(64));
    assert!(check(&changed).is_err());
    page["versions"].as_array_mut().unwrap().reverse();
    assert!(check(&page).is_err());
    Ok(())
}

#[test]
fn companion_group_boundaries_preserve_large_suites() -> Result<()> {
    let (t, sign) = fixture_for(Purpose::Record);
    for count in [256usize, 257, 996, 8193, 8194] {
        let mut record = read(&file("record.json"));
        let template = record["cases"]["groups"][0].clone();
        let index = record["cases"]["groups"][1].clone();
        let mut groups = Vec::new();
        for offset in (0..count).step_by(256) {
            let mut group = template.clone();
            group["first"] = offset.into();
            group["count"] = ((count - offset).min(256)).into();
            groups.push(group);
        }
        groups.push(index);
        record["cases"]["groups"] = groups.into();
        let result = VerifiedRecord::authenticate(&t, signed(canonical(record), &sign));
        assert_eq!(result.is_ok(), count <= 8193);
    }
    Ok(())
}

#[test]
fn publication_id_and_original_signer_are_independent_of_a_valid_directory_signature() -> Result<()>
{
    let (directory, sign) = fixture_for(Purpose::Directory);
    let t = trust();
    let original = proof("record");
    let m = envelope(&original);
    for pointer in ["/publication_id", "/proof/signer_id", "/archive/blake3"] {
        let mut page = read(&file("sentiment-basic-en.json"));
        let value = page["versions"][0].pointer_mut(pointer).unwrap();
        *value = if pointer == "/publication_id" {
            read(&file("sample.json"))["versions"][0]["publication_id"].clone()
        } else {
            json!("0".repeat(64))
        };
        let bytes = canonical(page);
        let mut current = read(&file("current.json"));
        current["names"][1]["history"][0]["page"] = pin(&bytes);
        let root = Snapshot::authenticate(&directory, signed(canonical(current), &sign))?;
        let history = root.inline()[1].history(0, &bytes)?;
        assert!(
            history
                .authenticate(&t, "0.2.0", &m, proof("record"))
                .is_err(),
            "{pointer}"
        );
    }
    Ok(())
}

#[test]
fn record_and_checkpoint_budgets_include_the_exact_limit() -> Result<()> {
    let (t, sign) = fixture_for(Purpose::Record);
    let mut b = file("record.json");
    b.resize(4 << 20, b' ');
    let mut release = signed(b, &sign);
    release.signature.resize(8192, b' ');
    let mut excess = SignedOfficialManifest {
        manifest: release.manifest.clone(),
        signature: release.signature.clone(),
    };
    excess.signature.push(b' ');
    assert!(VerifiedRecord::authenticate(&t, excess).is_err());
    let release = VerifiedRecord::authenticate(&t, release)?;
    let mut bytes = release.proof().manifest.clone();
    bytes.push(b' ');
    assert!(VerifiedRecord::authenticate(&t, signed(bytes, &sign)).is_err());

    let (t, sign) = fixture_for(Purpose::Directory);
    let mut chain = Vec::new();
    let mut root = read(&file("genesis.json"));
    for generation in 1..=17 {
        root["generation"] = generation.into();
        let bytes = canonical(root.clone());
        root["previous"] = pin(&bytes)["blake3"].clone();
        chain.push(Snapshot::authenticate(&t, signed(bytes, &sign))?);
    }
    assert!(evaluate(None, &chain[..16], None).is_ok());
    assert!(evaluate(None, &chain, None).is_err());
    Ok(())
}

#[test]
fn official_plan_rejects_partial_incompatible_and_excess_selections() -> Result<()> {
    let keys = trust();
    let snapshot = Snapshot::authenticate(&keys, proof("current"))?;
    let history = snapshot.inline()[0].history(0, &file("sample.json"))?;
    let verified = history.authenticate(
        &keys,
        "1.0.0",
        &envelope(&proof("historical")),
        proof("historical"),
    )?;
    let all = official::Selection::All;
    assert!(
        all.preflight([
            Ok(verified.detail()?),
            Err(anyhow::anyhow!("no compatible version"))
        ])
        .is_err()
    );
    assert!(
        all.preflight([Ok(verified.detail()?), Ok(verified.detail()?)])
            .is_err()
    );
    let mut incompatible = verified.detail()?;
    incompatible.version.compatible = false;
    assert!(all.preflight([Ok(incompatible)]).is_err());

    let latest = official::Selection::LatestCompatible(official::Name::parse("sample")?);
    latest.preflight([Ok(verified.detail()?)])?;
    assert!(latest.preflight([]).is_err());
    let mut yanked = verified.detail()?;
    yanked.version.state = official::State::Yanked;
    assert!(latest.preflight([Ok(yanked)]).is_err());

    // Vary only the projected metadata to exercise the aggregate checks.
    let choices = |n, bytes| {
        let verified = &verified;
        (0..n).map(move |i| {
            let mut item = verified.detail()?;
            item.version.reference =
                official::Exact::parse(&format!("vigilo/fixture-{i:02}:1.0.0"))?;
            item.version.archive_bytes = bytes;
            Ok(item)
        })
    };
    let plan = all.preflight(choices(16, 32 << 20))?;
    assert_eq!(serde_json::to_value(plan)?["archive_bytes"], 512 << 20);
    assert!(all.preflight(choices(17, 1)).is_err());
    assert!(all.preflight(choices(16, (32 << 20) + 1)).is_err());
    Ok(())
}
