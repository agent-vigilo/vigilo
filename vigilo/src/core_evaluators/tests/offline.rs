//! Exercise the filesystem source with the same logical objects as the
//! in-memory mirror. Only pinned, explicitly selected bytes are available.
#[path = "browse.rs"]
mod browse;
#[path = "resolve.rs"]
mod resolve;
use std::{
    path::{
        Path,
        PathBuf,
    },
    sync::Arc,
    time::{
        Duration,
        Instant,
    },
};

#[cfg(feature = "evaluator-abi-fixtures")]
pub(in crate::core_evaluators) use resolve::{
    catalog_install,
    native_install,
};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{
    core_evaluators::{
        record::Pin,
        source::{
            Budget,
            Reader,
            Repository,
            Source,
        },
    },
    evaluator_companions::CompanionLimits,
    operations::evaluators::official::{
        Authorities,
        BrowsePage,
        Change,
        Checkpoint,
        Client,
        Exact,
        PageRequest,
        Query,
        ResolvedSnapshot,
        Selection,
        SnapshotPin,
    },
};

const NATIVE: &str = "sentiment-basic-en";

fn budget(reads: u64) -> Budget {
    Budget {
        reads,
        bytes: 16 << 20,
        deadline: Instant::now() + Duration::from_secs(30),
    }
}

fn write_mirror(path: &Path, mirror: Mirror) -> Result<()> {
    for (name, bytes) in mirror.files {
        if name.ends_with("/current") {
            continue;
        }
        let file = path.join(name);
        fs::create_dir_all(file.parent().unwrap())?;
        fs::write(file, bytes)?;
    }
    Ok(())
}

fn reader(path: &Path, pin: &str) -> Result<Reader> {
    let mut limits = CompanionLimits::default();
    limits.transfer.concurrency = 1;
    limits.transfer.buffer_bytes = 37;
    Reader::offline(path.to_owned(), pin.to_owned(), limits, Default::default())
}

fn current() -> String {
    vectors()["directories"]["current"]["pin"]
        .as_str()
        .unwrap()
        .into()
}

fn page_pin(name: &str) -> Pin {
    let root = read(&file("current.json"));
    let index = if name == NATIVE { 1 } else { 0 };
    serde_json::from_value(root["names"][index]["history"][0]["page"].clone()).unwrap()
}

fn locator(root: &Path) -> PathBuf {
    root.join(format!(
        "directory/locators/page-{}",
        page_pin(NATIVE).blake3
    ))
}

fn scorer(source: &mut Source, snapshot: Snapshot, name: &str) -> Result<()> {
    let body = read(&snapshot.proof().manifest);
    let names;
    let names = if snapshot.inline().is_empty() {
        let p = serde_json::from_value(body["pages"][0]["page"].clone())?;
        names = snapshot.page(0, &source.page(&p)?)?;
        &names[..]
    } else {
        snapshot.inline()
    };
    let bytes = source.page(&page_pin(name))?;
    let history = names[if name == NATIVE { 1 } else { 0 }].history(0, &bytes)?;
    let row = &read(&bytes)["versions"][0];
    let repo = Repository::evaluator(name)?;
    let address = serde_json::from_value(row["proof"]["manifest"].clone())?;
    let (m, p) = source.original(&repo, &address)?;
    let payload = if name == NATIVE {
        read(&p.manifest)["payload"].clone()
    } else {
        row["payload"].clone()
    };
    let keys = trust();
    let release = history.authenticate(&keys, row["version"].as_str().unwrap(), &m, p)?;
    let m = source.payload(&repo, &serde_json::from_value(payload)?)?;
    let payload = release.payload(&m)?;
    let pin: Pin = serde_json::from_value(row["archive"].clone())?;
    source.archive(&repo, &payload, &pin, pin.bytes, |reader| {
        let package = crate::evaluator_package::decode(reader, Default::default())?;
        release.verify_package(&package, pin.bytes, blake3::Hash::from_hex(&pin.blake3)?)
    })
}

#[tokio::test]
async fn pinned_reads_replay_inline_and_spilled_originals_with_exact_budgets() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let (mirror, spill_keys, spill_pin) = spilled()?;
    write_mirror(temp.path(), mirror)?;
    let token = CancellationToken::new();
    for (pin, keys, name, n) in [
        (current(), trust(), "sample", 10),
        (
            vectors()["directories"]["third"]["pin"]
                .as_str()
                .unwrap()
                .to_owned(),
            trust(),
            NATIVE,
            10,
        ),
        (spill_pin, spill_keys, NATIVE, 12),
    ] {
        let source = reader(temp.path(), &pin)?;
        let keys = Arc::new(keys);
        source
            .read(keys.clone(), budget(n), &token, move |s, root| {
                scorer(s, root, name)
            })
            .await?;
        let err = source
            .read(keys, budget(n - 1), &token, move |s, root| {
                scorer(s, root, name)
            })
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("read budget exhausted"),
            "{err:#}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn exact_snapshot_bytes_and_pin_are_required_before_callback() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mirror = Mirror::load()?;
    let v = vectors();
    let d = &v["directories"]["current"];
    let total = ["body", "signature", "manifest"]
        .iter()
        .map(|k| d[k]["bytes"].as_u64().unwrap())
        .sum();
    write_mirror(temp.path(), mirror)?;
    let token = CancellationToken::new();
    let source = reader(temp.path(), &current())?;
    let keys = Arc::new(trust());
    source
        .read(
            keys.clone(),
            Budget {
                bytes: total,
                ..budget(3)
            },
            &token,
            |_, _| Ok(()),
        )
        .await?;
    let error = source
        .read(
            keys.clone(),
            Budget {
                bytes: total - 1,
                ..budget(3)
            },
            &token,
            |_, _| Ok(()),
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("byte budget exhausted"),
        "{error:#}"
    );
    assert!(reader(temp.path(), "latest").is_err());
    for offset in [0, 32] {
        let mut raw = URL_SAFE_NO_PAD.decode(&current()[3..])?;
        raw[offset] ^= 1;
        let wrong = reader(temp.path(), &format!("v1.{}", URL_SAFE_NO_PAD.encode(raw)))?;
        assert!(
            wrong
                .read(keys.clone(), budget(3), &token, |_, _| Ok(()))
                .await
                .is_err()
        );
    }
    for name in ["..", "Sample/other", "a:b", ""] {
        assert!(Repository::evaluator(name).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn missing_malformed_linked_or_swapped_locators_fail_closed() -> Result<()> {
    let temp = tempfile::tempdir()?;
    write_mirror(temp.path(), Mirror::load()?)?;
    let source = reader(temp.path(), &current())?;
    let path = locator(temp.path());
    let bytes = fs::read(&path)?;
    let other = temp.path().join("outside");
    fs::rename(&path, &other)?;
    let token = CancellationToken::new();
    let keys = Arc::new(trust());
    let read = || {
        source.read(keys.clone(), budget(5), &token, |s, _| {
            s.page(&page_pin(NATIVE))
        })
    };
    assert!(read().await.is_err());
    for replacement in [
        bytes[..70].to_vec(),
        [&bytes[..], b"\n"].concat(),
        vec![b'/'; 71],
    ] {
        fs::write(&path, replacement)?;
        assert!(read().await.is_err());
    }
    fs::remove_file(&path)?;
    fs::hard_link(&other, &path)?;
    assert!(read().await.is_err());
    fs::remove_file(&path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        symlink(&other, &path)?;
        assert!(read().await.is_err());
        fs::remove_file(&path)?;
        #[cfg(target_os = "linux")]
        {
            rustix::fs::mkfifoat(rustix::fs::CWD, &path, rustix::fs::Mode::RUSR)?;
            assert!(read().await.is_err());
            fs::remove_file(&path)?;
        }
        let dir = path.parent().unwrap();
        let moved = temp.path().join("moved");
        fs::rename(dir, &moved)?;
        fs::rename(&other, moved.join(path.file_name().unwrap()))?;
        symlink(&moved, dir)?;
        assert!(read().await.is_err());
        fs::remove_file(dir)?;
        fs::rename(&moved, dir)?;
    }
    #[cfg(not(unix))]
    fs::rename(&other, &path)?;
    assert_eq!(read().await?, file("sentiment-basic-en.json"));
    Ok(())
}

fn with_member<T>(
    s: &mut Source,
    group: usize,
    offset: usize,
    work: impl FnOnce(&mut dyn std::io::Read) -> Result<T>,
) -> Result<T> {
    let p = proof("record");
    let address = serde_json::from_value(read(&p.manifest)["payload"].clone())?;
    let record = VerifiedRecord::authenticate(&trust(), p)?;
    let repo = Repository::evaluator(NATIVE)?;
    let m = s.payload(&repo, &address)?;
    s.member(&repo, &record, &record.payload(&m)?, group, offset, work)
}

#[tokio::test]
async fn lazy_members_are_verified_before_exposure_and_scratch_is_reusable() -> Result<()> {
    let temp = tempfile::tempdir()?;
    write_mirror(temp.path(), Mirror::load()?)?;
    let source = reader(temp.path(), &current())?;
    let token = CancellationToken::new();
    for (group, offset) in [(0, 0), (0, 1), (0, 2), (1, 0)] {
        source
            .read(Arc::new(trust()), budget(7), &token, move |s, _| {
                with_member(s, group, offset, |reader| {
                    let bytes = std::io::copy(reader, &mut std::io::sink())?;
                    ensure!(bytes > 0);
                    Ok(())
                })
            })
            .await?;
    }
    let original = STANDARD.decode(
        vectors()["files"]["package.tar.gz.cases/inventory.jsonl"]
            .as_str()
            .unwrap(),
    )?;
    let path = temp.path().join(format!(
        "{}/blobs/{}",
        repository(NATIVE),
        &sha(&original)[7..]
    ));
    for bytes in [
        original[1..].to_vec(),
        [original.as_slice(), b"x"].concat(),
        vec![0; original.len()],
    ] {
        let expected = if bytes.len() == original.len() {
            "digest differs"
        } else {
            "size"
        };
        fs::write(&path, bytes)?;
        let err = source
            .read(Arc::new(trust()), budget(7), &token, |s, _| {
                with_member(s, 0, 0, |_| Ok(()))
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains(expected), "{err:#}");
    }
    fs::write(path, original)?;
    source
        .read(Arc::new(trust()), budget(7), &token, |s, _| {
            with_member(s, 0, 0, |_| Ok(()))
        })
        .await
}

#[tokio::test]
async fn replacement_group_cannot_authorize_another_index() -> Result<()> {
    let temp = tempfile::tempdir()?;
    write_mirror(temp.path(), substituted_index()?)?;
    let source = reader(temp.path(), &current())?;
    let err = source
        .read(
            Arc::new(trust()),
            budget(7),
            &CancellationToken::new(),
            |s, _| with_member(s, 1, 0, |_| Ok(())),
        )
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "mirror blob digest differs");
    Ok(())
}

fn authorities() -> Result<Authorities> {
    let pem = trust_pem();
    Authorities::from_pem(pem.as_bytes(), pem.as_bytes())
}

#[tokio::test]
async fn official_client_pins_history_and_preserves_verified_failure_context() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let pin = SnapshotPin::parse(&current())?;
    assert!(Checkpoint::new(0, pin.root).is_err());
    let keys = authorities()?;
    assert!(Authorities::from_pem(&[], trust_pem().as_bytes()).is_err());
    assert!(Authorities::from_pem(trust_pem().as_bytes(), &[]).is_err());
    let client = Client::offline(temp.path().into(), pin, keys)?
        .with_checkpoint(Checkpoint::new(100, [7; 32])?);
    let cancel = CancellationToken::new();
    let id = Exact::parse("vigilo/sample:1.0.0")?;
    let err = client.show(None, id.clone(), &cancel).await.err().unwrap();
    assert!(err.downcast_ref::<ResolvedSnapshot>().is_none());
    write_mirror(temp.path(), Mirror::load()?)?;
    let detail = client.show(None, id.clone(), &cancel).await?;
    assert_eq!(detail.snapshot, pin);
    assert_eq!(detail.change, Change::Historical);
    assert!(detail.checkpoint().is_none());
    let plan = client
        .resolve(Some(pin), Selection::Exact(id), &cancel)
        .await?;
    assert_eq!(plan.result.releases().len(), 1);
    assert_eq!(plan.change, Change::Historical);
    let missing = Exact::parse("vigilo/missing:1.0.0")?;
    let err = client.show(None, missing, &cancel).await.err().unwrap();
    assert_eq!(err.downcast_ref::<ResolvedSnapshot>().unwrap().0, pin);
    cancel.cancel();
    let err = client
        .resolve(None, Selection::All, &cancel)
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("cancelled"));
    Ok(())
}

#[tokio::test]
async fn cancellation_retains_admission_through_blocking_work_and_cleanup() -> Result<()> {
    let temp = tempfile::tempdir()?;
    write_mirror(temp.path(), Mirror::load()?)?;
    let source = Arc::new(reader(temp.path(), &current())?);
    let token = CancellationToken::new();
    let client = Client::rehearsal((*source).clone(), authorities()?);
    let first = client
        .browse(PageRequest::new(Query::List, Some(1), None, None)?, &token)
        .await?;
    let BrowsePage::Names(page) = first.result else {
        panic!("expected names")
    };
    let cursor = page.next.unwrap();
    let resume = || PageRequest::new(Query::List, None, None, Some(cursor.as_str()));
    let (started, ready) = tokio::sync::oneshot::channel();
    let (finish, hold) = std::sync::mpsc::channel();
    let (checked, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn({
        let source = source.clone();
        let token = token.clone();
        async move {
            source
                .read(Arc::new(trust()), budget(7), &token, move |s, _| {
                    with_member(s, 0, 0, |reader| {
                        started.send(()).unwrap();
                        hold.recv_timeout(Duration::from_secs(10))?;
                        checked.send(reader.read(&mut [0; 1]).is_err()).unwrap();
                        Ok(())
                    })
                })
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(10), ready).await??;
    token.cancel();
    assert!(task.await?.unwrap_err().to_string().contains("cancelled"));
    let other = CancellationToken::new();
    let queued_cancel = CancellationToken::new();
    let clone = client.with_checkpoint(Checkpoint::new(1, [0; 32])?);
    let mut queued_read = std::pin::pin!(clone.browse(resume()?, &queued_cancel));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut queued_read)
            .await
            .is_err()
    );
    queued_cancel.cancel();
    assert!(
        queued_read
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("cancelled")
    );
    let mut queued = budget(3);
    queued.deadline = Instant::now() + Duration::from_millis(50);
    let err = source
        .read(Arc::new(trust()), queued, &other, |_, _| Ok(()))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("deadline"), "{err}");
    finish.send(())?;
    assert!(
        tokio::time::timeout(Duration::from_secs(10), stopped).await??,
        "cancelled scratch reader still returned bytes"
    );
    let resumed = client.browse(resume()?, &other).await?;
    assert_eq!(resumed.snapshot, first.snapshot);
    assert_eq!(resumed.change, Change::Historical);
    Ok(())
}

#[test]
fn group_layer_cap_and_unselected_descriptors_are_checked() -> Result<()> {
    for n in [256, 257] {
        let bytes = manifest(&vec![(b"x".as_slice(), BINARY); n]);
        let pins = (0..n)
            .map(|_| serde_json::from_value(pin(b"x")).unwrap())
            .collect::<Vec<Pin>>();
        assert_eq!(oci::member(&bytes, &pins, n - 1).is_ok(), n == 256);
    }
    let pins: Vec<Pin> = serde_json::from_value(json!([pin(b"x"), pin(b"y")]))?;
    let mut bytes = manifest(&[(b"x", BINARY), (b"y", BINARY)]);
    bytes.resize(1 << 20, b' ');
    oci::member(&bytes, &pins, 0)?;
    bytes.push(b' ');
    assert!(oci::member(&bytes, &pins, 0).is_err());
    for invalid in [
        manifest(&[(b"x", BINARY), (b"y", JSON)]),
        manifest(&[(b"x", BINARY), (b"yy", BINARY)]),
    ] {
        assert!(oci::member(&invalid, &pins, 0).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn locator_manifest_cap_is_checked_before_page_read() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mirror = Mirror::load()?;
    let page = file("sentiment-basic-en.json");
    write_mirror(temp.path(), mirror)?;
    let source = reader(temp.path(), &current())?;
    for size in [1 << 20, (1 << 20) + 1] {
        let mut m = manifest(&[(&page, JSON)]);
        m.resize(size, b' ');
        let hash = sha(&m);
        fs::write(temp.path().join("directory/manifests").join(&hash[7..]), m)?;
        fs::write(locator(temp.path()), hash)?;
        let result = source
            .read(
                Arc::new(trust()),
                budget(5),
                &CancellationToken::new(),
                |s, _| s.page(&page_pin(NATIVE)),
            )
            .await;
        if size == 1 << 20 {
            assert_eq!(result?, page)
        } else {
            assert!(result.unwrap_err().to_string().contains("size"))
        }
    }
    Ok(())
}

fn put(files: &mut HashMap<String, Vec<u8>>, kind: &str, data: Vec<u8>) -> String {
    let digest = sha(&data);
    files.insert(format!("directory/{kind}/{}", &digest[7..]), data);
    digest
}

fn page(files: &mut HashMap<String, Vec<u8>>, data: Value, field: &str, key: &str) -> Value {
    let rows = data[field].as_array().unwrap();
    let bytes = canonical(data.clone());
    let manifest = manifest(&[(&bytes, JSON)]);
    let address = put(files, "manifests", manifest);
    let page = pin(&bytes);
    files.insert(
        format!(
            "directory/locators/page-{}",
            page["blake3"].as_str().unwrap()
        ),
        address.into_bytes(),
    );
    put(files, "blobs", bytes);
    json!({"first":rows[0][key],"last":rows.last().unwrap()[key],"count":rows.len(),"page":page})
}

/// The directory, both authorities and both scorer archives suffice. A
/// companion-bearing scorer must still install without any case objects.
/// The frozen Wasm header exercises archive verification only.
#[tokio::test]
async fn install_sources_retry_only_the_missing_scorer_under_the_original_pin() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut mirror = Mirror::load()?;
    let inventory = read(&file("mirror.json"));
    let path = |key: &str| -> PathBuf {
        dir.path().join(
            inventory
                .as_object()
                .unwrap()
                .iter()
                .find(|(_, v)| *v == key)
                .unwrap()
                .0,
        )
    };
    let record = read(&file("record.json"));
    for group in record["cases"]["groups"].as_array().unwrap() {
        let digest = group["page"]["blake3"].as_str().unwrap();
        mirror
            .files
            .retain(|k, v| !k.ends_with(digest) && blake3::hash(v).to_string() != digest);
    }
    write_mirror(dir.path(), mirror)?;
    let token = CancellationToken::new();
    let pin = SnapshotPin::parse(&current())?;
    let client = Client::offline(dir.path().into(), pin, authorities()?)?;
    let source = reader(dir.path(), &current())?;
    let verify = async |name: &'static str| {
        source
            .read_with_pin(Arc::new(trust()), budget(10), &token, move |s, root, _| {
                scorer(s, root, name)
            })
            .await
    };
    let second = path("package.tar.gz");
    let bytes = fs::read(&second)?;
    fs::remove_file(&second)?;
    let plan = client.resolve(None, Selection::All, &token).await?;
    assert_eq!(plan.snapshot, pin);
    assert_eq!(plan.result.releases().len(), 2);
    assert_eq!(verify("sample").await?.0, pin.encode());
    let missing = verify(NATIVE).await.unwrap_err();
    fs::remove_file(path("historical_archive"))?;
    let mut corrupt = bytes.clone();
    corrupt[0] ^= 1;
    fs::write(&second, corrupt)?;
    let altered = verify(NATIVE).await.unwrap_err();
    fs::write(&second, bytes)?;
    let retry = client.resolve(Some(pin), Selection::All, &token).await?;
    assert_eq!(
        serde_json::to_value(plan.result)?,
        serde_json::to_value(retry.result)?
    );
    assert_eq!(verify(NATIVE).await?.0, pin.encode());
    for error in [missing, altered] {
        assert_eq!(
            error.downcast_ref::<ResolvedSnapshot>().map(|s| s.0),
            Some(pin),
            "authenticated archive failure lost its retry pin: {error:#}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn installed_native_cases_bind_identity_and_reuse_only_the_open_group() -> Result<()> {
    use crate::{
        core_evaluators::{
            CaseAccess,
            Companions,
        },
        operations::evaluators::{
            CollectionRelease,
            State,
        },
    };
    let temp = tempfile::tempdir()?;
    let mut mirror = Mirror::load()?;
    let repo = repository(NATIVE);
    mirror.files.retain(|name, _| name.starts_with(&repo));
    write_mirror(temp.path(), mirror)?;
    let body = read(&file("record.json"));
    let summary: crate::evaluator_package::companions::Summary =
        serde_json::from_value(body["cases"]["summary"].clone())?;
    let release = CollectionRelease {
        evaluator: body["evaluator_ref"].as_str().unwrap().into(),
        state: State::Active,
        publication_id: serde_json::from_value(body["publication_id"].clone())?,
        archive_blake3: body["archive"]["blake3"].as_str().unwrap().into(),
        warning: None,
    };
    let slots = Arc::new(tokio::sync::Semaphore::new(1));
    let token = CancellationToken::new();
    let open = |release: &CollectionRelease,
                summary: &crate::evaluator_package::companions::Summary|
     -> Result<Companions> {
        let p = proof("record");
        let signer = trust().verify_for(Purpose::Record, &p.manifest, &p.signature)?;
        let hash = blake3::hash(&p.manifest).to_string();
        let original = OriginalProof::from_trust(&trust(), p, &hash, &signer.to_string())?;
        let access = CaseAccess {
            directory: Some(temp.path().to_owned()),
            reader: None,
            slot: slots.clone().try_acquire_owned()?,
            cancel: token.clone(),
            limits: Default::default(),
            deadline: Instant::now() + Duration::from_secs(30),
        };
        Companions::new(
            original,
            release,
            body["archive"]["bytes"].as_u64().unwrap(),
            summary,
            access,
            false,
        )
    };
    let mut altered = release.clone();
    altered.archive_blake3 = "0".repeat(64);
    assert!(open(&altered, &summary).is_err());
    altered = release.clone();
    altered.publication_id = serde_json::from_value(
        read(&file("sample.json"))["versions"][0]["publication_id"].clone(),
    )?;
    assert!(open(&altered, &summary).is_err());
    let mut changed = summary.clone();
    changed.collections[0].name = "changed".into();
    assert!(open(&release, &changed).is_err());
    let mut cases = open(&release, &summary)?;
    let inventory = cases
        .native_member(0, summary.inventory_bytes, &summary.inventory_blake3)
        .unwrap()?;
    assert_eq!(inventory.metadata()?.len(), summary.inventory_bytes);
    drop(inventory);
    // Remove metadata after the first member. A second read of any shared
    // descriptor, locator or payload would now fail.
    for kind in ["manifests", "locators"] {
        let dir = temp.path().join(&repo).join(kind);
        fs::rename(&dir, dir.with_extension("hidden"))?;
    }
    let hash = "a0e4ee2ad24eeb005920b1315230e5979e98111d1dfe0d0fab90a53e358d7f18";
    assert!(
        cases
            .native_member(1, 177, &"0".repeat(64))
            .unwrap()
            .is_err()
    );
    assert_eq!(
        cases
            .native_member(1, 177, hash)
            .unwrap()?
            .metadata()?
            .len(),
        177
    );
    token.cancel();
    assert!(cases.native_member(1, 177, hash).unwrap().is_err());
    drop(cases);
    assert_eq!(slots.available_permits(), 1);
    Ok(())
}
