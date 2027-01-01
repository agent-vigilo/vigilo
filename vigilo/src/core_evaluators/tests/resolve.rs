//! Signed metadata-only mirrors. Originals have their own trust roots.
//! With no payload manifests, archives or cases available, a preflight
//! that reaches beyond proof metadata cannot succeed.
use super::*;
use crate::contracts::official::{
    Authority,
    Detail,
    Exact,
    Name,
    Plan,
    Selection,
    SnapshotPin,
    State,
    Warning,
};

type Files = HashMap<String, Vec<u8>>;
const SAMPLE: &str = "vigilo/sample:1.0.0";

fn row(name: &str) -> Value {
    read(&file(&format!("{name}.json")))["versions"][0].clone()
}

fn retain(files: &mut Files, name: &str, body: &[u8], sig: &[u8]) -> Vec<u8> {
    let m = manifest(&[(body, JSON), (sig, "application/jose+json")]);
    for (kind, data) in [("manifests", m.as_slice()), ("blobs", body), ("blobs", sig)] {
        files.insert(
            format!("{}/{kind}/{}", repository(name), &sha(data)[7..]),
            data.to_vec(),
        );
    }
    m
}

fn originals() -> Files {
    let mut files = Files::new();
    for (name, label) in [("sample", "historical"), (NATIVE, "record")] {
        let signed = proof(label);
        retain(&mut files, name, &signed.manifest, &signed.signature);
    }
    files
}

struct Fixture {
    _dir: tempfile::TempDir,
    reader: Reader,
    directory: Arc<Trust>,
    publishers: Arc<Trust>,
}

impl Fixture {
    // One row per history page makes every unwanted read observable.
    fn new(
        mut files: Files,
        publishers: Trust,
        histories: Vec<(&str, Vec<Value>)>,
    ) -> Result<Self> {
        let mut names = Vec::new();
        for (name, rows) in histories {
            let ranges=rows.iter().map(|row|page(&mut files,json!({"format":"vigilo/evaluator-history/v1","name":name,"versions":[row]}),"versions","version")).collect::<Vec<_>>();
            names.push(json!({"name":name,"state":rows[0]["state"],"latest":rows[0]["version"],"archive_bytes":rows[0]["archive"]["bytes"],"task_types":[],"collections":[],"history":ranges}));
        }
        let inline = names.len().min(1);
        let pages = names[inline..]
            .chunks(16)
            .map(|part| {
                page(
                    &mut files,
                    json!({"format":"vigilo/evaluator-names/v1","names":part}),
                    "names",
                    "name",
                )
            })
            .collect::<Vec<_>>();
        let body = canonical(
            json!({"format":"vigilo/evaluator-directory/v1","generation":1,"names":&names[..inline],"pages":pages}),
        );
        let (keys, sign) = fixture_for(Purpose::Directory);
        let sig = sign(&body);
        let m = manifest(&[(&body, JSON), (&sig, "application/jose+json")]);
        let pin = SnapshotPin {
            manifest: oci::sha(&m),
            root: *blake3::hash(&body).as_bytes(),
        };
        put(&mut files, "manifests", m);
        put(&mut files, "blobs", body);
        put(&mut files, "blobs", sig);
        let dir = tempfile::tempdir()?;
        write_mirror(
            dir.path(),
            Mirror {
                files,
                reads: vec![],
            },
        )?;
        Ok(Self {
            reader: reader(dir.path(), &pin.encode())?,
            _dir: dir,
            directory: Arc::new(keys),
            publishers: Arc::new(publishers),
        })
    }
    async fn show(&self, id: &str) -> Result<Detail> {
        Ok(self
            .reader
            .show(
                self.directory.clone(),
                self.publishers.clone(),
                None,
                Exact::parse(id)?,
                &CancellationToken::new(),
            )
            .await?
            .result)
    }
    async fn resolve(&self, selection: Selection) -> Result<Plan> {
        Ok(self
            .reader
            .resolve(
                self.directory.clone(),
                self.publishers.clone(),
                None,
                selection,
                &CancellationToken::new(),
            )
            .await?
            .result)
    }
    async fn rejects(&self, selection: Selection, reason: &str) {
        let err = self
            .resolve(selection)
            .await
            .err()
            .expect("unexpected plan");
        let text = format!("{err:#}");
        assert!(
            text.contains("snapshot v1.") && text.contains(reason),
            "{text}"
        );
    }
}

fn exact() -> Selection {
    Selection::Exact(Exact::parse(SAMPLE).unwrap())
}
fn latest() -> Selection {
    Selection::LatestCompatible(Name::parse("sample").unwrap())
}

#[tokio::test]
async fn exact_and_bulk_verify_both_authorities_without_payloads() -> Result<()> {
    let mut newer = row("sample");
    newer["version"] = json!("10.0.0");
    newer["state"] = json!("yanked");
    let mut future = row("sample");
    future["version"] = json!("9.0.0");
    future["wit"]["version"] = json!("99.0.0");
    let f = Fixture::new(
        originals(),
        trust(),
        vec![
            ("sample", vec![newer, future, row("sample")]),
            (NATIVE, vec![row(NATIVE)]),
        ],
    )?;
    assert_eq!(f.show(SAMPLE).await?.authority, Authority::Catalog);
    let native = f.show("vigilo/sentiment-basic-en:0.2.0").await?;
    assert_eq!(native.authority, Authority::Record);
    assert_eq!(
        native.artifact_blake3,
        read(&file("record.json"))["artifact"]["blake3"]
    );
    assert!(f.show("vigilo/sample:8.0.0").await.is_err());
    assert!(f.show("vigilo/Sample:1.0.0").await.is_err());
    for selection in [exact(), latest(), Selection::All] {
        let all = selection == Selection::All;
        let plan = f.resolve(selection).await?;
        assert_eq!(plan.releases().len(), if all { 2 } else { 1 });
        assert_eq!(
            plan.releases()[0].release.version.reference.as_str(),
            SAMPLE
        );
        assert_eq!(plan.archive_bytes(), if all { 1116 } else { 472 });
    }
    Ok(())
}

#[tokio::test]
async fn exact_warns_or_denies_while_bulk_omits_only_proven_inactive_names() -> Result<()> {
    for state in ["deprecated", "yanked", "removed", "disabled"] {
        let mut item = row("sample");
        item["state"] = json!(state);
        let f = Fixture::new(
            originals(),
            trust(),
            vec![("sample", vec![item]), (NATIVE, vec![row(NATIVE)])],
        )?;
        let plan = f.resolve(Selection::All).await?;
        assert_eq!(plan.releases().len(), 1);
        assert_eq!(plan.releases()[0].release.version.reference.name(), NATIVE);
        f.rejects(latest(), "no active").await;
        match f.show(SAMPLE).await?.version.state {
            State::Yanked => assert!(matches!(
                f.resolve(exact()).await?.releases()[0].warning,
                Some(Warning::Yanked)
            )),
            State::Deprecated => assert!(matches!(
                f.resolve(exact()).await?.releases()[0].warning,
                Some(Warning::Deprecated)
            )),
            State::Removed | State::Disabled => f.rejects(exact(), "unavailable").await,
            _ => panic!("unexpected state"),
        }
    }
    Ok(())
}

#[tokio::test]
async fn direct_older_selection_skips_unrelated_pages_and_automatic_limits_are_terminal()
-> Result<()> {
    for (count, reason) in [(3, None), (4, Some("history scan budget"))] {
        let mut rows = Vec::new();
        for i in (2..=count + 1).rev() {
            let mut future = row("sample");
            future["version"] = json!(format!("{i}.0.0"));
            future["wit"]["version"] = json!("99.0.0");
            rows.push(future);
        }
        rows.push(row("sample"));
        let f = Fixture::new(originals(), trust(), vec![("sample", rows)])?;
        f.resolve(exact()).await?;
        if let Some(reason) = reason {
            f.rejects(latest(), reason).await;
            f.rejects(Selection::All, reason).await;
        } else {
            f.resolve(latest()).await?;
        }
    }
    for (field, value, reason) in [
        ("version", "99.0.0", "no compatible"),
        ("contract_hash", &"0".repeat(64), "changes a supported WIT"),
    ] {
        let mut item = row(NATIVE);
        item["wit"][field] = json!(value);
        let f = Fixture::new(
            originals(),
            trust(),
            vec![("sample", vec![row("sample")]), (NATIVE, vec![item])],
        )?;
        f.rejects(Selection::All, reason).await;
    }
    let mut newer = row("sample");
    newer["version"] = json!("2.0.0");
    let f = Fixture::new(
        originals(),
        trust(),
        vec![("sample", vec![newer, row("sample")])],
    )?;
    f.rejects(latest(), "missing original release").await;
    f.resolve(exact()).await?;
    Ok(())
}

#[tokio::test]
async fn unknown_native_abi_can_be_inspected_but_never_admitted() -> Result<()> {
    let (keys, sign) = fixture_for(Purpose::Record);
    let mut record = read(&file("record.json"));
    record["wit"]["version"] = json!("99.0.0");
    let mut item = row(NATIVE);
    item["wit"] = record["wit"].clone();
    let body = canonical(record);
    let sig = sign(&body);
    let signer = keys.verify_for(Purpose::Record, &body, &sig)?;
    let mut files = Files::new();
    let m = retain(&mut files, NATIVE, &body, &sig);
    item["proof"] = json!({"body":pin(&body),"signature":pin(&sig),"manifest":{"digest":sha(&m),"bytes":m.len()},"signer_id":signer.to_string()});
    assert!(
        VerifiedRecord::authenticate(
            &keys,
            SignedOfficialManifest {
                manifest: body,
                signature: sig
            }
        )
        .is_err()
    );
    let f = Fixture::new(files, keys, vec![(NATIVE, vec![item])])?;
    let id = "vigilo/sentiment-basic-en:0.2.0";
    assert!(!f.show(id).await?.version.compatible);
    f.rejects(Selection::Exact(Exact::parse(id)?), "incompatible")
        .await;
    f.rejects(Selection::All, "no compatible").await;
    Ok(())
}

/// Every selected repository carries the same original catalog, but each
/// history row must independently bind its own exact reference and archive.
fn shared(
    count: usize,
    bytes: u64,
    withdrawn: usize,
    change: impl FnOnce(&mut Value),
) -> Result<Fixture> {
    let names = (0..count)
        .map(|i| format!("item-{i:02}"))
        .collect::<Vec<_>>();
    let mut catalog = read(&file("historical.json"));
    let mut entry = catalog["evaluators"][0].clone();
    entry["size_bytes"] = json!(bytes);
    let mut entries = Vec::new();
    for name in &names {
        entry["name"] = json!(name);
        entry["asset"] = json!(format!("{name}-1.0.0.tar.gz"));
        entries.push(entry.clone());
    }
    catalog["evaluators"] = json!(entries);
    let (keys, sign) = fixture_for(Purpose::Catalog);
    let body = canonical(catalog);
    let sig = sign(&body);
    let signer = keys.verify(&body, &sig)?;
    let mut files = Files::new();
    let mut rows = Vec::new();
    for name in &names {
        let m = retain(&mut files, name, &body, &sig);
        let mut item = row("sample");
        item["archive"]["bytes"] = json!(bytes);
        item["proof"] = json!({"body":pin(&body),"signature":pin(&sig),"manifest":{"digest":sha(&m),"bytes":m.len()},"signer_id":signer.to_string()});
        rows.push((name.as_str(), vec![item]));
    }
    change(&mut rows.last_mut().unwrap().1[0]);
    for (_, history) in rows.iter_mut().take(withdrawn) {
        let mut newer = history[0].clone();
        newer["version"] = json!("2.0.0");
        newer["state"] = json!("yanked");
        history.insert(0, newer);
    }
    Fixture::new(files, keys, rows)
}

#[tokio::test]
async fn shared_catalog_checks_every_member_and_aggregate_limits() -> Result<()> {
    // One name page plus 16 selected rows and 15 withdrawn rows.
    let f = shared(16, 32 << 20, 15, |_| {})?;
    let plan = f.resolve(Selection::All).await?;
    assert_eq!(plan.releases().len(), 16);
    assert_eq!(plan.archive_bytes(), 512 << 20);
    shared(16, 1, 16, |_| {})?
        .rejects(Selection::All, "directory scan budget")
        .await;
    shared(17, 1, 0, |_| {})?
        .rejects(Selection::All, "too many selected releases")
        .await;
    shared(16, 32 << 20, 0, |r| {
        r["archive"]["bytes"] = json!((32 << 20) + 1)
    })?
    .rejects(Selection::All, "planned archive budget")
    .await;
    shared(2, 472, 0, |r| {
        r["archive"]["blake3"] = json!("0".repeat(64))
    })?
    .rejects(Selection::All, "original catalog differs")
    .await;
    shared(2, 472, 0, |r| {
        r["proof"]["signer_id"] = json!("0".repeat(64))
    })?
    .rejects(Selection::All, "original signer differs")
    .await;
    Ok(())
}

/// The original authority covers two real packages. Provide a signed
/// directory entry for just one. A successful exact resolve must not be
/// widened to the authority's complete collection when applied.
#[cfg(feature = "evaluator-abi-fixtures")]
pub(in crate::core_evaluators) async fn exact_install(
    context: &crate::context::Context,
    pool: &sqlx::PgPool,
    catalog: &crate::core_evaluators::Catalog,
    archive: Vec<u8>,
    sibling: Vec<u8>,
) -> Result<()> {
    let first = &catalog.evaluators[0];
    let second = &catalog.evaluators[1];
    let package = crate::evaluator_package::decode(archive.as_slice(), Default::default())?;
    let body = serde_json::to_vec(catalog)?;
    let (keys, sign) = fixture_for(Purpose::Catalog);
    let signature = sign(&body);
    let signer = keys.verify(&body, &signature)?;
    let mut files = Files::new();
    let m = retain(&mut files, &first.name, &body, &signature);
    let payload = manifest(&[(&archive, "application/gzip")]);
    for (kind, data) in [
        ("manifests", payload.as_slice()),
        ("blobs", archive.as_slice()),
    ] {
        files.insert(
            format!("{}/{kind}/{}", repository(&first.name), &sha(data)[7..]),
            data.to_vec(),
        );
    }
    let item = json!({
        "authority":"catalog-v3","state":"active","version":first.version,
        "publication_id":package.summary.publication_id,"wit":first.wit,"archive":pin(&archive),
        "payload":{"digest":sha(&payload),"bytes":payload.len()},
        "proof":{"manifest":{"digest":sha(&m),"bytes":m.len()},"body":pin(&body),
            "signature":pin(&signature),"signer_id":signer.to_string()}
    });
    let f = Fixture::new(files, keys, vec![(&first.name, vec![item])])?;
    let id = format!("vigilo/{}:{}", first.name, first.version);
    let selected = f.resolve(Selection::Exact(Exact::parse(&id)?)).await?;
    assert_eq!(selected.releases().len(), 1);
    let release = &selected.releases()[0].release.version;
    assert_eq!(release.reference.as_str(), id);
    assert_eq!(
        release.advertised_publication_id,
        package.summary.publication_id
    );

    // Baseline adapter. The current installer accepts only the original
    // signed catalog. Keep it intact and observe actual committed identities.
    // Replace this call with operator apply when it accepts a selection.
    crate::core_evaluators::tests::install_fixture(
        context,
        catalog,
        vec![
            (&first.asset, Some(archive)),
            (&second.asset, Some(sibling)),
        ],
        &f.publishers,
        &|data| {
            assert_eq!(data, body);
            signature.clone()
        },
        None,
    )
    .await?;
    let installed: Vec<String> = sqlx::query_scalar(
        "SELECT publication_id FROM evaluator_package_releases
      WHERE namespace='vigilo' AND version=$1 ORDER BY name",
    )
    .bind(&first.version)
    .fetch_all(pool)
    .await?;
    assert_eq!(
        installed,
        [release.advertised_publication_id.to_string()],
        "exact install widened to other catalog members"
    );
    Ok(())
}
