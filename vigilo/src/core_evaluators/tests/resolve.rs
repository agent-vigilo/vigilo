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
    fn new(files: Files, publishers: Trust, histories: Vec<(&str, Vec<Value>)>) -> Result<Self> {
        Self::with_summaries(files, publishers, histories, |_| {})
    }
    fn with_summaries(
        mut files: Files,
        publishers: Trust,
        histories: Vec<(&str, Vec<Value>)>,
        summarize: impl FnOnce(&mut [Value]),
    ) -> Result<Self> {
        let mut names = Vec::new();
        for (name, rows) in histories {
            let ranges=rows.iter().map(|row|page(&mut files,json!({"format":"vigilo/evaluator-history/v1","name":name,"versions":[row]}),"versions","version")).collect::<Vec<_>>();
            names.push(json!({"name":name,"state":rows[0]["state"],"latest":rows[0]["version"],"archive_bytes":rows[0]["archive"]["bytes"],"task_types":[],"collections":[],"history":ranges}));
        }
        summarize(&mut names);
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

/// Both releases share their original signed catalog. Omit the second
/// archive and all companion files to make unintended reads observable.
#[cfg(feature = "evaluator-abi-fixtures")]
pub(in crate::core_evaluators) async fn catalog_install(
    context: &crate::context::Context,
    pool: &sqlx::PgPool,
    catalog: &crate::core_evaluators::Catalog,
    archive: Vec<u8>,
    sibling: Vec<u8>,
    bulk: bool,
) -> Result<Arc<Trust>> {
    use crate::operations::evaluators::{
        EvaluatorClient,
        EvaluatorId,
        official::{
            Authorities,
            Client,
            InstallStatus::{
                Failed,
                Installed,
                Reused,
            },
        },
    };
    let body = serde_json::to_vec(catalog)?;
    let (keys, sign) = fixture_for(Purpose::Catalog);
    let signature = sign(&body);
    let signer = keys.verify(&body, &signature)?;
    let mut files = Files::new();
    let mut histories = Vec::new();
    let mut paths = Vec::new();
    let mut ids = Vec::new();
    let mut summaries = Vec::new();
    for (entry, bytes) in catalog.evaluators.iter().zip([&archive, &sibling]) {
        let package = crate::evaluator_package::decode(bytes.as_slice(), Default::default())?;
        let m = retain(&mut files, &entry.name, &body, &signature);
        let payload = manifest(&[(bytes, "application/gzip")]);
        files.insert(
            format!(
                "{}/manifests/{}",
                repository(&entry.name),
                &sha(&payload)[7..]
            ),
            payload.clone(),
        );
        paths.push(format!(
            "{}/blobs/{}",
            repository(&entry.name),
            &sha(bytes)[7..]
        ));
        ids.push(package.summary.publication_id);
        summaries.push(package.summary.cases);
        let row = json!({"authority":"catalog-v3","state":"active","version":entry.version,"publication_id":package.summary.publication_id,"wit":entry.wit,"archive":pin(bytes),
        "payload":{"digest":sha(&payload),"bytes":payload.len()},
        "proof":{"manifest":{"digest":sha(&m),"bytes":m.len()},"body":pin(&body),"signature":pin(&signature),"signer_id":signer.to_string()}});
        histories.push((entry.name.as_str(), vec![row]));
    }
    files.insert(paths[0].clone(), archive);
    let f = Fixture::with_summaries(files, keys, histories, |names| {
        for (name, suite) in names.iter_mut().zip(summaries) {
            if let Some(suite) = suite {
                name["task_types"] = json!(suite.task_types);
                name["collections"] = json!(
                    suite
                        .collections
                        .into_iter()
                        .map(|c| c.name)
                        .collect::<Vec<_>>()
                );
            }
        }
    })?;
    let source = Client::rehearsal(
        f.reader,
        Authorities::fixture(f.directory, f.publishers.clone()),
    );
    let operator = EvaluatorClient::operator(context.clone(), "vigilo").await?;
    let cancel = CancellationToken::new();
    let first = &catalog.evaluators[0];
    let reference = format!("vigilo/{}:{}", first.name, first.version);
    let selection = || {
        if bulk {
            Selection::All
        } else {
            Selection::Exact(Exact::parse(&reference).unwrap())
        }
    };
    let selected = source.resolve(None, selection(), &cancel).await?;
    let snapshot = Some(selected.snapshot);
    assert_eq!(selected.result.releases().len(), if bulk { 2 } else { 1 });
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(
        operator
            .install_official(&source, snapshot, selection(), &cancelled)
            .await
            .is_err()
    );
    if bulk {
        let other = EvaluatorClient::operator(context.clone(), "other").await?;
        let denied = other
            .install_official(&source, None, selection(), &cancel)
            .await
            .unwrap_err();
        assert!(denied.progress.snapshot.is_none());
        assert!(denied.source.to_string().contains("vigilo operator"));
        let file = f._dir.path().join(&paths[0]);
        let mut original = fs::read(&file)?;
        original[0] ^= 1;
        fs::write(&file, &original)?;
        let corrupt = operator
            .install_official(&source, snapshot, selection(), &cancel)
            .await
            .unwrap_err();
        assert_eq!(corrupt.progress.snapshot, snapshot);
        assert_eq!(corrupt.progress.releases[0].status, Failed);
        assert_eq!(
            corrupt.progress.releases[1].status,
            crate::operations::evaluators::official::InstallStatus::Pending
        );
        assert!(format!("{:#}", corrupt.source).contains("digest differs"));
        original[0] ^= 1;
        fs::write(&file, original)?;
    }
    let result = operator
        .install_official(&source, None, selection(), &cancel)
        .await;
    let progress = if bulk {
        let failure = result.unwrap_err();
        assert!(
            format!("{:#}", failure.source).contains("open mirror"),
            "{failure:?}"
        );
        failure.progress
    } else {
        result?
    };
    assert_eq!(progress.snapshot, snapshot);
    assert_eq!(progress.generation, Some(1));
    for (outcome, planned) in progress.releases.iter().zip(selected.result.releases()) {
        assert_eq!(outcome.archive_bytes, planned.release.version.archive_bytes);
        assert_eq!(
            outcome.archive_blake3,
            planned.release.version.archive_blake3
        );
        assert_eq!(outcome.artifact_blake3, planned.release.artifact_blake3);
        assert_eq!(outcome.artifact_bytes, None);
    }
    assert_eq!(progress.releases[0].reference.as_str(), reference);
    assert_eq!(progress.releases[0].publication_id, ids[0]);
    assert_eq!(progress.releases[0].status, Installed);
    let installed:Vec<String>=sqlx::query_scalar("SELECT publication_id FROM evaluator_package_releases WHERE namespace='vigilo' AND version=$1 ORDER BY name").bind(&first.version).fetch_all(pool).await?;
    assert_eq!(installed, [ids[0].to_string()]);
    let retained = operator
        .official_publication_manifest(&EvaluatorId::parse(&reference)?)
        .await?
        .unwrap();
    assert_eq!(retained.manifest, body);
    assert_eq!(retained.signature, signature);
    fs::remove_file(f._dir.path().join(&paths[0]))?;
    if bulk {
        assert_eq!(progress.releases[1].publication_id, ids[1]);
        assert_eq!(progress.releases[1].status, Failed);
        let path = f._dir.path().join(&paths[1]);
        fs::write(&path, &sibling)?;
        let resumed = operator
            .install_official(&source, snapshot, selection(), &cancel)
            .await?;
        assert_eq!(resumed.releases[0].status, Reused);
        assert_eq!(resumed.releases[1].status, Installed);
        fs::remove_file(path)?;
    }
    let replay = operator
        .install_official(&source, snapshot, selection(), &cancel)
        .await?;
    assert_eq!(replay.releases.len(), selected.result.releases().len());
    assert!(replay.releases.iter().all(|r| r.status == Reused));
    assert!(
        crate::core_evaluators::checkpoint::load(&mut *pool.acquire().await?)
            .await?
            .is_none()
    );
    sqlx::query("UPDATE evaluators SET state='disabled' WHERE version=$1 AND name=$2")
        .bind(&first.version)
        .bind(&first.name)
        .execute(pool)
        .await?;
    let error = operator
        .install_official(&source, snapshot, selection(), &cancel)
        .await
        .unwrap_err();
    assert!(
        error.source.to_string().contains("conflicting"),
        "{error:?}"
    );
    Ok(f.publishers)
}

#[tokio::test]
async fn pinned_install_requires_accepted_policy_without_substitution() -> Result<()> {
    use crate::core_evaluators::checkpoint::Accepted;
    let f = Fixture::new(originals(), trust(), vec![("sample", vec![row("sample")])])?;
    let token = CancellationToken::new();
    let selected = f
        .reader
        .resolve(
            f.directory.clone(),
            f.publishers.clone(),
            None,
            exact(),
            &token,
        )
        .await?
        .snapshot;
    let (keys, sign) = fixture_for(Purpose::Directory);
    let directory = Arc::new(keys.with_rotation(&f.directory));
    for state in ["deprecated", "yanked", "disabled", "removed", "active"] {
        let mut files = Files::new();
        let mut item = row("sample");
        item["state"] = json!(state);
        if state == "active" {
            item["publication_id"] = row(NATIVE)["publication_id"].clone();
        }
        let range = page(
            &mut files,
            json!({"format":"vigilo/evaluator-history/v1","name":"sample","versions":[item]}),
            "versions",
            "version",
        );
        let body = canonical(
            json!({"format":"vigilo/evaluator-directory/v1","generation":2,"previous":blake3::Hash::from(selected.root).to_string(),"pages":[],"names":[{"name":"sample","state":state,"latest":item["version"],"archive_bytes":item["archive"]["bytes"],"task_types":[],"collections":[],"history":[range]}]}),
        );
        let sig = sign(&body);
        let m = manifest(&[(&body, JSON), (&sig, "application/jose+json")]);
        let prior = Accepted {
            generation: 2,
            pin: SnapshotPin {
                manifest: oci::sha(&m),
                root: *blake3::hash(&body).as_bytes(),
            },
        };
        let open = |selector| {
            f.reader.installation(
                directory.clone(),
                f.publishers.clone(),
                Some(prior),
                Some(selected),
                selector,
                &token,
            )
        };
        let missing = open(exact()).await.err().expect("missing accepted policy");
        assert_eq!(
            missing
                .downcast_ref::<crate::contracts::official::ResolvedSnapshot>()
                .unwrap()
                .0,
            selected
        );
        put(&mut files, "manifests", m);
        put(&mut files, "blobs", body);
        put(&mut files, "blobs", sig);
        write_mirror(
            f._dir.path(),
            Mirror {
                files,
                reads: vec![],
            },
        )?;
        for selector in [latest(), Selection::All] {
            let error = open(selector)
                .await?
                .resolve()
                .err()
                .expect("ineligible selection");
            assert!(
                error.to_string().contains(if state == "active" {
                    "identity changed"
                } else {
                    "no longer active"
                }),
                "{error:#}"
            );
        }
        let result = open(exact()).await?.resolve();
        match state {
            "deprecated" => assert!(matches!(result?.1[0].0.warning, Some(Warning::Deprecated))),
            "yanked" => assert!(matches!(result?.1[0].0.warning, Some(Warning::Yanked))),
            _ => assert!(result.is_err()),
        }
    }
    Ok(())
}

/// A deferred constraint makes COMMIT itself return an error. Treat that
/// acknowledgement as uncertain, then recheck the destination on retry.
#[cfg(feature = "evaluator-abi-fixtures")]
pub(in crate::core_evaluators) async fn native_install(
    pool: &sqlx::PgPool,
    context: crate::context::Context,
    wasm: Vec<u8>,
) -> Result<()> {
    use crate::operations::evaluators::official::{
        Authorities,
        Client,
        InstallStatus::{
            Installed,
            Reused,
            Uncertain,
        },
    };
    let operator =
        crate::operations::evaluators::EvaluatorClient::operator(context.clone(), "vigilo").await?;
    let root = tempfile::tempdir()?;
    let bundle = root.path().join("bundle");
    let wasm_bytes = wasm.len() as u64;
    let (catalog, package) =
        crate::core_evaluators::tests::official_suite(root.path(), &bundle, wasm)?;
    let path = bundle.join("000/package.tar.gz");
    let entry = &catalog.evaluators[0];
    let (record, payload) = suite_payload(&path, entry, &package)?;
    let envelope = payload.clone();
    let body = canonical(record);
    let (keys, sign) = fixture_for(Purpose::Record);
    let sig = sign(&body);
    let signer = keys.verify_for(Purpose::Record, &body, &sig)?;
    let mut files = Files::new();
    let name = &entry.name;
    let proof = retain(&mut files, name, &body, &sig);
    let bytes = fs::read(path)?;
    let blob = format!("{}/blobs/{}", repository(name), &sha(&bytes)[7..]);
    let item = json!({"authority":"record-v1","state":"active","version":entry.version,"publication_id":package.publication_id,"wit":entry.wit,"archive":pin(&bytes),"proof":{"manifest":{"digest":sha(&proof),"bytes":proof.len()},"body":pin(&body),"signature":pin(&sig),"signer_id":signer.to_string()}});
    files.insert(blob.clone(), bytes);
    files.insert(
        format!("{}/manifests/{}", repository(name), &sha(&payload)[7..]),
        payload,
    );
    let fixture = Fixture::with_summaries(files, keys, vec![(name, vec![item])], |names| {
        names[0]["collections"] = json!(["sample"]);
        names[0]["task_types"] = json!(["sentiment"]);
    })?;
    let roots = Authorities::fixture(fixture.directory, fixture.publishers);
    let client = Client::rehearsal(fixture.reader, roots.clone());
    let token = CancellationToken::new();
    let selector = || Selection::LatestCompatible(Name::parse(name).unwrap());
    sqlx::raw_sql(
        "CREATE FUNCTION deny_commit() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'interrupted commit'; END $$;
      CREATE CONSTRAINT TRIGGER deny_commit AFTER INSERT ON evaluators DEFERRABLE INITIALLY DEFERRED
      FOR EACH ROW EXECUTE FUNCTION deny_commit()",
    )
    .execute(pool)
    .await?;
    let failure = operator
        .install_official(&client, None, selector(), &token)
        .await
        .unwrap_err();
    assert_eq!(
        failure.progress.releases[0].status, Uncertain,
        "{failure:?}"
    );
    assert_eq!(
        failure.progress.releases[0].publication_id,
        package.publication_id
    );
    assert_eq!(
        failure.progress.releases[0].artifact_bytes,
        Some(wasm_bytes)
    );
    let snapshot = failure.progress.snapshot.unwrap();
    sqlx::query("DROP TRIGGER deny_commit ON evaluators")
        .execute(pool)
        .await?;
    let client = Client::offline(fixture._dir.path().to_owned(), snapshot, roots.clone())?;
    let apply = || operator.install_official(&client, Some(snapshot), selector(), &token);
    let (a, b) = tokio::join!(apply(), apply());
    let statuses = [a?.releases[0].status, b?.releases[0].status];
    assert!(statuses.contains(&Installed) && statuses.contains(&Reused));
    fs::remove_file(fixture._dir.path().join(blob))?;
    let retry = apply().await?;
    assert_eq!(retry.releases[0].status, Reused);
    assert_eq!(retry.releases[0].publication_id, package.publication_id);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluator_official_suites")
        .fetch_one(pool)
        .await?;
    assert_eq!(count, 0);
    // A fresh runtime receives only the retained authority and explicit case
    // files. Neither the scorer nor any directory, proof or tag is available.
    let cases = tempfile::tempdir()?;
    use sqlx::ConnectOptions;

    use crate::operations::{
        self,
        evaluators::Options,
    };
    let host = operations::Client::new(operations::Config::new(
        pool.connect_options().to_url_lossy().to_string(),
    ))?;
    let source = Client::offline(cases.path().to_owned(), snapshot, roots)?;
    assert!(
        host.evaluators(
            "vigilo",
            Options {
                official_case_source: Some(source.clone()),
                official_case_directory: Some(cases.path().to_owned()),
                ..Default::default()
            }
        )
        .is_err()
    );
    let reader = host.evaluators(
        "vigilo",
        Options {
            official_case_source: Some(source),
            ..Default::default()
        },
    )?;
    let id = crate::operations::evaluators::EvaluatorId::parse("vigilo/sentiment-basic-en:0.2.0")?;
    let repo = repository(name);
    let mut index = Files::new();
    index.insert(
        format!("{repo}/manifests/{}", &sha(&envelope)[7..]),
        envelope,
    );
    let index_blob = case_group(
        &mut index,
        &repo,
        "index",
        vec![fs::read(root.path().join("index"))?],
    );
    write_mirror(
        cases.path(),
        Mirror {
            files: index,
            reads: vec![],
        },
    )?;
    let page = || {
        reader.list_collection_cases(
            &id,
            "sample",
            crate::operations::evaluators::PageLimits::new(1, 4096).unwrap(),
            None,
        )
    };
    let listing = page().await;
    let doc = json!({"cases":{"bundled":[{"evaluator":id.to_string(),"collections":["sample"]}]}})
        .to_string();
    let prepare = || {
        crate::operations::datasets::PreparedDataset::prepare_with_sources(
            doc.as_bytes(),
            crate::operations::datasets::InputFormat::Json,
            Default::default(),
            None,
            Some(&reader),
            &token,
        )
    };
    assert!(prepare().await.is_err());
    fs::remove_file(cases.path().join(index_blob))?;
    let archive = bundle.join("000/package.tar.gz");
    let sidecar = crate::evaluator_companions::sidecar(&archive)?;
    let mut members = vec![fs::read(sidecar.join("inventory.jsonl"))?];
    for volume in crate::evaluator_companions::volume_members(
        &sidecar,
        package.cases.as_ref().unwrap(),
        Default::default(),
        Default::default(),
    )? {
        members.push(fs::read(sidecar.join(volume.name))?);
    }
    let mut objects = Files::new();
    let volume = case_group(&mut objects, &repo, "objects", members);
    write_mirror(
        cases.path(),
        Mirror {
            files: objects,
            reads: vec![],
        },
    )?;
    let prepared = prepare().await;
    let listing = listing?;
    assert_eq!(listing.items.len(), 1);
    assert_eq!(listing.items[0].task_type, "sentiment");
    assert_eq!(prepared?.identity().case_count, 1);
    assert!(page().await.is_err());
    let volume = cases.path().join(volume);
    let saved = fs::read(&volume)?;
    fs::write(&volume, vec![0; saved.len()])?;
    assert!(prepare().await.is_err());
    fs::write(&volume, saved)?;
    assert_eq!(prepare().await?.identity().case_count, 1);
    Ok(())
}

#[cfg(feature = "evaluator-abi-fixtures")]
fn case_group(files: &mut Files, repo: &str, kind: &str, members: Vec<Vec<u8>>) -> String {
    let pins = members.iter().map(|m| pin(m)).collect::<Vec<_>>();
    let page = canonical(
        json!({"format":"vigilo/evaluator-descriptors/v1","kind":kind,"first":0,"members":pins}),
    );
    let layers = members
        .iter()
        .map(|m| (m.as_slice(), BINARY))
        .collect::<Vec<_>>();
    let group = manifest(&layers);
    files.insert(
        format!("{repo}/locators/group-{}", blake3::hash(&page)),
        sha(&group).into_bytes(),
    );
    files.insert(format!("{repo}/manifests/{}", &sha(&group)[7..]), group);
    files.insert(format!("{repo}/blobs/{}", &sha(&page)[7..]), page);
    let mut key = String::new();
    for bytes in members {
        key = format!("{repo}/blobs/{}", &sha(&bytes)[7..]);
        files.insert(key.clone(), bytes);
    }
    key
}
