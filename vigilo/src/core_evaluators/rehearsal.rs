//! Opt-in qualification of the internal source against the frozen mirror and
//! a loopback registry. Only the named service tier enables local endpoints.
use std::{
    fs,
    io::Read,
    path::Path,
    sync::Arc,
    time::{
        Duration,
        Instant,
    },
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use super::{
    SignedOfficialManifest,
    Trust,
    directory::{
        Snapshot,
        evaluate,
    },
    online::Registry,
    record::{
        Pin,
        VerifiedRecord,
    },
    source::{
        Budget,
        Reader,
        Repository,
        Source,
    },
};
use crate::{
    evaluator_companions::CompanionLimits,
    operations::evaluators::official::{
        Authorities,
        BrowsePage,
        Change,
        Checkpoint,
        Client,
        Exact,
        Name,
        PageRequest,
        Query,
        ResolvedSnapshot,
        Search,
        Selection,
        SnapshotPin,
    },
};

fn budget(reads: u64) -> Budget {
    Budget {
        reads,
        bytes: 16 << 20,
        deadline: Instant::now() + Duration::from_secs(20),
    }
}

/// Follow the exact signed row and original authority, then decode the
/// verified scorer. The range pin is supplied independently by the fixture.
fn scorer(
    source: &mut Source,
    root: Snapshot,
    keys: &Trust,
    name: &str,
    range: Option<Vec<u8>>,
) -> Result<Vec<u8>> {
    let body: Value = serde_json::from_slice(&root.proof().manifest)?;
    let index = body["names"]
        .as_array()
        .context("fixture names")?
        .iter()
        .position(|v| v["name"] == name)
        .context("missing name")?;
    let page = source.page(&serde_json::from_value(
        body["names"][index]["history"][0]["page"].clone(),
    )?)?;
    let history = root.inline()[index].history(0, &page)?;
    let parsed: Value = serde_json::from_slice(&page)?;
    let row = &parsed["versions"][0];
    let repo = Repository::evaluator(name)?;
    let (manifest, proof) = source.original(
        &repo,
        &serde_json::from_value(row["proof"]["manifest"].clone())?,
    )?;
    let payload = match row["authority"].as_str() {
        Some("record-v1") => serde_json::from_slice::<Value>(&proof.manifest)?["payload"].clone(),
        Some("catalog-v3") => row["payload"].clone(),
        _ => anyhow::bail!("invalid authority"),
    };
    let release = history.authenticate(
        keys,
        row["version"].as_str().context("version")?,
        &manifest,
        proof,
    )?;
    let payload = release.payload(&source.payload(&repo, &serde_json::from_value(payload)?)?)?;
    let read = |r: &mut dyn Read| -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        r.take(4097).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 4096, "unexpected fixture size");
        Ok(bytes)
    };
    if let Some(data) = range {
        let pin = Pin {
            bytes: data.len() as u64,
            blake3: blake3::hash(&data).to_string(),
        };
        let bytes = source.range(&repo, payload.archive_layer(), 5, &pin, read)?;
        ensure!(bytes == data, "range differs");
        return Ok(bytes);
    }
    let pin = serde_json::from_value(row["archive"].clone())?;
    let bytes = source.archive(&repo, &payload, &pin, 4096, read)?;
    let package = crate::evaluator_package::decode(bytes.as_slice(), Default::default())?;
    release.verify_package(&package, bytes.len() as u64, blake3::hash(&bytes))?;
    Ok(bytes)
}

async fn replay(
    reader: &Reader,
    keys: &(Arc<Trust>, Arc<Trust>),
    name: &'static str,
    range: Option<Vec<u8>>,
) -> Result<Vec<u8>> {
    let release = keys.1.clone();
    reader
        .read(
            keys.0.clone(),
            budget(10),
            &CancellationToken::new(),
            move |s, root| scorer(s, root, &release, name, range),
        )
        .await
}

const NAME: &str = "sentiment-basic-en";

fn native_proof() -> SignedOfficialManifest {
    SignedOfficialManifest {
        manifest: include_bytes!("../../fixtures/examples/evaluator-distribution/record.json")
            .to_vec(),
        signature: include_bytes!("../../fixtures/examples/evaluator-distribution/record.jws")
            .to_vec(),
    }
}

/// Supply the retained proof directly. The gateway counts all authenticated
/// reads and refuses the scorer and every directory path during this phase.
async fn selected_cases(
    reader: Reader,
    trust: Arc<Trust>,
    index: bool,
    expected: blake3::Hash,
) -> Result<()> {
    let slot = Arc::new(tokio::sync::Semaphore::new(1))
        .acquire_owned()
        .await?;
    let access = super::CaseAccess {
        directory: None,
        reader: Some(reader),
        limits: CompanionLimits::default(),
        cancel: CancellationToken::new(),
        deadline: Instant::now() + Duration::from_secs(20),
        slot,
    };
    tokio::task::spawn_blocking(move || {
        let proof = native_proof();
        let body: Value = serde_json::from_slice(&proof.manifest)?;
        let record = VerifiedRecord::authenticate(&trust, proof)?;
        let mut cases = super::source::cases::Cases::new(access, record, NAME, index)?;
        let mut file = if index {
            cases.fetch(0, None)?
        } else {
            let summary = &body["cases"]["summary"];
            let inventory = cases.fetch(
                0,
                Some((
                    summary["inventory_bytes"]
                        .as_u64()
                        .context("inventory size")?,
                    summary["inventory_blake3"]
                        .as_str()
                        .context("inventory digest")?,
                )),
            )?;
            drop(inventory);
            // The frozen suite's first volume is 177 bytes. Omit the media volume.
            cases.fetch(1, Some((177, &expected.to_string())))?
        };
        let mut hasher = blake3::Hasher::new();
        std::io::copy(&mut file, &mut hasher)?;
        ensure!(hasher.finalize() == expected, "selected case bytes differ");
        Ok(())
    })
    .await?
}

/// Run only with a locally owned fixture. The controller returns the previous
/// scenario's count of authenticated archive requests.
pub async fn qualify(
    path: &Path,
    ports: [u16; 3],
    mut scenario: impl FnMut(&str) -> Result<u32>,
) -> Result<()> {
    let keys = Arc::new(Trust::from_pem(&fs::read(path.join("keys.pem"))?)?);
    let authorities = (
        keys.clone(),
        Arc::new(Trust::from_pem(&fs::read(path.join("release.pem"))?)?),
    );
    let pin = fs::read_to_string(path.join("pin"))?;
    let vectors: Value = serde_json::from_slice(include_bytes!(
        "../../fixtures/examples/evaluator-distribution/vectors.json"
    ))?;
    let older = vectors["directories"]["current"]["pin"]
        .as_str()
        .context("old pin")?
        .to_owned();
    let limits = CompanionLimits::default();
    let registry = Registry::loopback(ports, 128)?;
    let online = |pin, limits| Reader::online(registry.clone(), pin, limits, Default::default());
    let current = online(None, limits)?;
    let roots = Authorities::from_pem(
        &fs::read(path.join("keys.pem"))?,
        &fs::read(path.join("release.pem"))?,
    )?;
    let client = Client::rehearsal(
        Reader::online(
            Registry::loopback(ports, u64::MAX)?,
            None,
            limits,
            Default::default(),
        )?,
        roots.clone(),
    );
    let trusted = keys.clone();
    let (resolved, ()) = current
        .read_with_pin(
            keys.clone(),
            budget(12),
            &CancellationToken::new(),
            move |source, head, _| {
                let mut chain = vec![head];
                for _ in 0..3 {
                    chain.push(source.predecessor(chain.last().unwrap(), &trusted)?);
                }
                chain.reverse();
                evaluate(None, &chain, None)?;
                Ok(())
            },
        )
        .await?;

    ensure!(
        resolved == pin,
        "floating resolution returned the wrong pin"
    );
    let pinned = online(Some(resolved), limits)?;
    let mirror = Reader::offline(path.to_owned(), pin.clone(), limits, Default::default())?;
    for name in ["sample", NAME] {
        let expected = replay(&mirror, &authorities, name, None).await?;
        for read in [&pinned, &online(Some(older.clone()), limits)?] {
            ensure!(
                replay(read, &authorities, name, None).await? == expected,
                "online replay differs"
            );
        }
    }
    let release_keys = authorities.1.clone();
    let members = move |source: &mut Source, _: Snapshot| {
        let proof = native_proof();
        let record: Value = serde_json::from_slice(&proof.manifest)?;
        let verified = VerifiedRecord::authenticate(&release_keys, proof)?;
        let repo = Repository::evaluator(NAME)?;
        let payload = verified.payload(
            &source.payload(&repo, &serde_json::from_value(record["payload"].clone())?)?,
        )?;
        let mut hashes = Vec::new();
        for (group, offset) in [(0, 1), (1, 0)] {
            hashes.push(
                source.member(&repo, &verified, &payload, group, offset, |reader| {
                    let mut hasher = blake3::Hasher::new();
                    std::io::copy(reader, &mut hasher)?;
                    Ok(hasher.finalize())
                })?,
            );
        }
        Ok(hashes)
    };
    let cancel = CancellationToken::new();
    let expected = mirror
        .read(keys.clone(), budget(10), &cancel, members.clone())
        .await?;
    ensure!(
        pinned
            .read(keys.clone(), budget(10), &cancel, members)
            .await?
            == expected,
        "selected companions differ"
    );

    for (index, hash, reads) in [(false, expected[0], 5), (true, expected[1], 4)] {
        scenario("cases")?;
        selected_cases(pinned.clone(), authorities.1.clone(), index, hash).await?;
        ensure!(
            scenario("normal")? == reads,
            "unexpected lazy companion reads"
        );
    }

    let range = fs::read(path.join("range"))?;
    replay(&pinned, &authorities, NAME, Some(range.clone())).await?;
    for (mode, reason, hits) in [
        ("scope", "challenge", 0),
        ("realm", "challenge", 0),
        ("token-limit", "length", 0),
        ("token-redirect", "token denied", 0),
        ("foreign", "redirect", 0),
        ("loop", "redirect", 0),
        ("busy", "", 2),
        ("throttle", "", 2),
        ("interrupted", "", 2),
        ("exhaust", "transient", 3),
        ("ignored", "range", 1),
        ("bad-range", "range", 1),
        ("corrupt", "digest", 1),
        ("corrupt-range", "signed content", 1),
        ("bad-header", "digest", 1),
    ] {
        scenario(mode)?;
        let span = matches!(mode, "ignored" | "bad-range" | "corrupt-range").then(|| range.clone());
        let result = replay(&pinned, &authorities, NAME, span).await;
        let actual = scenario("normal")?;
        ensure!(
            actual == hits,
            "{mode} expected {hits} archive attempts, received {actual}: {result:?}"
        );
        if reason.is_empty() {
            result.with_context(|| mode)?;
        } else {
            let error = format!("{:#}", result.expect_err("invalid OCI fixture accepted"));
            ensure!(
                error.contains(reason) && !error.contains("do-not-log"),
                "{mode}: {error}"
            );
        }
    }

    let limited = Reader::online(
        Registry::loopback(ports, 2)?,
        Some(pin.clone()),
        limits,
        Default::default(),
    )?;
    let error = replay(&limited, &authorities, NAME, None)
        .await
        .unwrap_err();
    ensure!(format!("{error:#}").contains("exchange budget"));
    for mode in ["total", "idle", "cancel"] {
        scenario(mode)?;
        let mut short = limits;
        short.transfer.attempts = 1;
        short.transfer.idle_seconds = 1;
        short.transfer.request_seconds = if mode == "total" { 1 } else { 5 };
        let reader = online(Some(pin.clone()), short)?;
        let cancel = CancellationToken::new();
        let stalled = Client::rehearsal(reader, roots.clone());
        let read = stalled.browse(PageRequest::new(Query::List, None, None, None)?, &cancel);
        let err = if mode == "cancel" {
            let cancel_later = async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                cancel.cancel()
            };
            tokio::join!(read, cancel_later)
                .0
                .err()
                .context("cancelled read succeeded")?
        } else {
            read.await.err().context("stalled read succeeded")?
        };
        ensure!(
            format!("{err:#}").contains(if mode == "cancel" {
                "cancelled"
            } else {
                "timed out"
            }),
            "{mode}: {err:#}"
        );
    }
    scenario("normal")?;
    let list = || PageRequest::new(Query::List, None, None, None);
    let first = client
        .browse(PageRequest::new(Query::List, Some(1), None, None)?, &cancel)
        .await?;
    ensure!(first.change == Change::Establish);
    let checkpoint = first.checkpoint().context("missing current checkpoint")?;
    let tracked = client.with_checkpoint(checkpoint);
    let replayed = tracked.browse(list()?, &cancel).await?;
    ensure!(replayed.change == Change::Replay && replayed.checkpoint() == Some(checkpoint));
    let genesis = Checkpoint::new(
        1,
        *blake3::hash(include_bytes!(
            "../../fixtures/examples/evaluator-distribution/genesis.json"
        ))
        .as_bytes(),
    )?;
    let caught_up = client
        .with_checkpoint(genesis)
        .browse(list()?, &cancel)
        .await?;
    ensure!(caught_up.change == Change::Advance && caught_up.checkpoint() == Some(checkpoint));
    for (generation, reason) in [(4, "fork"), (5, "rollback"), (1, "disconnected")] {
        let err = client
            .with_checkpoint(Checkpoint::new(generation, [0; 32])?)
            .browse(list()?, &cancel)
            .await
            .err()
            .context("invalid checkpoint accepted")?;
        ensure!(
            format!("{err:#}").contains(reason)
                && err.downcast_ref::<ResolvedSnapshot>().map(|p| p.0) == Some(first.snapshot),
            "checkpoint failure differs: {err:#}"
        );
    }
    let BrowsePage::Names(start) = first.result else {
        anyhow::bail!("expected names")
    };
    ensure!(
        first.generation == 4
            && first.snapshot.encode() == pin
            && start.items.len() == 1
            && start.items[0].name.as_str() == "sample"
    );
    let cursor = start.next.context("missing first continuation")?;
    scenario("advance")?;
    let changed = tracked.browse(list()?, &cancel).await?;
    ensure!(changed.change == Change::Advance);
    let advanced = client.with_checkpoint(changed.checkpoint().context("missing successor")?);
    let BrowsePage::Names(new) = changed.result else {
        anyhow::bail!("expected names")
    };
    ensure!(
        changed.generation == 5
            && changed.snapshot != first.snapshot
            && new.items.len() == 3
            && new.items[0].name.as_str() == "added"
    );
    let resumed = advanced
        .browse(
            PageRequest::new(Query::List, None, None, Some(cursor.as_str()))?,
            &cancel,
        )
        .await?;
    ensure!(resumed.change == Change::Historical && resumed.checkpoint().is_none());
    let BrowsePage::Names(end) = resumed.result else {
        anyhow::bail!("expected names")
    };
    ensure!(
        resumed.generation == first.generation
            && resumed.snapshot == first.snapshot
            && end.items.len() == 1
            && end.items[0].name.as_str() == NAME
            && end.next.is_none(),
        "continuation followed a moved head"
    );
    scenario("catchup")?;
    let second = Checkpoint::new(2, SnapshotPin::parse(&older)?.root)?;
    let boundary = client
        .with_checkpoint(second)
        .browse(list()?, &cancel)
        .await?;
    ensure!(boundary.generation == 18 && boundary.change == Change::Advance);
    let gap = client
        .with_checkpoint(genesis)
        .browse(list()?, &cancel)
        .await
        .err()
        .context("17 successors accepted")?;
    ensure!(format!("{gap:#}").contains("catch-up limit"));
    scenario("metadata")?;
    let mut expected = None;
    let snapshot = SnapshotPin::parse(&pin)?;
    let offline = Client::offline(path.to_owned(), snapshot, roots)?;
    for reader in [&offline, &advanced] {
        let id = Exact::parse("vigilo/sample:1.0.0")?;
        let detail = reader.show(Some(snapshot), id.clone(), &cancel).await?;
        let plan = reader
            .resolve(Some(snapshot), Selection::All, &cancel)
            .await?;
        let exact = reader
            .resolve(Some(snapshot), Selection::Exact(id), &cancel)
            .await?;
        let latest = reader
            .resolve(
                Some(snapshot),
                Selection::LatestCompatible(Name::parse(NAME)?),
                &cancel,
            )
            .await?;
        let mut pages = Vec::new();
        for query in [
            Query::List,
            Query::Search(Search::parse("SAMPLE")?),
            Query::Versions(Name::parse(NAME)?),
        ] {
            let request = PageRequest::new(query, None, Some(snapshot), None)?;
            pages.push(reader.browse(request, &cancel).await?);
        }
        let missing = Exact::parse("vigilo/sample:9.0.0")?;
        let error = reader
            .show(Some(snapshot), missing, &cancel)
            .await
            .err()
            .context("missing version found")?;
        ensure!(error.downcast_ref::<ResolvedSnapshot>().map(|p| p.0) == Some(snapshot));
        ensure!(
            detail.snapshot == first.snapshot
                && plan.snapshot == first.snapshot
                && plan.result.releases().len() == 2
        );
        let actual =
            serde_json::to_vec(&(pages, detail, exact, latest, plan, format!("{error:#}")))?;
        if let Some(prior) = expected.as_ref() {
            ensure!(prior == &actual, "metadata preflight differs");
        }
        expected = Some(actual);
    }
    // Compare install metadata for current and an older pin under the
    // promoted head. The fault server rejects any payload in this phase.
    let mut counts = Vec::new();
    for requested in [None, Some(snapshot)] {
        let session = current
            .installation(
                authorities.0.clone(),
                authorities.1.clone(),
                None,
                requested,
                Selection::Exact(Exact::parse("vigilo/sentiment-basic-en:0.2.0")?),
                &cancel,
            )
            .await?;
        let (_, head, observed) = session
            .observation
            .as_ref()
            .context("missing current observation")?
            .current
            .parts();
        ensure!(head.generation == 18 && session.snapshot == requested.unwrap_or(observed));
        let (scorers, items) = tokio::task::spawn_blocking(move || session.resolve()).await??;
        ensure!(items.len() == 1 && items[0].0.release.version.reference.name() == NAME);
        counts.push(128 - scorers.remaining_exchanges());
    }
    ensure!(
        counts[1] > counts[0],
        "missing independent current policy read"
    );
    eprintln!(
        "official exact install metadata exchanges floating={} pinned={}",
        counts[0], counts[1]
    );
    super::directory::callers::measure(path, ports, keys).await?;
    ensure!(
        scenario("normal")? == 0,
        "archive requested during preflight"
    );
    Ok(())
}
