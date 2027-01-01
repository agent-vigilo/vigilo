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
    contracts::official::{
        BrowsePage,
        Exact,
        Query,
        Selection,
        paging::PageRequest,
    },
    evaluator_companions::CompanionLimits,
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

    const NAME: &str = "sentiment-basic-en";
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
        let proof = SignedOfficialManifest {
            manifest: include_bytes!("../../fixtures/examples/evaluator-distribution/record.json")
                .to_vec(),
            signature: include_bytes!("../../fixtures/examples/evaluator-distribution/record.jws")
                .to_vec(),
        };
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
        let read = reader.read(keys.clone(), budget(3), &cancel, |_, _| Ok(()));
        let err = if mode == "cancel" {
            let cancel_later = async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                cancel.cancel()
            };
            tokio::join!(read, cancel_later).0.unwrap_err()
        } else {
            read.await.unwrap_err()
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
    let first = current
        .browse(
            keys.clone(),
            PageRequest::new(Query::List, Some(1), None, None)?,
            &cancel,
        )
        .await?;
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
    let changed = current
        .browse(
            keys.clone(),
            PageRequest::new(Query::List, None, None, None)?,
            &cancel,
        )
        .await?;
    let BrowsePage::Names(new) = changed.result else {
        anyhow::bail!("expected names")
    };
    ensure!(
        changed.generation == 5
            && changed.snapshot != first.snapshot
            && new.items.len() == 3
            && new.items[0].name.as_str() == "added"
    );
    let resumed = current
        .browse(
            keys.clone(),
            PageRequest::new(Query::List, None, None, Some(cursor.as_str()))?,
            &cancel,
        )
        .await?;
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
    scenario("metadata")?;
    let mut expected = None;
    for reader in [&mirror, &pinned] {
        let detail = reader
            .show(
                keys.clone(),
                authorities.1.clone(),
                None,
                Exact::parse("vigilo/sample:1.0.0")?,
                &cancel,
            )
            .await?;
        let plan = reader
            .resolve(
                keys.clone(),
                authorities.1.clone(),
                None,
                Selection::All,
                &cancel,
            )
            .await?;
        ensure!(
            detail.snapshot == first.snapshot
                && plan.snapshot == first.snapshot
                && plan.result.releases().len() == 2
        );
        let actual = serde_json::to_vec(&(detail, plan))?;
        if let Some(prior) = expected.as_ref() {
            ensure!(prior == &actual, "metadata preflight differs");
        }
        expected = Some(actual);
    }
    super::directory::callers::measure(path, ports, keys).await?;
    ensure!(
        scenario("normal")? == 0,
        "archive requested during preflight"
    );
    Ok(())
}
