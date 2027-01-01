//! Destination-side checkpoint contracts. The signed chain is verified by
//! the same verifier as discovery. Only an authenticated current candidate
//! may contend for acceptance. Historical reads never write a checkpoint.
use anyhow::Context;
use sqlx::{
    Connection,
    PgConnection,
    PgPool,
};

use super::*;
use crate::{
    contracts::official::SnapshotPin,
    core_evaluators::{
        checkpoint::{
            Accepted,
            accept,
            fence,
            load,
        },
        directory::{
            Change,
            Current,
            evaluate,
        },
    },
};

fn verified(name: &str) -> Result<(Snapshot, Accepted)> {
    let snapshot = Snapshot::authenticate(&trust(), proof(name))?;
    let text = vectors()["directories"][name]["pin"]
        .as_str()
        .context("missing fixture pin")?
        .to_owned();
    snapshot.check_pin(&text, &verification::envelope(snapshot.proof()))?;
    let accepted = Accepted {
        generation: snapshot.generation(),
        pin: SnapshotPin::parse(&text)?,
    };
    Ok((snapshot, accepted))
}

fn candidate(before: Option<Accepted>, name: &str) -> Result<Current> {
    let (snapshot, expected) = verified(name)?;
    Current::verify(before.map(Accepted::baseline), &[snapshot], expected.pin)
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn durable_checkpoint_vectors_preserve_the_last_accepted_pin(pool: PgPool) -> Result<()> {
    let cases = read(&file("checkpoints.json"));
    let cases = cases.as_array().unwrap();
    assert_eq!(cases.len(), 10);
    for case in cases {
        let mut tx = pool.begin().await?;
        let before = case["head"]
            .as_str()
            .map(verified)
            .transpose()?
            .map(|x| x.1);
        let (chain, pins): (Vec<_>, Vec<_>) = case["chain"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| verified(s.as_str().unwrap()))
            .collect::<Result<_>>()?;
        if let Some(initial) = case["head"].as_str() {
            assert!(accept(&mut tx, None, candidate(None, initial)?).await?);
        }
        let stored = load(&mut tx).await?;
        assert_eq!(stored, before);
        let baseline = stored.map(Accepted::baseline);
        if case["mode"] == "pinned" {
            let manifest = verification::envelope(chain[0].proof());
            let decision = evaluate(baseline, &chain, Some((&pins[0].pin.encode(), &manifest)))?;
            assert_eq!(decision, (Change::Historical, baseline));
            assert_eq!(case["result"], "historical");
        } else {
            match Current::verify(baseline, &chain, pins.last().unwrap().pin) {
                Ok(proposal) => {
                    assert_eq!(serde_json::to_value(proposal.change)?, case["result"]);
                    assert!(accept(&mut tx, stored, proposal).await?);
                }
                Err(err) => assert_eq!(case["result"], err.to_string()),
            }
        }
        assert_eq!(
            load(&mut tx).await?,
            Some(verified(case["after"].as_str().unwrap())?.1),
            "{case}"
        );
        tx.rollback().await?;
    }
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn durable_checkpoint_concurrent_rotation_and_restart(pool: PgPool) -> Result<()> {
    let mut a = pool.acquire().await?;
    let mut b = pool.acquire().await?;
    let first = verified("genesis")?.1;
    let genesis = candidate(None, "genesis")?;
    let left = candidate(Some(first), "current")?;
    let right = candidate(Some(first), "fork")?;
    assert_eq!(left.change, Change::Advance);
    assert_eq!(right.change, Change::Advance);
    // Both contenders start from the same observation, regardless of scheduling.
    let (x, y) = tokio::try_join!(accept(&mut a, None, genesis), accept(&mut b, None, genesis))?;
    assert!(x && y);
    assert_eq!(load(&mut a).await?, Some(first));
    assert_eq!(load(&mut b).await?, Some(first));
    let (x, y) = tokio::try_join!(
        accept(&mut a, Some(first), left),
        accept(&mut b, Some(first), right)
    )?;
    assert_ne!(x, y, "only one branch can win");
    let (winner, loser, expected) = if x {
        (left, right, verified("current")?.1)
    } else {
        (right, left, verified("fork")?.1)
    };
    drop((a, b));
    let mut reopened = PgConnection::connect_with(&pool.connect_options()).await?;
    assert_eq!(load(&mut reopened).await?, Some(expected));
    assert!(accept(&mut reopened, Some(first), winner).await?);
    assert!(!accept(&mut reopened, Some(first), loser).await?);
    assert!(!accept(&mut reopened, None, genesis).await?);
    assert_eq!(load(&mut reopened).await?, Some(expected));
    Ok(())
}

/// A successful publication holds policy stable through commit. NOWAIT
/// probes the actual row lock without depending on executor scheduling.
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn durable_checkpoint_fences_first_use_and_rotation(pool: PgPool) -> Result<()> {
    let mut writer = pool.acquire().await?;
    let mut baseline = None;
    for name in ["genesis", "current"] {
        let next = candidate(baseline, name)?;
        let mut publish = pool.begin().await?;
        let mut sibling = pool.begin().await?;
        fence(&mut publish, baseline).await?;
        fence(&mut sibling, baseline).await?;
        sibling.commit().await?;
        let blocked = sqlx::query(
            "SELECT directory FROM evaluator_official_checkpoint FOR NO KEY UPDATE NOWAIT",
        )
        .fetch_one(&mut *writer)
        .await
        .unwrap_err();
        assert_eq!(
            blocked.as_database_error().unwrap().code().as_deref(),
            Some("55P03")
        );
        publish.commit().await?;
        assert!(accept(&mut writer, baseline, next).await?);
        let mut stale = pool.begin().await?;
        let error = fence(&mut stale, baseline).await.unwrap_err();
        assert!(error.to_string().contains("checkpoint changed"));
        stale.rollback().await?;
        baseline = Some(verified(name)?.1);
        assert_eq!(load(&mut writer).await?, baseline);
    }
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn durable_checkpoint_rejects_changed_envelope_and_resets(pool: PgPool) -> Result<()> {
    let mut db = pool.acquire().await?;
    let (root, first) = verified("genesis")?;
    assert!(accept(&mut db, None, candidate(None, "genesis")?).await?);
    // Another valid OCI encoding of exactly the same signed root.
    let mut manifest = verification::envelope(root.proof());
    manifest.push(b' ');
    let other = SnapshotPin::parse(&root.manifest_pin(&manifest)?)?;
    assert_ne!(first.pin.manifest, other.manifest);
    let replay = Current::verify(Some(first.baseline()), &[root], other)?;
    assert!(!accept(&mut db, Some(first), replay).await?);
    for (sql, code) in [
        (
            "UPDATE evaluator_official_checkpoint SET generation=NULL,manifest_sha256=NULL,root_blake3=NULL",
            "23514",
        ),
        (
            "UPDATE evaluator_official_checkpoint SET generation=2,root_blake3=NULL",
            "23514",
        ),
        (
            "UPDATE evaluator_official_checkpoint SET generation=2,manifest_sha256='x'::bytea",
            "23514",
        ),
        (
            "UPDATE evaluator_official_checkpoint SET generation=1",
            "23514",
        ),
        ("DELETE FROM evaluator_official_checkpoint", "42501"),
        ("TRUNCATE evaluator_official_checkpoint", "42501"),
    ] {
        let e = sqlx::query(sql).execute(&mut *db).await.unwrap_err();
        assert_eq!(
            e.as_database_error().unwrap().code().as_deref(),
            Some(code),
            "{sql}"
        );
    }
    assert_eq!(load(&mut db).await?, Some(first));
    Ok(())
}
