//! Interrupt real signed imports while a transfer reader is still outstanding.
//! Reserve all but one slot so an early release or a nested acquisition is visible.
use std::sync::{
    Arc,
    Mutex,
    atomic::{
        AtomicBool,
        Ordering,
    },
    mpsc,
};

use super::*;

const LIMIT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, PartialEq)]
enum Stop {
    Archive,
    Companion,
    Sibling,
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn cancelled_archive_copy_retains_admission(pool: PgPool) -> Result<()> {
    // Queue the archive read behind a controlled task on the only blocking
    // worker. The asynchronous import remains independently cancellable.
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()?
            .block_on(interrupt(pool, Stop::Archive))
    })
    .await?
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn cancelled_companion_copy_retains_admission(pool: PgPool) -> Result<()> {
    Box::pin(interrupt(pool, Stop::Companion)).await
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn failed_sibling_copy_retains_admission(pool: PgPool) -> Result<()> {
    Box::pin(interrupt(pool, Stop::Sibling)).await
}

async fn interrupt(pool: PgPool, stop: Stop) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let mut client = d.client("vigilo").await?;
    let source = tempfile::tempdir()?;
    let root = source.path().join("bundle");
    let (catalog, package) = official_suite(source.path(), &root, d.wasm)?;
    let (trust, sign) = signing::fixture();
    let manifest = serde_json::to_vec(&catalog)?;
    let signature = sign(&manifest);
    let signer = trust.verify(&manifest, &signature)?.to_string();
    let digest = super::super::write_official_transfer(
        &root, &catalog, &package, &manifest, &signature, &signer,
    )?;
    client.test_catalog = Some(Arc::new(move |proof, hash, key| {
        OriginalCatalog::from_trust(&trust, proof, hash, key)
    }));
    let store = &d.storage.binding;
    let _reserved = [
        store.stage_permit().await?,
        store.stage_permit().await?,
        store.stage_permit().await?,
    ];
    let mut attempt = client.clone();
    let (resume, wait) = mpsc::channel::<()>();
    let (fail_inventory, sibling) = mpsc::channel();
    let (ready, mut started) = tokio::sync::mpsc::channel(1);
    if stop == Stop::Archive {
        let authenticate = attempt.test_catalog.take().unwrap();
        let preflight = AtomicBool::new(true);
        let gate = Mutex::new(Some((ready, wait)));
        attempt.test_catalog = Some(Arc::new(move |proof, hash, key| {
            let original = authenticate(proof, hash, key)?;
            if !preflight.swap(false, Ordering::Relaxed) {
                let (ready, wait) = gate.lock().unwrap().take().unwrap();
                tokio::task::spawn_blocking(move || {
                    if ready.blocking_send(None).is_ok() {
                        let _ = wait.recv_timeout(LIMIT);
                    }
                });
            }
            Ok(original)
        }));
    } else {
        let wait = Mutex::new(wait);
        let sibling = Mutex::new(sibling);
        attempt.test_member_copy = Some(Arc::new(move |ordinal, path| {
            if ordinal == 1 {
                ready.blocking_send(Some(path.to_owned()))?;
                wait.lock().unwrap().recv_timeout(LIMIT)?;
            } else if ordinal == 0 && stop == Stop::Sibling {
                sibling.lock().unwrap().recv_timeout(LIMIT)?;
                anyhow::bail!("interrupted inventory copy");
            }
            Ok(())
        }));
    }
    let token = CancellationToken::new();
    let mut import = Box::pin(attempt.import_evaluators(&root, &digest, &["vigilo"], &token));
    let scratch = tokio::time::timeout(LIMIT, async {
        tokio::select! {
            biased;
            result = &mut import => anyhow::bail!("import ended before copy: {result:?}"),
            signal = started.recv() => Ok::<_,anyhow::Error>(signal.unwrap()),
        }
    })
    .await??;
    if stop == Stop::Sibling {
        // Only inject failure once this task has observed the paused volume.
        fail_inventory.send(())?;
    } else {
        // Drive the completed catalog lookup through submission of the read.
        assert!(futures_util::poll!(&mut import).is_pending());
        token.cancel();
    }
    let failure = tokio::time::timeout(LIMIT, import).await?.unwrap_err();
    if stop == Stop::Sibling {
        assert!(
            format!("{failure:?}").contains("interrupted inventory copy"),
            "{failure:?}"
        );
    } else {
        assert!(matches!(
            failure.source,
            crate::operations::Error::Cancelled
        ));
    }
    assert_eq!(failure.ordinal, Some(0));
    assert_eq!(failure.progress, Default::default());
    let mut next = Box::pin(store.stage_permit());
    assert!(
        futures_util::poll!(&mut next).is_pending(),
        "slot returned with outstanding copy"
    );
    resume.send(())?;
    drop(tokio::time::timeout(LIMIT, next).await??);
    if let Some(path) = scratch {
        assert!(!path.try_exists()?);
    }
    assert!(releases(&pool).await?.is_empty());
    let stage: Option<uuid::Uuid> =
        sqlx::query_scalar("SELECT attempt_id FROM evaluator_suite_stages")
            .fetch_optional(&pool)
            .await?;
    assert_eq!(stage.is_some(), stop != Stop::Archive);
    let token = CancellationToken::new();
    for expected in [(1, 0), (0, 1)] {
        let report = tokio::time::timeout(
            LIMIT,
            client.import_evaluators(&root, &digest, &["vigilo"], &token),
        )
        .await??;
        assert_eq!((report.installed, report.reused), expected);
    }
    if let Some(stage) = stage {
        let installed: uuid::Uuid =
            sqlx::query_scalar("SELECT attempt_id FROM evaluator_official_suites")
                .fetch_one(&pool)
                .await?;
        assert_eq!(installed, stage);
    }
    Ok(())
}
