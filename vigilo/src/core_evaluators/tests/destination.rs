//! Destination contracts against a migrated registry and the local object
//! endpoint. Official transfers use a client-scoped test authority.
use std::{
    fs,
    path::Path,
    time::Duration,
};

use anyhow::Result;
use serde_json::{
    Value,
    json,
};
use sqlx::{
    ConnectOptions,
    PgPool,
};
use tokio_util::sync::CancellationToken;

use super::{
    OriginalCatalog,
    OriginalProof,
    SignedOfficialManifest,
    official_suite,
    signing,
};
use crate::{
    context::{
        Context,
        database,
        output::OutputFormat,
        wasm,
    },
    evaluator_package::{
        self,
        PackageInput,
    },
    operations::evaluators::{
        EvaluatorClient,
        EvaluatorId,
        PublisherTrust,
        RegistrySigningKeys,
        State,
        TransferVerification,
        VerifiedPublication,
        test_storage::Storage,
        verify_transfer,
    },
    publisher_fixture::Signer,
};

mod copy;

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn interrupted_install_identifies_confirmed_and_failed_releases(pool: PgPool) {
    super::exercise_collection_recovery(pool, super::InstallationCheck::Progress).await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn exact_install_keeps_other_signed_catalog_members_out_of_the_registry(pool: PgPool) {
    super::exercise_collection_recovery(pool, super::InstallationCheck::Exact).await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn native_install_retries_uncertain_commit_and_converges(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    signing::distribution::native_install(&pool, d.client("vigilo").await?, d.wasm).await
}

struct Destination {
    storage: Storage,
    context: Context,
    wasm: Vec<u8>,
}

impl Destination {
    async fn new(pool: &PgPool) -> Result<Self> {
        let storage = Storage::start().await?;
        let context = Context::new(
            database::Config::new(
                pool.connect_options().to_url_lossy().to_string(),
                5,
                Duration::from_secs(10),
                database::CircuitBreakerConfig::default(),
                database::PlacementConfig::default_single_database(),
            ),
            None,
            wasm::Config::default(),
            OutputFormat::Json,
        )
        .with_evaluator_registry(storage.binding.clone());
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../evaluators/sentiment-basic-en");
        let component = context
            .wasm()
            .await?
            .prepare_evaluator(source, "release".into(), Default::default())?
            .0;
        Ok(Self {
            storage,
            context,
            wasm: component.wasm_bytes,
        })
    }
    async fn client(&self, namespace: &str) -> Result<EvaluatorClient> {
        EvaluatorClient::operator(self.context.clone(), namespace).await
    }
}

struct Bundle<'a> {
    root: tempfile::TempDir,
    digest: String,
    // Explicit host scopes and independent keys, never derived from the directory.
    scopes: Vec<(&'a str, &'a [u8])>,
}

impl<'a> Bundle<'a> {
    fn new(wasm: &[u8], entries: &[(&'a str, &'a Signer, &str)]) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let mut publications = vec![];
        let mut scopes = vec![];
        for (i, &(namespace, signer, description)) in entries.iter().enumerate() {
            let dir = root.path().join(format!("{i:03}"));
            fs::create_dir(&dir)?;
            let path = dir.join("package.tar.gz");
            let package = evaluator_package::write(
                &path,
                PackageInput {
                    name: "sentiment-basic-en".into(),
                    version: "0.2.0".into(),
                    description: Some(description.into()),
                    tags: json!([]),
                    metadata: json!({}),
                    abi: crate::evaluator_abi::current_identity(),
                    wasm: wasm.into(),
                },
                Default::default(),
                Default::default(),
            )?;
            let reference = format!("{namespace}/sentiment-basic-en:0.2.0");
            let bytes = fs::read(&path)?;
            let hash = blake3::hash(&bytes);
            let signature = signer.detached(&EvaluatorId::parse(&reference)?, hash.as_bytes())?;
            let proof = VerifiedPublication::verify_publisher(
                &reference,
                hash.as_bytes(),
                signer.public_pem(),
                &signature,
            )?;
            publications.push(json!({"evaluator_ref":reference,"publication_id":package.publication_id,
                "archive_bytes":bytes.len(),"archive_blake3":hash.to_string(),"publication_evidence":proof.evidence(),"cases":null}));
            scopes.push((namespace, signer.public_pem()));
        }
        let inventory = serde_json::to_vec(
            &json!({"format":"vigilo/evaluator-transfer/v1","publications":publications}),
        )?;
        fs::write(root.path().join("inventory.json"), &inventory)?;
        let bundle = Self {
            root,
            digest: blake3::hash(&inventory).to_string(),
            scopes,
        };
        bundle.verify()?;
        Ok(bundle)
    }
    fn verify(&self) -> Result<Vec<crate::operations::evaluators::VerifiedTransferEntry>> {
        verify_transfer(
            self.root.path(),
            &self.digest,
            &TransferVerification {
                publisher_keys: &self.scopes,
                ..Default::default()
            },
            &CancellationToken::new(),
        )
    }
    async fn apply(&self, d: &Destination) -> Result<(usize, usize)> {
        let scopes = self
            .scopes
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>();
        let report = d
            .client(scopes[0])
            .await?
            .import_evaluators(
                self.root.path(),
                &self.digest,
                &scopes,
                &CancellationToken::new(),
            )
            .await?;
        Ok((report.installed, report.reused))
    }
}

async fn releases(pool: &PgPool) -> Result<Vec<Value>> {
    Ok(sqlx::query_scalar(
        "SELECT to_jsonb(r) FROM evaluator_package_releases r ORDER BY namespace",
    )
    .fetch_all(pool)
    .await?)
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn missing_late_grant_prevents_all_writes(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let a = Signer::register(&pool, "alpha").await?;
    let b = Signer::register(&pool, "elsewhere").await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &a, "first"), ("beta", &b, "second")])?;
    assert!(bundle.apply(&d).await.is_err());
    assert!(
        PublisherTrust::new(pool.clone(), "beta")?
            .list(None)
            .await?
            .keys
            .is_empty()
    );
    assert!(
        releases(&pool).await?.is_empty(),
        "an earlier release committed before the missing namespace grant was detected"
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn late_origin_conflict_preserves_the_entire_destination(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let a = Signer::register(&pool, "alpha").await?;
    let b = Signer::register(&pool, "beta").await?;
    let other = Signer::register(&pool, "beta").await?;
    let installed = Bundle::new(&d.wasm, &[("beta", &b, "second")])?;
    assert_eq!(installed.apply(&d).await?, (1, 0));
    let before = releases(&pool).await?;
    let bundle = Bundle::new(
        &d.wasm,
        &[("alpha", &a, "first"), ("beta", &other, "second")],
    )?;
    assert_eq!(
        bundle.verify()?[1].publication_id,
        installed.verify()?[0].publication_id
    );
    assert!(bundle.apply(&d).await.is_err());
    assert!(
        releases(&pool).await? == before,
        "an earlier release committed despite a known signer conflict"
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn concurrent_install_and_retired_replay_keep_the_original_proof(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let signer = Signer::register(&pool, "alpha").await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &signer, "first")])?;
    let (a, b) = tokio::join!(Box::pin(bundle.apply(&d)), Box::pin(bundle.apply(&d)));
    let mut results = [a?, b?];
    results.sort();
    assert_eq!(results, [(0, 1), (1, 0)]);
    let before = releases(&pool).await?;
    assert_eq!(before.len(), 1);
    assert_eq!(
        before[0]["descriptor"]["publication_evidence"],
        json!(bundle.verify()?[0].publication_evidence)
    );
    PublisherTrust::new(pool.clone(), "alpha")?
        .revoke(signer.key_id())
        .await?;
    assert_eq!(bundle.apply(&d).await?, (0, 1));
    assert_eq!(before, releases(&pool).await?);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn compromised_signer_cannot_replay_an_exact_import(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let signer = Signer::register(&pool, "alpha").await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &signer, "first")])?;
    assert_eq!(bundle.apply(&d).await?, (1, 0));
    RegistrySigningKeys::new(pool.clone())
        .contain_compromise(signer.key_id(), "fixture")
        .await?;
    assert!(
        bundle.apply(&d).await.is_err(),
        "compromised publication counted as reusable"
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn lifecycle_changes_cannot_be_undone_by_replay(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let signer = Signer::register(&pool, "alpha").await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &signer, "first")])?;
    assert_eq!(bundle.apply(&d).await?, (1, 0));
    let client = d.client("alpha").await?;
    let id = EvaluatorId::parse("alpha/sentiment-basic-en:0.2.0")?;
    let mut accepted = vec![];
    for state in [
        State::Deprecated,
        State::Yanked,
        State::Disabled,
        State::Removed,
    ] {
        client.set_state(&id, state, Some("fixture".into())).await?;
        let replay = bundle.apply(&d).await;
        if matches!(state, State::Disabled | State::Removed) {
            if replay.is_ok() {
                accepted.push(state);
            }
        } else {
            assert_eq!(replay?, (0, 1));
        }
        let retained: String = sqlx::query_scalar("SELECT state::text FROM evaluators")
            .fetch_one(&pool)
            .await?;
        assert_eq!(json!(state), retained);
    }
    assert!(
        accepted.is_empty(),
        "unavailable releases counted as reused: {accepted:?}"
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn interrupted_second_commit_retries_without_replacing_the_first(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let a = Signer::register(&pool, "alpha").await?;
    let b = Signer::register(&pool, "beta").await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &a, "first"), ("beta", &b, "second")])?;
    let path = bundle.root.path().join("001/package.tar.gz");
    let bytes = fs::read(&path)?;
    fs::write(&path, b"broken")?;
    assert!(bundle.apply(&d).await.is_err());
    assert!(releases(&pool).await?.is_empty());
    fs::write(&path, bytes)?;
    sqlx::raw_sql("CREATE FUNCTION interrupt_second() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture interruption'; END $$;
       CREATE TRIGGER interrupt_second BEFORE INSERT ON evaluators FOR EACH ROW WHEN (NEW.namespace='beta') EXECUTE FUNCTION interrupt_second()").execute(&pool).await?;
    let failure = bundle.apply(&d).await.unwrap_err();
    assert!(
        format!("{failure:#}").contains("fixture interruption"),
        "{failure:#}"
    );
    let partial = failure
        .downcast_ref::<crate::operations::evaluators::ImportFailure>()
        .unwrap();
    assert_eq!(partial.ordinal, Some(1));
    assert_eq!(
        (partial.progress.installed, partial.progress.reused),
        (1, 0)
    );
    let first = releases(&pool).await?;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0]["namespace"], "alpha");
    sqlx::query("DROP TRIGGER interrupt_second ON evaluators")
        .execute(&pool)
        .await?;
    assert_eq!(bundle.apply(&d).await?, (1, 1));
    let complete = releases(&pool).await?;
    assert_eq!(complete.len(), 2);
    assert_eq!(first[0], complete[0]);
    assert_eq!(bundle.apply(&d).await?, (0, 2));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn shared_owner_cannot_claim_one_version_twice_in_a_batch(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let a = Signer::generate("alpha")?;
    let owner = PublisherTrust::new(pool.clone(), "alpha")?
        .register(a.public_pem())
        .await?
        .owner_id;
    let b = Signer::generate("beta")?;
    PublisherTrust::new(pool.clone(), "beta")?
        .register_for_owner(b.public_pem(), owner)
        .await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &a, "first"), ("beta", &b, "second")])?;
    assert!(bundle.apply(&d).await.is_err());
    assert!(
        releases(&pool).await?.is_empty(),
        "intra-bundle owner conflict left a partial installation"
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn hidden_collisions_do_not_restore_or_partially_install(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let a = Signer::register(&pool, "alpha").await?;
    let b = Signer::register(&pool, "beta").await?;
    let existing = Bundle::new(&d.wasm, &[("beta", &b, "second")])?;
    assert_eq!(existing.apply(&d).await?, (1, 0));
    let client = d.client("beta").await?;
    client
        .set_state(
            &EvaluatorId::parse("beta/sentiment-basic-en:0.2.0")?,
            State::Removed,
            Some("fixture".into()),
        )
        .await?;
    let before = releases(&pool).await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &a, "first"), ("beta", &b, "second")])?;
    assert!(bundle.apply(&d).await.is_err());
    let state: String =
        sqlx::query_scalar("SELECT state::text FROM evaluators WHERE namespace='beta'")
            .fetch_one(&pool)
            .await?;
    assert_eq!(state, "removed");
    assert!(
        releases(&pool).await? == before,
        "hidden release collision left a partial installation"
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn queued_import_cancels_before_publication_and_returns_its_slot(pool: PgPool) -> Result<()> {
    use std::{
        future::poll_fn,
        task::Poll,
    };

    use futures_util::FutureExt;

    let d = Destination::new(&pool).await?;
    let signer = Signer::register(&pool, "alpha").await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &signer, "queued")])?;
    let client = d.client("alpha").await?;
    let store = &d.storage.binding;
    let _reserved = [
        store.stage_permit().await?,
        store.stage_permit().await?,
        store.stage_permit().await?,
    ];
    let mut last = Some(store.stage_permit().await?);
    let cancel = CancellationToken::new();
    let mut import =
        Box::pin(client.import_evaluators(bundle.root.path(), &bundle.digest, &["alpha"], &cancel));

    // Drive preflight with all slots held. Between polls the final slot can
    // be reclaimed immediately until the FIFO hands it to the waiting import.
    // Cancel before polling that import again, without a scheduling race.
    let queued = poll_fn(|cx| {
        assert!(
            import.as_mut().poll(cx).is_pending(),
            "import bypassed the full staging queue"
        );
        drop(last.take());
        last = tokio::task::unconstrained(store.stage_permit())
            .now_or_never()
            .transpose()?;
        if last.is_none() {
            Poll::Ready(Ok::<_, anyhow::Error>(()))
        } else {
            Poll::Pending
        }
    });
    tokio::time::timeout(Duration::from_secs(60), queued).await??;
    cancel.cancel();
    let failure = import.await.unwrap_err();
    assert!(matches!(
        failure.source,
        crate::operations::Error::Cancelled
    ));
    assert_eq!(failure.ordinal, None);
    assert_eq!(failure.progress, Default::default());
    assert!(releases(&pool).await?.is_empty());
    let claims: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluator_package_claims")
        .fetch_one(&pool)
        .await?;
    assert_eq!(claims, 0);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(60), bundle.apply(&d)).await??,
        (1, 0)
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn concurrent_imports_retain_staging_until_cancelled_reads_finish(
    pool: PgPool,
) -> Result<()> {
    use std::sync::{
        Arc,
        Mutex,
        atomic::{
            AtomicBool,
            Ordering,
        },
    };

    let d = Destination::new(&pool).await?;
    let mut client = d.client("vigilo").await?;
    let source = tempfile::tempdir()?;
    let root = source.path().join("bundle");
    let (catalog, package) = official_suite(source.path(), &root, d.wasm)?;
    let (trust, sign) = signing::fixture();
    let manifest = serde_json::to_vec(&catalog)?;
    let signature = sign(&manifest);
    let signer = trust.verify(&manifest, &signature)?.to_string();
    let digest =
        super::write_official_transfer(&root, &catalog, &package, &manifest, &signature, &signer)?;
    client.test_proof = Some(Arc::new(move |proof, hash, key| {
        OriginalProof::from_trust(&trust, proof, hash, key)
    }));

    // Occupy two of the four shared slots. Pause both imports after preflight,
    // while their blocking tasks still own the archive and catalog.
    let store = &d.storage.binding;
    let _reserved = [store.stage_permit().await?, store.stage_permit().await?];
    let (ready, mut reads) = tokio::sync::mpsc::channel(2);
    let paused = || {
        let mut importing = client.clone();
        let authenticate = importing.test_proof.take().unwrap();
        let preflight = AtomicBool::new(true);
        let ready = ready.clone();
        let (resume, wait) = std::sync::mpsc::channel::<()>();
        let wait = Mutex::new(wait);
        importing.test_proof = Some(Arc::new(move |proof, hash, key| {
            if !preflight.swap(false, Ordering::Relaxed) {
                ready.blocking_send(())?;
                wait.lock().unwrap().recv_timeout(Duration::from_secs(60))?;
            }
            authenticate(proof, hash, key)
        }));
        (importing, resume)
    };
    let (a, resume_a) = paused();
    let (b, resume_b) = paused();
    let cancel = CancellationToken::new();
    let mut next = Box::pin(store.stage_permit());
    let interrupt = async {
        for _ in 0..2 {
            assert_eq!(reads.recv().await, Some(()));
        }
        assert!(
            futures_util::poll!(&mut next).is_pending(),
            "imports bypassed staging admission"
        );
        cancel.cancel();
    };
    let (first, second, ()) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(
            Box::pin(a.import_evaluators(&root, &digest, &["vigilo"], &cancel)),
            Box::pin(b.import_evaluators(&root, &digest, &["vigilo"], &cancel)),
            interrupt
        )
    })
    .await?;
    for result in [first, second] {
        let failure = result.unwrap_err();
        assert!(matches!(
            failure.source,
            crate::operations::Error::Cancelled
        ));
        assert_eq!(failure.progress, Default::default());
        assert_eq!(failure.ordinal, Some(0));
    }
    assert!(
        futures_util::poll!(&mut next).is_pending(),
        "cancelled reads released capacity early"
    );
    resume_a.send(())?;
    resume_b.send(())?;
    let _third = tokio::time::timeout(Duration::from_secs(60), next).await??;
    assert!(releases(&pool).await?.is_empty());
    let stages: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluator_suite_stages")
        .fetch_one(&pool)
        .await?;
    assert_eq!(stages, 0);

    // Only one slot remains. Confirmation must reuse it, including on replay.
    let token = CancellationToken::new();
    for counts in [(1, 0), (0, 1)] {
        let report = tokio::time::timeout(
            Duration::from_secs(60),
            client.import_evaluators(&root, &digest, &["vigilo"], &token),
        )
        .await??;
        assert_eq!((report.installed, report.reused), counts);
    }
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn official_first_install_retains_signed_cases(pool: PgPool) -> Result<()> {
    Box::pin(official_destination(pool, Install::Catalog)).await
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn external_official_replay_requires_local_cases(pool: PgPool) -> Result<()> {
    Box::pin(official_destination(pool, Install::External)).await
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn native_record_retains_authority_after_recovery_and_export(pool: PgPool) -> Result<()> {
    Box::pin(official_destination(pool, Install::Native)).await
}

enum Install {
    Catalog,
    External,
    Native,
}

async fn official_destination(pool: PgPool, mode: Install) -> Result<()> {
    let existing = matches!(mode, Install::External);
    let native = matches!(mode, Install::Native);
    let d = Destination::new(&pool).await?;
    let mut client = d.client("vigilo").await?;
    let source = tempfile::tempdir()?;
    let bundle = source.path().join("bundle");
    let (catalog, package) = official_suite(source.path(), &bundle, d.wasm)?;
    let path = bundle.join("000/package.tar.gz");
    let reference = "vigilo/sentiment-basic-en:0.2.0";
    let id = EvaluatorId::parse(reference)?;
    let (purpose, manifest) = if native {
        (
            signing::Purpose::Record,
            serde_json::to_vec(&signing::distribution::suite_record(
                &path,
                &catalog.evaluators[0],
                &package,
            )?)?,
        )
    } else {
        (signing::Purpose::Catalog, serde_json::to_vec(&catalog)?)
    };
    let (original_key, sign) = signing::fixture_for(purpose);
    let (new_key, _) = signing::fixture_for(purpose);
    let trust = new_key.with_rotation(&original_key);
    let signature = sign(&manifest);
    let signer = trust
        .verify_for(purpose, &manifest, &signature)?
        .to_string();
    let digest = blake3::hash(&manifest).to_string();
    let inventory_digest = super::write_official_transfer(
        &bundle, &catalog, &package, &manifest, &signature, &signer,
    )?;
    let entry = &catalog.evaluators[0];
    if existing {
        let original = OriginalCatalog::from_trust(
            &trust,
            SignedOfficialManifest {
                manifest: manifest.clone(),
                signature: signature.clone(),
            },
            &digest,
            &signer,
        )?;
        assert!(
            super::publish_archive(&client, path.clone(), entry, original.signed.clone()).await?
        );
    }
    let before = releases(&pool).await?;
    let token = CancellationToken::new();
    client.test_proof = Some(std::sync::Arc::new(move |proof, hash, key| {
        OriginalProof::from_trust(&trust, proof, hash, key)
    }));
    let preflight = client
        .preflight_transfer(&bundle, &inventory_digest, &["vigilo"], &token)
        .await?;
    assert_eq!(preflight[0].publication_id, package.publication_id);
    assert_eq!(releases(&pool).await?, before);
    let proof_count: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluator_official_proofs")
        .fetch_one(&pool)
        .await?;
    assert_eq!(proof_count, i64::from(existing));
    // Fail after activation so the same transaction must undo the claim,
    // link and retention schedule. A previously installed archive survives.
    sqlx::raw_sql(
        "CREATE FUNCTION refuse_link() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture interrupted activation'; END $$;
        CREATE TRIGGER z_interrupt AFTER INSERT ON evaluator_official_suites
        FOR EACH ROW EXECUTE FUNCTION refuse_link()",
    )
    .execute(&pool)
    .await?;
    let failure = client
        .import_evaluators(&bundle, &inventory_digest, &["vigilo"], &token)
        .await
        .unwrap_err();
    assert!(
        format!("{failure:?}").contains("fixture interrupted activation"),
        "{failure:?}"
    );
    assert_eq!(failure.ordinal, Some(0));
    assert_eq!(failure.progress, Default::default());
    assert_eq!(before, releases(&pool).await?);
    let counts: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT
        (SELECT count(*) FROM evaluator_official_suites),
        (SELECT count(*) FROM evaluator_package_claims),
        (SELECT count(*) FROM storage_retention WHERE object_key LIKE '%/cases/%'),
        (SELECT count(*) FROM evaluator_official_proofs)",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(counts, (0, i64::from(existing), 0, proof_count));
    sqlx::query("DROP TRIGGER z_interrupt ON evaluator_official_suites")
        .execute(&pool)
        .await?;
    let staged: uuid::Uuid = sqlx::query_scalar("SELECT attempt_id FROM evaluator_suite_stages")
        .fetch_one(&pool)
        .await?;
    let installed = client
        .import_evaluators(&bundle, &inventory_digest, &["vigilo"], &token)
        .await?;
    assert_eq!(
        (installed.installed, installed.reused),
        (usize::from(!existing), usize::from(existing))
    );
    let replay = client
        .import_evaluators(&bundle, &inventory_digest, &["vigilo"], &token)
        .await?;
    assert_eq!((replay.installed, replay.reused), (0, 1));
    let (release, stage): (uuid::Uuid, uuid::Uuid) =
        sqlx::query_as("SELECT release_id,attempt_id FROM evaluator_official_suites")
            .fetch_one(&pool)
            .await?;
    assert_eq!(stage, staged);
    assert_eq!(release != stage, existing);
    assert!(
        sqlx::query("DELETE FROM evaluator_official_suites")
            .execute(&pool)
            .await
            .is_err()
    );
    let after = releases(&pool).await?;
    assert_eq!(after.len(), 1);
    assert_eq!(after[0]["official_manifest_digest"], digest);
    assert_eq!(after[0]["official_signer_id"], signer);
    if existing {
        assert_eq!(before, after);
    }
    let members = 1 + fs::read_dir(bundle.join("000/package.tar.gz.cases/volumes"))?.count();
    assert!(members >= 3, "fixture needs case and asset volumes");
    source.close()?;
    let retained:i64=sqlx::query_scalar("SELECT count(*) FROM storage_retention WHERE source='release' AND owner_id=$1 AND object_key LIKE '%/cases/%'").bind(release).fetch_one(&pool).await?;
    assert_eq!(
        retained, members as i64,
        "official import returned success without retained inventory and volume"
    );
    let output = tempfile::tempdir()?;
    let dest = output.path().join("again");
    let exported = read_and_export(
        &client,
        &id,
        &format!("{reference}@{}", package.publication_id),
        &dest,
    )
    .await?;
    assert_eq!(
        blake3::hash(&fs::read(dest.join("000/manifest.json"))?).to_string(),
        digest
    );
    assert!(
        dest.join("000/package.tar.gz.cases/inventory.jsonl")
            .is_file()
    );
    assert_eq!(fs::read(dest.join("000/manifest.json"))?, manifest);
    assert_eq!(fs::read(dest.join("000/manifest.jws"))?, signature);
    let verified = client
        .preflight_transfer(&dest, &exported, &["vigilo"], &token)
        .await?;
    assert_eq!(verified[0].publication_id, package.publication_id);
    qualify_dataset(
        &pool,
        &client,
        &id,
        package.publication_id,
        &entry.archive_blake3,
        release,
    )
    .await?;
    if native {
        RegistrySigningKeys::new(pool.clone())
            .contain_compromise(&signer, "fixture")
            .await?;
        let denied = client
            .import_evaluators(&dest, &exported, &["vigilo"], &token)
            .await
            .unwrap_err();
        assert_eq!(denied.progress, Default::default());
        assert_eq!(releases(&pool).await?, after);
    }
    if existing {
        let caller =
            crate::operations::UserContext::new(uuid::Uuid::now_v7(), uuid::Uuid::now_v7())
                .unwrap();
        sqlx::raw_sql("ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;
            CREATE POLICY reader ON evaluators FOR SELECT TO pg_read_all_data USING(true);
            CREATE POLICY reader ON evaluator_package_releases FOR SELECT TO pg_read_all_data USING(true);
            CREATE POLICY reader ON evaluator_suite_pages FOR SELECT TO pg_read_all_data USING(false);").execute(&pool).await?;
        let reader = d.storage.scoped_service(&pool).await?.user(caller);
        assert!(
            reader
                .list_collection_cases(&id, "sample", Default::default(), None)
                .await
                .is_err()
        );
        sqlx::query("GRANT EXECUTE ON FUNCTION vigilo_official_suite(uuid) TO pg_read_all_data")
            .execute(&pool)
            .await?;
        assert!(
            reader
                .list_collection_cases(&id, "sample", Default::default(), None)
                .await
                .is_err()
        );
        sqlx::query("ALTER POLICY reader ON evaluator_suite_pages USING(kind='cases')")
            .execute(&pool)
            .await?;
        assert_eq!(
            reader
                .list_collection_cases(&id, "sample", Default::default(), None)
                .await?
                .items
                .len(),
            1
        );
    }
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn preflight_checks_the_complete_scope_and_grants_without_writes(pool: PgPool) -> Result<()> {
    use crate::db::workflows::run_shard_summary::test_support::record_queries;
    let d = Destination::new(&pool).await?;
    let a = Signer::register(&pool, "alpha").await?;
    let b = Signer::register(&pool, "beta").await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &a, "first"), ("beta", &b, "second")])?;
    let client = d.client("alpha").await?;
    let token = CancellationToken::new();
    let root = bundle.root.path();
    let digest = &bundle.digest;
    let scopes = ["alpha", "beta"];
    assert!(
        client
            .preflight_transfer(root, digest, &["alpha"], &token)
            .await
            .is_err()
    );
    let cancelled = token.child_token();
    cancelled.cancel();
    assert!(matches!(
        client
            .preflight_transfer(root, digest, &scopes, &cancelled)
            .await,
        Err(crate::operations::Error::Cancelled)
    ));
    let (result, queries) =
        record_queries(client.preflight_transfer(root, digest, &scopes, &token)).await;
    assert_eq!(result?.len(), 2);
    assert_eq!(
        queries.len(),
        1,
        "one scoped authority lookup for both fresh releases"
    );
    PublisherTrust::new(pool.clone(), "beta")?
        .revoke(b.key_id())
        .await?;
    assert!(
        client
            .preflight_transfer(root, digest, &scopes, &token)
            .await
            .is_err()
    );
    let writes:i64=sqlx::query_scalar("SELECT (SELECT count(*) FROM evaluator_package_claims)+(SELECT count(*) FROM evaluator_package_releases)+(SELECT count(*) FROM evaluator_publisher_versions)+(SELECT count(*) FROM evaluators)+(SELECT count(*) FROM evaluator_suite_stages)").fetch_one(&pool).await?;
    assert_eq!(writes, 0);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn incompatible_signed_wasm_cannot_pass_preflight(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let a = Signer::register(&pool, "alpha").await?;
    let bundle = Bundle::new(b"\0asm\x0d\0\x01\0", &[("alpha", &a, "first")])?;
    let client = d.client("alpha").await?;
    assert!(
        client
            .preflight_transfer(
                bundle.root.path(),
                &bundle.digest,
                &["alpha"],
                &CancellationToken::new()
            )
            .await
            .is_err()
    );
    assert!(releases(&pool).await?.is_empty());
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn preflight_cannot_treat_an_invisible_release_as_available(pool: PgPool) -> Result<()> {
    use uuid::Uuid;

    use crate::operations::{
        Error,
        UserContext,
    };
    let d = Destination::new(&pool).await?;
    let a = Signer::register(&pool, "alpha").await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &a, "first")])?;
    assert_eq!(bundle.apply(&d).await?, (1, 0));
    let before = releases(&pool).await?;
    let caller = UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    let denied = UserContext::new(caller.tenant_id(), Uuid::now_v7()).unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;
        CREATE POLICY reader ON evaluators FOR SELECT TO pg_read_all_data USING (current_setting('vigilo.actor_id',true)='{}');
        CREATE POLICY reader ON evaluator_package_releases FOR SELECT TO pg_read_all_data USING(true);
        CREATE POLICY reader ON evaluator_package_claims FOR SELECT TO pg_read_all_data USING(true);
        GRANT EXECUTE ON FUNCTION vigilo_evaluator_signer_der(text) TO pg_read_all_data;",caller.actor_id()))).execute(&pool).await?;
    let service = d.storage.scoped_service(&pool).await?;
    let root = bundle.root.path();
    let digest = &bundle.digest;
    let token = CancellationToken::new();
    let client = service.user(caller);
    assert!(
        client
            .preflight_transfer(root, digest, &["alpha"], &token)
            .await
            .is_err()
    );
    sqlx::query(
        "GRANT EXECUTE ON FUNCTION vigilo_evaluator_import_allowed(jsonb) TO pg_read_all_data",
    )
    .execute(&pool)
    .await?;
    assert_eq!(
        client
            .preflight_transfer(root, digest, &["alpha"], &token)
            .await?
            .len(),
        1
    );
    assert!(matches!(
        service
            .preflight_transfer(denied, root, digest, &["alpha"], &token)
            .await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        client
            .preflight_transfer(root, digest, &["alpha", "beta"], &token)
            .await,
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(
        service
            .preflight_transfer(caller, root, digest, &["alpha"], &token)
            .await?
            .len(),
        1
    );
    let replay = service
        .import_evaluators(caller, root, digest, &["alpha"], &token)
        .await?;
    assert_eq!((replay.installed, replay.reused), (0, 1));
    let denied = service
        .import_evaluators(denied, root, digest, &["alpha"], &token)
        .await
        .unwrap_err();
    assert!(matches!(denied.source, Error::Conflict(_)));
    assert_eq!(denied.progress, Default::default());
    let b = Signer::register(&pool, "beta").await?;
    let fresh = Bundle::new(&d.wasm, &[("beta", &b, "second")])?;
    assert!(
        service
            .preflight_transfer(caller, fresh.root.path(), &fresh.digest, &["beta"], &token)
            .await
            .is_err(),
        "a read-only role cannot install a new release"
    );
    assert_eq!(before, releases(&pool).await?);
    Ok(())
}

/// Mutate only after PostgreSQL confirms the chosen commit is waiting on
/// its grant lock. The entire transfer has already passed preflight.
async fn after_preflight(
    pool: &PgPool,
    change: impl AsyncFnOnce() -> Result<()>,
    unlock: sqlx::Transaction<'_, sqlx::Postgres>,
    pid: i32,
) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60),async{
        loop{
            let waiting:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)))").bind(pid).fetch_one(pool).await?;
            if waiting {break;}
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<(),sqlx::Error>(())
    }).await??;
    change().await?;
    unlock.commit().await?;
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn linked_archive_after_preflight_stops_at_second_ordinal(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let a = Signer::register(&pool, "alpha").await?;
    let b = Signer::register(&pool, "beta").await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &a, "first"), ("beta", &b, "second")])?;
    let mut lock = pool.begin().await?;
    let pid = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM evaluator_publisher_keys WHERE namespace='alpha' FOR UPDATE",
    )
    .fetch_one(&mut *lock)
    .await?;
    let other = tempfile::tempdir_in(bundle.root.path().parent().unwrap())?;
    let alias = other.path().join("outside");
    let change = async || {
        fs::hard_link(bundle.root.path().join("001/package.tar.gz"), &alias)?;
        Ok(())
    };
    let (result, changed) = tokio::join!(
        Box::pin(bundle.apply(&d)),
        after_preflight(&pool, change, lock, pid)
    );
    changed?;
    assert!(
        result.is_err(),
        "publication accepted a hard link created after preflight"
    );
    assert_eq!(releases(&pool).await?.len(), 1);
    fs::remove_file(alias)?;
    assert_eq!(bundle.apply(&d).await?, (1, 1));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn cancelled_second_commit_reports_only_confirmed_progress(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let a = Signer::register(&pool, "alpha").await?;
    let b = Signer::register(&pool, "beta").await?;
    let bundle = Bundle::new(&d.wasm, &[("alpha", &a, "first"), ("beta", &b, "second")])?;
    let mut lock = pool.begin().await?;
    let pid = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM evaluator_publisher_keys WHERE namespace='beta' FOR UPDATE",
    )
    .fetch_one(&mut *lock)
    .await?;
    let token = CancellationToken::new();
    let client = d.client("alpha").await?;
    let stop = async || {
        assert_eq!(releases(&pool).await?.len(), 1);
        token.cancel();
        Ok(())
    };
    let (result, changed) = tokio::join!(
        Box::pin(client.import_evaluators(
            bundle.root.path(),
            &bundle.digest,
            &["alpha", "beta"],
            &token
        )),
        after_preflight(&pool, stop, lock, pid)
    );
    changed?;
    let failure = result.unwrap_err();
    assert!(matches!(
        failure.source,
        crate::operations::Error::Cancelled
    ));
    assert_eq!(failure.ordinal, Some(1));
    assert_eq!(
        (failure.progress.installed, failure.progress.reused),
        (1, 0)
    );
    let first = releases(&pool).await?.remove(0);
    // Reconcile against the registry even if a previous caller lost the result.
    let (installed, reused) = bundle.apply(&d).await?;
    assert_eq!(installed + reused, 2);
    assert!(reused >= 1);
    assert_eq!(first, releases(&pool).await?[0]);
    assert_eq!(bundle.apply(&d).await?, (0, 2));
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn disabled_after_preflight_cannot_count_as_reused(pool: PgPool) -> Result<()> {
    unavailable_after_preflight(pool, Change::Disable).await
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn compromised_after_preflight_cannot_count_as_reused(pool: PgPool) -> Result<()> {
    unavailable_after_preflight(pool, Change::Compromise).await
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn revoked_after_preflight_cannot_authorize_new_publication(pool: PgPool) -> Result<()> {
    unavailable_after_preflight(pool, Change::Revoke).await
}

enum Change {
    Disable,
    Compromise,
    Revoke,
}

async fn unavailable_after_preflight(pool: PgPool, action: Change) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let a = Signer::register(&pool, "alpha").await?;
    let b = Signer::register(&pool, "beta").await?;
    let fresh = matches!(action, Change::Revoke);
    if !fresh {
        let existing = Bundle::new(&d.wasm, &[("beta", &b, "second")])?;
        assert_eq!(existing.apply(&d).await?, (1, 0));
    }
    let bundle = Bundle::new(&d.wasm, &[("alpha", &a, "first"), ("beta", &b, "second")])?;
    let mut lock = pool.begin().await?;
    let pid = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM evaluator_publisher_keys WHERE namespace='alpha' FOR UPDATE",
    )
    .fetch_one(&mut *lock)
    .await?;
    let change = async || {
        if fresh {
            PublisherTrust::new(pool.clone(), "beta")?
                .revoke(b.key_id())
                .await?;
        } else if matches!(action, Change::Compromise) {
            RegistrySigningKeys::new(pool.clone())
                .contain_compromise(b.key_id(), "fixture")
                .await?;
        } else {
            d.client("beta")
                .await?
                .set_state(
                    &EvaluatorId::parse("beta/sentiment-basic-en:0.2.0")?,
                    State::Disabled,
                    Some("fixture".into()),
                )
                .await?;
        }
        Ok(())
    };
    let (result, changed) = tokio::join!(
        Box::pin(bundle.apply(&d)),
        after_preflight(&pool, change, lock, pid)
    );
    changed?;
    assert_eq!(releases(&pool).await?.len(), if fresh { 1 } else { 2 });
    let failure = result
        .unwrap_err()
        .downcast::<crate::operations::evaluators::ImportFailure>()?;
    assert_eq!(
        (failure.progress.installed, failure.progress.reused),
        (1, 0)
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn publisher_suite_survives_source_removal_and_reexports(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let signer = Signer::register(&pool, "alpha").await?;
    let client = d.client("alpha").await?;
    let source = tempfile::tempdir()?;
    let root = source.path().join("transfer");
    let (_, package) = official_suite(source.path(), &root, d.wasm)?;
    let reference = "alpha/sentiment-basic-en:0.2.0";
    let id = EvaluatorId::parse(reference)?;
    let bytes = fs::read(root.join("000/package.tar.gz"))?;
    let hash = blake3::hash(&bytes);
    let signature = signer.detached(&id, hash.as_bytes())?;
    let proof = VerifiedPublication::verify_publisher(
        reference,
        hash.as_bytes(),
        signer.public_pem(),
        &signature,
    )?;
    let cases = package.cases.unwrap();
    let inventory = serde_json::to_vec(
        &json!({"format":"vigilo/evaluator-transfer/v1","publications":[{
            "evaluator_ref":reference,"publication_id":package.publication_id,"archive_bytes":bytes.len(),"archive_blake3":hash.to_string(),
            "publication_evidence":proof.evidence(),"cases":{"inventory_bytes":cases.inventory_bytes,"inventory_blake3":cases.inventory_blake3,"root_bytes":cases.root_bytes,"root_blake3":cases.root_blake3}
        }]}),
    )?;
    fs::write(root.join("inventory.json"), &inventory)?;
    let digest = blake3::hash(&inventory).to_string();
    let token = CancellationToken::new();
    for expected in [(1, 0), (0, 1)] {
        let report = client
            .import_evaluators(&root, &digest, &["alpha"], &token)
            .await?;
        assert_eq!((report.installed, report.reused), expected);
    }
    source.close()?;
    let output = tempfile::tempdir()?;
    let dest = output.path().join("export");
    let exported = read_and_export(
        &client,
        &id,
        &format!("{reference}@{}", package.publication_id),
        &dest,
    )
    .await?;
    let checked = verify_transfer(
        &dest,
        &exported,
        &TransferVerification {
            publisher_keys: &[("alpha", signer.public_pem())],
            ..Default::default()
        },
        &token,
    )?;
    assert_eq!(checked[0].publication_id, package.publication_id);
    assert_eq!(
        json!(checked[0].publication_evidence),
        json!(proof.evidence())
    );
    let release = client.inspect(&id).await?.id;
    qualify_dataset(
        &pool,
        &client,
        &id,
        package.publication_id,
        &hash.to_string(),
        release,
    )
    .await?;
    Ok(())
}

async fn read_and_export(
    client: &EvaluatorClient,
    id: &EvaluatorId,
    selector: &str,
    dest: &Path,
) -> Result<String> {
    use crate::operations::evaluators::{
        EvaluatorSelector,
        ExportRequest,
    };
    let page = client
        .list_collection_cases(id, "sample", Default::default(), None)
        .await?;
    assert_eq!(page.items.len(), 1);

    let reader = client.clone();
    let selection = json!([{"evaluator":selector,"collections":["sample"]}]);
    let input = tokio::task::spawn_blocking(move || -> Result<_> {
        let files =
            reader.bundled_files(selection, Default::default(), &CancellationToken::new())?;
        assert_eq!(files.len(), 1);
        let (path, _, provider) = &files[0];
        Ok(std::io::read_to_string(provider.open(path)?)?)
    })
    .await??;
    assert_eq!(serde_json::from_str::<Value>(&input)?["input"], "great");

    let report = client
        .export_evaluators(
            ExportRequest {
                profile: None,
                case_sources: &[EvaluatorSelector::parse(selector)?],
                include_cases: true,
            },
            dest,
            &CancellationToken::new(),
        )
        .await?;
    Ok(report.digest)
}

/// Exercise the actual upload ledger after removing all transfer input.
/// For a later attachment the storage attempt differs from the release
/// whose visibility must be fenced at publication.
async fn qualify_dataset(
    pool: &PgPool,
    client: &EvaluatorClient,
    id: &EvaluatorId,
    pin: crate::contracts::evaluator_publication::PublicationId,
    archive: &str,
    release: uuid::Uuid,
) -> Result<()> {
    use crate::operations::datasets::{
        InputFormat,
        PreparedDataset,
        Segmentation,
    };
    let token = CancellationToken::new();
    let document =
        json!({"cases":{"bundled":[{"evaluator":format!("{id}@{pin}"),"collections":["sample"]}]}})
            .to_string();
    let prepared = PreparedDataset::prepare_with_sources(
        document.as_bytes(),
        InputFormat::Json,
        Segmentation::default(),
        None,
        Some(client),
        &token,
    )
    .await?;
    assert_eq!(prepared.identity().case_count, 1);
    let files = &prepared.inner.fields.files;
    assert_eq!(files.len(), 1);
    let origin = files[0].origin.as_ref().unwrap();
    assert_eq!(origin.evaluator, id.to_string());
    assert_eq!(origin.collection, "sample");
    assert_eq!(origin.publication_id, pin);
    assert_eq!(origin.archive_blake3, archive);
    prepared.inner.verify_assets(&token).await?;
    Box::pin(
        crate::db::workflows::dataset_upload::postgres_tests::verify_bundled_import(
            pool,
            &prepared.inner,
            release,
        ),
    )
    .await?;
    Ok(())
}

/// A valid signature from a newer trusted key cannot replace the authority
/// pinned by a mixed transfer, even between preflight and the second commit.
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn mixed_import_rechecks_original_official_signer_and_recovers(pool: PgPool) -> Result<()> {
    let d = Destination::new(&pool).await?;
    let publisher = Signer::register(&pool, "alpha").await?;
    let first = Bundle::new(&d.wasm, &[("alpha", &publisher, "independent scorer")])?;
    let mut client = d.client("alpha").await?;
    let scratch = tempfile::tempdir()?;
    let root = scratch.path().join("transfer");
    let (catalog, package) = official_suite(scratch.path(), &root, d.wasm)?;
    let (old, sign) = signing::fixture();
    let (current, replace) = signing::fixture();
    let body = serde_json::to_vec(&catalog)?;
    let signature = sign(&body);
    let signer = old.verify(&body, &signature)?.to_string();
    let trust = current.with_rotation(&old);
    client.test_proof = Some(std::sync::Arc::new(move |proof, hash, key| {
        OriginalProof::from_trust(&trust, proof, hash, key)
    }));
    super::write_official_transfer(&root, &catalog, &package, &body, &signature, &signer)?;
    let inventory = root.join("inventory.json");
    let mut batch: Value = serde_json::from_slice(&fs::read(&inventory)?)?;
    let mut other: Value =
        serde_json::from_slice(&fs::read(first.root.path().join("inventory.json"))?)?;
    batch["publications"]
        .as_array_mut()
        .unwrap()
        .insert(0, other["publications"][0].take());
    fs::rename(root.join("000"), root.join("001"))?;
    fs::rename(first.root.path().join("000"), root.join("000"))?;
    let bytes = serde_json::to_vec(&batch)?;
    fs::write(inventory, &bytes)?;
    let digest = blake3::hash(&bytes).to_string();
    let cancel = CancellationToken::new();
    let apply = || client.import_evaluators(&root, &digest, &["alpha", "vigilo"], &cancel);
    let jws = root.join("001/manifest.jws");
    let replacement = replace(&body);
    fs::write(&jws, &replacement)?;
    let rejected = apply().await.unwrap_err();
    assert_eq!(rejected.ordinal, None);
    assert_eq!(rejected.progress, Default::default());
    assert!(releases(&pool).await?.is_empty());
    fs::write(&jws, &signature)?;
    let mut lock = pool.begin().await?;
    let pid = sqlx::query_scalar(
        "SELECT pg_backend_pid() FROM evaluator_publisher_keys WHERE namespace='alpha' FOR UPDATE",
    )
    .fetch_one(&mut *lock)
    .await?;
    let change = async || {
        fs::write(&jws, &replacement)?;
        Ok(())
    };
    let (result, changed) =
        tokio::join!(Box::pin(apply()), after_preflight(&pool, change, lock, pid));
    changed?;
    let failure = result.unwrap_err();
    assert_eq!(failure.ordinal, Some(1));
    assert_eq!(
        (failure.progress.installed, failure.progress.reused),
        (1, 0)
    );
    let prior = releases(&pool).await?;
    assert_eq!(prior.len(), 1);
    fs::write(&jws, signature)?;
    let resumed = apply().await?;
    assert_eq!((resumed.installed, resumed.reused), (1, 1));
    let complete = releases(&pool).await?;
    assert_eq!(complete.len(), 2);
    assert_eq!(complete[0], prior[0]);
    assert_eq!(complete[1]["official_signer_id"], signer);
    RegistrySigningKeys::new(pool.clone())
        .contain_compromise(&signer, "fixture")
        .await?;
    let denied = apply().await.unwrap_err();
    assert_eq!(denied.progress, Default::default());
    assert_eq!(complete, releases(&pool).await?);
    Ok(())
}
