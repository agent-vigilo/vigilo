//! Exercise origin matching at the real publication and upload boundaries.
//! Each test owns a fresh database and a bounded, independently swept S3 prefix.

use vigilo::operations::evaluators::{
    EvaluatorClient,
    PublicationEvidence,
    PublisherSignature,
    PublisherTrust,
    RegistryBinding,
};

use super::{
    publisher_fixture::Signer,
    *,
};

fn publisher(pool: &PgPool, storage: &Storage) -> Result<EvaluatorClient> {
    let url = pool.connect_options().to_url_lossy().to_string();
    Ok(Client::new(Config::new(url))?
        .with_evaluator_registry(RegistryBinding::new(&storage.toml)?)
        .evaluators("vigilo", Options::default())?)
}

fn package() -> Result<(EvaluatorId, Vec<u8>)> {
    Ok((
        EvaluatorId::parse("vigilo/verified-origin:0.1.0")?,
        evaluator_package::fixture("verified-origin", "response_resource_fixture.wasm")?,
    ))
}

/// Only gzip MTIME changes. The manifest, component and archive length stay identical.
fn reframed(archive: &[u8]) -> Vec<u8> {
    let mut bytes = archive.to_vec();
    bytes[4] ^= 1;
    bytes
}

// Release the prepared package's permit before either host starts admission.
async fn upload_request(
    client: &EvaluatorClient,
    id: &EvaluatorId,
    bytes: &[u8],
    cancel: &CancellationToken,
) -> Result<PackageUploadRequest> {
    let prepared = client.prepare_package(bytes, cancel).await?;
    Ok(PackageUploadRequest {
        evaluator: id.clone(),
        publication_id: prepared.publication_id(),
        archive_bytes: bytes.len() as u64,
        archive_blake3: blake3::hash(bytes).to_string(),
    })
}

async fn retained(pool: &PgPool) -> Result<(Uuid, String, String)> {
    let rows = sqlx::query_as::<_, (Uuid, String, String)>(
        "SELECT attempt_id,publisher_key_id,descriptor#>>'{archive,blake3}'
         FROM evaluator_package_releases LIMIT 2",
    )
    .fetch_all(pool)
    .await?;
    ensure!(rows.len() == 1, "expected one immutable release");
    Ok(rows.into_iter().next().unwrap())
}

#[sqlx::test(migrations = "./migrations")]
async fn direct_reuse_requires_verified_origin(pool: PgPool) -> Result<()> {
    with_storage(&pool, direct).await
}

async fn direct(pool: &PgPool, storage: &Storage) -> Result<()> {
    let client = publisher(pool, storage)?;
    let (id, bytes) = package()?;
    let altered = reframed(&bytes);
    let signer = Signer::register(pool, "vigilo").await?;
    let other = Signer::register(pool, "vigilo").await?;
    let cancel = CancellationToken::new();
    let prepare = async |data: &[u8], signature: PublisherSignature| {
        client
            .prepare_package(data, &cancel)
            .await
            .map(|p| p.with_signature(signature))
    };
    let invalid = signer.sign(&id, b"another archive")?;
    assert!(matches!(
        client
            .publish(prepare(&bytes, invalid.clone()).await?)
            .await,
        Err(Error::InvalidInput(
            "evaluator publisher signature verification failed"
        ))
    ));
    let signature = signer.sign(&id, &bytes)?;
    let first = prepare(&bytes, signature.clone()).await?;
    let publication_id = first.publication_id();
    let original = client.publish(first).await?;
    assert_eq!(original.publication_id, publication_id);
    assert!(!original.reused);
    let evidence = serde_json::to_value(
        client
            .publication_evidence(&id)
            .await?
            .context("missing proof")?,
    )?;
    let retry = client
        .publish(prepare(&bytes, signer.sign(&id, &bytes)?).await?)
        .await?;
    assert!(retry.reused);
    assert_eq!(retry.evaluator.id, original.evaluator.id);
    let mut accepted = Vec::new();
    for (label, data, proof) in [
        ("wrong signature", &bytes, invalid),
        (
            "changed framing with stale signature",
            &altered,
            signature.clone(),
        ),
        (
            "changed framing with valid signature",
            &altered,
            signer.sign(&id, &altered)?,
        ),
        (
            "different registered signer",
            &bytes,
            other.sign(&id, &bytes)?,
        ),
    ] {
        let prepared = prepare(data, proof).await?;
        assert_eq!(prepared.publication_id(), publication_id);
        match client.publish(prepared).await {
            Err(Error::InvalidInput(_) | Error::Conflict(_)) => (),
            Err(e) => return Err(e.into()),
            Ok(_) => accepted.push(label),
        }
    }
    PublisherTrust::new(pool.clone(), "vigilo")?
        .revoke(signer.key_id())
        .await?;
    let next = evaluator_package::fixture("another-origin", "response_resource_fixture.wasm")?;
    let unpublished = client.prepare_package(next.as_slice(), &cancel).await?;
    assert!(matches!(
        client.publish(signer.attach(unpublished)?).await,
        Err(Error::Conflict(_))
    ));
    let replay = client.publish(prepare(&bytes, signature).await?).await?;
    assert!(replay.reused);
    assert_eq!(replay.evaluator.id, original.evaluator.id);
    assert_eq!(
        serde_json::to_value(client.publication_evidence(&id).await?)?,
        evidence
    );
    assert_eq!(
        retained(pool).await?,
        (
            original.evaluator.id,
            signer.key_id().into(),
            blake3::hash(&bytes).to_string()
        )
    );
    ensure!(
        accepted.is_empty(),
        "unverified publication retries succeeded: {accepted:?}"
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
async fn upload_recovery_checks_proof_after_marker_loss_or_expiry(pool: PgPool) -> Result<()> {
    with_storage(&pool, recovery).await
}

async fn recovery(pool: &PgPool, storage: &Storage) -> Result<()> {
    let client = publisher(pool, storage)?;
    let registry = client
        .package_registry(&storage.toml, upload_policy()?)
        .await?;
    let (id, bytes) = package()?;
    let signer = Signer::register(pool, "vigilo").await?;
    let other = Signer::register(pool, "vigilo").await?;
    let cancel = CancellationToken::new();
    let request = upload_request(&client, &id, &bytes, &cancel).await?;
    let proof = signer.sign(&id, &bytes)?;
    let invalid = signer.sign(&id, b"wrong archive")?;
    assert!(matches!(
        registry.begin_upload(&request, &invalid).await,
        Err(Error::InvalidInput(_))
    ));
    assert!(storage.keys().await?.is_empty());
    let first = upload(registry.begin_upload(&request, &proof).await?);
    let expired = upload(registry.begin_upload(&request, &proof).await?);
    let changed = reframed(&bytes);
    let changed_proof = signer.sign(&id, &changed)?;
    let changed_request = PackageUploadRequest {
        archive_blake3: blake3::hash(&changed).to_string(),
        ..request.clone()
    };
    let wrong = upload(registry.begin_upload(&request, &proof).await?);
    assert_eq!(
        send(&storage.upload_client(true)?, &wrong, changed).await?,
        200
    );
    for (declaration, signature) in [
        (&request, &proof),
        (&changed_request, &changed_proof),
        (&request, &other.sign(&id, &bytes)?),
    ] {
        assert!(matches!(
            registry
                .finish_upload(declaration, wrong.attempt, signature, &cancel)
                .await,
            Err(Error::InvalidInput(_))
        ));
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM evaluator_package_releases")
            .fetch_one(pool)
            .await?,
        0
    );
    assert_eq!(
        send(&storage.upload_client(true)?, &first, bytes.clone()).await?,
        200
    );
    let winner = registry
        .finish_upload(&request, first.attempt, &proof, &cancel)
        .await?;
    let keys = storage.keys().await?;
    let marker = |a| format!("/pending/{a}");
    assert!(!keys.iter().any(|k| k.ends_with(&marker(first.attempt))));
    let key = keys
        .iter()
        .find(|k| k.ends_with(&marker(expired.attempt)))
        .context("missing pending upload")?;
    let mut data: serde_json::Value = serde_json::from_slice(&storage.read(key).await?)?;
    data["publish_before"] = (chrono::Utc::now().timestamp() - 1).into();
    storage.put(key, serde_json::to_vec(&data)?).await?;
    let mut accepted = Vec::new();
    PublisherTrust::new(pool.clone(), "vigilo")?
        .revoke(signer.key_id())
        .await?;
    for (declaration, signature) in [
        (&request, &invalid),
        (&changed_request, &changed_proof),
        (&request, &other.sign(&id, &bytes)?),
    ] {
        assert!(matches!(
            registry.begin_upload(declaration, signature).await,
            Err(Error::InvalidInput(_) | Error::Conflict(_))
        ));
    }
    let resigned = signer.sign(&id, &bytes)?;
    assert!(
        matches!(registry.begin_upload(&request,&resigned).await?,PackagePreflight::Published(r) if r.evaluator.id == winner.evaluator.id)
    );
    assert_eq!(storage.keys().await?, keys);
    for (path, attempt) in [("missing", first.attempt), ("expired", expired.attempt)] {
        let retry = registry
            .finish_upload(&request, attempt, &proof, &cancel)
            .await?;
        assert_eq!(retry.evaluator.id, winner.evaluator.id);
        for (label, signature) in [
            ("wrong signature", signer.sign(&id, b"other")?),
            ("different archive", signer.sign(&id, &reframed(&bytes))?),
            ("different key", other.sign(&id, &bytes)?),
        ] {
            match registry
                .finish_upload(&request, attempt, &signature, &cancel)
                .await
            {
                Err(Error::Conflict(_) | Error::InvalidInput(_)) => (),
                Err(e) => return Err(e.into()),
                Ok(_) => accepted.push(format!("{path} marker, {label}")),
            }
        }
    }
    assert_eq!(
        retained(pool).await?,
        (
            winner.evaluator.id,
            signer.key_id().into(),
            winner.archive.blake3
        )
    );
    ensure!(
        accepted.is_empty(),
        "unverified upload success: {accepted:?}"
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
async fn conflicting_uploads_cannot_both_claim_success(pool: PgPool) -> Result<()> {
    with_storage(&pool, race).await
}

async fn race(pool: &PgPool, storage: &Storage) -> Result<()> {
    let client = publisher(pool, storage)?;
    let registry = client
        .package_registry(&storage.toml, upload_policy()?)
        .await?;
    let (id, bytes) = package()?;
    let altered = reframed(&bytes);
    let signer = Signer::register(pool, "vigilo").await?;
    let cancel = CancellationToken::new();
    let request = upload_request(&client, &id, &bytes, &cancel).await?;
    let first = signer.sign(&id, &bytes)?;
    let second = signer.sign(&id, &altered)?;
    let competing = PackageUploadRequest {
        archive_blake3: blake3::hash(&altered).to_string(),
        ..request.clone()
    };
    let a = upload(registry.begin_upload(&request, &first).await?);
    let peer = publisher(pool, storage)?
        .package_registry(&storage.toml, upload_policy()?)
        .await?;
    let b = upload(peer.begin_upload(&competing, &second).await?);
    let http = storage.upload_client(true)?;
    assert_eq!(send(&http, &a, bytes.clone()).await?, 200);
    assert_eq!(send(&http, &b, altered.clone()).await?, 200);

    let (left, right) = race_commits(
        pool,
        registry.finish_upload(&request, a.attempt, &first, &cancel),
        peer.finish_upload(&competing, b.attempt, &second, &cancel),
    )
    .await?;
    let (winner, key, digest) = retained(pool).await?;
    assert_eq!(key, signer.key_id());
    assert!(matches!(
        client.publication_evidence(&id).await?,
        Some(PublicationEvidence::Publisher { key_id, .. }) if key_id == key
    ));
    let (data, outcome, loser) = if blake3::hash(&bytes).to_string() == digest {
        (bytes, left, right)
    } else {
        assert_eq!(blake3::hash(&altered).to_string(), digest);
        (altered, right, left)
    };
    let release = outcome?;
    assert_eq!(release.evaluator.id, winner);
    assert_eq!(release.archive.blake3, digest);
    assert_eq!(
        storage
            .read(&format!("{}/{}", storage.prefix, release.archive.key))
            .await?,
        data
    );
    ensure!(
        matches!(loser, Err(Error::Conflict(_))),
        "losing archive must conflict, got {:?}",
        loser.map(|r| r.evaluator.id)
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
async fn publication_id_rejects_duplicate_handles_and_rotated_keys(pool: PgPool) -> Result<()> {
    with_storage(&pool, publisher_versions).await
}

async fn publisher_versions(pool: &PgPool, storage: &Storage) -> Result<()> {
    let registry = Client::new(Config::new(
        pool.connect_options().to_url_lossy().to_string(),
    ))?
    .with_evaluator_registry(RegistryBinding::new(&storage.toml)?);
    let (_, archive) = package()?;
    let altered = reframed(&archive);
    let signer = Signer::generate("alpha")?;
    let root = PublisherTrust::new(pool.clone(), "alpha")?;
    let owner = root.register(signer.public_pem()).await?.owner_id;
    for ns in ["beta", "alias"] {
        PublisherTrust::new(pool.clone(), ns)?
            .register_for_owner(signer.public_pem(), owner)
            .await?;
    }
    let cancel = CancellationToken::new();
    let publish = async |ns: &str, bytes: &[u8], key: &Signer| {
        let client = registry.evaluators(ns, Options::default())?;
        let id = EvaluatorId::parse(&format!("{ns}/verified-origin:0.1.0"))?;
        let prepared = client.prepare_package(bytes, &cancel).await?;
        let signature = key.sign(&id, bytes).unwrap();
        client.publish(prepared.with_signature(signature)).await
    };
    let (alpha, beta) = tokio::join!(
        publish("alpha", &archive, &signer),
        publish("beta", &altered, &signer)
    );
    let (winner, loser, bytes, first) = match (alpha, beta) {
        (Ok(first), Err(Error::Conflict(_))) => ("alpha", "beta", &archive, first),
        (Err(Error::Conflict(_)), Ok(first)) => ("beta", "alpha", &altered, first),
        pair => anyhow::bail!("expected one committed origin, got {pair:?}"),
    };
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM evaluator_package_claims WHERE published),
                (SELECT count(*) FROM evaluator_package_releases),
                (SELECT count(*) FROM evaluator_publisher_versions)",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(counts, (1, 1, 1));
    let pin: String = sqlx::query_scalar("SELECT publication_id FROM evaluator_package_releases")
        .fetch_one(pool)
        .await?;
    let original = sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT descriptor->'publication_evidence' FROM evaluator_package_releases",
    )
    .fetch_one(pool)
    .await?;
    let alias = publish(loser, bytes, &signer).await;
    assert!(publish(winner, bytes, &signer).await?.reused);
    let replacement = Signer::generate("alias")?;
    PublisherTrust::new(pool.clone(), "alias")?
        .register_for_owner(replacement.public_pem(), owner)
        .await?;
    PublisherTrust::new(pool.clone(), winner)?
        .revoke(signer.key_id())
        .await?;
    assert!(matches!(
        publish("alias", bytes, &replacement).await,
        Err(Error::Conflict(_))
    ));
    // A changed package clears the ID check but still collides with the
    // owner's version, even after rotating both the namespace and signer.
    let edited = evaluator_package::package(
        "verified-origin",
        "response_resource_fixture.wasm",
        &[("README.md", b"changed")],
    )?;
    assert!(matches!(
        publish("alias", &edited, &replacement).await,
        Err(Error::Conflict(
            "publisher version already bound to another publication"
        ))
    ));
    let rows: Vec<(String, Uuid, String, serde_json::Value)> = sqlx::query_as(
        "SELECT namespace,attempt_id,publication_id,descriptor->'publication_evidence'
         FROM evaluator_package_releases ORDER BY namespace=$1 DESC",
    )
    .bind(winner)
    .fetch_all(pool)
    .await?;
    assert_eq!(
        rows[0],
        (winner.into(), first.evaluator.id, pin.clone(), original)
    );
    let binding: (Uuid, Uuid, String, String) = sqlx::query_as(
        "SELECT owner_id,first_attempt_id,key_id,publication_id FROM evaluator_publisher_versions",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(
        binding,
        (owner, first.evaluator.id, signer.key_id().into(), pin)
    );
    ensure!(
        matches!(alias, Err(Error::Conflict(_))) && rows.len() == 1,
        "duplicate handle accepted, {} releases after retry",
        rows.len()
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
async fn publication_id_has_one_winner_across_independent_publishers(pool: PgPool) -> Result<()> {
    with_storage(&pool, competing_owners).await
}

async fn competing_owners(pool: &PgPool, storage: &Storage) -> Result<()> {
    let client = Client::new(Config::new(
        pool.connect_options().to_url_lossy().to_string(),
    ))?
    .with_evaluator_registry(RegistryBinding::new(&storage.toml)?);
    let (_, bytes) = package()?;
    let cancel = CancellationToken::new();
    let submit = async |namespace: &str, signer: &Signer| {
        let publisher = client.evaluators(namespace, Options::default())?;
        let prepared = publisher.prepare_package(&bytes[..], &cancel).await?;
        publisher.publish(signer.attach(prepared).unwrap()).await
    };
    let a = Signer::register(pool, "one").await?;
    let b = Signer::register(pool, "two").await?;
    let (left, right) = race_commits(pool, submit("one", &a), submit("two", &b)).await?;
    let (winner, key, loser, other, release) = match (left, right) {
        (Ok(r), Err(Error::Conflict(_))) => ("one", &a, "two", &b, r),
        (Err(Error::Conflict(_)), Ok(r)) => ("two", &b, "one", &a, r),
        (Ok(_), Ok(_)) => anyhow::bail!("both publishers committed identical package bytes"),
        pair => anyhow::bail!("expected one winner and one conflict: {pair:?}"),
    };
    assert!(!release.reused);
    let original = retained(pool).await?;
    assert_eq!(original.0, release.evaluator.id);
    assert_eq!(original.1, key.key_id());
    let counts: (i64, i64, i64) = sqlx::query_as(
        "SELECT
        (SELECT count(*) FROM evaluator_package_claims WHERE published),
        (SELECT count(*) FROM evaluator_package_releases),
        (SELECT count(*) FROM evaluator_publisher_versions)",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(counts, (1, 1, 1));
    let retry = submit(winner, key).await?;
    assert!(retry.reused);
    assert_eq!(retry.evaluator.id, release.evaluator.id);
    assert!(matches!(
        submit(loser, other).await,
        Err(Error::Conflict(_))
    ));
    // Expire only the two losing attempts (race and retry). The sweep must
    // preserve the winner's exact inventory and all committed evidence.
    let keys = storage.keys().await?;
    let expiry = chrono::Utc::now().timestamp() - 1;
    let mut losers = Vec::new();
    for marker in keys.iter().filter(|key| key.contains("/pending/")) {
        let (root, token) = marker.split_once("/pending/").unwrap();
        let (_, attempt) = token.split_once('/').unwrap();
        let loser_id = Uuid::parse_str(attempt.split_once('/').unwrap().1)?;
        assert_ne!(loser_id, release.evaluator.id);
        losers.push(loser_id);
        let expired = format!("{root}/pending/{expiry:012}/{attempt}");
        let mut data: serde_json::Value = serde_json::from_slice(&storage.read(marker).await?)?;
        data["key"] = expired
            .strip_prefix(&format!("{}/", storage.prefix))
            .unwrap()
            .into();
        data["publish_before"] = (expiry - 180).into();
        storage.put(&expired, serde_json::to_vec(&data)?).await?;
        storage
            .s3
            .delete_object()
            .bucket(&storage.bucket)
            .key(marker)
            .send()
            .await?;
    }
    assert_eq!(losers.len(), 2);
    // Expiring the marker cannot shorten governance retention. Cleanup
    // fences both losers and retains their inventories for another pass.
    let held = storage.keys().await?;
    let cleanup = client.evaluator_registry_cleanup(&storage.toml).await?;
    for _ in 0..2 {
        let swept = cleanup
            .sweep(CleanupLimits::default(), None, &cancel)
            .await?;
        assert_eq!((swept.reclaimed_attempts, swept.failed_attempts), (0, 2));
        assert_eq!(storage.keys().await?, held);
    }
    let fenced: Vec<Uuid> = sqlx::query_scalar(
        "SELECT attempt_id FROM evaluator_package_claims WHERE NOT published ORDER BY attempt_id",
    )
    .fetch_all(pool)
    .await?;
    losers.sort_unstable();
    assert_eq!(fenced, losers);
    assert_eq!(retained(pool).await?, original);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
async fn publication_id_remains_reserved_after_removal(pool: PgPool) -> Result<()> {
    with_storage(&pool, removed).await
}

async fn removed(pool: &PgPool, storage: &Storage) -> Result<()> {
    let client = publisher(pool, storage)?;
    let (id, bytes) = package()?;
    let signer = Signer::register(pool, "vigilo").await?;
    let cancel = CancellationToken::new();
    let prepared = client.prepare_package(&bytes[..], &cancel).await?;
    client.publish(signer.attach(prepared)?).await?;
    let before = retained(pool).await?;
    let other = Client::new(Config::new(
        pool.connect_options().to_url_lossy().to_string(),
    ))?
    .with_evaluator_registry(RegistryBinding::new(&storage.toml)?)
    .evaluators("other", Options::default())?;
    let key = Signer::register(pool, "other").await?;
    let changed = reframed(&bytes);
    use vigilo::operations::evaluators::{
        RegistrySigningKeys,
        State,
    };
    for state in [State::Disabled, State::Removed] {
        client
            .set_state(&id, state, Some("withdraw".into()))
            .await?;
        let duplicate = other.prepare_package(&changed[..], &cancel).await?;
        assert!(matches!(
            other.publish(key.attach(duplicate)?).await,
            Err(Error::Conflict(_))
        ));
        if state == State::Disabled {
            RegistrySigningKeys::new(pool.clone())
                .contain_compromise(signer.key_id(), "fixture")
                .await?;
            let duplicate = other.prepare_package(&bytes[..], &cancel).await?;
            assert!(matches!(
                other.publish(key.attach(duplicate)?).await,
                Err(Error::Conflict(_))
            ));
        }
    }
    assert_eq!(retained(pool).await?, before);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
async fn publication_id_preflight_cannot_substitute_another_package(pool: PgPool) -> Result<()> {
    with_storage(&pool, forged).await
}

async fn forged(pool: &PgPool, storage: &Storage) -> Result<()> {
    let client = publisher(pool, storage)?;
    let registry = client
        .package_registry(&storage.toml, upload_policy()?)
        .await?;
    let (id, bytes) = package()?;
    let signer = Signer::register(pool, "vigilo").await?;
    let cancel = CancellationToken::new();
    let proof = signer.sign(&id, &bytes)?;
    let request = upload_request(&client, &id, &bytes, &cancel).await?;
    let mut forged = request.clone();
    forged.publication_id = format!("v1:{}", "ab".repeat(32)).parse().unwrap();
    let ticket = upload(registry.begin_upload(&forged, &proof).await?);
    assert_eq!(
        send(&storage.upload_client(true)?, &ticket, bytes.clone()).await?,
        200
    );
    assert!(matches!(
        registry
            .finish_upload(&forged, ticket.attempt, &proof, &cancel)
            .await,
        Err(Error::InvalidInput(_))
    ));
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluator_package_releases")
        .fetch_one(pool)
        .await?;
    assert_eq!(count, 0);
    let valid = upload(registry.begin_upload(&request, &proof).await?);
    assert_eq!(
        send(&storage.upload_client(true)?, &valid, bytes).await?,
        200
    );
    let committed = registry
        .finish_upload(&request, valid.attempt, &proof, &cancel)
        .await?;
    assert!(matches!(
        registry
            .finish_upload(&forged, valid.attempt, &proof, &cancel)
            .await,
        Err(Error::Conflict(_) | Error::InvalidInput(_))
    ));
    assert_eq!(retained(pool).await?.0, committed.evaluator.id);
    Ok(())
}

async fn race_commits<A: Future, B: Future>(
    pool: &PgPool,
    left: A,
    right: B,
) -> Result<(A::Output, B::Output)> {
    // Allow reads, then release both contenders only after observing both blocked writes.
    let mut gate = pool.begin().await?;
    sqlx::query("LOCK TABLE evaluator_package_releases IN SHARE MODE")
        .execute(&mut *gate)
        .await?;
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *gate)
        .await?;
    let both_waiting = async {
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
            )
            .bind(pid)
            .fetch_one(pool)
            .await?;
            if waiting == 2 {
                return anyhow::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let open = async {
        tokio::time::timeout(Duration::from_secs(10), both_waiting)
            .await
            .context("both writers must reach the publication barrier")??;
        gate.rollback().await?;
        anyhow::Ok(())
    };
    let (left, right, observed) = tokio::join!(left, right, open);
    observed?;
    Ok((left, right))
}
