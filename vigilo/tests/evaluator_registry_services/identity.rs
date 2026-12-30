//! Publication ID conformance across offline clients, registry admission,
//! immutable storage and replay. Use the shared frozen frames with the single
//! digest substitution needed to run real, toolchain-built Wasm.

use std::fs;

use serde_json::Value;
use vigilo::operations::evaluators::{
    PublicationEvidence,
    PublicationId,
    RegistryBinding,
    verify_local_package,
};

use super::*;

fn component(name: &str, version: &str, alternate: bool) -> Result<Vec<u8>> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../target/wasm32-wasip2/release/response_resource_fixture.wasm");
    let mut wasm = evaluator_package::component(name, version, &path)?;
    if alternate {
        // Append a valid empty custom section to distinguish the artifact vector.
        wasm.extend([0, 1, 0]);
    }
    Ok(wasm)
}

fn fixture(vectors: &Value, row: &Value, wasm: &[u8]) -> Result<(Vec<u8>, PublicationId)> {
    let original = blake3::hash(&unhex(
        row.get("wasm_hex")
            .unwrap_or(&vectors["wasm_hex"])
            .as_str()
            .unwrap(),
    )?)
    .to_string();
    let digest = blake3::hash(wasm).to_string();
    let adapt = |field: &str| {
        let value = row[field].as_str().unwrap();
        assert_eq!(value.matches(&original).count(), 1);
        value.replace(&original, &digest)
    };
    let manifest = adapt("manifest");
    let mut hasher = blake3::Hasher::new_derive_key(vectors["context"].as_str().unwrap());
    hasher.update(&unhex(&adapt("encoded_hex"))?);
    let expected = format!("v1:{}", hasher.finalize()).parse()?;
    let mut members = Vec::new();
    if let Some(files) = row["files"].as_object() {
        for (name, content) in files {
            members.push((name.as_str(), content.as_str().unwrap().as_bytes()));
        }
    }
    Ok((
        evaluator_package::pack(&manifest, wasm, &members)?,
        expected,
    ))
}

fn unhex(s: &str) -> Result<Vec<u8>> {
    (0..s.len())
        .step_by(2)
        .map(|i| Ok(u8::from_str_radix(&s[i..i + 2], 16)?))
        .collect()
}

// Each database and storage prefix stays within the 64-object fixture limit.
// Equivalent frames are deliberately grouped together to exercise conflicts.
#[sqlx::test(migrations = "./migrations")]
async fn publication_identity_packages(pool: PgPool) -> Result<()> {
    with_storage(&pool, async |pool, storage| {
        agreement(pool, storage, 0..10, 8).await
    })
    .await
}

#[sqlx::test(migrations = "./migrations")]
async fn publication_identity_metadata(pool: PgPool) -> Result<()> {
    with_storage(&pool, async |pool, storage| {
        agreement(pool, storage, 10..21, 9).await
    })
    .await
}

#[sqlx::test(migrations = "./migrations")]
async fn publication_identity_artifacts_and_boundaries(pool: PgPool) -> Result<()> {
    with_storage(&pool, async |pool, storage| {
        agreement(pool, storage, 21..27, 6).await
    })
    .await
}

async fn agreement(
    pool: &PgPool,
    storage: &Storage,
    indices: std::ops::Range<usize>,
    distinct: usize,
) -> Result<()> {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../fixtures/examples/evaluator-publication-id/vectors.json"
    ))?;
    let rows = vectors["valid"].as_array().unwrap();
    // The final vector requires the separate companion publication workflow.
    assert_eq!(rows.len(), 28);
    assert_eq!(rows[27]["case"], "companion");
    let root = Client::new(Config::new(
        pool.connect_options().to_url_lossy().to_string(),
    ))?
    .with_evaluator_registry(RegistryBinding::new(&storage.toml)?);
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("package.tar.gz");
    let cancel = CancellationToken::new();
    let mut unique = std::collections::HashSet::new();
    let http = storage.upload_client(true)?;
    for (slot, index) in indices.enumerate() {
        let row = &rows[index];
        let manifest: toml::Value = toml::from_str(row["manifest"].as_str().unwrap())?;
        let name = manifest["package"]["name"].as_str().unwrap();
        let version = manifest["package"]["version"].as_str().unwrap();
        let wasm = component(name, version, row.get("wasm_hex").is_some())?;
        let (bytes, pin) = fixture(&vectors, row, &wasm)?;
        verify_clients(&path, &bytes, pin)
            .await
            .with_context(|| format!("vector {}", row["case"]))?;
        let namespace = char::from(b'a' + slot as u8).to_string();
        let evaluator = root.evaluators(&namespace, Options::default())?;
        let registry = evaluator
            .package_registry(&storage.toml, upload_policy()?)
            .await?;
        let signer = publisher_fixture::Signer::register(pool, &namespace).await?;
        let id = EvaluatorId::parse(&format!("{namespace}/{name}:{version}"))?;
        let request = PackageUploadRequest {
            evaluator: id.clone(),
            publication_id: pin,
            archive_bytes: bytes.len() as u64,
            archive_blake3: blake3::hash(&bytes).to_string(),
        };
        let signature = signer.sign(&id, &bytes)?;
        let direct = async || -> Result<_, Error> {
            let prepared = evaluator.prepare_package(bytes.as_slice(), &cancel).await?;
            assert_eq!(prepared.publication_id(), pin);
            let published = evaluator.publish(signer.attach(prepared).unwrap()).await?;
            assert_eq!(published.publication_id, pin);
            Ok(published)
        };
        if !unique.insert(pin) {
            assert!(matches!(direct().await, Err(Error::Conflict(_))));
            let ticket = upload(registry.begin_upload(&request, &signature).await?);
            assert_eq!(send(&http, &ticket, bytes.clone()).await?, 200);
            assert!(matches!(
                registry
                    .finish_upload(&request, ticket.attempt, &signature, &cancel)
                    .await,
                Err(Error::Conflict(_))
            ));
            continue;
        }
        let winner = if index.is_multiple_of(2) {
            let ticket = upload(registry.begin_upload(&request, &signature).await?);
            assert_eq!(send(&http, &ticket, bytes.clone()).await?, 200);
            let release = registry
                .finish_upload(&request, ticket.attempt, &signature, &cancel)
                .await?;
            assert_eq!(release.publication_id, pin);
            release.evaluator.id
        } else {
            let published = direct().await?;
            assert!(!published.reused);
            published.evaluator.id
        };
        let keys = storage.keys().await?;
        let original = evaluator
            .publication_evidence(&id)
            .await?
            .context("missing origin")?;
        assert!(
            matches!(&original,PublicationEvidence::Publisher{key_id,..} if key_id==signer.key_id())
        );
        let replay = direct().await?;
        assert!(replay.reused);
        assert_eq!(replay.evaluator.id, winner);
        let PackagePreflight::Published(release) =
            registry.begin_upload(&request, &signature).await?
        else {
            anyhow::bail!("retry created a new upload")
        };
        assert_eq!(release.evaluator.id, winner);
        assert_eq!(release.publication_id, pin);
        assert_eq!(release.archive.blake3, request.archive_blake3);
        assert_eq!(
            storage
                .read(&format!("{}/{}", storage.prefix, release.archive.key))
                .await?,
            bytes
        );
        let read = evaluator
            .list_collections(&id, Default::default(), None)
            .await?;
        assert_eq!(read.release.publication_id, pin);
        assert_eq!(read.release.archive_blake3, request.archive_blake3);
        let stored: (String, String, Value) = sqlx::query_as(
            "SELECT r.publication_id, v.publication_id, r.descriptor->'publication_evidence'
             FROM evaluator_package_releases r
             JOIN evaluator_publisher_versions v ON v.first_attempt_id=r.attempt_id
             WHERE r.attempt_id=$1",
        )
        .bind(winner)
        .fetch_one(pool)
        .await?;
        assert_eq!(
            stored,
            (
                pin.to_string(),
                pin.to_string(),
                serde_json::to_value(original)?
            )
        );
        assert_eq!(storage.keys().await?, keys);
    }
    assert_eq!(unique.len(), distinct);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluator_package_releases")
        .fetch_one(pool)
        .await?;
    assert_eq!(count as usize, distinct);
    Ok(())
}

async fn verify_clients(path: &std::path::Path, bytes: &[u8], pin: PublicationId) -> Result<()> {
    fs::write(path, bytes)?;
    let summary = verify_local_package(
        path,
        Default::default(),
        Default::default(),
        Default::default(),
        None,
    )?;
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_vigilo"))
            .env_clear()
            .current_dir(path.parent().unwrap())
            .args(["-q", "evaluator", "verify"])
            .arg(path)
            .kill_on_drop(true)
            .output(),
    )
    .await??;
    ensure!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&result.stdout)?["data"],
        summary
    );
    assert_eq!(summary["publication_id"], pin.to_string());
    assert_eq!(summary["archive_blake3"], blake3::hash(bytes).to_string());
    Ok(())
}
