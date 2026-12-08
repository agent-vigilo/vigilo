//! Versioned package responses and retention against the real registry.

use tokio::io::AsyncReadExt;
use vigilo::operations::evaluators::{
    PublicationEvidence,
    PublisherTrust,
    RegistryBinding,
    State,
};

use super::*;

const ORIGIN: &str = "https://assets.example.test";

#[sqlx::test(migrations = "./migrations")]
async fn versioned_assets_obey_access_and_retention(pool: PgPool) -> Result<()> {
    let storage = Storage::open()?;
    let role = format!("evaluator_assets_{}", Uuid::now_v7().simple());
    let owner = UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    let anonymous = UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'fixture';
         GRANT USAGE ON SCHEMA public TO {role};
         ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;
         GRANT SELECT ON evaluators, evaluator_package_registry, evaluator_package_releases TO {role};
         CREATE POLICY asset_evaluators ON evaluators TO {role} USING
           (namespace = 'vigilo' OR (namespace = 'private'
            AND current_setting('vigilo.tenant_id', true) = '{}'
            AND current_setting('vigilo.actor_id', true) = '{}'));
         CREATE POLICY asset_releases ON evaluator_package_releases TO {role} USING
           (namespace = 'vigilo' OR (namespace = 'private'
            AND current_setting('vigilo.tenant_id', true) = '{}'
            AND current_setting('vigilo.actor_id', true) = '{}'));",
        owner.tenant_id(), owner.actor_id(), owner.tenant_id(), owner.actor_id()
    ))).execute(&pool).await?;
    let result =
        std::panic::AssertUnwindSafe(exercise_assets(&pool, &storage, &role, owner, anonymous))
            .catch_unwind()
            .await;
    let cleared = storage.clear().await;
    let dropped = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role}; DROP ROLE {role};"
    )))
    .execute(&pool)
    .await;
    match result {
        Ok(result) => result
            .and(cleared)
            .and(dropped.map(drop).map_err(Into::into)),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

async fn exercise_assets(
    db: &PgPool,
    storage: &Storage,
    role: &str,
    owner: UserContext,
    anonymous: UserContext,
) -> Result<()> {
    let root = Client::new(Config::new(db.connect_options().to_url_lossy().to_string()))?
        .with_evaluator_registry(RegistryBinding::new(&storage.toml)?);
    let publisher = root.evaluators("vigilo", Options::default())?;
    let private_publisher = root.evaluators("private", Options::default())?;
    let mut url = db
        .connect_options()
        .as_ref()
        .clone()
        .username(role)
        .password("fixture")
        .to_url_lossy();
    url.set_query(None);
    let users = UserClient::new(UserConfig {
        control: Config::new(url.to_string()),
        database_role: role.into(),
        execution_databases: Default::default(),
    })?;
    let service = users
        .evaluators(
            "vigilo",
            Options {
                registry_storage: Some(RegistryBinding::new(&storage.toml)?),
                ..Default::default()
            },
        )
        .await?;
    let assets = service.package_assets(ORIGIN, Some(anonymous)).await?;
    let cancel = CancellationToken::new();
    let archive_v1 = package("0.1.0", b"one")?;
    let archive_v2 = package("0.2.0+revision", b"two")?;
    let official_signer = publisher_fixture::Signer::register(db, "vigilo").await?;
    let archive = publisher
        .prepare_package(archive_v1.as_slice(), &cancel)
        .await?;
    publisher.publish(official_signer.attach(archive)?).await?;

    let rotated_signer = publisher_fixture::Signer::register(db, "vigilo").await?;
    PublisherTrust::new(db.clone(), "vigilo")?
        .revoke(official_signer.key_id())
        .await?;
    let private_signer = publisher_fixture::Signer::register(db, "private").await?;
    for (publisher, signer, archive) in [
        (&publisher, &rotated_signer, &archive_v2),
        (&private_publisher, &private_signer, &archive_v1),
    ] {
        let prepared = publisher
            .prepare_package(archive.as_slice(), &cancel)
            .await?;
        publisher.publish(signer.attach(prepared)?).await?;
    }
    let v1 = EvaluatorId::parse("vigilo/documented-fixture:0.1.0")?;
    let v2 = EvaluatorId::parse("vigilo/documented-fixture:0.2.0+revision")?;
    for (version, signer) in [(&v1, &official_signer), (&v2, &rotated_signer)] {
        assert!(matches!(
            publisher.publication_evidence(version).await?,
            Some(PublicationEvidence::Publisher { key_id, .. }) if key_id == signer.key_id()
        ));
    }
    let private = EvaluatorId::parse("private/documented-fixture:0.1.0")?;
    let file = "docs/input sample.txt";
    for (id, expected) in [(&v1, b"one"), (&v2, b"two")] {
        let readme = assets.url(id, Some("README.md"), true)?;
        let response = assets.respond(path(&readme), None, &cancel).await?;
        assert_eq!(
            response.headers()["content-type"],
            "text/html; charset=utf-8"
        );
        assert_eq!(response.headers()["cache-control"], "public, max-age=300");
        assert_eq!(response.headers()["x-content-type-options"], "nosniff");
        assert!(
            response.headers()["content-security-policy"]
                .to_str()?
                .contains("img-src 'self'")
        );
        let document = String::from_utf8(body(response).await?)?;
        let local = assets.url(id, Some(file), true)?;
        let inline = assets.url(id, Some("media/pixel.png"), true)?;
        let vector = assets.url(id, Some("media/vector.svg"), true)?;
        assert!(document.contains(&format!("href=\"{local}#example\"")));
        assert!(document.contains(&format!("src=\"{inline}\"")));
        assert!(document.contains(&format!("href=\"{vector}\"")));
        assert!(!document.contains("src=\"https://external.example.test/"));
        assert!(document.contains("href=\"https://external.example.test/asset.png\""));
        assert!(document.contains("id=\"first-section\""));
        assert!(document.contains("href=\"#first-section\""));
        let data = assets.respond(path(&local), None, &cancel).await?;
        assert_eq!(
            data.headers()["content-disposition"],
            "attachment; filename*=UTF-8''input%20sample.txt"
        );
        assert_eq!(body(data).await?, expected);
        let png = assets.respond(path(&inline), None, &cancel).await?;
        assert_eq!(png.headers()["content-disposition"], "inline");
        let vector = assets.respond(path(&vector), None, &cancel).await?;
        assert!(
            vector.headers()["content-disposition"]
                .to_str()?
                .starts_with("attachment;")
        );
        let manifest = assets.url(id, Some("Vigilo.toml"), true)?;
        let manifest = assets.respond(path(&manifest), None, &cancel).await?;
        assert!(
            String::from_utf8(body(manifest).await?)?
                .contains(&format!("version='{}'", id.version()))
        );
    }

    for (public, caller) in [
        (true, None),
        (true, Some(owner)),
        (false, None),
        (false, Some(anonymous)),
    ] {
        let url = assets.url(&private, Some(file), public)?;
        assert!(matches!(
            assets.respond(path(&url), caller, &cancel).await,
            Err(Error::EvaluatorNotFound(_))
        ));
    }
    let url = assets.url(&private, Some(file), false)?;
    let response = assets.respond(path(&url), Some(owner), &cancel).await?;
    assert_eq!(response.headers()["cache-control"], "private, no-store");
    assert_eq!(body(response).await?, b"one");
    let missing = assets.url(&v1, Some("missing.txt"), true)?;
    assert!(matches!(
        assets.respond(path(&missing), None, &cancel).await,
        Err(Error::EvaluatorNotFound(_))
    ));
    let dangerous =
        "/evaluators/public/vigilo/documented-fixture/0.1.0/files/docs/%2e%2e/other.txt";
    assert!(matches!(
        assets.respond(dangerous, None, &cancel).await,
        Err(Error::InvalidInput(_))
    ));

    let release = publisher.inspect(&v1).await?;
    let descriptor: serde_json::Value = sqlx::query_scalar(
        "SELECT descriptor FROM evaluator_package_releases WHERE attempt_id = $1",
    )
    .bind(release.id)
    .fetch_one(db)
    .await?;
    assert_eq!(
        descriptor["archive"]["blake3"].as_str(),
        Some(blake3::hash(&archive_v1).to_hex().as_str())
    );
    let object_key = |object: &serde_json::Value| {
        format!(
            "{}/{}",
            storage.prefix,
            object["key"].as_str().expect("registry object key")
        )
    };
    let file_key = object_key(&descriptor["files"][file]);
    let url = assets.url(&v1, Some(file), true)?;
    storage.put(&file_key, b"bad".to_vec()).await?;
    assert!(matches!(
        assets.respond(path(&url), None, &cancel).await,
        Err(Error::Conflict(_))
    ));
    storage.put(&file_key, b"one".to_vec()).await?;

    publisher.set_state(&v1, State::Removed, None).await?;
    assert!(publisher.set_state(&v1, State::Active, None).await.is_err());
    assert!(matches!(
        assets.respond(path(&url), None, &cancel).await,
        Err(Error::EvaluatorNotFound(_))
    ));
    let archive = assets.url(&v1, None, true)?;
    assert_eq!(
        body(assets.respond(path(&archive), None, &cancel).await?).await?,
        archive_v1
    );
    let cleanup = root.evaluator_registry_cleanup(&storage.toml).await?;
    let due: f64 = sqlx::query_scalar(
        "SELECT extract(epoch FROM next_at - clock_timestamp())::float8
         FROM evaluator_package_retirements WHERE attempt_id = $1",
    )
    .bind(release.id)
    .fetch_one(db)
    .await?;
    assert!((2_591_940.0..=2_592_000.0).contains(&due));
    let limits = CleanupLimits::new(1, 2)?;
    assert_eq!(cleanup.sweep_removed(limits, &cancel).await?.examined, 0);
    let original_key = object_key(&descriptor["archive"]);
    let release_root = original_key.strip_suffix("package.tar.gz").unwrap();
    let foreign = format!("{release_root}files/!unexpected");
    storage.put(&foreign, b"foreign file".to_vec()).await?;
    let due = "UPDATE evaluator_package_retirements SET next_at = clock_timestamp() WHERE attempt_id = $1";
    sqlx::query(due).bind(release.id).execute(db).await?;
    let failed = cleanup.sweep_removed(limits, &cancel).await?;
    assert_eq!((failed.failed_releases, failed.deleted_keys), (1, 0));
    assert_eq!(storage.read(&original_key).await?, archive_v1);
    storage
        .s3
        .delete_object()
        .bucket(&storage.bucket)
        .key(&foreign)
        .send()
        .await?;

    let count = descriptor["files"].as_object().unwrap().len() + 1;
    let mut removed = 0;
    for _ in 0..count.div_ceil(2) {
        sqlx::query(due).bind(release.id).execute(db).await?;
        let out = cleanup.sweep_removed(limits, &cancel).await?;
        assert_eq!((out.examined, out.failed_releases), (1, 0));
        assert!(out.deleted_keys <= 2);
        removed += usize::from(out.deleted_keys);
    }
    assert_eq!(removed, count);
    assert_eq!(cleanup.sweep_removed(limits, &cancel).await?.examined, 0);
    let keys = storage.keys().await?;
    assert_eq!(
        keys.iter()
            .filter(|key| key.starts_with(release_root))
            .collect::<Vec<_>>(),
        [&original_key]
    );
    assert_eq!(
        body(assets.respond(path(&archive), None, &cancel).await?).await?,
        archive_v1
    );
    let v2_file = assets.url(&v2, Some(file), true)?;
    assert_eq!(
        body(assets.respond(path(&v2_file), None, &cancel).await?).await?,
        b"two"
    );
    Ok(())
}

fn path(url: &str) -> &str {
    url.strip_prefix(ORIGIN).expect("asset origin")
}

async fn body(
    response: http::Response<vigilo::operations::evaluators::PackageAssetBody>,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    response.into_body().read_to_end(&mut bytes).await?;
    Ok(bytes)
}

fn package(version: &str, data: &[u8]) -> Result<Vec<u8>> {
    let wasm = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../target/wasm32-wasip2/release/response_resource_fixture.wasm");
    let readme = b"# First section\n\n[section](#first-section)\n\n[input](docs/input%20sample.txt#example)\n\n[manifest](./Vigilo.toml)\n\n![pixel](media/pixel.png)\n\n![vector](media/vector.svg)\n\n![external](https://external.example.test/asset.png)";
    evaluator_package::archive_version(
        "documented-fixture",
        version,
        &wasm,
        &[
            ("README.md", readme),
            ("docs/input sample.txt", data),
            ("media/pixel.png", b"\x89PNG\r\n\x1a\n"),
            (
                "media/vector.svg",
                b"<svg xmlns='http://www.w3.org/2000/svg'/>",
            ),
        ],
    )
}
