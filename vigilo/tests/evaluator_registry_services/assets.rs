//! Versioned package responses and retention against the real registry.

use tokio::io::AsyncReadExt;
use vigilo::operations::evaluators::{
    ExportRequest,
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
         ALTER TABLE evaluator_http_policies ENABLE ROW LEVEL SECURITY;
         CREATE POLICY asset_http ON evaluator_http_policies FOR SELECT TO {role}
            USING (tenant_id = NULLIF(current_setting('vigilo.tenant_id', true), '')::uuid);
         GRANT SELECT ON evaluator_http_policies TO {role};
         GRANT EXECUTE ON FUNCTION vigilo_evaluator_signer_der(text) TO {role};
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
    let private_archive = package("0.1.0", b"private")?;
    let official_signer = publisher_fixture::Signer::register(db, "vigilo").await?;
    let archive = publisher
        .prepare_package(archive_v1.as_slice(), &cancel)
        .await?;
    publisher.publish(official_signer.attach(archive)?).await?;

    let trust = PublisherTrust::new(db.clone(), "vigilo")?;
    let publisher_owner = trust.register(official_signer.public_pem()).await?.owner_id;
    let rotated_signer = publisher_fixture::Signer::generate("vigilo")?;
    trust
        .register_for_owner(rotated_signer.public_pem(), publisher_owner)
        .await?;
    trust.revoke(official_signer.key_id()).await?;
    let private_signer = publisher_fixture::Signer::register(db, "private").await?;
    for (publisher, signer, archive) in [
        (&publisher, &rotated_signer, &archive_v2),
        (&private_publisher, &private_signer, &private_archive),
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
    assert!(
        service
            .user(anonymous)
            .publication_evidence(&private)
            .await?
            .is_none()
    );
    assert!(matches!(
        service.user(owner).publication_evidence(&private).await?,
        Some(PublicationEvidence::Publisher { key_id, .. }) if key_id == private_signer.key_id()
    ));
    // Exercise both release policies and the original, now retired key.
    let pin = |id: &EvaluatorId| {
        let reference = id.to_string();
        async move {
            let publication: String = sqlx::query_scalar(
                "SELECT publication_id FROM evaluator_package_releases WHERE registry_ref=$1",
            )
            .bind(&reference)
            .fetch_one(db)
            .await?;
            Ok::<_, anyhow::Error>(format!("{reference}@{publication}"))
        }
    };
    let mut profile: serde_json::Value =
        serde_yaml::from_str(include_str!("../fixtures/run-profile.yaml"))?;
    let bindings = profile["case_groups"][0]["evaluators"]
        .as_array_mut()
        .unwrap();
    bindings[0]["ref"] = pin(&v1).await?.into();
    let mut second = bindings[0].clone();
    second["id"] = "private".into();
    second["ref"] = pin(&private).await?.into();
    bindings.push(second);
    let bytes = serde_json::to_vec(&profile)?;
    let request = || ExportRequest {
        profile: Some(&bytes),
        case_sources: &[],
        include_cases: false,
    };
    let out = tempfile::tempdir()?;
    let bundle = out.path().join("bundle");
    let stopped = CancellationToken::new();
    stopped.cancel();
    assert!(matches!(
        service
            .user(owner)
            .export_evaluators(request(), &bundle, &stopped)
            .await,
        Err(Error::Cancelled)
    ));
    assert!(
        service
            .user(anonymous)
            .export_evaluators(request(), &bundle, &cancel)
            .await
            .is_err()
    );
    assert_eq!(out.path().read_dir()?.count(), 0);
    let receipt = service
        .user(owner)
        .export_evaluators(request(), &bundle, &cancel)
        .await?;
    let body_bytes = std::fs::read(bundle.join("inventory.json"))?;
    assert_eq!(receipt.digest, blake3::hash(&body_bytes).to_string());
    let records = serde_json::from_slice::<serde_json::Value>(&body_bytes)?;
    let entries = records["publications"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["evaluator_ref"], private.to_string());
    assert_eq!(entries[1]["evaluator_ref"], v1.to_string());
    assert_eq!(
        entries[1]["publication_evidence"]["key_id"],
        official_signer.key_id()
    );
    assert_eq!(
        std::fs::read(bundle.join("000/package.tar.gz"))?,
        private_archive
    );
    assert_eq!(
        std::fs::read(bundle.join("001/package.tar.gz"))?,
        archive_v1
    );

    let file = "docs/input sample.txt";
    for (id, expected) in [(&v1, b"one"), (&v2, b"two")] {
        let readme = assets.url(id, Some("README.md"), true)?;
        let response = assets.respond(path(&readme), None, &cancel).await?;
        assert_eq!(
            response.headers()["content-type"],
            "text/html; charset=utf-8"
        );
        assert_eq!(
            response.headers()["cache-control"],
            "public, no-cache, must-revalidate"
        );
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
    assert_eq!(body(response).await?, b"private");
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
    assert_eq!(storage.read(&file_key).await?, b"bad");
    assert_eq!(
        body(assets.respond(path(&url), None, &cancel).await?).await?,
        b"one"
    );
    for object in [
        &descriptor["archive"],
        &descriptor["wasm"],
        &descriptor["files"][file],
    ] {
        assert_eq!(object["revision"]["mode"], "governance");
    }

    let archive = assets.url(&v1, None, true)?;
    let readme = assets.url(&v1, Some("README.md"), true)?;
    let wasm = assets.url(&v1, Some("evaluator.wasm"), true)?;
    let before = storage.keys().await?;
    publisher
        .set_state(&v1, State::Removed, Some("withdraw for review".into()))
        .await?;
    assert!(publisher.set_state(&v1, State::Active, None).await.is_err());
    for hidden in [&url, &archive, &readme, &wasm] {
        assert!(matches!(
            assets.respond(path(hidden), None, &cancel).await,
            Err(Error::EvaluatorNotFound(_))
        ));
    }
    assert!(publisher.publication_evidence(&v1).await?.is_none());
    assert!(
        service
            .user(owner)
            .export_evaluators(request(), &out.path().join("withdrawn"), &cancel)
            .await
            .is_err()
    );
    assert_eq!(out.path().read_dir()?.count(), 1);
    let cleanup = root.evaluator_registry_cleanup(&storage.toml).await?;
    cleanup
        .sweep(CleanupLimits::default(), None, &cancel)
        .await?;
    assert_eq!(storage.keys().await?, before);
    assert_eq!(
        storage.read(&object_key(&descriptor["archive"])).await?,
        archive_v1
    );
    publisher.restore(&v1, "review passed").await?;
    assert_eq!(publisher.inspect(&v1).await?.id, release.id);
    assert_eq!(
        body(assets.respond(path(&url), None, &cancel).await?).await?,
        b"one"
    );
    assert_eq!(
        body(assets.respond(path(&archive), None, &cancel).await?).await?,
        archive_v1
    );
    assert!(publisher.publication_evidence(&v1).await?.is_some());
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
