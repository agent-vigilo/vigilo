//! Public-library registry and HTTP testing against disposable PostgreSQL and
//! bounded loopback servers. Real Wasm uses existing fixtures, never private APIs.
#[path = "support/publisher.rs"]
mod publisher_fixture;

use std::{
    sync::{
        Arc,
        Mutex,
        atomic::{
            AtomicBool,
            AtomicUsize,
            Ordering,
        },
    },
    time::Duration,
};

use anyhow::{
    Result,
    ensure,
};
use serde_json::{
    Value,
    json,
};
use sqlx::{
    ConnectOptions,
    PgPool,
};
use tokio::io::{
    AsyncReadExt,
    AsyncWriteExt,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use vigilo::{
    evaluator_http::{
        Action,
        Rule,
        transport::Credentials,
    },
    operations::{
        self,
        evaluators::*,
    },
};

#[path = "support/evaluator_package.rs"]
mod evaluator_package;
use evaluator_package::fixture;

fn registry_binding() -> Result<RegistryBinding> {
    let owner =
        std::fs::read_to_string(std::env::var("VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG")?)?;
    Ok(RegistryBinding::new(&owner)?)
}

fn input(requests: Value) -> TestInput {
    TestInput::from_json(&json!({"run_id":"fixture","execution_id":"fixture","attempt_id":"fixture","case":{"id":"case","task_type":"text","input":{}},"actual":{},"evaluator_config":requests}).to_string()).unwrap()
}
struct HeaderCredential {
    calls: Arc<AtomicUsize>,
    value: &'static str,
}
#[async_trait::async_trait]
impl Credentials for HeaderCredential {
    async fn headers(&self, _: &str, _: &str) -> Result<reqwest::header::HeaderMap, &'static str> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut h = reqwest::header::HeaderMap::new();
        h.insert(
            "authorization",
            reqwest::header::HeaderValue::from_static(self.value),
        );
        Ok(h)
    }
}
struct Host {
    database: PgPool,
    role: Mutex<Option<String>>,
    uri: String,
    allowed: Mutex<Option<(operations::UserContext, Uuid, String)>>,
    seen: Mutex<Vec<TestRequest>>,
    denied: AtomicBool,
    pending: AtomicBool,
    credentials: Arc<AtomicUsize>,
}
impl TestResolver for Host {
    fn resolve(
        &self,
        request: TestRequest,
    ) -> operations::resources::Resolution<'_, TestAuthority> {
        Box::pin(async move {
            let role = self
                .role
                .lock()
                .unwrap()
                .clone()
                .ok_or(operations::resources::Error::Invalid)?;
            let active:i64=sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename=$1 AND state='idle in transaction'").bind(role).fetch_one(&self.database).await.map_err(|_|operations::resources::Error::Unavailable)?;
            assert_eq!(
                active, 0,
                "registry transaction spanned external authority resolution"
            );
            self.seen.lock().unwrap().push(request.clone());
            if self.pending.load(Ordering::SeqCst) {
                return std::future::pending().await;
            }
            if self.denied.load(Ordering::SeqCst) {
                return Err(operations::resources::Error::Denied);
            }
            let allowed = self
                .allowed
                .lock()
                .unwrap()
                .clone()
                .ok_or(operations::resources::Error::Denied)?;
            if request.caller() != Some(allowed.0)
                || request.evaluator_id() != allowed.1
                || request.artifact_digest() != allowed.2
            {
                return Err(operations::resources::Error::Denied);
            }
            TestAuthority::new(
                &request,
                vec![Rule {
                    uri: self.uri.clone(),
                    method: "POST".into(),
                    action: Action::Allow,
                    networks: vec!["127.0.0.0/8".into()],
                }],
                Arc::new(HeaderCredential {
                    calls: self.credentials.clone(),
                    value: "Bearer host-only",
                }),
            )
        })
    }
}
async fn judge() -> Result<(String, tokio::task::JoinHandle<Result<String>>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let uri = format!("http://{}/judge", listener.local_addr()?);
    let task = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(30),async move{
  let(mut socket,_)=listener.accept().await?;let mut bytes=Vec::new();loop{let mut b=[0;1024];let n=socket.read(&mut b).await?;ensure!(n>0,"incomplete request");bytes.extend_from_slice(&b[..n]);ensure!(bytes.len()<32768,"request exceeds fixture bound");if let Some(end)=bytes.windows(4).position(|b|b==b"\r\n\r\n"){let h=String::from_utf8_lossy(&bytes[..end]);let len:usize=h.lines().find_map(|l|l.to_ascii_lowercase().strip_prefix("content-length:").map(str::trim).map(str::to_owned)).unwrap_or("0".into()).parse()?;if bytes.len()>=end+4+len{break;}}}
  socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Type: text/plain\r\nX-Secret: hidden\r\nConnection: close\r\n\r\njudge").await?;Ok(String::from_utf8(bytes)?)
 }).await?
    });
    Ok((uri, task))
}

#[sqlx::test(migrations = "./migrations")]
async fn public_registry_preserves_artifacts_and_injects_only_verified_test_authority(
    pool: PgPool,
) -> Result<()> {
    use futures_util::FutureExt;
    let (uri, server) = judge().await?;
    let host = Arc::new(Host {
        database: pool.clone(),
        role: Mutex::new(None),
        uri: uri.clone(),
        allowed: Mutex::new(None),
        seen: Mutex::new(Vec::new()),
        denied: AtomicBool::new(false),
        pending: AtomicBool::new(false),
        credentials: Arc::new(AtomicUsize::new(0)),
    });
    let cancel = CancellationToken::new();
    let operator = operations::Client::new(operations::Config::new(
        pool.connect_options().to_url_lossy().to_string(),
    ))?
    .with_evaluator_registry(registry_binding()?);
    let offline = operator.evaluators("fixture", Options::default())?;
    let package = fixture("http-request", "http_request_fixture.wasm")?;
    let unsigned = offline.prepare_package(package.as_slice(), &cancel).await?;
    ensure!(
        offline.publish(unsigned).await.is_err(),
        "unsigned evaluator was published"
    );
    let prepared = offline.prepare_package(package.as_slice(), &cancel).await?;
    let hash = prepared.content_hash().to_owned();
    let signer = publisher_fixture::Signer::register(&pool, "fixture").await?;
    let id = EvaluatorId::parse("fixture/http-request:0.1.0")?;
    let signature_for_other_bytes = signer.sign(&id, b"other archive bytes")?;
    ensure!(
        matches!(
            offline
                .publish(prepared.with_signature(signature_for_other_bytes))
                .await,
            Err(operations::Error::InvalidInput(
                "evaluator publisher signature verification failed"
            ))
        ),
        "direct publication accepted a signature for different archive bytes"
    );
    let prepared = offline.prepare_package(package.as_slice(), &cancel).await?;
    let publication = offline.publish(signer.attach(prepared)?).await?;
    ensure!(
        matches!(
            offline.publication_evidence(&id).await?,
            Some(operations::evaluators::PublicationEvidence::Publisher { .. })
        ),
        "published evaluator lost its signature evidence"
    );
    let replay = offline
        .publish(signer.attach(offline.prepare_package(package.as_slice(), &cancel).await?)?)
        .await?;
    ensure!(
        replay.reused && replay.evaluator.id == publication.evaluator.id,
        "idempotent replay changed artifact"
    );
    let mut forged = package.clone();
    let last = forged.len() - 1;
    forged[last] ^= 1;
    ensure!(
        offline
            .prepare_package(forged.as_slice(), &cancel)
            .await
            .is_err(),
        "corrupt package accepted"
    );
    let denied = offline
        .test(&id, input(json!([{"uri":uri}])), &cancel)
        .await?;
    ensure!(
        denied.output.metadata[0]["error"].is_string(),
        "offline evaluator gained HTTP"
    );
    let official = operator.evaluators("vigilo", Options::default())?;
    let official_package = fixture("sentiment-basic-en", "sentiment_basic_en.wasm")?;
    let official_signer = publisher_fixture::Signer::register(&pool, "vigilo").await?;
    let published = official
        .publish(
            official_signer.attach(
                official
                    .prepare_package(official_package.as_slice(), &cancel)
                    .await?,
            )?,
        )
        .await?;
    ensure!(
        published.evaluator.namespace == "vigilo"
            && published.evaluator.id != publication.evaluator.id,
        "publisher namespaces were rewritten"
    );
    let role = format!("registry_host_{}", Uuid::now_v7().simple());
    *host.role.lock().unwrap() = Some(role.clone());
    let actor = operations::UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    let other = operations::UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE ROLE {role} LOGIN PASSWORD 'fixture';GRANT USAGE ON SCHEMA public TO {role};GRANT EXECUTE ON FUNCTION vigilo_evaluator_signer_der(text) TO {role};ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;GRANT SELECT,INSERT,UPDATE ON evaluators TO {role};GRANT SELECT ON evaluator_package_registry, evaluator_package_claims, evaluator_package_releases TO {role}; CREATE POLICY replay_claims ON evaluator_package_claims TO {role} USING (false); CREATE POLICY local_release ON evaluator_package_releases TO {role} USING (tenant_id IS NULL); CREATE POLICY caller ON evaluators TO {role} USING(current_setting('vigilo.actor_id',true)='{}' AND current_setting('vigilo.tenant_id',true)='{}')",actor.actor_id(),actor.tenant_id()))).execute(&pool).await?;
    let mut url = pool
        .connect_options()
        .as_ref()
        .clone()
        .username(&role)
        .password("fixture")
        .to_url_lossy();
    url.set_query(None);
    let mut config = operations::Config::new(url.to_string());
    config.max_connections = 1;
    config.acquire_timeout = Duration::from_secs(2);
    let users = operations::UserClient::new(operations::UserConfig {
        control: config,
        database_role: role.clone(),
        execution_databases: Default::default(),
    })?;
    let service = users
        .evaluators(
            "fixture",
            Options {
                http_tls: Some(Arc::new(vigilo::tls::ClientPolicy::new(
                    vigilo::tls::Minimum::Classical12,
                    None,
                )?)),
                test_authority: Some(host.clone()),
                registry_storage: Some(registry_binding()?),
                ..Default::default()
            },
        )
        .await?;
    *host.allowed.lock().unwrap() = Some((actor, publication.evaluator.id, hash.clone()));
    let client = service.user(actor);
    let result = std::panic::AssertUnwindSafe(async {
        ensure!(
            service.user(other).inspect(&id).await.is_err(),
            "foreign caller read artifact"
        );
        ensure!(
            service
                .user(other)
                .test(&id, input(json!([])), &cancel)
                .await
                .is_err(),
            "foreign caller executed artifact"
        );
        ensure!(
            host.seen.lock().unwrap().is_empty(),
            "unauthorized caller reached host"
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER POLICY caller ON evaluators USING ((current_setting('vigilo.actor_id',true)='{}' AND current_setting('vigilo.tenant_id',true)='{}') OR (current_setting('vigilo.actor_id',true)='{}' AND current_setting('vigilo.tenant_id',true)='{}'))",actor.actor_id(),actor.tenant_id(),other.actor_id(),other.tenant_id()))).execute(&pool).await?;
        let shared=service.user(other).inspect(&id).await?;
        ensure!(shared.id==publication.evaluator.id && shared.content_hash==hash,"shared reference copied or relabelled artifact");
        ensure!(service.user(other).test(&id,input(json!([])),&cancel).await.is_err(),"shared artifact inherited another caller's HTTP grant");
        // Reset observed denied callback before asserting only granted caller work.
        host.seen.lock().unwrap().clear();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER POLICY caller ON evaluators USING (current_setting('vigilo.actor_id',true)='{}' AND current_setting('vigilo.tenant_id',true)='{}')",actor.actor_id(),actor.tenant_id()))).execute(&pool).await?;
        let before=host.seen.lock().unwrap().len();
        corrupt_artifact(&pool,sqlx::query("UPDATE evaluators SET content_hash=$2 WHERE id=$1").bind(publication.evaluator.id).bind("f".repeat(64))).await?;
        ensure!(client.test(&id,input(json!([])),&cancel).await.is_err(),"corrupt stored artifact was executed");
        corrupt_artifact(&pool,sqlx::query("UPDATE evaluators SET content_hash=$2,interface_version='9.0.0' WHERE id=$1").bind(publication.evaluator.id).bind(&hash)).await?;
        ensure!(client.test(&id,input(json!([])),&cancel).await.is_err(),"unsupported ABI was executed");
        ensure!(host.seen.lock().unwrap().len()==before,"unverified artifact reached host authority");
        corrupt_artifact(&pool,sqlx::query("UPDATE evaluators SET interface_version='1.0.0' WHERE id=$1").bind(publication.evaluator.id)).await?;
        let held=client.prepare_package(package.as_slice(),&cancel).await?;
        let official_caller=service.for_namespace("vigilo")?.user(actor);
        ensure!(tokio::time::timeout(Duration::from_millis(20),official_caller.prepare_package(official_package.as_slice(),&cancel)).await.is_err(),"namespace factory lost shared preparation admission");
        ensure!(client.publish(signer.attach(held)?).await?.reused,"scoped replay changed identity");
        ensure!(official_caller.publish(official_signer.attach(official_caller.prepare_package(official_package.as_slice(),&cancel).await?)?).await?.reused,"shared namespace import changed existing artifact");
        let tested = client
            .test(&id, input(json!([{"uri":uri}])), &cancel)
            .await?;
        ensure!(
            tested.output.metadata[0]["status"] == 200,
            "judge response missing: {:?}",
            tested.output.metadata
        );
        ensure!(
            tested.output.metadata[0]["headers"]
                .as_array()
                .unwrap()
                .iter()
                .all(|h| h[0] != "x-secret"),
            "unsafe response header exposed"
        );
        ensure!(
            host.credentials.load(Ordering::SeqCst) == 1,
            "credential lookup count changed"
        );
        host.denied.store(true, Ordering::SeqCst);
        ensure!(
            client.test(&id, input(json!([])), &cancel).await.is_err(),
            "denied authority fell back"
        );
        host.denied.store(false, Ordering::SeqCst);
        let blocked = client
            .test(
                &id,
                input(json!([{"uri":"http://127.0.0.1:1/other"}])),
                &cancel,
            )
            .await?;
        ensure!(
            blocked.output.metadata[0]["error"].is_string(),
            "ungranted destination allowed"
        );
        ensure!(
            host.credentials.load(Ordering::SeqCst) == 1,
            "denied destination resolved credentials"
        );
        client.set_state(&id, State::Disabled, None).await?;
        let calls = host.seen.lock().unwrap().len();
        ensure!(
            client.test(&id, input(json!([])), &cancel).await.is_err(),
            "disabled evaluator tested"
        );
        ensure!(
            host.seen.lock().unwrap().len() == calls,
            "disabled artifact reached host"
        );
        client.set_state(&id, State::Active, None).await?;
        host.pending.store(true, Ordering::SeqCst);
        let token = CancellationToken::new();
        let task = tokio::spawn({
            let c = client.clone();
            let id = id.clone();
            let token = token.clone();
            async move { c.test(&id, input(json!([])), &token).await }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if host.seen.lock().unwrap().len() > calls {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        token.cancel();
        ensure!(
            matches!(task.await?, Err(operations::Error::Cancelled)),
            "pending host request did not cancel"
        );
        host.pending.store(false, Ordering::SeqCst);
        let final_result = client.test(&id, input(json!([])), &cancel).await?;
        ensure!(
            final_result.output.metadata == json!([]),
            "cancelled invocation contaminated later test"
        );
        let requests = host.seen.lock().unwrap();
        let ids: std::collections::BTreeSet<_> =
            requests.iter().map(TestRequest::test_id).collect();
        ensure!(ids.len() == requests.len(), "test IDs reused");
        ensure!(
            requests.iter().all(|r| r.caller() == Some(actor)
                && r.evaluator_id() == publication.evaluator.id
                && r.artifact_digest() == hash),
            "authority identity changed"
        );
        Ok::<_, anyhow::Error>(())
    })
    .catch_unwind()
    .await;
    drop(client);
    drop(service);
    drop(users);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role};DROP ROLE {role}"
    )))
    .execute(&pool)
    .await?;
    if result.as_ref().is_err() || result.as_ref().is_ok_and(|r| r.is_err()) {
        server.abort();
        let _ = server.await;
    } else {
        let received = server.await??;
        ensure!(
            received
                .to_ascii_lowercase()
                .contains("authorization: bearer host-only"),
            "host credential not used"
        );
    }
    match result {
        Ok(r) => r,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

async fn cli_output(pool: &PgPool, args: &[&str]) -> Result<std::process::Output> {
    let out = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_vigilo"))
            .arg("-q")
            .args(args)
            .env(
                "DATABASE_URL",
                pool.connect_options().to_url_lossy().as_str(),
            )
            .kill_on_drop(true)
            .output(),
    )
    .await??;
    Ok(out)
}

async fn cli(pool: &PgPool, args: &[&str]) -> Result<Value> {
    let out = cli_output(pool, args).await?;
    ensure!(
        out.status.success(),
        "CLI failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    if out.stdout.is_empty() {
        Ok(Value::Null)
    } else {
        Ok(serde_json::from_slice(&out.stdout)?)
    }
}
#[sqlx::test(migrations = "./migrations")]
async fn cli_payloads_and_large_search_limits_match_library_metadata(pool: PgPool) -> Result<()> {
    let root = operations::Client::new(operations::Config::new(
        pool.connect_options().to_url_lossy().to_string(),
    ))?
    .with_evaluator_registry(registry_binding()?);
    let client = root.evaluators("fixture", Options::default())?;
    let cancel = CancellationToken::new();
    let package = fixture("http-request", "http_request_fixture.wasm")?;
    let signer = publisher_fixture::Signer::register(&pool, "fixture").await?;
    let published = client
        .publish(signer.attach(client.prepare_package(package.as_slice(), &cancel).await?)?)
        .await?;
    let id = EvaluatorId::parse("fixture/http-request:0.1.0")?;
    let show = cli(&pool, &["evaluator", &id.to_string(), "show"]).await?;
    ensure!(
        show["data"] == serde_json::to_value(&published.evaluator)?,
        "inspection JSON changed"
    );
    let compact = cli_output(&pool, &["evaluator", &id.to_string(), "show", "-f", "toon"]).await?;
    ensure!(
        compact.status.success() && compact.stderr.is_empty(),
        "{compact:?}"
    );
    let text = std::str::from_utf8(&compact.stdout)?;
    for field in ["namespace: fixture", "name: http-request", "version: 0.1.0"] {
        assert!(text.lines().any(|line| line.trim() == field), "{text}");
    }
    let expected = client.test(&id, input(json!([])), &cancel).await?;
    let raw=json!({"run_id":"fixture","execution_id":"fixture","attempt_id":"fixture","case":{"id":"case","task_type":"text","input":{}},"actual":{},"evaluator_config":[]}).to_string();
    let tested = cli(
        &pool,
        &["evaluator", &id.to_string(), "test", "--input", &raw],
    )
    .await?;
    ensure!(
        tested["data"] == serde_json::to_value(expected)?,
        "test JSON changed"
    );
    ensure!(
        cli(
            &pool,
            &[
                "evaluator",
                &id.to_string(),
                "set-state",
                "yanked",
                "--state-reason",
                "withdrawn"
            ]
        )
        .await?
        .is_null(),
        "state command gained a payload"
    );
    ensure!(
        client.inspect(&id).await?.state == State::Yanked,
        "state command skipped shared workflow"
    );
    let address = id.to_string();
    assert!(
        cli(&pool, &["evaluator", &address, "set-state", "removed"])
            .await
            .is_err()
    );
    cli(
        &pool,
        &[
            "evaluator",
            &address,
            "set-state",
            "removed",
            "--state-reason",
            "withdraw",
        ],
    )
    .await?;
    let removed = cli_output(&pool, &["evaluator", &address, "show"]).await?;
    assert_eq!(removed.status.code(), Some(1));
    assert!(removed.stdout.is_empty() && !removed.stderr.is_empty());
    assert!(client.test(&id, input(json!([])), &cancel).await.is_err());
    let replay = signer.attach(client.prepare_package(package.as_slice(), &cancel).await?)?;
    assert!(client.publish(replay).await.is_err());
    cli(
        &pool,
        &["evaluator", &address, "restore", "--reason", "approved"],
    )
    .await?;
    let events = cli(
        &pool,
        &["evaluator", &address, "visibility-history", "--limit", "1"],
    )
    .await?;
    assert_eq!(events["data"][0]["reason"], "approved");
    let cursor = events["meta"]["next_cursor"].as_str().unwrap();
    let previous = cli(
        &pool,
        &[
            "evaluator",
            &address,
            "visibility-history",
            "--cursor",
            cursor,
        ],
    )
    .await?;
    assert_eq!(previous["data"][0]["reason"], "withdraw");
    assert_eq!(client.inspect(&id).await?.id, published.evaluator.id);
    for i in 0..20 {
        sqlx::query("INSERT INTO evaluators(namespace,name,version,content_hash,wasm_size_bytes,interface_name,interface_version,wit_world,abi_contract_hash,abi_adapter,runtime,runtime_version,runtime_fingerprint,metadata) VALUES('bulk',$1,'0.1.0',$2,0,'vigilo:evaluator/evaluator','1.0.0','evaluator-world',$3,'vigilo-evaluator-v1@1','wasmtime','fixture','fixture',jsonb_build_object('large',repeat('x',524288)))")
   .bind(format!("item{i:02}")).bind(format!("{i:064x}")).bind("a".repeat(64)).execute(&pool).await?;
    }
    let search = cli(
        &pool,
        &[
            "evaluator",
            "search",
            "--namespace",
            "bulk",
            "--limit",
            "20",
        ],
    )
    .await?;
    ensure!(
        search["meta"] == json!({"namespace":"bulk","query":null,"limit":20,"count":20}),
        "large search truncated its CLI limit"
    );
    let values = search["data"].as_array().unwrap();
    ensure!(values.len() == 20, "large search lost results");
    let expected_keys: std::collections::BTreeSet<_> = [
        "namespace",
        "name",
        "version",
        "description",
        "tags",
        "metadata",
        "state",
        "state_reason",
    ]
    .into_iter()
    .collect();
    for (i, value) in values.iter().enumerate() {
        ensure!(
            value["name"] == format!("item{i:02}"),
            "search order changed"
        );
        let keys: std::collections::BTreeSet<_> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        ensure!(
            keys == expected_keys,
            "search leaked descriptor-only fields"
        );
    }
    Ok(())
}

// Reproduce damaged storage while leaving the guard enabled for every operation.
async fn corrupt_artifact(
    pool: &PgPool,
    query: sqlx::query::Query<'_, sqlx::Postgres, sqlx::postgres::PgArguments>,
) -> Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query("ALTER TABLE evaluators DISABLE TRIGGER retain_facts")
        .execute(&mut *tx)
        .await?;
    query.execute(&mut *tx).await?;
    sqlx::query("ALTER TABLE evaluators ENABLE TRIGGER retain_facts")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}
