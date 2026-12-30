//! Real PostgreSQL registry identity, bounded discovery and caller fencing.
//! Synthetic drafts test persistence only; compiled/imported Wasm is covered by
//! the named public-consumer tier and ABI fixture tests.
use serde_json::json;
use sqlx::PgPool;

mod registry_keys;
mod registry_pages;

use super::*;
use crate::{
    db::workflows::run_shard_summary::test_support::record_queries,
    models::evaluator::EvaluatorDraft,
    publisher_fixture,
};

fn draft(namespace: &str, name: &str, version: &str, seed: u8) -> EvaluatorDraft {
    EvaluatorDraft {
        namespace: namespace.into(),
        name: name.into(),
        version: version.into(),
        content_hash: format!("{seed:064x}"),
        wasm_bytes: vec![seed],
        interface_name: "vigilo:evaluator/evaluator".into(),
        interface_version: "1.0.0".into(),
        wit_world: "evaluator-world".into(),
        abi_contract_hash: "a".repeat(64),
        abi_adapter: "vigilo-evaluator-v1@1".into(),
        runtime: "wasmtime".into(),
        runtime_version: "fixture".into(),
        runtime_fingerprint: "fixture".into(),
        description: Some("description".into()),
        tags: json!(["test"]),
        metadata: json!({"fixture":true}),
    }
}
async fn publish(
    pool: &PgPool,
    draft: EvaluatorDraft,
) -> anyhow::Result<crate::evaluators::PublishEvaluatorOutcome> {
    let mut c = pool.acquire().await?;
    crate::evaluators::publish_draft_on(&mut c, draft).await
}

async fn signed_release(
    pool: &PgPool,
    namespace: &str,
    version: &str,
    key_id: &str,
    seed: u8,
) -> EvaluatorId {
    // Seed the retained release metadata. The registry service tier verifies
    // signatures and archive bytes before this metadata can become visible.
    let mut metadata = draft(namespace, "score", version, seed);
    let abi = crate::evaluator_abi::current_identity();
    metadata.abi_contract_hash = abi.contract_hash;
    metadata.abi_adapter = abi.adapter;
    let row = crate::db::tables::evaluators::insert_evaluator(pool, &metadata)
        .await
        .unwrap()
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO evaluator_package_claims(attempt_id,published) VALUES($1,true)")
        .bind(row.id)
        .execute(&mut *tx)
        .await
        .unwrap();
    let publication = format!("v1:{}", row.content_hash);
    let evidence = json!({
        "archive": {"blake3": row.content_hash},
        "storage_binding": "b".repeat(64),
        "publication_evidence": {
            "kind": "publisher", "key_id": key_id,
            "payload": "Zml4dHVyZQ==", "signature": "cHJvb2Y="
        }
    });
    sqlx::query("INSERT INTO evaluator_package_releases(namespace,name,version,attempt_id,descriptor,publisher_key_id,publication_id) VALUES($1,'score',$2,$3,$4,$5,$6)")
        .bind(namespace).bind(version).bind(row.id).bind(evidence).bind(key_id).bind(publication)
        .execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    EvaluatorId::parse(&format!("{namespace}/score:{version}")).unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn publisher_compromise_scope_preserves_evidence_and_blocks_reactivation(pool: PgPool) {
    let authority = PublisherTrust::new(pool.clone(), "alpha").unwrap();
    let key = publisher_fixture::Signer::register(&pool, "alpha")
        .await
        .unwrap();
    let replacement = publisher_fixture::Signer::register(&pool, "alpha")
        .await
        .unwrap();
    let grant = authority.register(key.public_pem()).await.unwrap();
    PublisherTrust::new(pool.clone(), "other")
        .unwrap()
        .register_for_owner(key.public_pem(), grant.owner_id)
        .await
        .unwrap();
    let selected = signed_release(&pool, "alpha", "1.0.0", key.key_id(), 1).await;
    let affected = signed_release(&pool, "alpha", "2.0.0", key.key_id(), 2).await;
    let removed = signed_release(&pool, "alpha", "3.0.0", key.key_id(), 3).await;
    let trusted = signed_release(&pool, "alpha", "4.0.0", replacement.key_id(), 4).await;
    let other = signed_release(&pool, "other", "5.0.0", key.key_id(), 5).await;
    let root = crate::operations::Client::new(crate::operations::Config::new(
        sqlx::ConnectOptions::to_url_lossy(pool.connect_options().as_ref()).to_string(),
    ))
    .unwrap();
    let client = root.evaluators("alpha", Options::default()).unwrap();
    client
        .set_state(&removed, State::Removed, Some("Retired".into()))
        .await
        .unwrap();
    let evidence = client
        .publication_evidence(&selected)
        .await
        .unwrap()
        .unwrap();

    for invalid in [
        vec![],
        vec![selected.clone(), trusted.clone()],
        vec![selected.clone(), selected.clone()],
        vec![other.clone()],
        vec![EvaluatorId::parse("alpha/score:9.0.0").unwrap()],
    ] {
        assert!(matches!(
            authority
                .contain_compromise(
                    key.key_id(),
                    CompromiseScope::Versions(&invalid),
                    "incident"
                )
                .await,
            Err(Error::InvalidInput(_))
        ));
    }
    assert!(
        authority
            .contain_compromise(key.key_id(), CompromiseScope::AllVersions, " \n")
            .await
            .is_err()
    );
    assert!(matches!(
        authority
            .contain_compromise(&"0".repeat(64), CompromiseScope::AllVersions, "incident")
            .await,
        Err(Error::InvalidInput(_))
    ));
    let keys = authority.list(None).await.unwrap();
    assert!(keys.keys.iter().all(|entry| entry.revoked_at.is_none()));
    assert_eq!(
        client.inspect(&selected).await.unwrap().state,
        State::Active
    );

    let revoked = authority.revoke(key.key_id()).await.unwrap();
    assert_eq!(
        client.inspect(&selected).await.unwrap().state,
        State::Active
    );
    let result = authority
        .contain_compromise(
            key.key_id(),
            CompromiseScope::Versions(std::slice::from_ref(&selected)),
            "Publisher device compromised",
        )
        .await
        .unwrap();
    assert_eq!(result.key, revoked);
    assert_eq!(result.newly_contained_versions, 1);
    assert_eq!(
        client.inspect(&affected).await.unwrap().state,
        State::Active
    );
    assert!(
        client
            .set_state(&selected, State::Active, None)
            .await
            .is_err()
    );
    client
        .set_state(&selected, State::Disabled, Some("Overwrite".into()))
        .await
        .unwrap();
    assert_eq!(
        client
            .inspect(&selected)
            .await
            .unwrap()
            .state_reason
            .as_deref(),
        Some("Publisher device compromised")
    );
    assert!(sqlx::query("UPDATE evaluators SET publisher_compromised_at=NULL WHERE namespace='alpha' AND version='1.0.0'").execute(&pool).await.is_err());

    let result = authority
        .contain_compromise(key.key_id(), CompromiseScope::AllVersions, "Scope expanded")
        .await
        .unwrap();
    assert_eq!(result.newly_contained_versions, 2);
    let retry = authority
        .contain_compromise(key.key_id(), CompromiseScope::AllVersions, "Retry")
        .await
        .unwrap();
    assert_eq!(retry.newly_contained_versions, 0);
    assert_eq!(
        client
            .inspect(&affected)
            .await
            .unwrap()
            .state_reason
            .as_deref(),
        Some("Scope expanded")
    );
    assert!(client.inspect(&removed).await.is_err());
    assert!(
        client
            .publication_evidence(&removed)
            .await
            .unwrap()
            .is_none()
    );
    client.restore(&removed, "review incident").await.unwrap();
    let restored = client.inspect(&removed).await.unwrap();
    assert_eq!(restored.state, State::Disabled);
    assert_eq!(restored.state_reason.as_deref(), Some("Scope expanded"));
    assert!(
        client
            .set_state(&removed, State::Active, None)
            .await
            .is_err()
    );
    assert!(
        client
            .publication_evidence(&removed)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(client.inspect(&trusted).await.unwrap().state, State::Active);
    assert_eq!(client.inspect(&other).await.unwrap().state, State::Active);
    assert_eq!(
        serde_json::to_value(
            client
                .publication_evidence(&selected)
                .await
                .unwrap()
                .unwrap()
        )
        .unwrap(),
        serde_json::to_value(evidence).unwrap()
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn publisher_compromise_fails_closed_with_filtered_release_visibility(pool: PgPool) {
    let authority = PublisherTrust::new(pool.clone(), "alpha").unwrap();
    let key = publisher_fixture::Signer::register(&pool, "alpha")
        .await
        .unwrap();
    let visible = signed_release(&pool, "alpha", "1.0.0", key.key_id(), 1).await;
    let hidden = signed_release(&pool, "alpha", "2.0.0", key.key_id(), 2).await;
    sqlx::raw_sql(
        "GRANT UPDATE ON evaluators, evaluator_publisher_keys TO pg_read_all_data;
         CREATE POLICY incident_keys ON evaluator_publisher_keys TO pg_read_all_data USING (namespace='alpha');
         CREATE POLICY incident_releases ON evaluator_package_releases FOR SELECT TO pg_read_all_data USING (namespace='alpha' AND version='1.0.0');",
    ).execute(&pool).await.unwrap();
    let limited = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET ROLE pg_read_all_data")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let scoped = PublisherTrust::new(limited.clone(), "alpha").unwrap();
    let incidents = RegistrySigningKeys::new(limited.clone());
    assert!(
        incidents
            .contain_compromise(key.key_id(), "unauthorized")
            .await
            .is_err()
    );
    assert!(
        scoped
            .contain_compromise(key.key_id(), CompromiseScope::AllVersions, "incident")
            .await
            .is_err()
    );
    assert!(
        authority.list(None).await.unwrap().keys[0]
            .revoked_at
            .is_none()
    );
    let selection = [visible.clone(), hidden.clone()];
    assert!(
        scoped
            .contain_compromise(
                key.key_id(),
                CompromiseScope::Versions(&selection),
                "incident"
            )
            .await
            .is_err()
    );
    assert!(
        authority.list(None).await.unwrap().keys[0]
            .revoked_at
            .is_none()
    );
    let result = scoped
        .contain_compromise(
            key.key_id(),
            CompromiseScope::Versions(&[visible]),
            "incident",
        )
        .await
        .unwrap();
    assert_eq!(result.newly_contained_versions, 1);
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT state::text FROM evaluators WHERE namespace='alpha' AND version=$1"
        )
        .bind(hidden.version())
        .fetch_one(&pool)
        .await
        .unwrap(),
        "active"
    );
    let other = publisher_fixture::Signer::register(&pool, "beta")
        .await
        .unwrap();
    let keys = RegistrySigningKeys::new(pool.clone());
    keys.contain_compromise(other.key_id(), "hidden")
        .await
        .unwrap();
    let incident = keys
        .contain_compromise(key.key_id(), "private reason")
        .await
        .unwrap();
    let visible = scoped.list(None).await.unwrap().keys;
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].compromised_at, Some(incident.compromised_at));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM evaluator_signing_key_incidents")
            .fetch_one(&limited)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM evaluator_signing_keys")
            .fetch_one(&limited)
            .await
            .unwrap(),
        1
    );
    // The same login requires an explicit, independent registry privilege.
    sqlx::query(
        "GRANT EXECUTE ON FUNCTION vigilo_contain_signing_key(text,text) TO pg_read_all_data",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        incidents
            .contain_compromise(key.key_id(), "retry")
            .await
            .unwrap(),
        incident
    );
    limited.close().await;
}
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn concurrent_identical_publication_reconciles_without_overwriting(pool: PgPool) {
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE evaluators IN SHARE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let one = pool.clone();
    let two = pool.clone();
    let a = tokio::spawn(async move { publish(&one, draft("vigilo", "race", "1.0.0", 1)).await });
    let b = tokio::spawn(async move { publish(&two, draft("vigilo", "race", "1.0.0", 1)).await });
    let waits=tokio::time::timeout(std::time::Duration::from_secs(5),async{loop{let waiting:i64=sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event='relation' AND query ILIKE '%INSERT INTO evaluators%'").fetch_one(&pool).await.unwrap();if waiting==2 {break;}tokio::time::sleep(std::time::Duration::from_millis(10)).await;}}).await;
    blocker.commit().await.unwrap();
    let results = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        (a.await.unwrap(), b.await.unwrap())
    })
    .await
    .unwrap();
    assert!(
        waits.is_ok(),
        "both publications must reach insertion before releasing barrier"
    );
    assert!(
        results.0.is_ok() && results.1.is_ok(),
        "exact concurrent replay must succeed: {results:?}"
    );
    assert_ne!(
        matches!(
            results.0.unwrap(),
            crate::evaluators::PublishEvaluatorOutcome::Inserted
        ),
        matches!(
            results.1.unwrap(),
            crate::evaluators::PublishEvaluatorOutcome::Inserted
        )
    );
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM evaluators")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);
}
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn metadata_pages_and_immutable_state_preserve_query_budgets(pool: PgPool) {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    // SQLx resolves PostgreSQL enum OIDs/labels once per physical connection.
    // Warm both result and parameter type metadata before counting business SQL.
    crate::db::tables::evaluators::select_evaluator(&pool, "vigilo", "absent", "1.0.0")
        .await
        .unwrap();
    sqlx::query("SELECT $1::evaluator_state")
        .bind(crate::models::evaluator::EvaluatorState::Active)
        .execute(&pool)
        .await
        .unwrap();
    let (invalid, queries) = record_queries(publish(
        &pool,
        draft("vigilo", &"x".repeat(4096), "1.0.0", 9),
    ))
    .await;
    assert!(invalid.is_err());
    assert!(queries.is_empty(), "invalid identity reached data SQL");
    for (name, version, seed) in [("a", "1.0.0", 1), ("a", "2.0.0", 2), ("b", "1.0.0", 3)] {
        let (r, q) = record_queries(publish(&pool, draft("vigilo", name, version, seed))).await;
        r.unwrap();
        assert_eq!(q.len(), 3, "warm publication statements: {q:?}");
    }
    let (r, q) = record_queries(publish(&pool, draft("vigilo", "a", "1.0.0", 1))).await;
    assert!(matches!(
        r.unwrap(),
        crate::evaluators::PublishEvaluatorOutcome::Skipped(_)
    ));
    assert_eq!(q.len(), 1);
    assert!(
        publish(&pool, draft("vigilo", "a", "1.0.0", 4))
            .await
            .is_err()
    );
    assert!(
        publish(&pool, draft("vigilo", "other", "1.0.0", 1))
            .await
            .is_err()
    );
    let user = UserClient::from_fixed_pools(pool.clone(), "primary".into(), Default::default());
    assert!(
        user.evaluators("vigilo", Options::default()).await.is_err(),
        "owner/superuser must not masquerade as hosted registry"
    );
    let mut c = db::Connection::open(&pool, None).await.unwrap();
    let (page, q) = record_queries(db::page(
        &mut c,
        "vigilo",
        None,
        PageLimits::new(2, 8 * 1024 * 1024).unwrap(),
        None,
    ))
    .await;
    let page = page.unwrap();
    assert_eq!(q.len(), 1);
    assert_eq!(
        page.items
            .iter()
            .map(|e| (&*e.name, &*e.version))
            .collect::<Vec<_>>(),
        [("a", "2.0.0"), ("a", "1.0.0")]
    );
    let next = db::page(
        &mut c,
        "vigilo",
        None,
        PageLimits::default(),
        page.next.as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(next.items.len(), 1);
    assert_eq!(next.items[0].name, "b");
    assert!(next.next.is_none());
    assert!(
        db::page(
            &mut c,
            "other",
            None,
            PageLimits::default(),
            page.next.as_ref()
        )
        .await
        .is_err()
    );
    let model = crate::db::tables::evaluators::select_evaluator(&mut *c, "vigilo", "a", "1.0.0")
        .await
        .unwrap()
        .unwrap();
    let expected = serde_json::to_value(Descriptor::from(model)).unwrap();
    let id = EvaluatorId::parse("vigilo/a:1.0.0").unwrap();
    let (actual, q) = record_queries(db::show(&mut c, &id)).await;
    assert_eq!(serde_json::to_value(actual.unwrap()).unwrap(), expected);
    assert_eq!(q.len(), 1);
    assert!(expected.get("wasm_bytes").is_none());
    let (r, q) = record_queries(crate::db::tables::evaluators::update_evaluator_state(
        &mut *c,
        "vigilo",
        "a",
        "1.0.0",
        &crate::models::evaluator::EvaluatorPatch {
            state: State::Yanked.into(),
            state_reason: None,
        },
    ))
    .await;
    assert_eq!(r.unwrap(), 1);
    assert_eq!(q.len(), 1);
    c.finish().await.unwrap();
    let client = operator(&pool, "vigilo");
    client
        .set_state(&id, State::Removed, Some("withdraw".into()))
        .await
        .unwrap();
    let mut c = db::Connection::open(&pool, None).await.unwrap();
    assert_eq!(
        crate::db::tables::evaluators::update_evaluator_state(
            &mut *c,
            "vigilo",
            "a",
            "1.0.0",
            &crate::models::evaluator::EvaluatorPatch {
                state: State::Active.into(),
                state_reason: None
            }
        )
        .await
        .unwrap(),
        0
    );
    c.finish().await.unwrap();
    assert!(matches!(
        publish(&pool, draft("vigilo", "a", "1.0.0", 1))
            .await
            .unwrap(),
        crate::evaluators::PublishEvaluatorOutcome::Skipped(
            crate::models::evaluator::EvaluatorState::Removed
        )
    ));
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn caller_registry_pages_and_mutations_recheck_policy_without_pool_leakage(pool: PgPool) {
    use futures_util::FutureExt;
    let role = format!("registry_{}", Uuid::now_v7().simple());
    let a = UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    let b = UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE ROLE {role} LOGIN PASSWORD 'fixture'; GRANT USAGE ON SCHEMA public TO {role}; ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY; GRANT SELECT,INSERT,UPDATE ON evaluators TO {role}; CREATE POLICY caller ON evaluators TO {role} USING ((namespace='alpha' AND current_setting('vigilo.actor_id',true)='{}' AND current_setting('vigilo.tenant_id',true)='{}') OR (namespace='beta' AND current_setting('vigilo.actor_id',true)='{}' AND current_setting('vigilo.tenant_id',true)='{}'))",a.actor_id(),a.tenant_id(),b.actor_id(),b.tenant_id()))).execute(&pool).await.unwrap();
    let login = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(2))
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .username(&role)
                .password("fixture"),
        )
        .await
        .unwrap();
    let outcome=std::panic::AssertUnwindSafe(async{
  publish(&pool,draft("alpha","score","1.0.0",1)).await.unwrap();publish(&pool,draft("beta","score","1.0.0",1)).await.unwrap();
  let root=UserClient::from_fixed_pools(login.clone(),"primary".into(),Default::default());
  let service=root.evaluators("alpha",Options::default()).await.unwrap();
  let ca=service.user(a);let cb=service.user(b);let id=EvaluatorId::parse("alpha/score:1.0.0").unwrap();
  let (r,q)=record_queries(ca.inspect(&id)).await;r.unwrap();assert_eq!(q.len(),2,"context plus one metadata read: {q:?}");
  assert!(matches!(cb.inspect(&id).await,Err(Error::EvaluatorNotFound(_))));
  let wrong=UserContext::new(a.tenant_id(),b.actor_id()).unwrap();assert!(service.user(wrong).inspect(&id).await.is_err());
  assert!(cb.set_state(&id,State::Removed,Some("out of scope".into())).await.is_err());
  // Ordinary state changes bind the SQL enum, whereas removal uses visibility
  // revisions. Exercise the denied lifecycle path before counting warm queries.
  assert!(cb.set_state(&id,State::Yanked,None).await.is_err());
  let(r,q)=record_queries(ca.set_state(&id,State::Yanked,Some("withdrawn".into()))).await;r.unwrap();assert_eq!(q.len(),2,"context plus warm state update: {q:?}");
  let mut c=db::Connection::open(&login,Some(b)).await.unwrap();
  assert!(crate::evaluators::publish_draft_on(&mut c,draft("alpha","new","1.0.0",9)).await.is_err());drop(c);
  assert_eq!(ca.inspect(&id).await.unwrap().state,State::Yanked);
  let page=ca.search("alpha",None,PageLimits::new(1,8388608).unwrap(),None).await.unwrap();assert_eq!(page.items.len(),1);
  assert!(cb.search("alpha",None,PageLimits::default(),None).await.unwrap().items.is_empty());
  let page=cb.search("beta",None,PageLimits::default(),None).await.unwrap();assert_eq!(page.items.len(),1);
  ca.set_state(&id,State::Removed,Some("withdraw".into())).await.unwrap();
  assert!(ca.visibility_history(&id,1,None).await.is_err());
  assert!(cb.restore(&id,"wrong tenant").await.is_err());
  sqlx::raw_sql(sqlx::AssertSqlSafe(format!("GRANT SELECT ON evaluator_visibility_events TO {role};
    CREATE POLICY read_own ON evaluator_visibility_events FOR SELECT TO {role} USING(tenant_id=current_setting('vigilo.tenant_id',true)::uuid)"))).execute(&pool).await.unwrap();
  ca.restore(&id,"approved").await.unwrap();
  let history=ca.visibility_history(&id,1,None).await.unwrap();
  assert_eq!(history.items[0].actor_id,Some(a.actor_id()));
  assert_eq!(history.items[0].tenant_id,Some(a.tenant_id()));
  assert!(cb.visibility_history(&id,1,None).await.unwrap().items.is_empty());
  assert!(cb.visibility_history(&id,1,history.next.as_deref()).await.is_err());
  assert_eq!(ca.inspect(&id).await.unwrap().state,State::Yanked);
  sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP POLICY caller ON evaluators; CREATE POLICY caller ON evaluators TO {role} USING(false)"))).execute(&pool).await.unwrap();
  assert!(ca.visibility_history(&id,1,history.next.as_deref()).await.unwrap().items.is_empty());
  assert!(ca.inspect(&id).await.is_err());assert!(ca.set_state(&id,State::Active,None).await.is_err());
  let actor:Option<String>=sqlx::query_scalar("SELECT current_setting('vigilo.actor_id',true)").fetch_one(&login).await.unwrap();assert!(actor.is_none_or(|s|s.is_empty()));
  sqlx::raw_sql("ALTER TABLE evaluators DISABLE ROW LEVEL SECURITY").execute(&pool).await.unwrap();
  assert!(root.evaluators("alpha",Options::default()).await.is_err());
 }).catch_unwind().await;
    login.close().await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role};DROP ROLE {role}"
    )))
    .execute(&pool)
    .await
    .unwrap();
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn discovery_charges_bytes_and_rejects_oversized_descriptors(pool: PgPool) {
    for i in 0..4 {
        let mut d = draft("vigilo", &format!("entry{i}"), "1.0.0", i);
        d.description = Some("x".repeat(100_000));
        publish(&pool, d).await.unwrap();
    }
    let mut c = db::Connection::open(&pool, None).await.unwrap();
    let mut cursor = None;
    let mut seen = Vec::new();
    loop {
        let page = db::page(
            &mut c,
            "vigilo",
            None,
            PageLimits::new(20, 200_000).unwrap(),
            cursor.as_ref(),
        )
        .await
        .unwrap();
        assert!(serde_json::to_vec(&page.items).unwrap().len() <= 200_000);
        seen.extend(page.items.into_iter().map(|e| e.name));
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen, ["entry0", "entry1", "entry2", "entry3"]);
    sqlx::query("UPDATE evaluators SET metadata=jsonb_build_object('x',repeat('x',8388609)) WHERE name='entry0'").execute(&mut *c).await.unwrap();
    assert!(
        db::show(&mut c, &EvaluatorId::parse("vigilo/entry0:1.0.0").unwrap())
            .await
            .is_err()
    );
    assert!(
        db::page(&mut c, "vigilo", None, PageLimits::default(), None)
            .await
            .is_err()
    );
    c.finish().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn hidden_version_is_absent_from_lookup_and_search(pool: PgPool) {
    publish(&pool, draft("alpha", "score", "1.0.0", 1))
        .await
        .unwrap();
    let client = operator(&pool, "alpha");
    let id = EvaluatorId::parse("alpha/score:1.0.0").unwrap();
    client
        .set_state(&id, State::Removed, Some("withdraw publication".into()))
        .await
        .unwrap();
    let hidden = matches!(client.inspect(&id).await, Err(Error::EvaluatorNotFound(_)));
    let listed = client
        .search("alpha", None, PageLimits::default(), None)
        .await
        .unwrap()
        .items
        .len();
    assert!(
        hidden && listed == 0,
        "hidden lookup rejected={hidden}, listed={listed}"
    );
}

fn operator(pool: &PgPool, namespace: &str) -> EvaluatorClient {
    let root = crate::operations::Client::new(crate::operations::Config::new(
        sqlx::ConnectOptions::to_url_lossy(pool.connect_options().as_ref()).to_string(),
    ))
    .unwrap();
    root.evaluators(namespace, Options::default()).unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn visibility_preserves_identity_state_and_order_under_concurrent_requests(pool: PgPool) {
    for n in 1..=3 {
        publish(&pool, draft("alpha", "score", &format!("{n}.0.0"), n))
            .await
            .unwrap();
    }
    let client = operator(&pool, "alpha");
    let id = EvaluatorId::parse("alpha/score:2.0.0").unwrap();
    let other = EvaluatorId::parse("alpha/score:1.0.0").unwrap();
    let before = client.inspect(&id).await.unwrap();
    let limits = PageLimits::new(1, 8388608).unwrap();
    let first = client.search("alpha", None, limits, None).await.unwrap();
    assert_eq!(first.items[0].version, "3.0.0");
    assert!(client.restore(&id, "visible").await.is_err());
    for reason in [None, Some("  ".into()), Some("x".repeat(4097))] {
        assert!(client.set_state(&id, State::Removed, reason).await.is_err());
    }
    assert!(
        operator(&pool, "beta")
            .set_state(&id, State::Removed, Some("wrong".into()))
            .await
            .is_err()
    );
    assert!(
        sqlx::query("UPDATE evaluators SET state='removed'")
            .execute(&pool)
            .await
            .is_err()
    );
    client
        .set_state(&id, State::Deprecated, Some("new version".into()))
        .await
        .unwrap();
    let hide = || client.set_state(&id, State::Removed, Some("x".repeat(4096)));
    let (a, b) = tokio::join!(hide(), hide());
    assert_ne!(a.is_ok(), b.is_ok());
    let next = client
        .search("alpha", None, limits, first.next.as_ref())
        .await
        .unwrap();
    assert_eq!(next.items[0].version, "1.0.0");
    assert!(next.next.is_none());
    assert!(client.set_state(&id, State::Active, None).await.is_err());
    assert!(
        sqlx::query("UPDATE evaluators SET state='active' WHERE state='removed'")
            .execute(&pool)
            .await
            .is_err()
    );
    assert!(client.restore(&id, " ").await.is_err());
    let (a, b) = tokio::join!(
        client.restore(&id, "approved"),
        client.restore(&id, "approved")
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let after = client.inspect(&id).await.unwrap();
    assert_eq!(
        (after.id, after.content_hash),
        (before.id, before.content_hash)
    );
    assert_eq!(after.state, State::Deprecated);
    assert_eq!(after.state_reason.as_deref(), Some("new version"));
    let page = client.visibility_history(&id, 1, None).await.unwrap();
    let event = &page.items[0];
    assert_eq!(event.revision, 2);
    assert_eq!(event.previous_state, State::Removed);
    assert_eq!(event.resulting_state, State::Deprecated);
    assert_eq!(event.reason, "approved");
    assert!(!event.database_user.is_empty());
    assert_eq!(event.actor_id, None);
    let cursor = page.next.unwrap();
    let older = client
        .visibility_history(&id, 1, Some(&cursor))
        .await
        .unwrap();
    assert_eq!(older.items[0].revision, 1);
    assert_eq!(older.items[0].reason.len(), 4096);
    assert!(older.next.is_none());
    assert!(
        client
            .visibility_history(&other, 1, Some(&cursor))
            .await
            .is_err()
    );
    assert!(client.visibility_history(&id, 0, None).await.is_err());
    assert!(client.visibility_history(&id, 101, None).await.is_err());
    assert!(
        client
            .visibility_history(&id, 1, Some("bad"))
            .await
            .is_err()
    );
    for statement in [
        "DELETE FROM evaluator_visibility_events",
        "UPDATE evaluator_visibility_events SET reason='changed'",
        "TRUNCATE evaluator_visibility_events",
    ] {
        assert!(sqlx::query(statement).execute(&pool).await.is_err());
    }
}

/// A second namespace needs explicit common-owner authorization even when
/// the operator can administer both namespaces and possesses the same PEM.
#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn exclusive_publisher_keys_cannot_be_reassigned(pool: PgPool) -> anyhow::Result<()> {
    let alpha = PublisherTrust::new(pool.clone(), "alpha")?;
    let beta = PublisherTrust::new(pool.clone(), "beta")?;
    let mut accepted = vec![];
    for (index, phase) in [(1, "active"), (2, "retired"), (3, "compromised")] {
        let signer = publisher_fixture::Signer::register(&pool, "alpha").await?;
        let id = signed_release(
            &pool,
            "alpha",
            &format!("1.0.{index}"),
            signer.key_id(),
            index,
        )
        .await;
        let client = operator(&pool, "alpha");
        let original = serde_json::to_value(client.publication_evidence(&id).await?.unwrap())?;
        if phase == "retired" {
            alpha.revoke(signer.key_id()).await?;
        } else if phase == "compromised" {
            alpha
                .contain_compromise(signer.key_id(), CompromiseScope::AllVersions, "fixture")
                .await?;
        }
        match beta.register(signer.public_pem()).await {
            Ok(_) => accepted.push(phase),
            Err(Error::Conflict(_)) => (),
            Err(e) => return Err(e.into()),
        }
        assert_eq!(
            serde_json::to_value(client.publication_evidence(&id).await?)?,
            original
        );
    }
    anyhow::ensure!(
        accepted.is_empty(),
        "implicit cross-namespace key grants succeeded: {accepted:?}"
    );
    assert!(beta.list(None).await?.keys.is_empty());
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn publisher_ownership_has_one_first_claim(pool: PgPool) -> anyhow::Result<()> {
    let alpha = PublisherTrust::new(pool.clone(), "alpha")?;
    let beta = PublisherTrust::new(pool.clone(), "beta")?;
    let key = publisher_fixture::Signer::generate("alpha")?;
    let start = tokio::sync::Barrier::new(2);
    let register = async |authority: &PublisherTrust| {
        start.wait().await;
        authority.register(key.public_pem()).await
    };
    let (a, b) = tokio::join!(register(&alpha), register(&beta));
    let (owner, other, grant) = match (a, b) {
        (Ok(grant), Err(Error::Conflict(_))) => (&alpha, &beta, grant),
        (Err(Error::Conflict(_)), Ok(grant)) => (&beta, &alpha, grant),
        (Ok(_), Ok(_)) => anyhow::bail!("two namespaces claimed one exclusive key"),
        (a, b) => anyhow::bail!("unexpected registration outcomes {a:?} {b:?}"),
    };
    assert_eq!(owner.register(key.public_pem()).await?, grant);
    assert!(other.list(None).await?.keys.is_empty());
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn publisher_ownership_survives_retirement_and_rejects_transfer(
    pool: PgPool,
) -> anyhow::Result<()> {
    let alpha = PublisherTrust::new(pool.clone(), "alpha")?;
    let beta = PublisherTrust::new(pool.clone(), "beta")?;
    let first = publisher_fixture::Signer::generate("alpha")?;
    let owner = alpha.register(first.public_pem()).await?.owner_id;
    let second = publisher_fixture::Signer::generate("beta")?;
    let unrelated = beta.register(second.public_pem()).await?.owner_id;
    assert_ne!(owner, unrelated);
    signed_release(&pool, "alpha", "1.0.0", first.key_id(), 1).await;
    signed_release(&pool, "beta", "1.0.0", second.key_id(), 2).await;
    assert!(matches!(
        beta.register_for_owner(first.public_pem(), unrelated).await,
        Err(Error::Conflict(_))
    ));
    alpha.revoke(first.key_id()).await?;
    for requested in [owner, unrelated] {
        assert!(matches!(
            beta.register_for_owner(first.public_pem(), requested).await,
            Err(Error::Conflict(_))
        ));
    }
    let new = publisher_fixture::Signer::generate("alpha")?;
    let rotated = alpha.register_for_owner(new.public_pem(), owner).await?;
    assert_eq!(rotated.owner_id, owner);
    signed_release(&pool, "alpha", "2.0.0", new.key_id(), 3).await;
    for statement in [
        "UPDATE evaluator_publisher_signers SET owner_id=gen_random_uuid()",
        "UPDATE evaluator_publisher_signers SET public_key_der='x'",
        "DELETE FROM evaluator_publisher_signers",
        "UPDATE evaluator_publisher_keys SET owner_id=gen_random_uuid()",
        "UPDATE evaluator_publisher_keys SET revoked_at=NULL",
        "UPDATE evaluator_publisher_versions SET publication_id='changed'",
        "DELETE FROM evaluator_publisher_versions",
        "TRUNCATE evaluator_publisher_versions",
        "UPDATE evaluator_package_releases SET publication_id='v1:'||repeat('0',64)",
    ] {
        let err = sqlx::query(statement).execute(&pool).await.unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().code().as_deref(),
            Some("42501"),
            "{statement}"
        );
    }
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM evaluator_publisher_versions WHERE owner_id=$1")
            .bind(owner)
            .fetch_one(&pool)
            .await?;
    assert_eq!(count, 2);
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn registry_compromise_blocks_shared_grants(pool: PgPool) -> anyhow::Result<()> {
    let alpha = PublisherTrust::new(pool.clone(), "alpha")?;
    let beta = PublisherTrust::new(pool.clone(), "beta")?;
    let gamma = PublisherTrust::new(pool.clone(), "gamma")?;
    let signer = publisher_fixture::Signer::generate("alpha")?;
    let owner = alpha.register(signer.public_pem()).await?.owner_id;
    beta.register_for_owner(signer.public_pem(), owner).await?;
    signed_release(&pool, "beta", "1.0.0", signer.key_id(), 1).await;
    alpha
        .contain_compromise(signer.key_id(), CompromiseScope::AllVersions, "incident")
        .await?;
    // Scoped containment alone leaves the alias authorized.
    assert!(beta.list(None).await?.keys[0].revoked_at.is_none());
    let key = signer.key_id();
    let keys = RegistrySigningKeys::new(pool.clone());
    for reason in ["", "   ", "a\0b", &"é".repeat(32769)] {
        assert!(matches!(
            keys.contain_compromise(key, reason).await,
            Err(Error::InvalidInput(_))
        ));
    }
    for invalid in ["invalid", &"a".repeat(64)] {
        assert!(matches!(
            keys.contain_compromise(invalid, "incident").await,
            Err(Error::InvalidInput(_))
        ));
    }
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT * FROM vigilo_contain_signing_key($1,'rolled back')")
        .bind(key)
        .execute(&mut *tx)
        .await?;
    tx.rollback().await?;
    let available: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT vigilo_lock_evaluator_publisher_key('beta',$1)")
            .bind(key)
            .fetch_one(&pool)
            .await?;
    assert!(available.is_some());
    let (a, b) = tokio::join!(
        keys.contain_compromise(key, "incident A"),
        keys.contain_compromise(key, "incident B")
    );
    let original = a?;
    assert_eq!(original, b?);
    assert!(matches!(
        original.reason.as_str(),
        "incident A" | "incident B"
    ));
    assert_eq!(original, keys.contain_compromise(key, "retry").await?);
    assert_eq!(
        original.recorded_by,
        sqlx::query_scalar::<_, String>("SELECT session_user::text")
            .fetch_one(&pool)
            .await?
    );
    for grant in [alpha.list(None).await?, beta.list(None).await?] {
        assert_eq!(grant.keys[0].compromised_at, Some(original.compromised_at));
    }
    assert!(beta.list(None).await?.keys[0].revoked_at.is_none());
    assert!(matches!(
        beta.register(signer.public_pem()).await,
        Err(Error::Conflict(_))
    ));
    for statement in [
        "DELETE FROM evaluator_signing_key_incidents",
        "UPDATE evaluator_signing_key_incidents SET reason='changed'",
        "TRUNCATE evaluator_signing_key_incidents",
        "UPDATE evaluator_signing_keys SET compromised_at=NULL",
        "DELETE FROM evaluator_signing_keys",
    ] {
        assert!(
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .execute(&pool)
                .await
                .is_err()
        );
    }
    let replacement = publisher_fixture::Signer::generate("beta")?;
    beta.register_for_owner(replacement.public_pem(), owner)
        .await?;
    signed_release(&pool, "beta", "2.0.0", replacement.key_id(), 2).await;
    let (old,new):(uuid::Uuid,uuid::Uuid)=sqlx::query_as("SELECT a.id,b.id FROM evaluators a,evaluators b WHERE a.version='1.0.0' AND b.version='2.0.0'").fetch_one(&pool).await?;
    sqlx::query("SELECT vigilo_lock_case_sources($1)")
        .bind([new])
        .execute(&pool)
        .await?;
    let err = sqlx::query("SELECT vigilo_lock_case_sources($1)")
        .bind([new, old])
        .execute(&pool)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("signing key compromised"));
    let denied = sqlx::query(
        "INSERT INTO evaluator_publisher_keys(namespace,key_id,owner_id) VALUES('gamma',$1,$2)",
    )
    .bind(key)
    .bind(owner)
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(
        denied.as_database_error().unwrap().code().as_deref(),
        Some("VGP02")
    );
    let denied = sqlx::query(
        "INSERT INTO evaluator_package_releases
               (namespace,name,version,attempt_id,tenant_id,publication_id,descriptor,
                publisher_key_id,official_manifest_digest,suite,official_signer_id)
         SELECT namespace,name,version,attempt_id,tenant_id,publication_id,descriptor,
                publisher_key_id,official_manifest_digest,suite,official_signer_id
           FROM evaluator_package_releases WHERE attempt_id=$1 ON CONFLICT DO NOTHING",
    )
    .bind(old)
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(
        denied.as_database_error().unwrap().code().as_deref(),
        Some("VGP02")
    );
    let allowed: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT vigilo_lock_evaluator_publisher_key('beta',$1)")
            .bind(signer.key_id())
            .fetch_one(&pool)
            .await?;
    let grant = gamma.register_for_owner(signer.public_pem(), owner).await;
    assert_eq!(
        (allowed.is_some(), grant.is_ok()),
        (false, false),
        "shared publication and new grant after incident"
    );
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn registry_compromise_serializes_grants_and_publication(pool: PgPool) -> anyhow::Result<()> {
    let alpha = PublisherTrust::new(pool.clone(), "alpha")?;
    for commit in [false, true] {
        let signer = publisher_fixture::Signer::generate("alpha")?;
        let grant = alpha.register(signer.public_pem()).await?;
        let mut tx = pool.begin().await?;
        let pid: i32 = sqlx::query_scalar(
            "SELECT pg_backend_pid() FROM vigilo_contain_signing_key($1,'incident')",
        )
        .bind(&grant.key_id)
        .fetch_one(&mut *tx)
        .await?;
        let beta = PublisherTrust::new(pool.clone(), "beta")?;
        let mut register = Box::pin(beta.register_for_owner(signer.public_pem(), grant.owner_id));
        let mut publish = Box::pin(
            sqlx::query_scalar::<_, Option<Vec<u8>>>(
                "SELECT vigilo_lock_evaluator_publisher_key('alpha',$1)",
            )
            .bind(&grant.key_id)
            .fetch_one(&pool),
        );
        let waiting = async {
            loop {
                let count:i64=sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid))").bind(pid).fetch_one(&pool).await.unwrap();
                if count == 2 {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            result=&mut register=>panic!("grant skipped key lock: {result:?}"),
            result=&mut publish=>panic!("publication skipped key lock: {result:?}"),
            result=tokio::time::timeout(std::time::Duration::from_secs(10),waiting)=>result.expect("both wait for the fingerprint"),
        }
        if commit {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
        }
        assert_eq!(publish.await?.is_none(), commit);
        if commit {
            assert!(matches!(register.await, Err(Error::Conflict(_))));
        } else {
            register.await?;
        }
    }
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn selector_requires_independent_release_protection_and_rechecks_visibility(
    pool: PgPool,
) -> anyhow::Result<()> {
    let key = publisher_fixture::Signer::register(&pool, "alpha").await?;
    let id = signed_release(&pool, "alpha", "1.0.0", key.key_id(), 1).await;
    let pin: String = sqlx::query_scalar("SELECT publication_id FROM evaluator_package_releases")
        .fetch_one(&pool)
        .await?;
    let selectors = [
        EvaluatorSelector::parse(&format!("hint/score:1.0.0@{pin}"))?,
        EvaluatorSelector::parse(&id.to_string())?,
    ];
    sqlx::raw_sql(
        "ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;
        CREATE POLICY readable ON evaluators FOR SELECT TO pg_read_all_data USING (true);
        ALTER TABLE evaluator_package_releases DISABLE ROW LEVEL SECURITY;",
    )
    .execute(&pool)
    .await?;
    let limited = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET ROLE pg_read_all_data")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await?;
    let root = UserClient::from_fixed_pools(limited, "primary".into(), Default::default());
    let service = root.evaluators("alpha", Options::default()).await?;
    let caller = UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    let client = service.user(caller);
    assert!(client.resolve_selectors(&selectors).await.is_err());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE evaluator_package_releases ENABLE ROW LEVEL SECURITY;
         CREATE POLICY visible_release ON evaluator_package_releases FOR SELECT TO pg_read_all_data
         USING (current_setting('vigilo.actor_id',true)='{}')",
        caller.actor_id()
    )))
    .execute(&pool)
    .await?;
    assert_eq!(
        client.resolve_selectors(&selectors).await?,
        [id.clone(), id]
    );
    let other = service.user(UserContext::new(caller.tenant_id(), Uuid::now_v7()).unwrap());
    assert!(other.resolve_selectors(&selectors).await.is_err());
    let (result, queries) = record_queries(client.resolve_selectors(&selectors)).await;
    assert_eq!(result?.len(), 2);
    assert_eq!(queries.len(), 2, "context plus one scoped batch");

    let mut source: serde_json::Value =
        serde_yaml::from_str(crate::contracts::run::PROFILE_FIXTURE)?;
    let bindings = source["case_groups"][0]["evaluators"]
        .as_array_mut()
        .unwrap();
    bindings[0]["ref"] = "alpha/score:1.0.0".into();
    let mut alias = bindings[0].clone();
    alias["id"] = "alias".into();
    alias["ref"] = selectors[0].to_string().into();
    bindings.push(alias);
    let bytes = serde_json::to_vec(&source)?;
    assert!(other.lock_profile(&bytes).await.is_err());
    let (result, queries) = record_queries(client.lock_profile(&bytes)).await;
    source["case_groups"][0]["evaluators"][0]["ref"] = format!("alpha/score:1.0.0@{pin}").into();
    assert_eq!(result?, source);
    assert_eq!(
        queries.len(),
        3,
        "context plus one release and one policy batch"
    );
    assert!(
        other
            .lock_profile(&serde_json::to_vec(&source)?)
            .await
            .is_err()
    );
    Ok(())
}
