//! Real PostgreSQL projection, paging, privilege and query-budget contracts.
#[path = "response_postgres_tests.rs"]
mod response_reads;

use sqlx::{
    ConnectOptions,
    PgPool,
};
use uuid::Uuid;

use super::*;
use crate::{
    db::workflows::run_shard_summary::test_support::record_queries,
    operations::{
        Config,
        UserConfig,
        UserContext,
    },
};

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn trusted_policy_helpers_preserve_private_authority_and_page_query_budget(pool: PgPool) {
    let (tenant, run, _) = fixture(&pool).await;
    let actor = Uuid::now_v7();
    let original_owner: String = sqlx::query_scalar("SELECT quote_ident(current_user)")
        .fetch_one(&pool)
        .await
        .unwrap();
    let context = UserContext::new(tenant, actor).unwrap();
    let (mut config, role) = restricted(&pool, false).await;
    config.control.acquire_timeout = std::time::Duration::from_secs(2);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(r#"
CREATE SCHEMA access;
CREATE TABLE access.permissions(actor_id uuid NOT NULL,run_id uuid NOT NULL,PRIMARY KEY(actor_id,run_id));
INSERT INTO access.permissions VALUES('{actor}','{run}');
CREATE FUNCTION access.can_read_run(uuid) RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER
SET search_path=pg_catalog,pg_temp AS 'SELECT EXISTS(SELECT 1 FROM access.permissions WHERE actor_id=NULLIF(current_setting(''vigilo.actor_id'',true),'''')::uuid AND run_id=$1)';
REVOKE ALL ON FUNCTION access.can_read_run(uuid) FROM PUBLIC;
GRANT USAGE ON SCHEMA access TO {role};
GRANT EXECUTE ON FUNCTION access.can_read_run(uuid) TO {role};
ALTER POLICY {role} ON runs USING(tenant_id=NULLIF(current_setting('vigilo.tenant_id',true),'')::uuid AND access.can_read_run(id));
ALTER POLICY {role} ON executions USING(tenant_id=NULLIF(current_setting('vigilo.tenant_id',true),'')::uuid AND access.can_read_run(run_id));
"#))).execute(&pool).await.unwrap();
    let direct = PgPool::connect(&config.control.database_url).await.unwrap();
    assert!(
        sqlx::query("SELECT * FROM access.permissions")
            .execute(&direct)
            .await
            .is_err()
    );
    let default_reader = ExportClient::new(config.clone()).unwrap();
    assert!(
        default_reader
            .page(
                context,
                run,
                ExportCollection::Executions,
                ExportLimits::default(),
                None
            )
            .await
            .is_err()
    );
    default_reader.close().await;
    let functions = std::collections::BTreeMap::from([(
        "primary".to_string(),
        vec!["access.can_read_run(uuid)".to_string()],
    )]);
    let reader =
        ExportClient::with_trusted_policy_functions(config.clone(), functions.clone()).unwrap();
    let (first, cold_queries) = record_queries(reader.page(
        context,
        run,
        ExportCollection::Executions,
        ExportLimits::new(1, 4096).unwrap(),
        None,
    ))
    .await;
    let first = first.expect("explicitly trusted policy helper must permit the protected read");
    assert_eq!(
        cold_queries.len(),
        7,
        "helper validation shares the existing cold guard submission"
    );
    assert_eq!(first.records.len(), 1);
    let (next, queries) = record_queries(reader.page(
        context,
        run,
        ExportCollection::Executions,
        ExportLimits::new(1, 4096).unwrap(),
        first.next.as_ref(),
    ))
    .await;
    assert_eq!(next.unwrap().records.len(), 1);
    assert_eq!(
        queries.len(),
        4,
        "trusted policy functions add no warm page submissions"
    );
    let (mut sensitive_config, sensitive_role) = restricted(&pool, true).await;
    sensitive_config.control.acquire_timeout = std::time::Duration::from_secs(2);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("GRANT USAGE ON SCHEMA access TO {sensitive_role}; GRANT EXECUTE ON FUNCTION access.can_read_run(uuid) TO {sensitive_role}; ALTER POLICY {sensitive_role} ON runs USING(tenant_id=NULLIF(current_setting('vigilo.tenant_id',true),'')::uuid AND access.can_read_run(id)); ALTER POLICY {sensitive_role} ON executions USING(tenant_id=NULLIF(current_setting('vigilo.tenant_id',true),'')::uuid AND access.can_read_run(run_id))"))).execute(&pool).await.unwrap();
    let sensitive =
        SensitiveExportClient::with_trusted_policy_functions(sensitive_config, functions).unwrap();
    let content = sensitive
        .content_page(
            context,
            run,
            ExportCollection::ExecutionContent,
            ExportLimits::default(),
            None,
        )
        .await
        .unwrap();
    assert!(
        serde_json::to_string(&content)
            .unwrap()
            .contains("PRIVATE-CANARY")
    );
    let (combined, queries) = record_queries(async {
        reader
            .page(
                context,
                run,
                ExportCollection::Executions,
                ExportLimits::default(),
                None,
            )
            .await?;
        sensitive
            .content_page(
                context,
                run,
                ExportCollection::ExecutionContent,
                ExportLimits::default(),
                None,
            )
            .await
    })
    .await;
    assert_eq!(combined.unwrap().records.len(), 3);
    assert_eq!(queries.len(), 8);
    let mut connection = direct.acquire().await.unwrap();
    let trusted = vec!["access.can_read_run(uuid)".to_string()];
    for invalid in [
        "can_read_run(uuid)",
        "access.missing(uuid)",
        "access.can_read_run(text)",
    ] {
        let mut list = trusted.clone();
        list.push(invalid.into());
        assert!(
            reader::permissions(&mut connection, Domain::Metadata, &list)
                .await
                .is_err(),
            "must reject {invalid}"
        );
    }
    for (return_type, volatility, path, body, security) in [
        (
            "text",
            "STABLE",
            "SET search_path=pg_catalog,pg_temp",
            "'hidden'::text",
            "SECURITY DEFINER",
        ),
        (
            "boolean",
            "VOLATILE",
            "SET search_path=pg_catalog,pg_temp",
            "true",
            "SECURITY DEFINER",
        ),
        (
            "boolean",
            "IMMUTABLE",
            "SET search_path=pg_catalog,pg_temp",
            "true",
            "SECURITY DEFINER",
        ),
        ("boolean", "STABLE", "", "true", "SECURITY DEFINER"),
        (
            "boolean",
            "STABLE",
            "SET search_path=public,pg_catalog,pg_temp",
            "true",
            "SECURITY DEFINER",
        ),
        (
            "SETOF boolean",
            "STABLE",
            "SET search_path=pg_catalog,pg_temp",
            "true",
            "SECURITY DEFINER",
        ),
        (
            "boolean",
            "STABLE",
            "SET search_path=pg_catalog,pg_temp",
            "true",
            "SECURITY INVOKER",
        ),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE FUNCTION access.unsuitable(uuid) RETURNS {return_type} LANGUAGE sql {volatility} {security} {path} AS $$ SELECT {body} $$; REVOKE ALL ON FUNCTION access.unsuitable(uuid) FROM PUBLIC; GRANT EXECUTE ON FUNCTION access.unsuitable(uuid) TO {role}"))).execute(&pool).await.unwrap();
        let list = vec![trusted[0].clone(), "access.unsuitable(uuid)".into()];
        assert!(
            reader::permissions(&mut connection, Domain::Metadata, &list)
                .await
                .is_err()
        );
        sqlx::query("DROP FUNCTION access.unsuitable(uuid)")
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE FUNCTION access.can_read_run(text) RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$ SELECT false $$; REVOKE ALL ON FUNCTION access.can_read_run(text) FROM PUBLIC; GRANT EXECUTE ON FUNCTION access.can_read_run(text) TO {role}"))).execute(&pool).await.unwrap();
    assert!(
        reader::permissions(&mut connection, Domain::Metadata, &trusted)
            .await
            .is_err(),
        "an unlisted overload must remain denied"
    );
    let switch_role = format!("policy_switch_{}", Uuid::now_v7().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE ROLE {switch_role}; REVOKE EXECUTE ON FUNCTION access.can_read_run(text) FROM {role}; GRANT EXECUTE ON FUNCTION access.can_read_run(text) TO {switch_role}; GRANT {switch_role} TO {role} WITH INHERIT false"))).execute(&pool).await.unwrap();
    assert!(
        reader::permissions(&mut connection, Domain::Metadata, &trusted)
            .await
            .is_err(),
        "trust must not hide an unlisted function reachable through SET ROLE"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "REVOKE {switch_role} FROM {role}; DROP OWNED BY {switch_role}; DROP ROLE {switch_role}"
    )))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("DROP FUNCTION access.can_read_run(text)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("REVOKE EXECUTE ON FUNCTION access.can_read_run(uuid) FROM PUBLIC")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "REVOKE EXECUTE ON FUNCTION access.can_read_run(uuid) FROM {role}"
    )))
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        reader::permissions(&mut connection, Domain::Metadata, &trusted)
            .await
            .is_err(),
        "trust must not grant execution rights"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("GRANT EXECUTE ON FUNCTION access.can_read_run(uuid) TO {role}; GRANT CREATE ON SCHEMA access TO {role}"))).execute(&pool).await.unwrap();
    assert!(
        reader::permissions(&mut connection, Domain::Metadata, &trusted)
            .await
            .is_err(),
        "reader must not alter the helper namespace"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("REVOKE CREATE ON SCHEMA access FROM {role}; ALTER SCHEMA access OWNER TO {role}; REVOKE CREATE ON SCHEMA access FROM {role}"))).execute(&pool).await.unwrap();
    let can_create: bool = sqlx::query_scalar("SELECT has_schema_privilege('access','CREATE')")
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert!(
        !can_create,
        "fixture must separate namespace ownership from its CREATE grant"
    );
    assert!(
        reader::permissions(&mut connection, Domain::Metadata, &trusted)
            .await
            .is_err(),
        "schema ownership must not bypass the trusted-code boundary after CREATE is revoked"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER SCHEMA access OWNER TO {original_owner}; GRANT USAGE ON SCHEMA access TO {role}; ALTER FUNCTION access.can_read_run(uuid) OWNER TO {role}"))).execute(&pool).await.unwrap();
    assert!(
        reader::permissions(&mut connection, Domain::Metadata, &trusted)
            .await
            .is_err(),
        "reader must not replace trusted code"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER FUNCTION access.can_read_run(uuid) OWNER TO {original_owner}; GRANT EXECUTE ON FUNCTION access.can_read_run(uuid) TO {role}"))).execute(&pool).await.unwrap();
    assert!(
        reader::permissions(&mut connection, Domain::Metadata, &trusted)
            .await
            .is_ok()
    );
    drop(connection);
    let other = UserContext::new(tenant, Uuid::now_v7()).unwrap();
    assert!(matches!(
        reader
            .page(
                other,
                run,
                ExportCollection::Executions,
                ExportLimits::default(),
                None
            )
            .await,
        Err(Error::NotFound(_))
    ));
    sqlx::query("DELETE FROM access.permissions WHERE actor_id=$1")
        .bind(actor)
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        reader
            .page(
                context,
                run,
                ExportCollection::Executions,
                ExportLimits::default(),
                first.next.as_ref()
            )
            .await,
        Err(Error::NotFound(_))
    ));
    assert!(matches!(
        sensitive
            .content_page(
                context,
                run,
                ExportCollection::ExecutionContent,
                ExportLimits::default(),
                None
            )
            .await,
        Err(Error::NotFound(_))
    ));
    reader.close().await;
    sensitive.close().await;
    direct.close().await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP OWNED BY {role}; DROP ROLE {role}; DROP OWNED BY {sensitive_role}; DROP ROLE {sensitive_role}")))
        .execute(&pool)
        .await
        .unwrap();
}

async fn fixture(pool: &PgPool) -> (Uuid, Uuid, Uuid) {
    let tenant = Uuid::now_v7();
    let run = Uuid::now_v7();
    let dataset = Uuid::now_v7();
    let chunk = Uuid::now_v7();
    sqlx::query("INSERT INTO dataset_versions(tenant_id,dataset_version_id,dataset_id,dataset_version) VALUES($1,$2,$2,'1')").bind(tenant).bind(dataset).execute(pool).await.unwrap();
    sqlx::query("INSERT INTO runs(tenant_id,id,run_key,dataset_id,dataset_version_id,dataset_version,evaluation_profile_id,evaluation_profile_version,profile_version_id,profile_hash,aggregation_policy_id,aggregation_policy_version,aggregation_policy_hash,agent_provider,agent_name,prompt_config_id,prompt_config_version,status) VALUES($1,$2,'export',$3,$3,'1','profile','1','profile:1','hash','policy','1','hash','test','agent','prompt','1','running')").bind(tenant).bind(run).bind(dataset).execute(pool).await.unwrap();
    sqlx::query("INSERT INTO database_placements(alias,database_url_env,role,status) VALUES('primary','DATABASE_URL','control_and_shard','active') ON CONFLICT DO NOTHING").execute(pool).await.unwrap();
    sqlx::query("INSERT INTO shard_placements(tenant_id,run_id,run_shard,database_alias,status) SELECT $1,$2,s,'primary','active' FROM generate_series(0,127) s").bind(tenant).bind(run).execute(pool).await.unwrap();
    sqlx::query("INSERT INTO run_chunks(tenant_id,id,run_id,run_shard,dataset_version_id,profile_group_id,ordinal_start,ordinal_end) VALUES($1,$2,$3,0,$4,'default',0,3)").bind(tenant).bind(chunk).bind(run).bind(dataset).execute(pool).await.unwrap();
    sqlx::query("INSERT INTO local_shard_admissions(tenant_id,run_id,run_shard,database_alias,write_epoch,state) SELECT $1,$2,s,'primary',1,'open' FROM generate_series(0,127) s").bind(tenant).bind(run).execute(pool).await.unwrap();
    for _ in 0..3 {
        sqlx::query("INSERT INTO executions(tenant_id,id,run_id,run_shard,chunk_id,case_id,case_hash,profile_group_id,task_type,evaluation_profile_id,evaluation_profile_version,input_payload) VALUES($1,$2,$3,0,$4,$2,$2::text,'default','test','profile','1',$5)").bind(tenant).bind(Uuid::now_v7()).bind(run).bind(chunk).bind(serde_json::json!({"secret":"PRIVATE-CANARY-雪"})).execute(pool).await.unwrap();
    }
    (tenant, run, chunk)
}

fn operator(pool: &PgPool) -> crate::operations::Client {
    crate::operations::Client::new(Config::new(
        pool.connect_options().to_url_lossy().to_string(),
    ))
    .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn bounded_pages_preserve_records_and_reject_oversized_content(pool: PgPool) {
    let (_, run, _) = fixture(&pool).await;
    let client = operator(&pool);
    let limits = ExportLimits::new(2, 4096).unwrap();
    let first = client
        .export_page(run, ExportCollection::Executions, limits, None)
        .await
        .unwrap();
    assert_eq!(first.records.len(), 2);
    assert!(first.encoded_bytes <= 4096);
    assert!(
        !serde_json::to_string(&first)
            .unwrap()
            .contains("PRIVATE-CANARY")
    );
    let next = client
        .export_page(
            run,
            ExportCollection::Executions,
            limits,
            first.next.as_ref(),
        )
        .await
        .unwrap();
    assert_eq!(next.records.len(), 1);
    assert!(next.next.is_none());
    assert!(matches!(
        client
            .export_page(run, ExportCollection::Attempts, limits, first.next.as_ref())
            .await,
        Err(Error::InvalidInput(_))
    ));
    let content = client
        .export_page(run, ExportCollection::ExecutionContent, limits, None)
        .await
        .unwrap();
    assert!(
        serde_json::to_string(&content)
            .unwrap()
            .contains("PRIVATE-CANARY")
    );
    let bytes = content.encoded_bytes as u32;
    let one = client
        .export_page(
            run,
            ExportCollection::ExecutionContent,
            ExportLimits::new(10, bytes - 1).unwrap(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(one.records.len(), 1);
    assert!(one.next.is_some());
    crate::db::test_support::rewrite_fixture(&pool,"executions",sqlx::query("UPDATE executions SET input_payload=jsonb_build_object('large',repeat('雪',20000)) WHERE run_id=$1").bind(run)).await.unwrap();
    assert!(
        client
            .export_page(run, ExportCollection::ExecutionContent, limits, None)
            .await
            .is_err()
    );
    // Metadata remains readable despite an oversized sensitive payload.
    assert_eq!(
        client
            .export_page(run, ExportCollection::Executions, limits, None)
            .await
            .unwrap()
            .records
            .len(),
        2
    );
    let (tenant, execution): (Uuid, Uuid) =
        sqlx::query_as("SELECT tenant_id,id FROM executions WHERE run_id=$1 ORDER BY id LIMIT 1")
            .bind(run)
            .fetch_one(&pool)
            .await
            .unwrap();
    let attempt = Uuid::now_v7();
    let result = Uuid::now_v7();
    sqlx::query("INSERT INTO execution_attempts(tenant_id,id,run_id,run_shard,execution_id,attempt_no,status,outcome_summary) VALUES($1,$2,$3,0,$4,1,'completed',$5)").bind(tenant).bind(attempt).bind(run).bind(execution).bind(serde_json::json!({"private":"PRIVATE-CANARY"})).execute(&pool).await.unwrap();
    crate::db::test_support::rewrite_fixture(&pool,"executions",sqlx::query("UPDATE executions SET current_attempt_id=$2,current_attempt_no=1,status='completed' WHERE id=$1 AND run_id=$3").bind(execution).bind(attempt).bind(run)).await.unwrap();
    sqlx::query("INSERT INTO execution_aggregates(tenant_id,run_id,run_shard,execution_id,attempt_id,overall_status,aggregate_score,evaluator_result_count) VALUES($1,$2,0,$3,$4,'passed',1,1)").bind(tenant).bind(run).bind(execution).bind(attempt).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO evaluator_results(tenant_id,id,run_id,run_shard,execution_id,attempt_id,binding_id,evaluator_id,evaluator_ref,publication_id,evaluator_version,evaluator_profile_id,evaluator_profile_version,dimension,outcome,judgment,measurement_kind,raw_boolean,normalized_score,normalization_policy_hash,pass_threshold,raw_evaluator_output) VALUES($1,$2,$3,0,$4,$5,'test',$6,'test/score:1','v1:'||repeat('ab',32),'1','profile','1','quality','completed','passed','binary',true,1,'hash',0.5,$7)").bind(tenant).bind(result).bind(run).bind(execution).bind(attempt).bind(Uuid::now_v7()).bind(serde_json::json!({"private":"PRIVATE-CANARY"})).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO evaluator_diagnostics(tenant_id,run_id,run_shard,evaluator_result_id,diagnostic_index,severity,category,evidence) VALUES($1,$2,0,$3,0,'low','test',$4)").bind(tenant).bind(run).bind(result).bind(serde_json::json!({"private":"PRIVATE-CANARY"})).execute(&pool).await.unwrap();
    for collection in [
        ExportCollection::Attempts,
        ExportCollection::Aggregates,
        ExportCollection::EvaluatorResults,
        ExportCollection::AttemptContent,
        ExportCollection::AggregateContent,
        ExportCollection::EvaluatorResultContent,
        ExportCollection::Diagnostics,
    ] {
        let page = client
            .export_page(run, collection, limits, None)
            .await
            .unwrap();
        assert_eq!(page.records.len(), 1);
        if let ExportRecord::EvaluatorResultContent(content) = &page.records[0] {
            assert_eq!(
                content.publication_id.to_string(),
                format!("v1:{}", "ab".repeat(32))
            );
        }
    }
    crate::db::test_support::rewrite_fixture(&pool,"executions",sqlx::query("UPDATE executions SET status='completed',current_attempt_id=$2,current_attempt_no=1 WHERE id=$1").bind(execution).bind(attempt)).await.unwrap();
    let page = client
        .export_page(run, ExportCollection::Attempts, limits, None)
        .await
        .unwrap();
    assert!(
        matches!(&page.records[0],ExportRecord::AttemptMetadata(row) if row.evidence_state=="authoritative")
    );
    let page = client
        .export_page(run, ExportCollection::Aggregates, limits, None)
        .await
        .unwrap();
    assert!(matches!(&page.records[0],ExportRecord::AggregateMetadata(row) if row.authoritative));
    crate::db::test_support::rewrite_fixture(
        &pool,
        "execution_attempts",
        sqlx::query("UPDATE execution_attempts SET status='stale' WHERE id=$1").bind(attempt),
    )
    .await
    .unwrap();
    let page = client
        .export_page(run, ExportCollection::Attempts, limits, None)
        .await
        .unwrap();
    assert!(
        matches!(&page.records[0],ExportRecord::AttemptMetadata(row) if row.evidence_state=="stale")
    );
    crate::db::test_support::rewrite_fixture(
        &pool,
        "execution_attempts",
        sqlx::query("UPDATE execution_attempts SET status='completed' WHERE id=$1").bind(attempt),
    )
    .await
    .unwrap();
    crate::db::test_support::rewrite_fixture(
        &pool,
        "executions",
        sqlx::query("UPDATE executions SET status='running' WHERE id=$1").bind(execution),
    )
    .await
    .unwrap();
    let page = client
        .export_page(run, ExportCollection::EvaluatorResults, limits, None)
        .await
        .unwrap();
    assert!(
        matches!(&page.records[0],ExportRecord::EvaluatorResultMetadata(row) if row.evidence_state=="partial" && row.publication_id.to_string()==format!("v1:{}", "ab".repeat(32)))
    );
    // The private CLI pager preserves every operator field while bounding child
    // fan-out across the batch. Compare it to the existing materialized oracle.
    use crate::db::workflows::run_export::{
        self,
        ChildPager,
        Kind,
    };
    sqlx::query("INSERT INTO evaluator_diagnostics(tenant_id,run_id,run_shard,evaluator_result_id,diagnostic_index,severity,category,evidence) SELECT $1,$2,0,$3,i,'low','test',jsonb_build_object('i',i) FROM generate_series(1,1000) i").bind(tenant).bind(run).bind(result).execute(&pool).await.unwrap();
    // A long binding label is not an ordering-cursor payload. Diagnostics must
    // retain it through their result reference without imposing a new label limit.
    let second_result = Uuid::from_u128(1);
    sqlx::query("INSERT INTO evaluator_results SELECT (jsonb_populate_record(NULL::evaluator_results,to_jsonb(r)||jsonb_build_object('id',$2::uuid,'binding_id',repeat('z',2048)))).* FROM evaluator_results r WHERE id=$1").bind(result).bind(second_result).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO evaluator_diagnostics(tenant_id,run_id,run_shard,evaluator_result_id,diagnostic_index,severity,category) VALUES($1,$2,0,$3,0,'low','long-binding')").bind(tenant).bind(run).bind(second_result).execute(&pool).await.unwrap();
    let routes = run_export::select_run_export_routes(&client.database, run)
        .await
        .unwrap();
    let route = &routes[0];
    let executions = run_export::select_execution_batch(route, run, None, 100)
        .await
        .unwrap();
    let ids = executions.iter().map(|e| e.id).collect::<Vec<_>>();
    let oracle = run_export::select_materialized_oracle(route, run, executions)
        .await
        .unwrap();
    let root = run_export::select_execution_batch(route, run, None, 100)
        .await
        .unwrap();
    let (buffered, queries) =
        record_queries(run_export::select_batch_for_executions(route, run, root)).await;
    let buffered = buffered.unwrap();
    assert_eq!(
        serde_json::to_value(&buffered.attempts).unwrap(),
        serde_json::to_value(&oracle.attempts).unwrap()
    );
    assert_eq!(
        serde_json::to_value(&buffered.aggregates).unwrap(),
        serde_json::to_value(&oracle.aggregates).unwrap()
    );
    assert_eq!(
        serde_json::to_value(&buffered.evaluator_results).unwrap(),
        serde_json::to_value(&oracle.evaluator_results).unwrap()
    );
    assert_eq!(
        serde_json::to_value(&buffered.evaluator_diagnostics).unwrap(),
        serde_json::to_value(&oracle.evaluator_diagnostics).unwrap()
    );
    assert_eq!(
        queries.len(),
        5,
        "shared initial pages plus four diagnostic continuations"
    );
    let mut pager = ChildPager::<crate::models::evaluator_result::EvaluatorDiagnostic>::new(
        route,
        run,
        &ids,
        Kind::Diagnostic,
        7,
    );
    let (actual, queries) = record_queries(async {
        let mut actual = Vec::new();
        while pager.peek().await.unwrap().is_some() {
            actual.push(pager.pop());
        }
        actual
    })
    .await;
    // Streaming diagnostics follow their enclosing result; the JSON document
    // retains its independent result-ID ordering. Use the existing SQL rows to
    // assemble that parent grouping rather than assuming UUID order matches it.
    let expected_stream = oracle
        .evaluator_results
        .iter()
        .flat_map(|result| {
            oracle
                .evaluator_diagnostics
                .iter()
                .filter(move |diagnostic| {
                    (diagnostic.run_shard, diagnostic.evaluator_result_id)
                        == (result.run_shard, result.id)
                })
        })
        .collect::<Vec<_>>();
    assert_eq!(
        serde_json::to_value(&actual).unwrap(),
        serde_json::to_value(&expected_stream).unwrap()
    );
    assert_eq!(actual.len(), 1002);
    assert_eq!(
        queries.len(),
        144,
        "one bounded statement per seven records, not per parent"
    );
    // UUIDs are unique within their logical shard, not across all shards.
    // Grouped root and child pages must retain both copies and shard order.
    for table in [
        "run_chunks",
        "executions",
        "execution_attempts",
        "execution_aggregates",
        "evaluator_results",
        "evaluator_diagnostics",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("INSERT INTO {table} SELECT (jsonb_populate_record(NULL::{table},to_jsonb(t)||jsonb_build_object('run_shard',1))).* FROM {table} t WHERE run_id=$1 AND run_shard=0")))
            .bind(run).execute(&pool).await.unwrap();
    }
    let groups = run_export::group_routes(&routes);
    let mut actual = [Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    for group in &groups {
        let mut cursor = None;
        loop {
            let page = run_export::select_group_execution_page(group, run, cursor.as_ref(), 2)
                .await
                .unwrap();
            cursor = page.cursor;
            let batch = run_export::select_batch_for_group(group, run, page.executions)
                .await
                .unwrap();
            for (target, rows) in actual.iter_mut().zip([
                serde_json::to_value(batch.executions).unwrap(),
                serde_json::to_value(batch.attempts).unwrap(),
                serde_json::to_value(batch.aggregates).unwrap(),
                serde_json::to_value(batch.evaluator_results).unwrap(),
                serde_json::to_value(batch.evaluator_diagnostics).unwrap(),
            ]) {
                target.extend(rows.as_array().unwrap().iter().cloned());
            }
            if !page.has_more {
                break;
            }
        }
    }
    let mut expected = [Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    for route in &routes[..2] {
        let root = run_export::select_execution_batch(route, run, None, 100)
            .await
            .unwrap();
        let batch = run_export::select_materialized_oracle(route, run, root)
            .await
            .unwrap();
        for (target, rows) in expected.iter_mut().zip([
            serde_json::to_value(batch.executions).unwrap(),
            serde_json::to_value(batch.attempts).unwrap(),
            serde_json::to_value(batch.aggregates).unwrap(),
            serde_json::to_value(batch.evaluator_results).unwrap(),
            serde_json::to_value(batch.evaluator_diagnostics).unwrap(),
        ]) {
            target.extend(rows.as_array().unwrap().iter().cloned());
        }
    }
    assert_eq!(actual, expected);
    sqlx::query("UPDATE local_shard_admissions SET state='closed' WHERE run_id=$1 AND run_shard=0")
        .bind(run)
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        client
            .export_page(run, ExportCollection::Executions, limits, None)
            .await
            .is_err()
    );
    assert!(
        run_export::select_execution_batch(route, run, None, 100)
            .await
            .is_err()
    );
}

async fn restricted(pool: &PgPool, sensitive: bool) -> (UserConfig, String) {
    restricted_projection(pool, sql::readable_columns(sensitive)).await
}
async fn restricted_projection(pool: &PgPool, allowed: serde_json::Value) -> (UserConfig, String) {
    let role = format!("export_{}", Uuid::now_v7().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'fixture'; GRANT USAGE ON SCHEMA public TO {role}"
    )))
    .execute(pool)
    .await
    .unwrap();
    grant_reader(pool, &role, allowed).await;
    let options = pool
        .connect_options()
        .as_ref()
        .clone()
        .username(&role)
        .password("fixture");
    let mut control = Config::new(options.to_url_lossy().to_string());
    control.max_connections = 1;
    (
        UserConfig {
            control,
            database_role: role.clone(),
            execution_databases: Default::default(),
        },
        role,
    )
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn restricted_exports_fence_columns_context_and_query_counts(pool: PgPool) {
    let (tenant, run, _) = fixture(&pool).await;
    let (config, role) = restricted(&pool, false).await;
    let ordinary = ExportClient::new(config.clone()).unwrap();
    let context = UserContext::new(tenant, Uuid::now_v7()).unwrap();
    let limits = ExportLimits::new(2, 4096).unwrap();
    let (first, cold_queries) =
        record_queries(ordinary.page(context, run, ExportCollection::Executions, limits, None))
            .await;
    let first = first.unwrap();
    eprintln!(
        "ordinary export: {} cold SQL submissions (including connection guards); transaction pairs recorded separately",
        cold_queries.len()
    );
    let (value, queries) = record_queries(ordinary.page(
        context,
        run,
        ExportCollection::Executions,
        limits,
        first.next.as_ref(),
    ))
    .await;
    assert_eq!(value.unwrap().records.len(), 1);
    assert_eq!(
        queries.len(),
        4,
        "one control context + catalog, one execution context + bounded read: {queries:?}"
    );
    eprintln!(
        "ordinary export: {} warm SQL submissions plus two BEGIN/COMMIT pairs for 128 shards on one alias",
        queries.len()
    );
    // Cancellation while waiting for execution locks releases request identity.
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE executions IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            ordinary.page(context, run, ExportCollection::Executions, limits, None)
        )
        .await
        .is_err()
    );
    blocker.rollback().await.unwrap();
    assert!(
        ordinary
            .page(context, run, ExportCollection::Executions, limits, None)
            .await
            .is_ok()
    );
    for collection in [
        ExportCollection::Attempts,
        ExportCollection::Aggregates,
        ExportCollection::EvaluatorResults,
    ] {
        assert!(
            ordinary
                .page(context, run, collection, limits, None)
                .await
                .unwrap()
                .records
                .is_empty()
        );
    }
    let insufficient = SensitiveExportClient::new(config.clone()).unwrap();
    assert!(
        insufficient
            .content_page(
                context,
                run,
                ExportCollection::ExecutionContent,
                limits,
                None
            )
            .await
            .is_err()
    );
    insufficient.close().await;
    let wrong = UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    assert!(matches!(
        ordinary
            .page(wrong, run, ExportCollection::Executions, limits, None)
            .await,
        Err(Error::NotFound(_))
    ));
    assert!(matches!(
        ordinary
            .page(context, run, ExportCollection::Diagnostics, limits, None)
            .await,
        Err(Error::InvalidInput(_))
    ));
    let direct = PgPool::connect(&config.control.database_url).await.unwrap();
    assert!(
        sqlx::query("SELECT input_payload FROM executions")
            .execute(&direct)
            .await
            .is_err()
    );
    let (sensitive_config, sensitive_role) = restricted(&pool, true).await;
    let sensitive = SensitiveExportClient::new(sensitive_config).unwrap();
    assert!(
        serde_json::to_string(
            &sensitive
                .content_page(
                    context,
                    run,
                    ExportCollection::ExecutionContent,
                    limits,
                    None
                )
                .await
                .unwrap()
        )
        .unwrap()
        .contains("PRIVATE-CANARY")
    );
    let (combined, combined_queries) = record_queries(async {
        ordinary
            .page(context, run, ExportCollection::Executions, limits, None)
            .await?;
        sensitive
            .content_page(
                context,
                run,
                ExportCollection::ExecutionContent,
                limits,
                None,
            )
            .await
    })
    .await;
    assert_eq!(combined.unwrap().records.len(), 2);
    assert_eq!(
        combined_queries.len(),
        8,
        "composed ordinary/content reads use two page operations, not per-record reads"
    );
    eprintln!(
        "ordinary plus content: {} warm submissions plus four BEGIN/COMMIT pairs",
        combined_queries.len()
    );
    for collection in [
        ExportCollection::AttemptContent,
        ExportCollection::AggregateContent,
        ExportCollection::EvaluatorResultContent,
    ] {
        assert!(
            sensitive
                .content_page(context, run, collection, limits, None)
                .await
                .unwrap()
                .records
                .is_empty()
        );
    }
    assert!(
        sensitive
            .diagnostics_page(context, run, limits, None)
            .await
            .unwrap()
            .records
            .is_empty()
    );
    assert!(matches!(
        sensitive
            .content_page(context, run, ExportCollection::Diagnostics, limits, None)
            .await,
        Err(Error::InvalidInput(_))
    ));
    // Server-level predefined roles bypass the table/column boundary. Even
    // membership without inherited grants must not be accepted for export pools.
    for inherit in [true, false] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "GRANT pg_read_server_files TO {role} WITH INHERIT {inherit}"
        )))
        .execute(&pool)
        .await
        .unwrap();
        let privileged_reader = ExportClient::new(config.clone()).unwrap();
        assert!(
            privileged_reader
                .page(context, run, ExportCollection::Executions, limits, None)
                .await
                .is_err()
        );
        privileged_reader.close().await;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "REVOKE pg_read_server_files FROM {role}"
        )))
        .execute(&pool)
        .await
        .unwrap();
    }
    // SET ROLE can expose grants even when membership does not inherit them.
    let switch_role = format!("export_switch_{}", Uuid::now_v7().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {switch_role}; GRANT SELECT(input_payload) ON executions TO {switch_role}; CREATE POLICY {switch_role} ON executions FOR SELECT TO {switch_role} USING (true); GRANT {switch_role} TO {role} WITH INHERIT false"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let mut switched = direct.begin().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("SET LOCAL ROLE {switch_role}")))
        .execute(&mut *switched)
        .await
        .unwrap();
    let inputs: Vec<sqlx::types::Json<serde_json::Value>> =
        sqlx::query_scalar("SELECT input_payload FROM executions")
            .fetch_all(&mut *switched)
            .await
            .unwrap();
    assert!(
        serde_json::to_string(&inputs)
            .unwrap()
            .contains("PRIVATE-CANARY")
    );
    switched.rollback().await.unwrap();
    let switch_reader = ExportClient::new(config.clone()).unwrap();
    assert!(
        switch_reader
            .page(context, run, ExportCollection::Executions, limits, None)
            .await
            .is_err(),
        "export credentials must reject sensitive grants reachable through SET ROLE"
    );
    switch_reader.close().await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "REVOKE {switch_role} FROM {role}; DROP OWNED BY {switch_role}; DROP ROLE {switch_role}"
    )))
    .execute(&pool)
    .await
    .unwrap();
    // New connections reject a broad grant, even on an individual partition.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "GRANT SELECT(input_payload) ON executions_p000 TO {role}"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let unsafe_reader = ExportClient::new(config).unwrap();
    assert!(
        unsafe_reader
            .page(context, run, ExportCollection::Executions, limits, None)
            .await
            .is_err()
    );
    // Revocation takes effect on the next page even on a warm shared connection.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "ALTER POLICY {role} ON runs USING (false)"
    )))
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        ordinary
            .page(
                context,
                run,
                ExportCollection::Executions,
                limits,
                first.next.as_ref()
            )
            .await,
        Err(Error::NotFound(_))
    ));
    ordinary.close().await;
    sensitive.close().await;
    unsafe_reader.close().await;
    direct.close().await;
    for role in [role, sensitive_role] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP OWNED BY {role}; DROP ROLE {role}"
        )))
        .execute(&pool)
        .await
        .unwrap();
    }
}

async fn grant_reader(pool: &PgPool, role: &str, allowed: serde_json::Value) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "GRANT USAGE ON SCHEMA public TO {role}"
    )))
    .execute(pool)
    .await
    .unwrap();

    for (table, columns) in allowed.as_object().unwrap() {
        if table != "database_placements" {
            let key = if table == "runs" { "id" } else { "run_id" };
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY; CREATE POLICY {role} ON {table} FOR SELECT TO {role} USING (tenant_id=NULLIF(current_setting('vigilo.tenant_id',true),'')::uuid AND {key}=NULLIF(current_setting('vigilo.run_id',true),'')::uuid)"))).execute(pool).await.unwrap();
        }
        let columns = columns
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c.as_str().unwrap())
            .collect::<Vec<_>>()
            .join(",");
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "GRANT SELECT ({columns}) ON {table} TO {role}"
        )))
        .execute(pool)
        .await
        .unwrap();
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn execution_detail_reports_only_the_visible_current_outcome(pool: PgPool) {
    use futures_util::FutureExt;

    let (tenant, run, _) = fixture(&pool).await;
    let execution_id =
        sqlx::query_scalar("SELECT id FROM executions WHERE run_id=$1 ORDER BY id LIMIT 1")
            .bind(run)
            .fetch_one(&pool)
            .await
            .unwrap();
    let reference = ExecutionRef {
        run_id: run,
        run_shard: 0,
        execution_id,
    };
    let context = UserContext::new(tenant, Uuid::now_v7()).unwrap();
    let (config, role) = restricted(&pool, false).await;
    let client = ExportClient::new(config).unwrap();
    let outcome = std::panic::AssertUnwindSafe(async {
        let first = Uuid::now_v7();
        let retry = Uuid::now_v7();
        sqlx::query("INSERT INTO execution_attempts(tenant_id,id,run_id,run_shard,execution_id,attempt_no,status) VALUES($1,$2,$4,0,$5,1,'completed'),($1,$3,$4,0,$5,2,'completed')")
            .bind(tenant).bind(first).bind(retry).bind(run).bind(execution_id).execute(&pool).await.unwrap();
        crate::db::test_support::rewrite_fixture(&pool,"executions",sqlx::query("UPDATE executions SET current_attempt_id=$2,current_attempt_no=1,status='completed' WHERE run_id=$1 AND run_shard=0 AND id=$3")
            .bind(run).bind(first).bind(execution_id)).await.unwrap();
        sqlx::query("INSERT INTO execution_aggregates(tenant_id,run_id,run_shard,execution_id,attempt_id,overall_status,aggregate_score,evaluator_result_count) VALUES($1,$2,0,$3,$4,'failed',0.25,1)")
            .bind(tenant).bind(run).bind(execution_id).bind(first).execute(&pool).await.unwrap();

        let detail = client.read_execution(context, reference, 4096).await.unwrap();
        assert_eq!(ExecutionRef::from(&detail.execution), reference);
        assert_eq!(detail.execution.current_attempt_id, Some(first));
        assert_eq!(detail.outcome, Some(ExecutionOutcome {
            overall_status: "failed".into(),
            aggregate_score: Some(0.25),
        }));
        assert!(!serde_json::to_string(&detail).unwrap().contains("PRIVATE-CANARY"));
        for budget in [0, 1, MAX_EXPORT_BYTES + 1] {
            assert!(matches!(client.read_execution(context, reference, budget).await, Err(Error::InvalidInput(_))));
        }

        crate::db::test_support::rewrite_fixture(&pool,"executions",sqlx::query("UPDATE executions SET current_attempt_id=$2,current_attempt_no=2 WHERE run_id=$1 AND run_shard=0 AND id=$3")
            .bind(run).bind(retry).bind(execution_id)).await.unwrap();
        let detail = client.read_execution(context, reference, 4096).await.unwrap();
        assert_eq!(detail.execution.current_attempt_id, Some(retry));
        assert_eq!(detail.outcome, None, "the first attempt still owns the stored aggregate");

        crate::db::test_support::rewrite_fixture(&pool,"execution_aggregates",sqlx::query("UPDATE execution_aggregates SET attempt_id=$2,aggregate_score=0.75 WHERE run_id=$1 AND run_shard=0 AND execution_id=$3")
            .bind(run).bind(retry).bind(execution_id)).await.unwrap();
        let detail = client.read_execution(context, reference, 4096).await.unwrap();
        assert_eq!(detail.outcome.unwrap().aggregate_score, Some(0.75));

        let wrong_tenant = UserContext::new(Uuid::now_v7(), context.actor_id()).unwrap();
        for (caller, key) in [
            (wrong_tenant, reference),
            (context, ExecutionRef { run_shard: 1, ..reference }),
            (context, ExecutionRef { run_id: Uuid::now_v7(), ..reference }),
            (context, ExecutionRef { execution_id: Uuid::now_v7(), ..reference }),
        ] {
            assert!(matches!(client.read_execution(caller, key, 4096).await,
                Err(Error::ExecutionNotFound(id)) if id == key.execution_id));
        }

        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER POLICY {role} ON execution_attempts USING (false)")))
            .execute(&pool).await.unwrap();
        let detail = client.read_execution(context, reference, 4096).await.unwrap();
        assert!(detail.outcome.is_none());
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER POLICY {role} ON executions USING (false)")))
            .execute(&pool).await.unwrap();
        assert!(matches!(client.read_execution(context, reference, 4096).await,
            Err(Error::ExecutionNotFound(id)) if id == execution_id));
    }).catch_unwind().await;
    client.close().await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role}; DROP ROLE {role}"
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
async fn attempt_pages_preserve_retry_history_and_enforce_cursor_scope(pool: PgPool) {
    use futures_util::FutureExt;

    let (tenant, run, _) = fixture(&pool).await;
    let executions: Vec<Uuid> =
        sqlx::query_scalar("SELECT id FROM executions WHERE run_id=$1 ORDER BY id")
            .bind(run)
            .fetch_all(&pool)
            .await
            .unwrap();
    let reference = ExecutionRef {
        run_id: run,
        run_shard: 0,
        execution_id: executions[0],
    };
    let sibling = ExecutionRef {
        execution_id: executions[1],
        ..reference
    };
    let caller = UserContext::new(tenant, Uuid::now_v7()).unwrap();
    let (config, role) = restricted(&pool, false).await;
    let client = ExportClient::new(config).unwrap();
    let result = std::panic::AssertUnwindSafe(async {
        let one = ExportLimits::new(1, 4096).unwrap();
        let empty = client.list_attempts(caller, reference, one, None).await.unwrap();
        assert!(empty.items.is_empty() && empty.next.is_none());
        assert_eq!(empty.encoded_bytes, 2);

        let first = Uuid::now_v7();
        let retry = Uuid::now_v7();
        let sibling_attempt = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO execution_attempts(tenant_id,id,run_id,run_shard,execution_id,attempt_no,status)
             VALUES($1,$2,$3,0,$4,1,'completed'),($1,$5,$3,0,$6,1,'completed')",
        ).bind(tenant).bind(first).bind(run).bind(reference.execution_id)
            .bind(sibling_attempt).bind(sibling.execution_id).execute(&pool).await.unwrap();
        crate::db::test_support::rewrite_fixture(&pool,"executions",sqlx::query("UPDATE executions SET current_attempt_id=$2,current_attempt_no=1,status='completed' WHERE run_id=$1 AND run_shard=0 AND id=$3")
            .bind(run).bind(first).bind(reference.execution_id)).await.unwrap();
        sqlx::query("INSERT INTO execution_aggregates(tenant_id,run_id,run_shard,execution_id,attempt_id,overall_status,aggregate_score,evaluator_result_count) VALUES($1,$2,0,$3,$4,'failed',0.25,1)")
            .bind(tenant).bind(run).bind(reference.execution_id).bind(first).execute(&pool).await.unwrap();
        crate::db::test_support::rewrite_fixture(&pool,"execution_attempts",sqlx::query("UPDATE execution_attempts SET agent_latency_ms=12,total_latency_ms=35 WHERE run_id=$1 AND run_shard=0 AND id=$2")
            .bind(run).bind(first)).await.unwrap();
        let initial = client.list_attempts(caller, reference, one, None).await.unwrap();
        assert_eq!(initial.items[0].evidence_state, "authoritative");
        assert!(initial.next.is_none());
        let detail = client.read_attempt(caller, reference, first, 4096).await.unwrap();
        assert_eq!(detail.attempt.id, first);
        assert_eq!(detail.attempt.status, "completed");
        assert_eq!(detail.attempt.agent_latency_ms, Some(12));
        assert_eq!(detail.attempt.total_latency_ms, Some(35));
        assert_eq!(detail.aggregate_score, Some(0.25));
        for id in [sibling_attempt, Uuid::now_v7()] {
            assert!(matches!(client.read_attempt(caller, reference, id, 4096).await,
                Err(Error::AttemptNotFound(found)) if found == id));
        }
        for budget in [0, 1, MAX_EXPORT_BYTES + 1] {
            assert!(matches!(client.read_attempt(caller, reference, first, budget).await,
                Err(Error::InvalidInput(_))));
        }

        sqlx::query("INSERT INTO execution_attempts(tenant_id,id,run_id,run_shard,execution_id,attempt_no,status) VALUES($1,$2,$3,0,$4,2,'completed')")
            .bind(tenant).bind(retry).bind(run).bind(reference.execution_id).execute(&pool).await.unwrap();
        crate::db::test_support::rewrite_fixture(&pool,"executions",sqlx::query("UPDATE executions SET current_attempt_id=$2,current_attempt_no=2 WHERE run_id=$1 AND run_shard=0 AND id=$3")
            .bind(run).bind(retry).bind(reference.execution_id)).await.unwrap();
        let (page, queries) = record_queries(client.list_attempts(caller, reference, one, None)).await;
        let page = page.unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id, first);
        assert_eq!(page.items[0].evidence_state, "stale");
        assert_eq!(queries.iter().filter(|query| !query.starts_with("BEGIN")).count(), 4);
        let earlier = client.read_attempt(caller, reference, first, 4096).await.unwrap();
        assert_eq!(earlier.attempt.evidence_state, "stale");
        assert_eq!(earlier.aggregate_score, Some(0.25));
        let current = client.read_attempt(caller, reference, retry, 4096).await.unwrap();
        assert!(current.aggregate_score.is_none());
        let cursor = AttemptCursor::parse(page.next.as_ref().unwrap().as_str()).unwrap();
        let byte_limit = ExportLimits::new(10, page.encoded_bytes as u32).unwrap();
        let byte_page = client.list_attempts(caller, reference, byte_limit, None).await.unwrap();
        assert_eq!(byte_page.items.len(), 1);
        assert!(byte_page.next.is_some());
        assert!(matches!(client.list_attempts(caller, reference, ExportLimits::new(10,2).unwrap(), None).await,
            Err(Error::InvalidInput(_))));
        assert!(AttemptCursor::parse("{} ").is_err());

        let other_actor = UserContext::new(tenant, Uuid::now_v7()).unwrap();
        let other_tenant = UserContext::new(Uuid::now_v7(), caller.actor_id()).unwrap();
        assert!(matches!(client.read_attempt(other_tenant, reference, first, 4096).await,
            Err(Error::ExecutionNotFound(id)) if id == reference.execution_id));
        for (context, key) in [
            (other_actor, reference), (other_tenant, reference), (caller, sibling),
            (caller, ExecutionRef { run_shard: 1, ..reference }),
            (caller, ExecutionRef { run_id: Uuid::now_v7(), ..reference }),
        ] {
            let (result, queries) = record_queries(client.list_attempts(context, key, one, Some(&cursor))).await;
            assert!(matches!(result, Err(Error::InvalidInput(_))));
            assert!(queries.is_empty());
        }

        let second = client.list_attempts(caller, reference, one, Some(&cursor)).await.unwrap();
        assert_eq!(second.items.len(), 1);
        assert_eq!(second.items[0].id, retry);
        assert!(second.next.is_none());
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER POLICY {role} ON execution_aggregates USING (false)")))
            .execute(&pool).await.unwrap();
        let hidden_score = client.read_attempt(caller, reference, first, 4096).await.unwrap();
        assert!(hidden_score.aggregate_score.is_none());
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER POLICY {role} ON execution_attempts USING (false)")))
            .execute(&pool).await.unwrap();
        assert!(matches!(client.read_attempt(caller, reference, first, 4096).await,
            Err(Error::AttemptNotFound(id)) if id == first));
        let hidden = client.list_attempts(caller, reference, one, Some(&cursor)).await.unwrap();
        assert!(hidden.items.is_empty() && hidden.next.is_none());
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER POLICY {role} ON executions USING (false)")))
            .execute(&pool).await.unwrap();
        assert!(matches!(client.list_attempts(caller, reference, one, Some(&cursor)).await,
            Err(Error::ExecutionNotFound(id)) if id == reference.execution_id));
        assert!(matches!(client.read_attempt(caller, reference, first, 4096).await,
            Err(Error::ExecutionNotFound(id)) if id == reference.execution_id));
    }).catch_unwind().await;
    client.close().await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role}; DROP ROLE {role}"
    )))
    .execute(&pool)
    .await
    .unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

async fn seed_result(
    pool: &PgPool,
    tenant: Uuid,
    reference: ExecutionRef,
    attempt_id: Uuid,
    id: Uuid,
    binding: &str,
    evaluator: &str,
) {
    sqlx::query(
        "INSERT INTO evaluator_results(tenant_id,id,run_id,run_shard,execution_id,attempt_id,
             binding_id,evaluator_id,evaluator_ref,publication_id,evaluator_version,evaluator_profile_id,evaluator_profile_version,
             dimension,outcome,judgment,measurement_kind,raw_boolean,normalized_score,
             normalization_policy_hash,pass_threshold,raw_evaluator_output)
         VALUES($1,$2,$3,$4,$5,$6,$7,gen_random_uuid(),$9,'v1:'||repeat('cd',32),split_part($9,':',2),'profile','1',
                'quality','completed','passed','binary',true,0.75,'hash',0.5,$8)",
    )
    .bind(tenant)
    .bind(id)
    .bind(reference.run_id)
    .bind(reference.run_shard)
    .bind(reference.execution_id)
    .bind(attempt_id)
    .bind(binding)
    .bind(serde_json::json!({"private":"PRIVATE-CANARY"}))
    .bind(evaluator)
    .execute(pool)
    .await
    .unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn evaluator_result_pages_enforce_attempt_scope_and_budgets(pool: PgPool) {
    use futures_util::FutureExt;

    let (tenant, run, _) = fixture(&pool).await;
    let executions: Vec<Uuid> =
        sqlx::query_scalar("SELECT id FROM executions WHERE run_id=$1 ORDER BY id")
            .bind(run)
            .fetch_all(&pool)
            .await
            .unwrap();
    let reference = ExecutionRef {
        run_id: run,
        run_shard: 0,
        execution_id: executions[0],
    };
    let sibling = ExecutionRef {
        execution_id: executions[1],
        ..reference
    };
    let caller = UserContext::new(tenant, Uuid::now_v7()).unwrap();
    let (config, role) = restricted(&pool, false).await;
    let client = ExportClient::new(config).unwrap();
    let outcome = std::panic::AssertUnwindSafe(async {
        let attempt = Uuid::now_v7();
        let retry = Uuid::now_v7();
        sqlx::query("INSERT INTO execution_attempts(tenant_id,id,run_id,run_shard,execution_id,attempt_no,status) VALUES($1,$2,$3,0,$4,1,'completed'),($1,$5,$3,0,$4,2,'completed')")
            .bind(tenant).bind(attempt).bind(run).bind(reference.execution_id).bind(retry)
            .execute(&pool).await.unwrap();
        let one = ExportLimits::new(1, 4096).unwrap();
        let empty = client.list_evaluator_results(caller, reference, attempt, None, one, None).await.unwrap();
        assert!(empty.items.is_empty() && empty.next.is_none());
        assert!(matches!(client.list_evaluator_results(caller, sibling, attempt, None, one, None).await,
            Err(Error::AttemptNotFound(found)) if found == attempt));

        let first = Uuid::nil();
        let second = Uuid::now_v7();
        seed_result(&pool, tenant, reference, attempt, second, "second", "test/score:1").await;
        seed_result(&pool, tenant, reference, attempt, first, "first", "test/score:1").await;
        let retry_result = Uuid::now_v7();
        seed_result(&pool, tenant, reference, retry, retry_result, "retry", "test/score:1").await;
        // The separate foreign keys allow this inconsistent pair; the read must reject it.
        let wrong_execution_result = Uuid::now_v7();
        seed_result(&pool, tenant, sibling, attempt, wrong_execution_result, "wrong-execution", "test/score:1").await;
        crate::db::test_support::rewrite_fixture(&pool,"executions",sqlx::query("UPDATE executions SET current_attempt_id=$2,current_attempt_no=2 WHERE run_id=$1 AND run_shard=0 AND id=$3")
            .bind(run).bind(retry).bind(reference.execution_id)).await.unwrap();

        let (page, queries) = record_queries(client.list_evaluator_results(caller, reference, attempt, None, one, None)).await;
        let page = page.unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id, first);
        assert_eq!(page.items[0].normalized_score, Some(0.75));
        assert_eq!(page.items[0].evidence_state, "stale");
        let (detail, detail_queries) = record_queries(client.read_evaluator_result(caller, reference, attempt, first, 4096)).await;
        let detail = detail.unwrap();
        assert_eq!(serde_json::to_value(&detail).unwrap(), serde_json::to_value(&page.items[0]).unwrap());
        assert_eq!(detail_queries.iter().filter(|query| !query.starts_with("BEGIN")).count(), 4);
        for id in [retry_result, wrong_execution_result, Uuid::now_v7()] {
            assert!(matches!(client.read_evaluator_result(caller, reference, attempt, id, 4096).await,
                Err(Error::EvaluatorResultNotFound(found)) if found == id));
        }
        assert!(matches!(client.read_evaluator_result(caller, sibling, attempt, first, 4096).await,
            Err(Error::AttemptNotFound(found)) if found == attempt));
        for budget in [0, 1, MAX_EXPORT_BYTES + 1] {
            assert!(matches!(client.read_evaluator_result(caller, reference, attempt, first, budget).await,
                Err(Error::InvalidInput(_))));
        }
        assert!(!serde_json::to_string(&page).unwrap().contains("PRIVATE-CANARY"));
        assert_eq!(queries.iter().filter(|query| !query.starts_with("BEGIN")).count(), 4);
        let cursor = EvaluatorResultCursor::parse(page.next.as_ref().unwrap().as_str()).unwrap();
        assert!(EvaluatorResultCursor::parse("{}").is_err());
        let byte_limit = ExportLimits::new(10, page.encoded_bytes as u32).unwrap();
        let byte_page = client.list_evaluator_results(caller, reference, attempt, None, byte_limit, None).await.unwrap();
        assert_eq!(byte_page.items.len(), 1);
        assert!(byte_page.next.is_some());
        assert!(matches!(client.list_evaluator_results(caller, reference, attempt, None, ExportLimits::new(10,2).unwrap(), None).await,
            Err(Error::InvalidInput(_))));

        let other_actor = UserContext::new(tenant, Uuid::now_v7()).unwrap();
        let other_tenant = UserContext::new(Uuid::now_v7(), caller.actor_id()).unwrap();
        for (context, key) in [
            (other_tenant, reference),
            (caller, ExecutionRef { run_id: Uuid::now_v7(), ..reference }),
            (caller, ExecutionRef { run_shard: 1, ..reference }),
        ] {
            assert!(matches!(client.read_evaluator_result(context, key, attempt, first, 4096).await,
                Err(Error::ExecutionNotFound(found)) if found == reference.execution_id));
        }
        for (context, key, id) in [
            (other_actor, reference, attempt), (other_tenant, reference, attempt),
            (caller, sibling, attempt), (caller, reference, retry),
            (caller, ExecutionRef { run_shard: 1, ..reference }, attempt),
            (caller, ExecutionRef { run_id: Uuid::now_v7(), ..reference }, attempt),
        ] {
            let (result, queries) = record_queries(client.list_evaluator_results(context, key, id, None, one, Some(&cursor))).await;
            assert!(matches!(result, Err(Error::InvalidInput(_))));
            assert!(queries.is_empty());
        }

        let next = client.list_evaluator_results(caller, reference, attempt, None, one, Some(&cursor)).await.unwrap();
        assert_eq!(next.items.len(), 1);
        assert_eq!(next.items[0].id, second);
        assert!(next.next.is_none());
        // Nonmatches before, between and after the two selected bindings must
        // consume neither the page budget nor the last page's lookahead.
        let filter = Some("test/score:2");
        let evaluators = [
            "other/score:2", "test/score:2", "test/score:1",
            "test/check:2", "test/score:2", "test/score:20",
        ];
        for (n, evaluator) in evaluators.into_iter().enumerate() {
            seed_result(&pool, tenant, reference, retry, Uuid::from_u128(n as u128 + 1),
                &format!("binding-{n}"), evaluator).await;
        }
        let filtered = client.list_evaluator_results(caller, reference, retry, filter, one, None).await.unwrap();
        assert_eq!(filtered.items.len(), 1);
        assert_eq!(filtered.items[0].id, Uuid::from_u128(2));
        assert_eq!(filtered.items[0].evaluator_ref, "test/score:2");
        assert_eq!(filtered.items[0].publication_id.to_string(),format!("v1:{}", "cd".repeat(32)));
        let token = EvaluatorResultCursor::parse(filtered.next.unwrap().as_str()).unwrap();
        let final_page = client.list_evaluator_results(caller, reference, retry, filter, one, Some(&token)).await.unwrap();
        assert_eq!(final_page.items.len(), 1);
        assert_eq!(final_page.items[0].id, Uuid::from_u128(5));
        assert!(final_page.next.is_none());

        let exact = ExportLimits::new(10, filtered.encoded_bytes as u32).unwrap();
        let bounded = client.list_evaluator_results(caller, reference, retry, filter, exact, None).await.unwrap();
        assert_eq!(bounded.items.len(), 1);
        assert_eq!(bounded.next.unwrap().as_str(), token.as_str());
        let absent = client.list_evaluator_results(caller, reference, retry, Some("test/score:3"), one, None).await.unwrap();
        assert!(absent.items.is_empty() && absent.next.is_none() && absent.encoded_bytes == 2);
        assert!(matches!(client.list_evaluator_results(other_tenant, reference, retry, filter, one, None).await,
            Err(Error::ExecutionNotFound(_))));
        for (id, selection, continuation) in [
            (retry, None, &token), (retry, Some("test/score:1"), &token), (attempt, filter, &cursor),
        ] {
            let (result, queries) = record_queries(client.list_evaluator_results(
                caller, reference, id, selection, one, Some(continuation))).await;
            assert!(matches!(result, Err(Error::InvalidInput(_))));
            assert!(queries.is_empty());
        }
        for invalid in ["", "score:1", "test/score", " test/score:1", "test/score:", "test/score:1:2"] {
            let (result, queries) = record_queries(client.list_evaluator_results(
                caller, reference, retry, Some(invalid), one, None)).await;
            assert!(matches!(result, Err(Error::InvalidInput(_))));
            assert!(queries.is_empty());
        }

        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER POLICY {role} ON evaluator_results USING (false)")))
            .execute(&pool).await.unwrap();
        let hidden_filtered = client.list_evaluator_results(caller, reference, retry, filter, one, Some(&token)).await.unwrap();
        assert!(hidden_filtered.items.is_empty() && hidden_filtered.next.is_none());
        let hidden = client.list_evaluator_results(caller, reference, attempt, None, one, Some(&cursor)).await.unwrap();
        assert!(hidden.items.is_empty() && hidden.next.is_none());
        assert!(matches!(client.read_evaluator_result(caller, reference, attempt, first, 4096).await,
            Err(Error::EvaluatorResultNotFound(found)) if found == first));
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER POLICY {role} ON execution_attempts USING (false)")))
            .execute(&pool).await.unwrap();
        assert!(matches!(client.list_evaluator_results(caller, reference, attempt, None, one, Some(&cursor)).await,
            Err(Error::AttemptNotFound(id)) if id == attempt));
        assert!(matches!(client.read_evaluator_result(caller, reference, attempt, first, 4096).await,
            Err(Error::AttemptNotFound(found)) if found == attempt));
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER POLICY {role} ON executions USING (false)")))
            .execute(&pool).await.unwrap();
        assert!(matches!(client.list_evaluator_results(caller, reference, attempt, None, one, Some(&cursor)).await,
            Err(Error::ExecutionNotFound(id)) if id == reference.execution_id));
    }).catch_unwind().await;
    client.close().await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role}; DROP ROLE {role}"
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
async fn hosted_export_uses_fixed_remote_binding_and_rechecks_placement(pool: PgPool) {
    use futures_util::FutureExt;
    let (tenant, run, _) = fixture(&pool).await;
    let remote_name = format!("export_remote_{}", Uuid::now_v7().simple());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE {remote_name}"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let remote = PgPool::connect_with(
        pool.connect_options()
            .as_ref()
            .clone()
            .database(&remote_name),
    )
    .await
    .unwrap();
    let mut clients = Vec::new();
    let mut role = None;
    let outcome=std::panic::AssertUnwindSafe(async {
        crate::db::migrations::migrate(&remote,None).await.unwrap();
        for table in ["dataset_versions","runs","local_shard_admissions","shard_placements","run_chunks","executions"] {
            let rows:serde_json::Value=sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT jsonb_agg(t) FROM {table} t"))).fetch_one(&pool).await.unwrap();
            sqlx::query(sqlx::AssertSqlSafe(format!("INSERT INTO {table} SELECT * FROM jsonb_populate_recordset(NULL::{table},$1::jsonb)"))).bind(rows).execute(&remote).await.unwrap();
        }
        crate::db::test_support::rewrite_fixture(&remote,"executions",sqlx::query("UPDATE executions SET input_payload=jsonb_build_object('source','REMOTE')")).await.unwrap();
        // Ordinary records also carry a distinguishing label, without exposing content.
        crate::db::test_support::rewrite_fixture(&remote,"executions",sqlx::query("UPDATE executions SET task_type='remote'")).await.unwrap();
        sqlx::query("INSERT INTO database_placements(alias,database_url_env,role,status) VALUES('execution','UNUSED_FIXED_EXPORT_BINDING','shard','active')").execute(&pool).await.unwrap();
        sqlx::query("UPDATE shard_placements SET database_alias='execution' WHERE run_id=$1").bind(run).execute(&pool).await.unwrap();
        sqlx::query("UPDATE local_shard_admissions SET database_alias='execution' WHERE run_id=$1").bind(run).execute(&remote).await.unwrap();
        let (mut config,name)=restricted(&pool,false).await;role=Some(name.clone());
        grant_reader(&remote,&name,sql::readable_columns(false)).await;
        let missing=ExportClient::new(config.clone()).unwrap();clients.push(missing.clone());
        let context=UserContext::new(tenant,Uuid::now_v7()).unwrap();
        assert!(missing.page(context,run,ExportCollection::Executions,ExportLimits::default(),None).await.is_err());
        let options=remote.connect_options().as_ref().clone().username(&name).password("fixture");
        config.execution_databases.insert("execution".into(),options.to_url_lossy().to_string());
        // Only the control database owns this helper. Its allowance must not
        // leak into validation on the execution database, where it is absent.
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE FUNCTION public.control_policy() RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS 'SELECT true'; REVOKE ALL ON FUNCTION public.control_policy() FROM PUBLIC; GRANT EXECUTE ON FUNCTION public.control_policy() TO {name}"))).execute(&pool).await.unwrap();
        let functions=std::collections::BTreeMap::from([("primary".into(),vec!["public.control_policy()".into()])]);
        let client=ExportClient::with_trusted_policy_functions(config,functions).unwrap();clients.push(client.clone());
        let page=client.page(context,run,ExportCollection::Executions,ExportLimits::default(),None).await.unwrap();
        assert_eq!(page.records.len(),3);
        assert!(page.records.iter().all(|r|matches!(r,ExportRecord::ExecutionMetadata(row) if row.task_type=="remote")));
        let (_,queries)=record_queries(client.page(context,run,ExportCollection::Executions,ExportLimits::default(),None)).await;
        assert_eq!(queries.len(),4);
        sqlx::query("UPDATE database_placements SET status='disabled' WHERE alias='execution'").execute(&pool).await.unwrap();
        assert!(client.page(context,run,ExportCollection::Executions,ExportLimits::default(),None).await.is_err());
        sqlx::query("UPDATE database_placements SET status='draining' WHERE alias='execution'").execute(&pool).await.unwrap();
        assert!(client.page(context,run,ExportCollection::Executions,ExportLimits::default(),None).await.is_ok());

        let ExportRecord::ExecutionMetadata(execution) = &page.records[0] else {
            panic!("expected execution metadata");
        };
        let reference = ExecutionRef::from(execution);
        assert_eq!(reference.execution_id, execution.id);

        sqlx::query("INSERT INTO database_placements(alias,database_url_env,role,status) VALUES('unbound','UNBOUND_TEST_DATABASE_URL','shard','active')")
            .execute(&pool).await.unwrap();
        sqlx::query("UPDATE shard_placements SET database_alias='unbound' WHERE run_id=$1 AND run_shard=127")
            .bind(run).execute(&pool).await.unwrap();
        let lookup = |caller| reader::hosted_routes(
            &client.client,
            caller,
            reference.run_id,
            reference.run_shard..=reference.run_shard,
        );
        let (routes, queries) = record_queries(lookup(context)).await;
        let routes = routes.unwrap();
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].0, reference.run_shard);
        assert_eq!(routes[0].1, "execution");
        assert_eq!(queries.len(), 2, "one scope setup and one placement lookup");
        let (detail, queries) = record_queries(client.read_execution(context, reference, 4096)).await;
        assert_eq!(detail.unwrap().execution.task_type, "remote");
        assert_eq!(queries.iter().filter(|query| !query.starts_with("BEGIN")).count(), 4);
        let attempt_ids = [Uuid::now_v7(), Uuid::now_v7()];
        for database in [&pool, &remote] {
            sqlx::query("INSERT INTO execution_attempts(tenant_id,id,run_id,run_shard,execution_id,attempt_no,status) SELECT $1,id,$2,$3,$4,n::int,'completed' FROM unnest($5::uuid[]) WITH ORDINALITY AS attempts(id,n)")
                .bind(tenant).bind(run).bind(reference.run_shard).bind(reference.execution_id)
                .bind(&attempt_ids[..]).execute(database).await.unwrap();
        }
        let one = ExportLimits::new(1, 4096).unwrap();
        let first = client.list_attempts(context, reference, one, None).await.unwrap();
        assert_eq!(first.items[0].id, attempt_ids[0]);
        let cursor = first.next.unwrap();
        let (attempt, queries) = record_queries(client.read_attempt(context, reference, attempt_ids[0], 4096)).await;
        assert_eq!(attempt.unwrap().attempt.id, attempt_ids[0]);
        assert_eq!(queries.iter().filter(|query| !query.starts_with("BEGIN")).count(), 4);
        let result_ids = [Uuid::nil(), Uuid::now_v7()];
        for database in [&pool, &remote] {
            seed_result(database, tenant, reference, attempt_ids[0], result_ids[0], "first", "test/score:1").await;
            seed_result(database, tenant, reference, attempt_ids[0], result_ids[1], "second", "test/score:1").await;
        }
        let result_page = client.list_evaluator_results(context, reference, attempt_ids[0], None, one, None).await.unwrap();
        assert_eq!(result_page.items[0].id, result_ids[0]);
        let result_cursor = result_page.next.unwrap();
        let detail = client.read_evaluator_result(context, reference, attempt_ids[0], result_ids[1], 4096).await.unwrap();
        assert_eq!(detail.id, result_ids[1]);

        // Model a completed cutover while the same client and reference stay in use.
        sqlx::query("UPDATE local_shard_admissions SET state='closed' WHERE run_id=$1 AND run_shard=$2")
            .bind(run).bind(reference.run_shard).execute(&remote).await.unwrap();
        assert!(matches!(client.read_execution(context, reference, 4096).await, Err(Error::Dependency(_))));
        assert!(matches!(client.list_attempts(context, reference, one, Some(&cursor)).await, Err(Error::Dependency(_))));
        assert!(matches!(client.read_attempt(context, reference, attempt_ids[0], 4096).await, Err(Error::Dependency(_))));
        assert!(matches!(client.list_evaluator_results(context, reference, attempt_ids[0], None, one, Some(&result_cursor)).await, Err(Error::Dependency(_))));
        assert!(matches!(client.read_evaluator_result(context, reference, attempt_ids[0], result_ids[1], 4096).await, Err(Error::Dependency(_))));
        sqlx::query("UPDATE shard_placements SET database_alias='primary', route_version=route_version+1, write_epoch=write_epoch+1 WHERE run_id=$1 AND run_shard=$2")
            .bind(run).bind(reference.run_shard).execute(&pool).await.unwrap();
        let (routes, queries) = record_queries(lookup(context)).await;
        let routes = routes.unwrap();
        assert_eq!(routes.len(), 1);
        assert_eq!(routes[0].0, reference.run_shard);
        assert_eq!(routes[0].1, "primary");
        assert_eq!(queries.len(), 2, "cutover keeps the same query budget");
        let detail = client.read_execution(context, reference, 4096).await.unwrap();
        assert_eq!(detail.execution.task_type, "test");
        let resumed = client.list_attempts(context, reference, one, Some(&cursor)).await.unwrap();
        assert_eq!(resumed.items[0].id, attempt_ids[1]);
        assert!(resumed.next.is_none());
        let attempt = client.read_attempt(context, reference, attempt_ids[0], 4096).await.unwrap();
        assert_eq!(attempt.attempt.id, attempt_ids[0]);
        let result_page = client.list_evaluator_results(context, reference, attempt_ids[0], None, one, Some(&result_cursor)).await.unwrap();
        assert_eq!(result_page.items[0].id, result_ids[1]);
        let detail = client.read_evaluator_result(context, reference, attempt_ids[0], result_ids[1], 4096).await.unwrap();
        assert_eq!(detail.id, result_ids[1]);
        assert!(result_page.next.is_none());

        let wrong_tenant = UserContext::new(Uuid::now_v7(), context.actor_id()).unwrap();
        assert!(matches!(
            lookup(wrong_tenant).await.unwrap_err().downcast_ref::<Error>(),
            Some(Error::NotFound(id)) if *id == reference.run_id
        ));

        assert!(matches!(
            reader::hosted_routes(&client.client, context, run, 128..=128)
                .await.unwrap_err().downcast_ref::<Error>(),
            Some(Error::InvalidInput(_))
        ));
    }).catch_unwind().await;
    for client in clients {
        client.close().await;
    }
    remote.close().await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {remote_name} WITH (FORCE)"
    )))
    .execute(&pool)
    .await
    .unwrap();
    if let Some(role) = role {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP OWNED BY {role}; DROP ROLE {role}"
        )))
        .execute(&pool)
        .await
        .unwrap();
    }
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
