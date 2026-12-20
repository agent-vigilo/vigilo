//! Read one real packed member on the remote execution placement. A separate
//! login exercises the response-only projection and caller policies on both pools.

use vigilo::operations::{
    Config,
    Error,
    UserConfig,
    export::{
        ExecutionRef,
        OriginalResponse,
        ResponseClient,
    },
};

use super::*;

impl Fixture {
    async fn response_client(&self) -> anyhow::Result<ResponseClient> {
        let role = &self.db.response_reader;
        let mut urls = Vec::new();
        for (index, pool) in self.db.admin.iter().enumerate() {
            // The test topology has two independent PostgreSQL servers.
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "CREATE ROLE {role} LOGIN PASSWORD 'fixture'; GRANT USAGE ON SCHEMA public TO {role}"
            ))).execute(pool).await?;
            let grants: &[(&str, &str)] = if index == 0 {
                sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "GRANT SELECT(alias,role,status) ON database_placements TO {role}"
                )))
                .execute(pool)
                .await?;
                &[
                    ("runs", "tenant_id,id,status,profile_hash"),
                    (
                        "run_storage_versions",
                        "tenant_id,run_id,binding,object_key,reference",
                    ),
                    (
                        "shard_placements",
                        "tenant_id,run_id,run_shard,database_alias,write_epoch,route_version,status",
                    ),
                    (
                        "run_plans",
                        "tenant_id,run_id,storage_binding_hash,recovered_binding_hash,storage_version,status,execution_requested",
                    ),
                ]
            } else {
                &[
                    ("executions", "tenant_id,run_id,run_shard,id,case_hash"),
                    (
                        "execution_attempts",
                        "tenant_id,run_id,run_shard,execution_id,id,response_evidence",
                    ),
                    (
                        "local_shard_admissions",
                        "tenant_id,run_id,run_shard,database_alias,write_epoch,state",
                    ),
                ]
            };
            for &(table, columns) in grants {
                let run = if table == "runs" { "id" } else { "run_id" };
                sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "GRANT SELECT({columns}) ON {table} TO {role};
                     CREATE POLICY response_reader ON {table} FOR SELECT TO {role}
                     USING (tenant_id=NULLIF(current_setting('vigilo.tenant_id',true),'')::uuid
                        AND {run}=NULLIF(current_setting('vigilo.run_id',true),'')::uuid
                        AND tenant_id::text=current_setting('vigilo.actor_id',true))"
                )))
                .execute(pool)
                .await?;
            }
            let mut url = url::Url::parse(&self.db.urls[index])?;
            url.set_username(role).unwrap();
            url.set_password(Some("fixture")).unwrap();
            urls.push(url.to_string());
        }
        Ok(ResponseClient::new(
            UserConfig {
                control: Config::new(urls[0].clone()),
                database_role: role.clone(),
                execution_databases: [(SHARD_ALIAS.into(), urls[1].clone())].into(),
            },
            self.host.clone(),
        )?)
    }

    pub(super) async fn check_response_reads(
        &self,
        (owner, run): (Uuid, Uuid),
        other: Uuid,
    ) -> anyhow::Result<()> {
        let reader = self.response_client().await?;
        let rows = sqlx::query_as::<_, (i16, Uuid, Uuid)>(
            "SELECT run_shard,execution_id,id FROM execution_attempts
             WHERE run_id=$1 AND (response_evidence #>> '{location,offset}')::bigint>0
             ORDER BY id LIMIT 2",
        )
        .bind(run)
        .fetch_all(&self.db.admin[1])
        .await?;
        assert_eq!(rows.len(), 2);
        let (run_shard, execution_id, attempt) = rows[0];
        let reference = ExecutionRef {
            run_id: run,
            run_shard,
            execution_id,
        };
        let caller = UserContext::new(owner, owner).unwrap();
        let cancel = CancellationToken::new();
        let body = br#"{"text":"good safe"}"#;
        let limit = body.len() as u64;
        let mut output = Vec::new();
        for user in [
            UserContext::new(other, other).unwrap(),
            UserContext::new(owner, other).unwrap(),
        ] {
            assert!(matches!(
                reader
                    .read_response(user, reference, attempt, limit, &mut output, &cancel)
                    .await,
                Err(Error::ExecutionNotFound(_))
            ));
        }
        assert!(matches!(
            reader
                .read_response(caller, reference, rows[1].2, limit, &mut output, &cancel)
                .await,
            Err(Error::AttemptNotFound(_))
        ));
        self.host.deny.store(true, Ordering::SeqCst);
        let denied = reader
            .read_response(caller, reference, attempt, limit, &mut output, &cancel)
            .await;
        self.host.deny.store(false, Ordering::SeqCst);
        assert!(matches!(denied, Err(Error::AttemptNotFound(_))));
        assert!(matches!(
            reader
                .read_response(caller, reference, attempt, limit - 1, &mut output, &cancel)
                .await,
            Err(Error::InvalidInput(_))
        ));
        let stopped = CancellationToken::new();
        stopped.cancel();
        assert!(matches!(
            reader
                .read_response(caller, reference, attempt, limit, &mut output, &stopped)
                .await,
            Err(Error::Cancelled)
        ));
        assert_eq!(self.host.response_signing.load(Ordering::SeqCst), 0);
        assert!(output.is_empty());
        let value = reader
            .read_response(caller, reference, attempt, limit, &mut output, &cancel)
            .await?;
        assert_eq!(output, body);
        assert!(
            matches!(value,OriginalResponse::Body{byte_count,blake3,..} if byte_count==limit && blake3==blake3::hash(body).to_hex().as_str())
        );
        assert!(self.host.response_signing.load(Ordering::SeqCst) > 0);
        reader.close().await;
        Ok(())
    }
}
