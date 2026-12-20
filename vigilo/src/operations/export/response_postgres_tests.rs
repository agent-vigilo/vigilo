//! Point-read acceptance with a restricted login and a loopback range oracle.
//! The original binding has no reachable endpoint. Only the active recovery
//! binding can deliver the original prefix of a packed, mapped response.
use std::{
    sync::{
        Arc,
        atomic::{
            AtomicUsize,
            Ordering,
        },
    },
    time::{
        Duration,
        SystemTime,
    },
};

use tokio::{
    io::{
        AsyncReadExt,
        AsyncWriteExt,
    },
    net::TcpListener,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{
    blob_storage::config::OwnerConfig,
    contracts::{
        case_storage::{
            ObjectRef,
            StorageFormat,
        },
        response_retention::{
            RetainedResponse,
            objects::{
                Location,
                key,
            },
            tests::packet,
        },
        run::PersistenceMode,
    },
    operations::resources::{
        Bindings,
        Request,
        Resolution,
        Resolver,
        ResponseBinding,
        ResponseRequest,
        StorageAuthentication,
        StorageCredentials,
    },
};

struct Host {
    config: String,
    credentials: AtomicUsize,
}
impl Resolver for Host {
    fn bindings(&self, _: Request) -> Resolution<'_, Bindings> {
        panic!("system resources are forbidden")
    }
    fn response_binding(&self, request: ResponseRequest) -> Resolution<'_, ResponseBinding> {
        Box::pin(async move { ResponseBinding::new(&request, &self.config) })
    }
    fn response_storage_credentials(
        &self,
        request: ResponseRequest,
    ) -> Resolution<'_, StorageCredentials<ResponseRequest>> {
        self.credentials.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            Ok(StorageCredentials {
                request,
                authentication: StorageAuthentication::S3 {
                    access_key: "fixture".into(),
                    secret_key: "fixture".into(),
                    session_token: None,
                },
                expires_at: SystemTime::now() + Duration::from_secs(600),
            })
        })
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires PostgreSQL"]
async fn original_response_follows_recovery_and_never_returns_decoded_or_adjacent_bytes(
    pool: PgPool,
) -> anyhow::Result<()> {
    let (tenant, run, _) = fixture(&pool).await;
    let (config, role) = restricted_projection(&pool, response::columns()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let host = Arc::new(Host {
        config: format!(
            "adapter='s3'\nalias='tests'\nbucket='responses'\nprefix='restored'\nregion='us-east-1'\nallow_http=true\npath_style=true\nendpoint='http://{}'\n",
            listener.local_addr()?
        ),
        credentials: Default::default(),
    });
    let binding = toml::from_str::<OwnerConfig>(&host.config)?.binding_hash()?;
    let original = "a".repeat(64);
    let client = ResponseClient::new(config.clone(), host.clone())?;
    let caller = UserContext::new(tenant, Uuid::now_v7()).unwrap();
    let execution: Uuid = sqlx::query_scalar("SELECT id FROM executions WHERE run_id=$1 LIMIT 1")
        .bind(run)
        .fetch_one(&pool)
        .await?;
    let reference = ExecutionRef {
        run_id: run,
        run_shard: 0,
        execution_id: execution,
    };
    let attempt = Uuid::now_v7();
    let mut full = packet(run, execution, attempt, PersistenceMode::Full);
    let upload = Uuid::now_v7();
    sqlx::query("INSERT INTO dataset_uploads(tenant_id,id,storage_alias,binding_hash,identity,limits,status)
        VALUES($1,$2,'tests',$3,'{}','{}','finalized')")
        .bind(tenant).bind(upload).bind(&original).execute(&pool).await?;
    sqlx::query("INSERT INTO dataset_catalog(tenant_id,id,storage_alias,binding_hash,dataset_hash,dataset_version_id,limits,manifest)
        VALUES($1,$2,'tests',$3,$3,$2,'{}','{}')")
        .bind(tenant).bind(upload).bind(&original).execute(&pool).await?;
    sqlx::query("INSERT INTO run_plans(tenant_id,run_id,dataset_upload_id,storage_binding_hash,limits,execution_plan,assignments,status,manifest,accepted_manifest,execution_requested)
        VALUES($1,$2,$3,$4,'{}','{}','[{}]','ready','{}','{}',true)")
        .bind(tenant).bind(run).bind(upload).bind(&original).execute(&pool).await?;
    crate::db::test_support::rewrite_fixture(
        &pool,
        "runs",
        sqlx::query("UPDATE runs SET status='completed',profile_hash=$2 WHERE id=$1")
            .bind(run)
            .bind(&full.owner().profile_hash),
    )
    .await?;
    crate::db::test_support::rewrite_fixture(
        &pool,
        "executions",
        sqlx::query("UPDATE executions SET case_hash=$2 WHERE id=$1")
            .bind(execution)
            .bind(&full.owner().case_hash),
    )
    .await?;
    sqlx::query("INSERT INTO execution_attempts(tenant_id,run_id,run_shard,execution_id,id,attempt_no,status)
        VALUES($1,$2,0,$3,$4,1,'completed')")
        .bind(tenant).bind(run).bind(execution).bind(attempt).execute(&pool).await?;
    let cancel = CancellationToken::new();
    let mut output = vec![];
    // A resolver pointing at another namespace cannot change a location.
    assert!(
        client
            .read_response(caller, reference, attempt, 100, &mut output, &cancel)
            .await
            .is_err()
    );
    sqlx::query("UPDATE run_plans SET recovered_binding_hash=$2,storage_version=2 WHERE run_id=$1")
        .bind(run)
        .bind(&binding)
        .execute(&pool)
        .await?;
    let read = async |sink: &mut Vec<u8>| {
        client
            .read_response(caller, reference, attempt, 100, sink, &cancel)
            .await
    };
    assert_eq!(read(&mut output).await?, OriginalResponse::Absent);
    let set = async |packet: &RetainedResponse| -> anyhow::Result<()> {
        crate::db::test_support::rewrite_fixture(&pool,"execution_attempts",sqlx::query("UPDATE execution_attempts SET response_evidence=$2 WHERE id=$1 AND run_id=$3 AND run_shard=0")
            .bind(attempt).bind(packet.settlement_metadata(tenant,0)?).bind(run)).await?;
        Ok(())
    };
    set(&packet(run, execution, attempt, PersistenceMode::Summary)).await?;
    assert_eq!(read(&mut output).await?, OriginalResponse::Summary);
    let empty = RetainedResponse::capture(
        full.owner().clone(),
        PersistenceMode::Full,
        Some(&vigilo::response::CapturedBody::new(vec![], None)),
        None,
        None,
    )?;
    set(&empty).await?;
    assert!(matches!(
        read(&mut output).await?,
        OriginalResponse::Body { byte_count: 0, .. }
    ));
    let body = br#"{"answer":"hello","image":"AP8="}"#;
    let mut pack = b"other".to_vec();
    pack.extend_from_slice(full.payload());
    pack.extend_from_slice(b"next");
    let upload_id = Uuid::new_v4();
    let name = key(
        tenant,
        run,
        0,
        &original,
        upload_id,
        blake3::hash(&pack).to_hex().as_str(),
    );
    let object = ObjectRef::for_bytes(
        "tests".into(),
        name.clone(),
        StorageFormat::ResponsePack,
        &pack,
        &Default::default(),
    )?;
    let mut copy = object.clone();
    copy.revision = Some(crate::contracts::case_storage::StorageVersion {
        binding: binding.clone(),
        id: "restored-version".into(),
        mode: crate::contracts::case_storage::ProtectionMode::Compliance,
        retain_until: 1_900_000_000,
    });
    sqlx::query("INSERT INTO run_storage_versions VALUES($1,$2,$3,$4,$5)")
        .bind(tenant)
        .bind(run)
        .bind(&binding)
        .bind(&name)
        .bind(sqlx::types::Json(copy))
        .execute(&pool)
        .await?;
    full.attach(Location {
        object,
        offset: 5,
        length: full.payload().len() as u64,
        streamed: false,
        binding: original,
        upload_id,
    })?;
    set(&full).await?;
    sqlx::query("UPDATE local_shard_admissions SET write_epoch=2 WHERE run_id=$1 AND run_shard=0")
        .bind(run)
        .execute(&pool)
        .await?;
    assert!(matches!(
        read(&mut output).await,
        Err(Error::ExecutionNotFound(_))
    ));
    sqlx::query(
        "UPDATE shard_placements SET write_epoch=2,route_version=2 WHERE run_id=$1 AND run_shard=0",
    )
    .bind(run)
    .execute(&pool)
    .await?;
    assert_eq!(host.credentials.load(Ordering::SeqCst), 0);
    assert!(output.is_empty());
    for status in ["missing", "corrupt", "success"] {
        let serve = async {
            let (mut socket, _) = listener.accept().await?;
            let mut buffer = [0; 8192];
            let mut used = 0;
            while !buffer[..used].windows(4).any(|w| w == b"\r\n\r\n") {
                let n = socket.read(&mut buffer[used..]).await?;
                anyhow::ensure!(n > 0);
                used += n;
            }
            let request = std::str::from_utf8(&buffer[..used])?;
            let mut fields = request.lines().next().unwrap().split_whitespace();
            assert_eq!(fields.next(), Some("GET"));
            let url = reqwest::Url::parse(&format!("http://fixture{}", fields.next().unwrap()))?;
            assert_eq!(url.path(), format!("/responses/restored/{name}"));
            assert_eq!(
                url.query_pairs()
                    .filter(|(k, _)| k == "versionId")
                    .map(|(_, v)| v.into_owned())
                    .collect::<Vec<_>>(),
                ["restored-version"]
            );
            let end = 4 + body.len();
            assert!(
                request
                    .to_lowercase()
                    .contains(&format!("range: bytes=5-{end}\r\n"))
            );
            if status == "missing" {
                socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await?;
            } else {
                let header = format!(
                    "HTTP/1.1 206 Partial Content\r\nx-amz-version-id: restored-version\r\nx-amz-object-lock-mode: COMPLIANCE\r\nx-amz-object-lock-retain-until-date: 2099-01-01T00:00:00Z\r\nContent-Length: {}\r\nContent-Range: bytes 5-{end}/{}\r\nConnection: close\r\n\r\n",
                    body.len(),
                    pack.len()
                );
                socket.write_all(header.as_bytes()).await?;
                let mut bytes = *body;
                if status == "corrupt" {
                    bytes[0] ^= 1;
                }
                socket.write_all(&bytes).await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        let (served, result) = timeout(Duration::from_secs(15), async {
            tokio::join!(serve, read(&mut output))
        })
        .await?;
        served?;
        if status == "success" {
            assert!(matches!(result?, OriginalResponse::Body { .. }));
            assert_eq!(output, body);
        } else {
            assert!(matches!(result, Err(Error::Dependency(_))));
            assert!(output.is_empty());
        }
    }
    client.close().await;
    // Neither existing export role may acquire direct packet access.
    let restricted = PgPool::connect(&config.control.database_url).await?;
    {
        let mut connection = restricted.acquire().await?;
        reader::permissions(&mut connection, Domain::Response, &[]).await?;
        for domain in [Domain::Metadata, Domain::Sensitive] {
            assert!(
                reader::permissions(&mut connection, domain, &[])
                    .await
                    .is_err()
            );
        }
    }
    restricted.close().await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP OWNED BY {role}; DROP ROLE {role}"
    )))
    .execute(&pool)
    .await?;
    Ok(())
}
