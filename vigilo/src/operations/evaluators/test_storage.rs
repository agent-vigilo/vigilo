//! Bounded, in-process object endpoint for PostgreSQL catalog and installer fixtures.
//! Signed S3 compatibility and recovery are exercised by the live service tier.

use std::collections::BTreeMap;

use anyhow::{
    Context as _,
    Result,
    ensure,
};
use tokio::io::{
    AsyncBufReadExt,
    AsyncReadExt,
    AsyncWriteExt,
    BufReader,
};

use crate::operations::evaluators::RegistryBinding;

/// Client-local interruption point after a real companion read.
pub(crate) type MemberCopy =
    std::sync::Arc<dyn Fn(usize, &std::path::Path) -> Result<()> + Send + Sync>;

pub(crate) struct Storage {
    pub(crate) binding: RegistryBinding,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Storage {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Storage {
    pub(crate) async fn start() -> Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let owner = toml::from_str::<crate::blob_storage::config::OwnerConfig>(&format!(
            "adapter='s3'\nalias='test-registry'\nbucket='reg-fixture'\nprefix='objects'\nregion='us-east-1'\nendpoint='http://{}'\nallow_http=true\npath_style=true\n",
            listener.local_addr()?
        ))?.with_credentials(aws_sdk_s3::config::SharedCredentialsProvider::new(
            aws_sdk_s3::config::Credentials::new("fixture", "fixture", None, None, "fixture"),
        ))?;
        let server = tokio::spawn(async move {
            let mut objects = BTreeMap::new();
            while let Ok((socket, _)) = listener.accept().await {
                serve(socket, &mut objects)
                    .await
                    .expect("registry fixture request");
            }
        });
        Ok(Self {
            binding: RegistryBinding::from_owner(owner)?,
            server,
        })
    }
}

struct Object {
    bytes: Vec<u8>,
    version: String,
    protection: String,
}

/// The SDK streams retained file uploads with an aws-chunked checksum
/// trailer. Only decoded bytes belong in the object returned by GET.
fn decode_chunks(mut body: &[u8], expected: usize) -> Result<Vec<u8>> {
    ensure!(expected <= body.len(), "oversized decoded fixture body");
    let mut bytes = Vec::with_capacity(expected);
    loop {
        let end = body
            .windows(2)
            .position(|w| w == b"\r\n")
            .context("missing chunk size")?;
        let size = usize::from_str_radix(std::str::from_utf8(&body[..end])?, 16)?;
        body = &body[end + 2..];
        if size == 0 {
            ensure!(
                bytes.len() == expected
                    && body.starts_with(b"x-amz-checksum-crc32:")
                    && body.ends_with(b"\r\n\r\n"),
                "invalid fixture trailer"
            );
            return Ok(bytes);
        }
        ensure!(
            size <= expected - bytes.len() && size <= body.len(),
            "invalid fixture chunk"
        );
        bytes.extend_from_slice(&body[..size]);
        body = body[size..]
            .strip_prefix(b"\r\n")
            .context("missing chunk delimiter")?;
    }
}

async fn serve(
    socket: tokio::net::TcpStream,
    objects: &mut BTreeMap<String, Object>,
) -> Result<()> {
    let mut socket = BufReader::new(socket);
    let mut request = String::new();
    if socket.read_line(&mut request).await? == 0 {
        return Ok(());
    }
    let mut request = request.split_whitespace();
    let method = request.next().context("missing request method")?;
    let uri = request.next().context("missing request path")?;
    let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
    let mut len = 0;
    let mut expect = false;
    let mut protection = String::new();
    let mut decoded = None;
    for _ in 0..64 {
        let mut line = String::new();
        socket.read_line(&mut line).await?;
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.trim_end().split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                len = value.trim().parse::<usize>()?;
            }
            if name.eq_ignore_ascii_case("expect") {
                expect = true;
            }
            if name.eq_ignore_ascii_case("x-amz-decoded-content-length") {
                decoded = Some(value.trim().parse()?);
            }
            if name.eq_ignore_ascii_case("x-amz-object-lock-mode")
                || name.eq_ignore_ascii_case("x-amz-object-lock-retain-until-date")
            {
                protection.push_str(&line);
            }
        }
    }
    ensure!(len <= 8 * 1024 * 1024, "fixture request too large");
    if expect {
        socket
            .get_mut()
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .await?;
    }
    let mut body = vec![0; len];
    socket.read_exact(&mut body).await?;
    if let Some(n) = decoded {
        body = decode_chunks(&body, n)?;
    }
    let params = url::form_urlencoded::parse(query.as_bytes()).collect::<BTreeMap<_, _>>();
    let mut headers = String::new();
    let listing;
    let (status, response) = match method {
        "PUT" if objects.contains_key(path) => ("412 Precondition Failed", b"".as_slice()),
        "PUT" => {
            let version = uuid::Uuid::now_v7().to_string();
            headers = format!("x-amz-version-id: {version}\r\n");
            objects.insert(
                path.to_owned(),
                Object {
                    bytes: body,
                    version,
                    protection,
                },
            );
            ("200 OK", b"".as_slice())
        }
        "GET" if params.contains_key("versions") => {
            let key = params.get("prefix").context("missing object prefix")?;
            let item = objects
                .get(&format!("/reg-fixture/{key}"))
                .map(|object| {
                    format!(
                        "<Version><Key>{key}</Key><VersionId>{}</VersionId></Version>",
                        object.version
                    )
                })
                .unwrap_or_default();
            listing = format!("<ListVersionsResult>{item}</ListVersionsResult>");
            ("200 OK", listing.as_bytes())
        }
        "GET" => match objects.get(path) {
            Some(obj) if params.get("versionId").is_none_or(|v| v == &obj.version) => {
                headers = format!("x-amz-version-id: {}\r\n{}", obj.version, obj.protection);
                ("200 OK", obj.bytes.as_slice())
            }
            _ => (
                "404 Not Found",
                b"<Error><Code>NoSuchKey</Code></Error>".as_slice(),
            ),
        },
        "POST"
            if query
                .split('&')
                .any(|field| matches!(field, "delete" | "delete=")) =>
        {
            for item in std::str::from_utf8(&body)?.split("<Object>").skip(1) {
                let field = |name: &str| {
                    item.split_once(&format!("<{name}>"))?
                        .1
                        .split_once(&format!("</{name}>"))
                        .map(|v| v.0)
                };
                let path = format!(
                    "/reg-fixture/{}",
                    field("Key").context("missing delete key")?
                );
                let object = objects.get(&path).context("unknown delete key")?;
                ensure!(
                    object.protection.is_empty()
                        && field("VersionId") == Some(object.version.as_str()),
                    "only exact disposable versions may be deleted"
                );
                objects.remove(&path);
            }
            ("200 OK", b"<DeleteResult/>".as_slice())
        }
        _ => anyhow::bail!("unexpected registry fixture method {method}"),
    };
    let head = format!(
        "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\nContent-Type: application/xml\r\nETag: \"fixture\"\r\nConnection: close\r\n\r\n",
        response.len()
    );
    socket.get_mut().write_all(head.as_bytes()).await?;
    socket.get_mut().write_all(response).await?;
    socket.get_mut().shutdown().await?;
    Ok(())
}

#[test]
fn retained_upload_decodes_only_exact_framed_payload() {
    let body = b"2\r\nab\r\n1\r\nc\r\n0\r\nx-amz-checksum-crc32:NSRBwg==\r\n\r\n";
    assert_eq!(decode_chunks(body, 3).unwrap(), b"abc");
    assert!(decode_chunks(body, 2).is_err());
    assert!(decode_chunks(body, 4).is_err());
    assert!(decode_chunks(&body[..body.len() - 1], 3).is_err());
    assert!(decode_chunks(b"4\r\nab", 4).is_err());
}

/// Use a restricted read-only database identity and two authorized actors.
/// The pool has a single connection so caller identity leaks are observable.
pub(crate) async fn check_discovery_access(
    pool: &sqlx::PgPool,
    id: &super::EvaluatorId,
) -> Result<()> {
    use super::{
        Error,
        PageLimits,
        UserClient,
        UserContext,
        Uuid,
        assets,
    };
    let a = UserContext::new(Uuid::now_v7(), Uuid::now_v7()).unwrap();
    let b = UserContext::new(a.tenant_id(), Uuid::now_v7()).unwrap();
    let denied = UserContext::new(Uuid::now_v7(), a.actor_id()).unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("ALTER TABLE evaluators ENABLE ROW LEVEL SECURITY;
        CREATE POLICY reader ON evaluators FOR SELECT TO pg_read_all_data USING (current_setting('vigilo.tenant_id',true)='{}');
        CREATE POLICY reader ON evaluator_package_releases FOR SELECT TO pg_read_all_data USING(true);
        CREATE POLICY reader ON evaluator_suite_pages FOR SELECT TO pg_read_all_data USING(kind='cases');", a.tenant_id())))
        .execute(pool)
        .await?;
    let login = reader_pool(pool).await?;
    let root = UserClient::from_fixed_pools(login.clone(), "primary".into(), Default::default());
    let service = root.evaluators("vigilo", Default::default()).await?;
    let limits = PageLimits::new(1, 4096)?;
    let client = service.user(a);
    let first = client.list_collections(id, limits, None).await?;
    let rows = client
        .list_collection_cases(id, "baseline", limits, None)
        .await?;
    assert!(matches!(
        service
            .user(b)
            .list_collections(id, limits, first.next.as_deref())
            .await,
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        service
            .user(b)
            .list_collection_cases(id, "baseline", limits, rows.next.as_deref())
            .await,
        Err(Error::InvalidInput(_))
    ));
    assert!(matches!(
        service
            .user(denied)
            .inspect_collection(id, "baseline")
            .await,
        Err(Error::EvaluatorNotFound(_))
    ));
    sqlx::raw_sql("ALTER POLICY reader ON evaluator_package_releases USING(false)")
        .execute(pool)
        .await?;
    assert!(matches!(
        client
            .list_collection_cases(id, "baseline", limits, rows.next.as_deref())
            .await,
        Err(Error::EvaluatorNotFound(_))
    ));
    login.close().await;
    assets::check_private_members(pool, id).await?;
    Ok(())
}

async fn reader_pool(pool: &sqlx::PgPool) -> Result<sqlx::PgPool> {
    let login = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|c, _| {
            Box::pin(async move {
                sqlx::query("SET ROLE pg_read_all_data").execute(c).await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await?;
    Ok(login)
}

impl Storage {
    pub(crate) async fn scoped_service(
        &self,
        pool: &sqlx::PgPool,
    ) -> Result<super::EvaluatorService> {
        let root = super::UserClient::from_fixed_pools(
            reader_pool(pool).await?,
            "primary".into(),
            Default::default(),
        );
        Ok(root
            .evaluators(
                "alpha",
                super::Options {
                    registry_storage: Some(self.binding.clone()),
                    ..Default::default()
                },
            )
            .await?)
    }
}
