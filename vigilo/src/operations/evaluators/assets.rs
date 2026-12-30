//! Versioned HTTP responses backed by authorized, exact registry reads.
//!
//! The host mounts this service on its HTTPS asset origin. Public requests use
//! a dedicated anonymous policy identity. Private requests use the authenticated
//! caller. The storage binding and object scope never come from an HTTP request.

mod render;

use std::{
    io::Cursor,
    pin::Pin,
    task::{
        Context as TaskContext,
        Poll,
    },
    time::Duration,
};

use ::http::{
    Response,
    header,
};
use percent_encoding::{
    AsciiSet,
    NON_ALPHANUMERIC,
    utf8_percent_encode,
};
use sqlx::types::Json;
use tokio::{
    io::{
        AsyncRead,
        AsyncSeekExt,
        ReadBuf,
    },
    sync::OwnedSemaphorePermit,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    EvaluatorClient,
    EvaluatorId,
    EvaluatorService,
    PackageObject,
    bounded,
    db,
    namespace,
};
use crate::{
    evaluator_package::{
        self,
        WASM,
        assets::{
            self,
            README,
        },
    },
    operations::{
        Error,
        UserContext,
    },
};

const ROUTE: &str = "/evaluators/";
const URL_ESCAPE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');
pub(super) const ARCHIVE: &str = "package.tar.gz";
const PUBLIC_CACHE: &str = "public, no-cache, must-revalidate";
const PRIVATE_CACHE: &str = "private, no-store";

/// Trusted adapter for a dedicated HTTPS origin. Clones share read admission.
#[derive(Clone)]
pub struct PackageAssets {
    service: EvaluatorService,
    origin: String,
    public_reader: Option<UserContext>,
    readers: std::sync::Arc<tokio::sync::Semaphore>,
}

impl EvaluatorService {
    /// Bind a HTTPS origin and optionally the host's anonymous reader identity.
    /// The identity must have database visibility only for public releases.
    pub async fn package_assets(
        &self,
        origin: &str,
        public_reader: Option<UserContext>,
    ) -> Result<PackageAssets, Error> {
        let origin = reqwest::Url::parse(origin)
            .ok()
            .filter(|url| {
                url.scheme() == "https"
                    && url.has_host()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.path() == "/"
                    && url.query().is_none()
                    && url.fragment().is_none()
            })
            .ok_or(Error::InvalidConfiguration(
                "expected a dedicated HTTPS asset origin",
            ))?
            .origin()
            .ascii_serialization();
        bounded(db::validate_table(
            self.client
                .database
                .pool()
                .await
                .map_err(Error::Dependency)?,
            "evaluator_package_releases",
        ))
        .await?;
        Ok(PackageAssets {
            service: self.clone(),
            origin,
            public_reader,
            readers: std::sync::Arc::new(tokio::sync::Semaphore::new(8)),
        })
    }
}

/// Read the already verified response incrementally. Dropping the body releases
/// its temporary file and the shared response permit.
pub struct PackageAssetBody {
    reader: Pin<Box<dyn AsyncRead + Send>>,
    _permit: OwnedSemaphorePermit,
}

impl AsyncRead for PackageAssetBody {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        self.get_mut().reader.as_mut().poll_read(cx, buffer)
    }
}

struct AssetPath {
    public: bool,
    id: EvaluatorId,
    file: Option<String>,
}

impl AssetPath {
    fn parse(path: &str) -> Result<Self, Error> {
        const INVALID: Error = Error::InvalidInput("invalid evaluator asset URL path");
        if path.len() > 4096 || path.contains(['?', '#']) {
            return Err(INVALID);
        }
        let mut parts = path.strip_prefix(ROUTE).ok_or(INVALID)?.split('/');
        let public = match parts.next() {
            Some("public") => true,
            Some("private") => false,
            _ => return Err(INVALID),
        };
        let mut component =
            || assets::decode_segment(parts.next().ok_or(INVALID)?).map_err(|_| INVALID);
        let (ns, name, version) = (component()?, component()?, component()?);
        let ns = match ns.as_str() {
            "~." => ".",
            "~.." => "..",
            "." | ".." => return Err(INVALID),
            ns => ns,
        };
        let id = EvaluatorId::parse(&format!("{ns}/{name}:{version}"))?;
        validate_identity(&id)?;
        if id.namespace() != ns || id.name() != name || id.version() != version {
            return Err(INVALID);
        }
        let file = match parts.next() {
            Some("archive") if parts.next().is_none() => None,
            Some("files") => {
                let path = parts
                    .map(assets::decode_segment)
                    .collect::<anyhow::Result<Vec<_>>>()
                    .map_err(|_| INVALID)?
                    .join("/");
                assets::member_path(&path).map_err(|_| INVALID)?;
                Some(path)
            }
            _ => return Err(INVALID),
        };
        Ok(Self { public, id, file })
    }
}

fn validate_identity(id: &EvaluatorId) -> Result<(), Error> {
    namespace(id.namespace())?;
    evaluator_package::validate_identity(id.name(), id.version())
        .map_err(|_| Error::InvalidInput("invalid evaluator asset identity"))
}

fn encode(part: &str) -> String {
    utf8_percent_encode(part, URL_ESCAPE).to_string()
}

impl PackageAssets {
    /// Construct a stable URL for a package member or, with no member, the
    /// original archive. URL construction grants no access to the release.
    pub fn url(
        &self,
        id: &EvaluatorId,
        member: Option<&str>,
        public: bool,
    ) -> Result<String, Error> {
        validate_identity(id)?;
        let base = self.release_url(id, public);
        if let Some(member) = member {
            assets::member_path(member)
                .map_err(|_| Error::InvalidInput("invalid package member"))?;
            Ok(file_url(&base, member))
        } else {
            Ok(base + "/archive")
        }
    }

    fn release_url(&self, id: &EvaluatorId, public: bool) -> String {
        let scope = if public { "public" } else { "private" };
        // URL parsers discard dot-only path segments, even when escaped.
        let ns = match id.namespace() {
            "." => "~.".to_owned(),
            ".." => "~..".to_owned(),
            ns => encode(ns),
        };
        format!(
            "{}{ROUTE}{scope}/{}/{}/{}",
            self.origin,
            ns,
            encode(id.name()),
            encode(id.version())
        )
    }

    /// Resolve a GET using the raw percent-encoded path, with any query removed.
    /// The host supplies trusted caller identity for private routes. The
    /// returned status and headers apply only after the complete object passes
    /// size and digest verification. Map denied or missing objects to HTTP 404
    /// and keep dependency errors private.
    pub async fn respond(
        &self,
        raw_path: &str,
        caller: Option<UserContext>,
        cancel: &CancellationToken,
    ) -> Result<Response<PackageAssetBody>, Error> {
        let path = AssetPath::parse(raw_path)?;
        let reader = if path.public {
            self.public_reader
        } else {
            caller
        }
        .ok_or_else(|| Error::EvaluatorNotFound(path.id.to_string()))?;
        let permit = self
            .readers
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Conflict("evaluator asset service is busy"))?;
        let client = self.service.user(reader);
        tokio::select! { biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            result = tokio::time::timeout(Duration::from_secs(120), self.read(client, path, permit)) =>
                result.map_err(|error| Error::Dependency(error.into()))?,
        }
    }

    async fn read(
        &self,
        client: EvaluatorClient,
        path: AssetPath,
        permit: OwnedSemaphorePermit,
    ) -> Result<Response<PackageAssetBody>, Error> {
        let (registry, attempt, binding, object) = bounded(async {
            let mut c = client.connection().await?;
            let result = lookup(&mut c, &path).await?;
            c.finish().await?;
            Ok(result)
        })
        .await?;
        let store = client
            .runtime
            .registry_storage()
            .await
            .map_err(Error::Dependency)?;
        let member = path.file.as_deref();
        let media = store.validate_member(
            registry,
            attempt,
            &binding,
            &object,
            member,
            client.runtime.options.package_limits,
        )?;
        let s3 = store.transport().await.map_err(Error::Dependency)?;
        let (reader, length, media, permit): (Pin<Box<dyn AsyncRead + Send>>, _, _, _) =
            if member == Some(README) {
                let mut bytes = Vec::new();
                let (digest, _) = s3
                    .registry_copy(
                        &object.key,
                        object.bytes,
                        Some(&object.revision),
                        &mut bytes,
                    )
                    .await
                    .map_err(Error::Dependency)?;
                if bytes.len() as u64 != object.bytes || digest.to_hex().as_str() != object.blake3 {
                    return Err(Error::Conflict("evaluator asset digest differs"));
                }
                let base = self.release_url(&path.id, path.public);
                let (document, permit) = tokio::task::spawn_blocking(move || {
                    render::readme(&bytes, |path| file_url(&base, path))
                        .map(|document| (document, permit))
                })
                .await
                .map_err(|error| Error::Dependency(error.into()))?
                .map_err(Error::Dependency)?;
                let length = document.len() as u64;
                (
                    Box::pin(Cursor::new(document)),
                    length,
                    "text/html; charset=utf-8",
                    permit,
                )
            } else {
                let file = tempfile::tempfile().map_err(|error| Error::Dependency(error.into()))?;
                let mut file = tokio::fs::File::from_std(file);
                let (digest, _) = s3
                    .registry_copy(&object.key, object.bytes, Some(&object.revision), &mut file)
                    .await
                    .map_err(Error::Dependency)?;
                if digest.to_hex().as_str() != object.blake3 {
                    return Err(Error::Conflict("evaluator asset digest differs"));
                }
                file.rewind()
                    .await
                    .map_err(|error| Error::Dependency(error.into()))?;
                (Box::pin(file), object.bytes, media, permit)
            };
        let disposition = if member == Some(README) || inline_image(media) {
            "inline".into()
        } else {
            let name = member.map_or_else(
                || format!("{}-{}.tar.gz", path.id.name(), path.id.version()),
                |path| path.rsplit('/').next().expect("validated path").to_owned(),
            );
            format!("attachment; filename*=UTF-8''{}", encode(&name))
        };
        Response::builder()
            .header(header::CONTENT_TYPE, media)
            .header(header::CONTENT_LENGTH, length)
            .header(header::CONTENT_DISPOSITION, disposition)
            .header(header::CACHE_CONTROL, if path.public { PUBLIC_CACHE } else { PRIVATE_CACHE })
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
            .header(header::REFERRER_POLICY, "no-referrer")
            .header(header::CONTENT_SECURITY_POLICY,
                "sandbox allow-same-origin allow-downloads; default-src 'none'; img-src 'self'; base-uri 'none'; form-action 'none'")
            .body(PackageAssetBody { reader, _permit: permit })
            .map_err(|error| Error::Dependency(error.into()))
    }
}

impl super::RegistryBinding {
    /// Check the registered owner, exact attempt path and media limits before
    /// either an HTTP download or a local transfer may open the object.
    pub(super) fn validate_member(
        &self,
        registry: Uuid,
        attempt: Uuid,
        binding: &str,
        object: &PackageObject,
        member: Option<&str>,
        limits: super::PackageLimits,
    ) -> Result<&'static str, Error> {
        let base = format!("evaluators/v1/{binding}/attempts/{registry}/{attempt}/");
        let suffix = object.key.strip_prefix(&base);
        let owns_key = match member {
            None => suffix == Some(ARCHIVE),
            Some(WASM) => suffix == Some(WASM),
            Some(_) => suffix
                .and_then(|key| key.strip_prefix("files/"))
                .is_some_and(|index| index.len() >= 4 && index.bytes().all(|b| b.is_ascii_digit())),
        };
        if binding != self.storage_hash() || !owns_key {
            return Err(Error::Conflict(
                "evaluator asset binding or ownership differs",
            ));
        }

        let (media, max_bytes) = match member {
            None => ("application/gzip", limits.archive_bytes),
            Some(WASM) => ("application/wasm", limits.wasm_bytes),
            Some(README) => ("text/markdown", limits.readme_bytes),
            Some(evaluator_package::MANIFEST) => {
                ("application/toml", evaluator_package::MAX_MANIFEST)
            }
            Some(file) => (
                assets::asset_media_type(file).map_err(Error::Dependency)?,
                limits.asset_bytes,
            ),
        };
        if media != object.media_type || object.bytes > max_bytes {
            return Err(Error::Conflict("evaluator asset media or size differs"));
        }
        Ok(media)
    }
}

fn file_url(base: &str, member: &str) -> String {
    let member = member.split('/').map(encode).collect::<Vec<_>>().join("/");
    format!("{base}/files/{member}")
}

fn inline_image(media: &str) -> bool {
    matches!(media, "image/png" | "image/jpeg" | "image/webp")
}

async fn lookup(
    connection: &mut sqlx::PgConnection,
    path: &AssetPath,
) -> anyhow::Result<(Uuid, Uuid, String, PackageObject)> {
    let row: Option<(Uuid, Uuid, String, Option<Json<PackageObject>>)> = sqlx::query_as(
        "SELECT s.id, r.attempt_id, r.descriptor->>'storage_binding',
                CASE WHEN $4::text IS NULL THEN r.descriptor->'archive'
                     WHEN $4 = 'evaluator.wasm' THEN r.descriptor->'wasm'
                     ELSE r.descriptor->'files'->$4 END
         FROM evaluators e
         JOIN evaluator_package_releases r ON r.attempt_id = e.id AND e.registry_ref=r.registry_ref
         CROSS JOIN evaluator_package_registry s
         WHERE s.singleton AND e.registry_ref=vigilo_evaluator_reference($1,$2,$3)
           AND e.state <> 'removed'",
    )
    .bind(path.id.namespace())
    .bind(path.id.name())
    .bind(path.id.version())
    .bind(path.file.as_deref())
    .fetch_optional(connection)
    .await?;
    let Some((registry, attempt, binding, Some(Json(object)))) = row else {
        return Err(Error::EvaluatorNotFound(path.id.to_string()).into());
    };
    Ok((registry, attempt, binding, object))
}

#[cfg(all(test, feature = "evaluator-abi-fixtures"))]
pub(super) async fn check_private_members(
    pool: &sqlx::PgPool,
    id: &EvaluatorId,
) -> anyhow::Result<()> {
    let mut c = pool.acquire().await?;
    for name in [
        "private.png",
        "baseline.jsonl",
        "inventory.jsonl",
        "cases/00000",
    ] {
        let path = AssetPath {
            public: false,
            id: id.clone(),
            file: Some(name.into()),
        };
        let error = lookup(&mut c, &path).await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::EvaluatorNotFound(_))
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asset_routes_preserve_dot_only_namespaces_without_path_normalization() {
        assert!(AssetPath::parse("/evaluators/public/%2e%2e/name/1.2.3/archive").is_err());
        let path = AssetPath::parse("/evaluators/public/~../name/1.2.3/archive").unwrap();
        assert_eq!(path.id.namespace(), "..");
        assert!(path.file.is_none());
    }
}
