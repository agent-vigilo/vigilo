//! Restricted point reads of original response bytes. Control selects the
//! current database and physical storage. Local admission and both parent
//! records must be visible under the same caller. The host separately grants
//! content access. Database transactions end before any resource resolution.
//! Integrity verification finishes before the first byte reaches the sink.

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::Duration,
};

use tokio::{
    io::{
        AsyncReadExt,
        AsyncWrite,
        AsyncWriteExt,
    },
    sync::Semaphore,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    Domain,
    ExecutionRef,
    reader,
};
use crate::{
    blob_storage::{
        BlobStorage,
        Budget,
    },
    contracts::{
        case_storage::validate_digest,
        response_retention::{
            RetainedResponse,
            objects::{
                Location,
                Original,
            },
        },
    },
    db::scope,
    models::run_chunk::RUN_SHARD_COUNT,
    operations::{
        Error,
        UserClient,
        UserConfig,
        UserContext,
        resources::{
            self,
            Resolver,
            ResponseRequest,
        },
    },
};

const BLOCK: usize = 64 * 1024;

/// Dedicated read-only credentials. Metadata and sensitive export readers
/// retain their own narrower column sets and never open response storage.
#[derive(Clone)]
pub struct ResponseClient {
    client: UserClient,
    host: Arc<dyn Resolver>,
    slots: Arc<Semaphore>,
    credentials: Arc<Semaphore>,
}

/// Only a successful body outcome commits a delivery. Content type is untrusted
/// agent metadata and must not be copied directly into a response header.
#[derive(Debug, PartialEq, Eq)]
pub enum OriginalResponse {
    /// No original was captured for this visible attempt.
    Absent,
    /// The retention policy omitted the original.
    Summary,
    /// Includes a captured zero-byte response.
    Body {
        byte_count: u64,
        blake3: String,
        content_type: Option<String>,
    },
}

pub(super) fn columns() -> serde_json::Value {
    serde_json::json!({
        "runs":["tenant_id","id","status","profile_hash"],
        "run_storage_versions":["tenant_id","run_id","binding","object_key","reference"],
        "run_plans":["tenant_id","run_id","storage_binding_hash","recovered_binding_hash","storage_version","status","execution_requested"],
        "shard_placements":["tenant_id","run_id","run_shard","database_alias","write_epoch","route_version","status"],
        "database_placements":["alias","role","status"],
        "local_shard_admissions":["tenant_id","run_id","run_shard","database_alias","write_epoch","state"],
        "executions":["tenant_id","run_id","run_shard","id","case_hash"],
        "execution_attempts":["tenant_id","run_id","run_shard","execution_id","id","response_evidence"]
    })
}

#[derive(sqlx::FromRow, PartialEq, Eq)]
struct Route {
    database_alias: String,
    write_epoch: i64,
    route_version: i64,
    original: String,
    active: String,
    storage_version: i64,
    profile_hash: String,
}

fn database(error: sqlx::Error) -> Error {
    Error::Dependency(error.into())
}

impl ResponseClient {
    /// Supply a dedicated fixed-role login and trusted host resolver.
    pub fn new(config: UserConfig, host: Arc<dyn Resolver>) -> Result<Self, Error> {
        Self::with_trusted_policy_functions(config, host, BTreeMap::new())
    }

    /// Policy helpers follow the same per-alias trust rules as the export clients.
    pub fn with_trusted_policy_functions(
        config: UserConfig,
        host: Arc<dyn Resolver>,
        functions: BTreeMap<String, Vec<String>>,
    ) -> Result<Self, Error> {
        Ok(Self {
            client: UserClient::new_export(config, Domain::Response, functions)?,
            host,
            credentials: Arc::new(Semaphore::new(4)),
            slots: Arc::new(Semaphore::new(4)),
        })
    }

    pub async fn close(&self) {
        reader::close(&self.client).await;
    }

    /// Stream one original after host authorization and digest verification.
    /// Set a positive byte budget up to 16 MiB. Output uses at most 64 KiB
    /// per write. On cancellation, timeout or sink failure discard any prefix
    /// already delivered. The caller owns flushing and closing the sink.
    pub async fn read_response(
        &self,
        caller: UserContext,
        execution: ExecutionRef,
        attempt_id: Uuid,
        max_bytes: u64,
        sink: &mut (impl AsyncWrite + Unpin),
        cancel: &CancellationToken,
    ) -> Result<OriginalResponse, Error> {
        if !(1..=crate::contracts::evaluator::stream::MAX_BYTES).contains(&max_bytes)
            || !(0..RUN_SHARD_COUNT).contains(&execution.run_shard)
            || attempt_id.is_nil()
            || execution.execution_id.is_nil()
            || execution.run_id.is_nil()
        {
            return Err(Error::InvalidInput(
                "invalid original response reference or byte limit",
            ));
        }
        let budget = Budget::standard();
        let operation = async {
            let _permit = self
                .slots
                .acquire()
                .await
                .map_err(|e| Error::Dependency(e.into()))?;
            let route = self.route(caller, execution).await?;
            let evidence = self.evidence(caller, execution, attempt_id, &route).await?;
            let request = ResponseRequest {
                caller,
                execution,
                attempt_id,
                binding_hash: route.active.clone(),
            };
            let binding = tokio::time::timeout(
                Duration::from_secs(10),
                self.host.response_binding(request.clone()),
            )
            .await
            .map_err(|e| Error::Dependency(e.into()))?
            .map_err(|e| match e {
                resources::Error::Denied => Error::AttemptNotFound(attempt_id),
                other => Error::Dependency(other.into()),
            })?;
            if binding.request != request {
                return Err(Error::InvalidConfiguration(
                    "response authorization mismatch",
                ));
            }
            let Some(packet) = evidence else {
                return Ok(OriginalResponse::Absent);
            };
            let (length, digest, content_type) =
                match packet.original().map_err(Error::Dependency)? {
                    Original::Absent => return Ok(OriginalResponse::Absent),
                    Original::Summary => return Ok(OriginalResponse::Summary),
                    Original::Body {
                        length,
                        digest,
                        content_type,
                    } => (length, digest, content_type),
                };
            if length > max_bytes {
                return Err(Error::InvalidInput("original response exceeds byte limit"));
            }
            if let Some(loc) = packet.location() {
                loc.check(caller.tenant_id(), execution.run_id, execution.run_shard)
                    .map_err(Error::Dependency)?;
                if loc.binding != route.original
                    || loc.object.storage_alias != binding.owner.alias()
                {
                    return Err(Error::Conflict("response storage identity mismatch"));
                }
                if self.route(caller, execution).await? != route {
                    return Err(Error::Conflict("response placement changed"));
                }
                let mut location = loc.clone();
                if route.active != route.original {
                    use crate::db::workflows::run_storage;
                    let mut tx = scope::begin_read(&self.client.control, caller, execution.run_id)
                        .await
                        .map_err(database)?;
                    let pins = run_storage::versions(
                        &mut tx,
                        caller.tenant_id(),
                        execution.run_id,
                        &route.active,
                        &[&loc.object.key],
                    )
                    .await
                    .map_err(Error::Dependency)?;
                    tx.commit().await.map_err(database)?;
                    location.object = run_storage::physical(&loc.object, &route.active, &pins)
                        .map_err(Error::Dependency)?;
                }
                let owner = crate::context::resources::response_owner(
                    binding.owner,
                    self.host.clone(),
                    self.credentials.clone(),
                    request,
                )
                .map_err(Error::Dependency)?;
                let store = owner
                    .reader(Default::default(), budget, cancel)
                    .await
                    .map_err(Error::Dependency)?;
                deliver(
                    store.as_ref(),
                    &location,
                    length,
                    digest,
                    sink,
                    budget,
                    cancel,
                )
                .await
                .map_err(|_| {
                    if cancel.is_cancelled() {
                        Error::Cancelled
                    } else {
                        Error::Dependency(anyhow::anyhow!("original response delivery failed"))
                    }
                })?;
            }
            Ok(OriginalResponse::Body {
                byte_count: length,
                blake3: digest.to_owned(),
                content_type: content_type.map(str::to_owned),
            })
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            result = tokio::time::timeout_at(budget.deadline, Box::pin(operation)) =>
                result.map_err(|e| Error::Dependency(e.into()))?,
        }
    }

    async fn route(&self, caller: UserContext, execution: ExecutionRef) -> Result<Route, Error> {
        let mut tx = scope::begin_read(&self.client.control, caller, execution.run_id)
            .await
            .map_err(database)?;
        let route = sqlx::query_as::<_, Route>(
            "SELECT s.database_alias,s.write_epoch,s.route_version,r.profile_hash,
                    p.storage_binding_hash AS original,p.storage_version,
                    COALESCE(p.recovered_binding_hash,p.storage_binding_hash) AS active
             FROM runs r JOIN run_plans p ON p.run_id=r.id AND p.tenant_id=r.tenant_id
             JOIN shard_placements s ON s.run_id=r.id AND s.tenant_id=r.tenant_id
             JOIN database_placements d ON d.alias=s.database_alias
             WHERE r.tenant_id=$1 AND r.id=$2 AND s.run_shard=$3
               AND p.status='ready' AND p.execution_requested
               AND (r.status='completed' OR p.recovered_binding_hash IS NULL)
               AND s.status='active' AND d.role IN ('shard','control_and_shard')
               AND d.status IN ('active','draining')",
        )
        .bind(caller.tenant_id())
        .bind(execution.run_id)
        .bind(execution.run_shard)
        .fetch_optional(&mut *tx)
        .await
        .map_err(database)?
        .ok_or(Error::ExecutionNotFound(execution.execution_id))?;
        tx.commit().await.map_err(database)?;
        validate_digest(&route.original).map_err(Error::Dependency)?;
        validate_digest(&route.active).map_err(Error::Dependency)?;
        Ok(route)
    }

    async fn evidence(
        &self,
        caller: UserContext,
        execution: ExecutionRef,
        attempt: Uuid,
        route: &Route,
    ) -> Result<Option<RetainedResponse>, Error> {
        let pool = reader::execution_pool(&self.client, &route.database_alias)?;
        let mut tx = scope::begin_read(&pool, caller, execution.run_id)
            .await
            .map_err(database)?;
        let row = sqlx::query_as::<_, (String, Option<Uuid>, Option<serde_json::Value>)>(
            "SELECT e.case_hash,a.id,a.response_evidence FROM executions e
             JOIN local_shard_admissions l USING(tenant_id,run_id,run_shard)
             LEFT JOIN execution_attempts a ON a.tenant_id=e.tenant_id AND a.run_id=e.run_id
                AND a.run_shard=e.run_shard AND a.execution_id=e.id AND a.id=$5
             WHERE e.tenant_id=$1 AND e.run_id=$2 AND e.run_shard=$3 AND e.id=$4
               AND l.database_alias=$6 AND l.write_epoch=$7 AND l.state='open'",
        )
        .bind(caller.tenant_id())
        .bind(execution.run_id)
        .bind(execution.run_shard)
        .bind(execution.execution_id)
        .bind(attempt)
        .bind(&route.database_alias)
        .bind(route.write_epoch)
        .fetch_optional(&mut *tx)
        .await
        .map_err(database)?;
        tx.commit().await.map_err(database)?;
        let (case, visible, value) = row.ok_or(Error::ExecutionNotFound(execution.execution_id))?;
        visible.ok_or(Error::AttemptNotFound(attempt))?;
        let Some(value) = value else { return Ok(None) };
        let packet =
            RetainedResponse::manifest(value, execution.run_id, execution.execution_id, attempt)
                .map_err(Error::Dependency)?;
        if packet.owner().case_hash != case || packet.owner().profile_hash != route.profile_hash {
            return Err(Error::Conflict("response provenance mismatch"));
        }
        Ok(Some(packet))
    }
}

/// Buffered originals occupy the member prefix. Streamed originals have
/// dedicated objects which the adapter verifies into a private file.
async fn deliver(
    store: &dyn BlobStorage,
    loc: &Location,
    length: u64,
    digest: &str,
    sink: &mut (impl AsyncWrite + Unpin),
    budget: Budget,
    cancel: &CancellationToken,
) -> anyhow::Result<()> {
    if loc.streamed {
        let file = store.read(&loc.object, budget, cancel).await?;
        let mut reader = file.reader().await?;
        let mut buffer = vec![0; BLOCK];
        let mut remaining = length;
        while remaining > 0 {
            let n = remaining.min(BLOCK as u64) as usize;
            reader.read_exact(&mut buffer[..n]).await?;
            anyhow::ensure!(!cancel.is_cancelled(), "delivery cancelled");
            sink.write_all(&buffer[..n]).await?;
            remaining -= n as u64;
        }
    } else {
        let data = store
            .member(&loc.object, loc.offset, length, digest, budget, cancel)
            .await?;
        for chunk in data.chunks(BLOCK) {
            anyhow::ensure!(!cancel.is_cancelled(), "delivery cancelled");
            sink.write_all(chunk).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::{
        case_storage::{
            ObjectRef,
            StorageFormat,
        },
        evaluator::stream::Writer,
        response_retention::tests::packet,
        run::PersistenceMode,
    };

    #[tokio::test]
    async fn streamed_original_verifies_before_delivery_and_propagates_sink_failure()
    -> anyhow::Result<()> {
        let bytes = vec![42; 4 * 1024 * 1024 + 1];
        let length = bytes.len() as u64;
        let mut writer = Writer::start("application/pdf", length).await?;
        for part in bytes.chunks(BLOCK) {
            writer.append(part).await?;
        }
        let template = packet(
            Uuid::now_v7(),
            Uuid::now_v7(),
            Uuid::now_v7(),
            PersistenceMode::Full,
        );
        let mut response = RetainedResponse::capture_stream(
            template.owner().clone(),
            PersistenceMode::Full,
            writer.finish().await?,
            None,
        )?;
        let store = crate::blob_storage::test_store().await;
        let cancel = CancellationToken::new();
        let budget = Budget::standard();
        let object = ObjectRef::for_bytes(
            "tests".into(),
            "responses/movie".into(),
            StorageFormat::ResponsePack,
            &bytes,
            &Default::default(),
        )?;
        let object = store
            .create(
                &object,
                Box::new(std::io::Cursor::new(bytes.clone())),
                budget,
                &cancel,
            )
            .await?;
        response.attach(Location {
            object,
            offset: 0,
            length,
            streamed: true,
            binding: "a".repeat(64),
            upload_id: Uuid::now_v7(),
        })?;
        let Original::Body {
            length,
            digest,
            content_type,
        } = response.original()?
        else {
            panic!("missing media")
        };
        assert_eq!(content_type, Some("application/pdf"));
        let loc = response.location().unwrap();
        let mut output = Vec::new();
        let mut corrupt = loc.clone();
        corrupt.object.digest = "b".repeat(64);
        assert!(
            deliver(
                store.as_ref(),
                &corrupt,
                length,
                digest,
                &mut output,
                budget,
                &cancel
            )
            .await
            .is_err()
        );
        assert!(output.is_empty());
        let (mut closed, receiver) = tokio::io::duplex(1);
        drop(receiver);
        assert!(
            deliver(
                store.as_ref(),
                loc,
                length,
                digest,
                &mut closed,
                budget,
                &cancel
            )
            .await
            .is_err()
        );
        deliver(
            store.as_ref(),
            loc,
            length,
            digest,
            &mut output,
            budget,
            &cancel,
        )
        .await?;
        assert!(output == bytes);
        Ok(())
    }
}
