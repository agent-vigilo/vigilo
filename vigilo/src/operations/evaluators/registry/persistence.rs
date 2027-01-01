//! Short indexed release lookups and transactional ownership claims.

use super::*;

#[derive(sqlx::FromRow)]
struct Lookup {
    publication_id: String,
    release: Option<Json<PackageRelease>>,
    #[sqlx(flatten)]
    origin: publication_signatures::RetainedOrigin,
}

impl PackageRegistry {
    /// All terminal reuse decisions pass through the same visible, immutable
    /// release. Check the caller's proof after releasing the database connection.
    pub(super) async fn existing(
        &self,
        request: &PackageUploadRequest,
        authorization: &Authorization,
    ) -> Result<Option<PackageRelease>, Error> {
        bounded(async {
            let mut connection = self.client.connection().await?;
            static QUERY: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
                format!("SELECT r.publication_id, CASE WHEN r.publication_id = $4 AND e.state <> 'removed'
                           THEN r.descriptor || jsonb_build_object('evaluator', {}, 'publication_id', r.publication_id) END AS release,
                           r.publisher_key_id, r.official_manifest_digest, r.official_signer_id,
                           vigilo_evaluator_signer_der(r.publisher_key_id) AS signer_der
                           FROM evaluator_package_releases r JOIN evaluators e ON e.id = r.attempt_id AND e.registry_ref=r.registry_ref
                          WHERE r.registry_ref=vigilo_evaluator_reference($1,$2,$3)", db::DESCRIPTOR)
            });
            let found: Option<Lookup> = sqlx::query_as(QUERY.as_str())
            .bind(&request.evaluator.namespace)
            .bind(&request.evaluator.name)
            .bind(&request.evaluator.version)
            .bind(request.publication_id.to_string())
            .fetch_optional(&mut *connection)
            .await?;
            connection.finish().await?;
            let Some(Lookup{publication_id, release, origin}) = found else {
                return Ok(None);
            };
            let pin: PublicationId = publication_id.parse()?;
            if request.publication_id != pin {
                return Err(
                    Error::Conflict("evaluator version already has a different package").into(),
                );
            }
            let Json(release) =
                release.ok_or(Error::Conflict("evaluator release is unavailable"))?;
            anyhow::ensure!(
                pin == release.publication_id
                    && self.storage.binding == release.storage_binding,
                "published evaluator storage binding or publication ID differs"
            );
            if release.archive.bytes != request.archive_bytes || release.archive.blake3 != request.archive_blake3 {
                return Err(Error::Conflict("evaluator version has a different archive").into());
            }
            authorization.verify_replay(&request.evaluator,&release.archive.blake3,origin)?;
            Ok(Some(release))
        })
        .await
    }

    pub(super) async fn claim_attempt(
        &self,
        connection: &mut sqlx::PgConnection,
        attempt: UploadAttempt,
        publish_before: i64,
    ) -> anyhow::Result<bool> {
        let caller = self.client.caller;
        let claimed = sqlx::query(
            "INSERT INTO evaluator_package_claims (attempt_id, published, tenant_id, actor_id)
                 SELECT $1, true, $2, $3 WHERE clock_timestamp() < to_timestamp($4::bigint)
                 ON CONFLICT (attempt_id) DO NOTHING",
        )
        .bind(attempt.id)
        .bind(caller.map(UserContext::tenant_id))
        .bind(caller.map(UserContext::actor_id))
        .bind(publish_before)
        .execute(connection)
        .await?
        .rows_affected();
        Ok(claimed == 1)
    }

    /// Claim and manifest become visible in the same transaction. Any loss of
    /// the commit acknowledgement leaves the durable marker for reconciliation.
    pub(super) async fn commit(
        &self,
        attempt: UploadAttempt,
        publish_before: i64,
        release: &PackageRelease,
        authorization: &Authorization,
        cases: (Option<&evaluator_package::companions::Summary>, bool),
        mut guard: Option<&mut official::InstallGuard<'_>>,
    ) -> Result<bool, Error> {
        bounded(async {
            let caller = self.client.caller;
            let mut tx = db::Connection::transaction(self.client.database.pool().await?, caller).await?;
            let (suite, local) = cases;
            if let Some(guard) = guard.as_ref() {
                let db::Connection::User(transaction) = &mut tx else {
                    anyhow::bail!("installation requires a transaction")
                };
                guard.fence(transaction).await?;
            }
            if !self.claim_attempt(&mut tx,attempt,publish_before).await? {return Ok(false);}
            let verified = authorization.verify(&mut tx, &EvaluatorId::parse(&format!(
                "{}/{}:{}", release.evaluator.namespace, release.evaluator.name, release.evaluator.version
            ))?, &release.archive.blake3).await?;
            let evidence = verified.evidence();
            let (publisher_key, manifest, official_signer) = match evidence {
                PublicationEvidence::Publisher { key_id, .. } => (Some(key_id), None, None),
                PublicationEvidence::Official { manifest_digest, signer_id, .. } => (None, Some(manifest_digest), Some(signer_id)),
            };
            // Either the reference or the publication ID can lose the race.
            // Roll back this claim and recover only by the caller-visible reference.
            let inserted = sqlx::query(
                "INSERT INTO evaluator_package_releases
                   (namespace, name, version, attempt_id, tenant_id, publication_id, descriptor, publisher_key_id, official_manifest_digest,suite,official_signer_id)
                 SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9,$11,$12 WHERE clock_timestamp() < to_timestamp($10::bigint)
                 ON CONFLICT DO NOTHING",
            )
            .bind(&release.evaluator.namespace)
            .bind(&release.evaluator.name)
            .bind(&release.evaluator.version)
            .bind(attempt.id)
            .bind(caller.map(UserContext::tenant_id))
            .bind(release.publication_id.to_string())
            .bind(Json(serde_json::json!({
                "archive": release.archive,
                "wasm": release.wasm,
                "files": release.files,
                "storage_binding": release.storage_binding,
                "publication_evidence": evidence,
            })))
            .bind(publisher_key)
            .bind(manifest)
            .bind(publish_before).bind(suite.map(Json))
            .bind(official_signer)
            .execute(&mut *tx)
            .await.map_err(|err| {
                if err.as_database_error().is_some_and(|db| db.code().as_deref() == Some("VGP01")) {
                    anyhow::Error::new(Error::Conflict("publisher version already bound to another publication"))
                } else {
                    super::super::signing_keys::admission_error(err)
                }
            })?
            .rows_affected();
            if inserted == 0 {
                return Ok(false);
            }
            sqlx::query(
                "INSERT INTO evaluators (
                    id, namespace, name, version, content_hash, wasm_size_bytes,
                    interface_name, interface_version, wit_world, abi_contract_hash, abi_adapter,
                    runtime, runtime_version, runtime_fingerprint, description, tags, metadata,
                    state, state_reason, created_at, updated_at,collection_count,case_count
                 )
                 SELECT id, namespace, name, version, content_hash, wasm_size_bytes,
                    interface_name, interface_version, wit_world, abi_contract_hash, abi_adapter,
                    runtime, runtime_version, runtime_fingerprint, description, tags, metadata,
                    state, state_reason, created_at, updated_at,collection_count,case_count
                   FROM jsonb_populate_record(NULL::evaluators, $1)"
            ).bind(Json(&release.evaluator)).execute(&mut *tx).await?;
            if local && manifest.is_some() {
                sqlx::query("INSERT INTO evaluator_official_suites(release_id,attempt_id) VALUES ($1,$1)")
                    .bind(attempt.id).execute(&mut *tx).await?;
            }
            if let Some(guard) = guard.take() {
                guard.committing()?;
            }
            tx.finish().await?;
            Ok(true)
        })
        .await
    }
}

/// Use two set-based statements: the second observes claims that committed
/// while the first statement waited for a conflicting insert.
pub(super) async fn claim_cleanup(
    database: &Database,
    attempts: &[UploadAttempt],
) -> Result<(Uuid, BTreeMap<Uuid, bool>), Error> {
    bounded(async {
        let mut tx = database.pool().await?.begin().await?;
        // A deployment policy hiding rows from this role must abort cleanup.
        let (_, registry): (String, Uuid) = sqlx::query_as(
            "SELECT set_config('row_security', 'off', true), id FROM evaluator_package_registry WHERE singleton",
        ).fetch_one(&mut *tx).await?;
        let (ids, expires): (Vec<_>, Vec<_>) = attempts.iter()
            .filter(|attempt| attempt.registry == registry)
            .map(|attempt| (attempt.id, attempt.reclaim_after))
            .unzip();
        if ids.is_empty() {
            return Ok((registry, BTreeMap::new()));
        }
        sqlx::query(
            "INSERT INTO evaluator_package_claims (attempt_id, published)
             SELECT id, false FROM unnest($1::uuid[], $2::bigint[]) AS attempt(id, expiry)
             WHERE clock_timestamp() >= to_timestamp(expiry)
             ORDER BY id
             ON CONFLICT (attempt_id) DO NOTHING",
        )
        .bind(&ids)
        .bind(&expires)
        .execute(&mut *tx)
        .await?;
        let rows: Vec<(Uuid, bool)> = sqlx::query_as(
            "SELECT attempt_id, published FROM evaluator_package_claims WHERE attempt_id = ANY($1)",
        )
        .bind(&ids)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok((registry, rows.into_iter().collect()))
    })
    .await
}
