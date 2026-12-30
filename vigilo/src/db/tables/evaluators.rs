//! Evaluator registry table access.
//!
//! Evaluator rows contain identity, runtime compatibility and lifecycle
//! metadata. Registry storage owns the Wasm bytes.

use sqlx::PgPool;
use uuid::Uuid;

#[cfg(test)]
use crate::models::evaluator::EvaluatorDraft;
use crate::models::evaluator::{
    Evaluator,
    EvaluatorPatch,
    EvaluatorState,
};

/// Minimal evaluator metadata needed to bind a run profile to executable code.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct EvaluatorRuntimeMetadata {
    pub(crate) namespace: String,
    pub(crate) name: String,
    pub(crate) version: String,
    pub(crate) id: Uuid,
    pub(crate) state: EvaluatorState,
    pub(crate) interface_version: String,
    pub(crate) interface_name: String,
    pub(crate) wit_world: String,
    pub(crate) content_hash: String,
    pub(crate) wasm_size_bytes: i64,
    pub(crate) abi_contract_hash: String,
    pub(crate) abi_adapter: String,
    pub(crate) runtime: String,
    pub(crate) runtime_version: String,
    pub(crate) runtime_fingerprint: String,
}

/// A signed release visible through both the release and catalog policies.
#[derive(sqlx::FromRow)]
pub(crate) struct SelectedRelease {
    #[sqlx(flatten)]
    pub metadata: EvaluatorRuntimeMetadata,
    pub publication_id: String,
    ordinal: i64,
}

impl SelectedRelease {
    pub fn reference(&self) -> String {
        let m = &self.metadata;
        format!("{}/{}:{}", m.namespace, m.name, m.version)
    }
}

/// One ordered lookup in the supplied caller scope. Disjoint probes prevent
/// missing or invisible pins from falling back to a writable handle.
pub(crate) async fn select_releases<'e, E: sqlx::Executor<'e, Database = sqlx::Postgres>>(
    db: E,
    selectors: &[crate::contracts::evaluator_ref::EvaluatorSelector],
) -> anyhow::Result<Vec<SelectedRelease>> {
    anyhow::ensure!(
        selectors.len() <= super::evaluator_http_policies::MAX_EVALUATORS,
        "too many evaluator selectors"
    );
    if selectors.is_empty() {
        return Ok(Vec::new());
    }
    let references: Vec<_> = selectors.iter().map(|s| s.reference()).collect();
    let pins: Vec<_> = selectors
        .iter()
        .map(|s| s.publication_id().map(|p| p.to_string()))
        .collect();
    let releases = sqlx::query_as::<_, SelectedRelease>(
        r#"SELECT r.ordinal, m.publication_id, e.namespace,e.name,e.version,e.id,e.state,
           e.interface_version,e.interface_name,e.wit_world,e.content_hash,e.wasm_size_bytes,
           e.abi_contract_hash,e.abi_adapter,e.runtime,e.runtime_version,e.runtime_fingerprint
        FROM unnest($1::text[],$2::text[]) WITH ORDINALITY AS r(reference,pin,ordinal)
        CROSS JOIN LATERAL (
            SELECT attempt_id,registry_ref,publication_id FROM evaluator_package_releases
            WHERE r.pin IS NULL AND registry_ref=r.reference
            UNION ALL
            SELECT attempt_id,registry_ref,publication_id FROM evaluator_package_releases
            WHERE r.pin IS NOT NULL AND publication_id=r.pin
            LIMIT 1
        ) m
        JOIN evaluators e ON e.id=m.attempt_id AND e.registry_ref=m.registry_ref
        ORDER BY r.ordinal"#,
    )
    .bind(references)
    .bind(pins)
    .fetch_all(db)
    .await?;
    if releases.len() != selectors.len() {
        // The first missing ordinal identifies only caller-supplied text.
        // Missing and inaccessible publications have the same diagnostic.
        if let Some((_, selector)) = selectors.iter().enumerate().find(|(i, _)| {
            releases
                .get(*i)
                .is_none_or(|row| row.ordinal != *i as i64 + 1)
        }) && selector.publication_id().is_none()
        {
            anyhow::bail!(
                "unpublished evaluator or unavailable release '{}'",
                selector.reference()
            );
        }
        anyhow::bail!("evaluator release unavailable");
    }
    for (i, (selector, release)) in selectors.iter().zip(&releases).enumerate() {
        let signed = release.reference();
        anyhow::ensure!(
            release.ordinal == i as i64 + 1 && selector.matches(&signed),
            "evaluator release unavailable"
        );
        if selector.reference() != signed {
            tracing::warn!(requested=selector.reference(),resolved=%signed,"evaluator publication resolved to a different namespace");
        }
    }
    Ok(releases)
}

/// Loads runtime metadata for a batch of fully qualified evaluator identities.
///
/// Identities are passed as `(namespace, name, version)` tuples and resolved in
/// one query so run creation and execution do not perform per-evaluator lookups.
pub(crate) async fn select_evaluator_runtime_metadata_by_identities<
    'e,
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
>(
    db: E,
    identities: &[(String, String, String)],
) -> anyhow::Result<Vec<EvaluatorRuntimeMetadata>> {
    if identities.is_empty() {
        return Ok(Vec::new());
    }

    let namespaces = identities.iter().map(|v| v.0.clone()).collect::<Vec<_>>();
    let names = identities.iter().map(|v| v.1.clone()).collect::<Vec<_>>();
    let versions = identities.iter().map(|v| v.2.clone()).collect::<Vec<_>>();

    let rows = sqlx::query_as::<_, EvaluatorRuntimeMetadata>(
        r#"
        -- Keep concatenation out of the row-security predicate. Inlining it
        -- can turn every indexed equality probe into a fresh catalog scan.
        WITH requested AS MATERIALIZED (
            SELECT r.*, vigilo_evaluator_reference(r.namespace,r.name,r.version) AS registry_ref
            FROM unnest($1::text[], $2::text[], $3::text[]) AS r(namespace, name, version)
        )
        SELECT
            e.namespace,
            e.name,
            e.version,
            e.id,
            e.state,
            e.interface_name,
            e.interface_version,
            e.wit_world,
            e.content_hash,
            e.wasm_size_bytes,
            e.abi_contract_hash,
            e.abi_adapter,
            e.runtime,
            e.runtime_version,
            e.runtime_fingerprint
        FROM requested r
        CROSS JOIN LATERAL (
            SELECT * FROM evaluators
            WHERE evaluators.registry_ref = r.registry_ref
            LIMIT 1
        ) e
        WHERE (e.namespace,e.name,e.version) = (r.namespace,r.name,r.version)
        "#,
    )
    .bind(namespaces)
    .bind(names)
    .bind(versions)
    .fetch_all(db)
    .await?;

    Ok(rows)
}

/// Inserts a newly published evaluator artifact.
#[cfg(test)]
pub(crate) async fn insert_evaluator<'e, E: sqlx::Executor<'e, Database = sqlx::Postgres>>(
    db: E,
    draft: &EvaluatorDraft,
) -> anyhow::Result<Option<Evaluator>> {
    let wasm_size_bytes = draft.wasm_bytes.len() as i64;

    let evaluator = sqlx::query_as::<_, Evaluator>(
        r#"
        INSERT INTO evaluators (
            namespace, name, version, content_hash,
            wasm_size_bytes, interface_name, interface_version,
            wit_world, abi_contract_hash, abi_adapter,
            runtime, runtime_version, runtime_fingerprint,
            description, tags, metadata
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
        ON CONFLICT DO NOTHING
        RETURNING
            id, namespace, name, version, content_hash,
            wasm_size_bytes, interface_name, interface_version,
            wit_world, abi_contract_hash, abi_adapter,
            runtime, runtime_version, runtime_fingerprint,
            description, tags, metadata, state, state_reason, created_at, updated_at
        "#,
    )
    .bind(&draft.namespace)
    .bind(&draft.name)
    .bind(&draft.version)
    .bind(&draft.content_hash)
    .bind(wasm_size_bytes)
    .bind(&draft.interface_name)
    .bind(&draft.interface_version)
    .bind(&draft.wit_world)
    .bind(&draft.abi_contract_hash)
    .bind(&draft.abi_adapter)
    .bind(&draft.runtime)
    .bind(&draft.runtime_version)
    .bind(&draft.runtime_fingerprint)
    .bind(&draft.description)
    .bind(&draft.tags)
    .bind(&draft.metadata)
    .fetch_optional(db)
    .await?;

    Ok(evaluator)
}

/// Finds the most recently created evaluator for a namespace/name pair.
pub(crate) async fn select_latest_evaluator_by_name(
    db: &PgPool,
    namespace: &str,
    name: &str,
) -> anyhow::Result<Option<Evaluator>> {
    let evaluator = sqlx::query_as::<_, Evaluator>(
        r#"
        SELECT
            id, namespace, name, version, content_hash,
            wasm_size_bytes, interface_name, interface_version,
            wit_world, abi_contract_hash, abi_adapter,
            runtime, runtime_version, runtime_fingerprint,
            description, tags, metadata, state, state_reason, created_at, updated_at
        FROM evaluators
        WHERE namespace = $1 AND name = $2 AND state <> 'removed'
        ORDER BY created_at DESC
        LIMIT 1
        "#,
    )
    .bind(namespace)
    .bind(name)
    .fetch_optional(db)
    .await?;

    Ok(evaluator)
}

/// Finds an evaluator by namespace, name, and version.
pub(crate) async fn select_evaluator<'e, E: sqlx::Executor<'e, Database = sqlx::Postgres>>(
    db: E,
    namespace: &str,
    name: &str,
    version: &str,
) -> anyhow::Result<Option<Evaluator>> {
    let evaluator = sqlx::query_as::<_, Evaluator>(
        r#"
        SELECT
            id, namespace, name, version, content_hash,
            wasm_size_bytes, interface_name, interface_version,
            wit_world, abi_contract_hash, abi_adapter,
            runtime, runtime_version, runtime_fingerprint,
            description, tags, metadata, state, state_reason, created_at, updated_at
        FROM evaluators
        WHERE registry_ref=vigilo_evaluator_reference($1,$2,$3)
        LIMIT 1
        "#,
    )
    .bind(namespace)
    .bind(name)
    .bind(version)
    .fetch_optional(db)
    .await?;

    Ok(evaluator)
}

/// Finds an evaluator by namespace and content hash.
#[cfg(test)]
pub(crate) async fn select_evaluator_by_content_hash<
    'e,
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
>(
    db: E,
    namespace: &str,
    content_hash: &str,
) -> anyhow::Result<Option<Evaluator>> {
    let evaluator = sqlx::query_as::<_, Evaluator>(
        r#"
        SELECT
            id, namespace, name, version, content_hash,
            wasm_size_bytes, interface_name, interface_version,
            wit_world, abi_contract_hash, abi_adapter,
            runtime, runtime_version, runtime_fingerprint,
            description, tags, metadata, state, state_reason, created_at, updated_at
        FROM evaluators
        WHERE namespace = $1 AND content_hash = $2
        LIMIT 1
        "#,
    )
    .bind(namespace)
    .bind(content_hash)
    .fetch_optional(db)
    .await?;

    Ok(evaluator)
}

/// Updates lifecycle state and preserves the reason on a contained version.
pub(crate) async fn update_evaluator_state<'e, E: sqlx::Executor<'e, Database = sqlx::Postgres>>(
    db: E,
    namespace: &str,
    name: &str,
    version: &str,
    patch: &EvaluatorPatch,
) -> anyhow::Result<u64> {
    let result = sqlx::query(
        r#"
        UPDATE evaluators
        SET state = $3,
            state_reason = CASE WHEN publisher_compromised_at IS NULL THEN $4 ELSE state_reason END,
            updated_at = now()
        WHERE registry_ref=vigilo_evaluator_reference($1,$2,$5)
          AND state <> 'removed'::evaluator_state
          AND (publisher_compromised_at IS NULL OR $3 IN ('disabled', 'removed'))
        "#,
    )
    .bind(namespace)
    .bind(name)
    .bind(&patch.state)
    .bind(&patch.state_reason)
    .bind(version)
    .execute(db)
    .await?;

    Ok(result.rows_affected())
}
