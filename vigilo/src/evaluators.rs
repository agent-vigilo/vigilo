//! Evaluator publication into the built-in Vigilo registry namespace.
//!
//! Prepares an existing evaluator artifact, validates immutable identity, and
//! inserts it idempotently. Building artifacts and database setup are separate.

use std::path::PathBuf;

#[cfg(test)]
use tracing::info;

use crate::{
    context::Context,
    operations::evaluators::{
        EvaluatorClient,
        Publication,
    },
};
#[cfg(test)]
use crate::{
    db::tables::evaluators as evaluator_table,
    models::evaluator::{
        EvaluatorDraft,
        EvaluatorState,
    },
};

#[cfg(test)]
#[derive(Debug)]
pub(crate) enum PublishEvaluatorOutcome {
    Inserted,
    Skipped(EvaluatorState),
}

/// Publish the exact archive supplied by an operator. Source and portable
/// directories are packaged into a private canonical archive first.
pub(crate) async fn publish_vigilo_evaluator(
    context: &Context,
    evaluator_path: PathBuf,
    profile: String,
    limits: crate::evaluator_package::PackageLimits,
    namespace: &str,
    signature: crate::operations::evaluators::PublisherSignature,
) -> anyhow::Result<Publication> {
    let publisher =
        EvaluatorClient::operator_with_limits(context.clone(), namespace, limits).await?;
    let scratch = tempfile::tempdir()?;
    let path = if evaluator_path.is_dir() {
        let wasm = context.wasm().await?.clone();
        let output = scratch.path().join("package.tar.gz");
        tokio::task::spawn_blocking(move || {
            let (component, files) = wasm.prepare_evaluator(evaluator_path, profile, limits)?;
            crate::evaluator_package::write(
                &output,
                crate::evaluator_package::PackageInput {
                    name: component.name,
                    version: component.version,
                    description: component.description,
                    tags: component.tags,
                    metadata: component.metadata,
                    abi: component.abi,
                    wasm: component.wasm_bytes,
                },
                files,
                limits,
            )?;
            Ok::<_, anyhow::Error>(output)
        })
        .await??
    } else {
        evaluator_path
    };
    let file = tokio::fs::File::open(path).await?;
    anyhow::ensure!(
        file.metadata().await?.is_file(),
        "evaluator archive must be a regular file"
    );
    let prepared = publisher
        .prepare_package(file, &tokio_util::sync::CancellationToken::new())
        .await?;
    Ok(publisher
        .publish(prepared.with_signature(signature))
        .await?)
}

/// Shared immutable publication, scoped by the caller's existing connection.
/// Conflict reconciliation runs only after a raced insert; no bytes are replaced.
#[cfg(test)]
pub(crate) async fn publish_draft_on(
    db: &mut sqlx::PgConnection,
    draft: EvaluatorDraft,
) -> anyhow::Result<PublishEvaluatorOutcome> {
    anyhow::ensure!(
        draft.namespace.len() + draft.name.len() + draft.version.len() + 2 <= 4096,
        "evaluator identifier exceeds 4096 bytes"
    );
    crate::contracts::evaluator_ref::parse_fully_qualified_evaluator(&format!(
        "{}/{}:{}",
        draft.namespace, draft.name, draft.version
    ))?;
    if let Some(existing) =
        evaluator_table::select_evaluator(&mut *db, &draft.namespace, &draft.name, &draft.version)
            .await?
    {
        if existing.content_hash == draft.content_hash {
            info!(
                "evaluator {}/{}:{} already exists, skipping",
                existing.namespace, existing.name, existing.version
            );
            return Ok(PublishEvaluatorOutcome::Skipped(existing.state));
        }

        anyhow::bail!(
            "evaluator {}/{}:{} already exists with a different content hash",
            draft.namespace,
            draft.name,
            draft.version,
        );
    }

    if let Some(existing) = evaluator_table::select_evaluator_by_content_hash(
        &mut *db,
        &draft.namespace,
        &draft.content_hash,
    )
    .await?
    {
        anyhow::bail!(
            "evaluator content hash already exists as {}/{}:{}, refusing to publish duplicate content as {}/{}:{}",
            existing.namespace,
            existing.name,
            existing.version,
            draft.namespace,
            draft.name,
            draft.version,
        );
    }

    let Some(evaluator) = evaluator_table::insert_evaluator(&mut *db, &draft).await? else {
        if let Some(existing) = evaluator_table::select_evaluator(
            &mut *db,
            &draft.namespace,
            &draft.name,
            &draft.version,
        )
        .await?
            && existing.content_hash == draft.content_hash
        {
            return Ok(PublishEvaluatorOutcome::Skipped(existing.state));
        }
        anyhow::bail!(
            "evaluator publication conflicts with an immutable version or content identity"
        );
    };
    info!(
        "successfully published evaluator: {}/{}:{}",
        evaluator.namespace, evaluator.name, evaluator.version,
    );

    Ok(PublishEvaluatorOutcome::Inserted)
}

#[cfg(all(test, feature = "evaluator-abi-fixtures"))]
mod postgres_tests;
