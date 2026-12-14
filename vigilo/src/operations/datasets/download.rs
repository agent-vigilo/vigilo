//! Caller-scoped, read-only export. Resolve authority before opening storage.
//! Stream one verified segment at a time and verify original membership before
//! reporting success. Only the emitted JSONL receives the resolved UUIDs.
use anyhow::{
    Context,
    ensure,
};
use serde_json::{
    Value,
    json,
};
use tokio::io::{
    AsyncWrite,
    AsyncWriteExt,
};

use super::{
    CancellationToken,
    DatasetClient,
    DatasetIdentity,
    DatasetStoragePurpose,
    Error,
    Uuid,
    workflow,
};
use crate::{
    blob_storage::Budget,
    contracts::case_storage::{
        decode_case_segment,
        identity::DatasetIdentityBuilder,
    },
    dataset_ingestion::{
        input::SOURCE_CAP,
        reader::Reader,
    },
};

impl DatasetClient {
    /// Write a finalized publication as editable dataset-upload/v1 JSONL.
    /// Discard partial output on error or cancellation. The returned identity
    /// describes the original source. Making omitted IDs explicit changes its
    /// source hash on reimport while preserving the logical version.
    pub async fn download(
        &self,
        id: Uuid,
        output: &mut (impl AsyncWrite + Unpin),
        cancel: &CancellationToken,
    ) -> Result<DatasetIdentity, Error> {
        // Keep storage SDK and traversal state off the embedding caller's
        // stack, including when a caller composes multiple dataset operations.
        let download = Box::pin(async {
            let (row, catalog) = workflow::inspect(self.access(self.pool().await?), id).await?;
            ensure!(row.status == "finalized", "dataset is not finalized");
            let catalog = catalog.context("missing finalized dataset")?;
            ensure!(catalog.id == id, "dataset publication mismatch");
            let owner = self.storage(&row, DatasetStoragePurpose::Export)?;
            let limits = &row.limits.0;
            let store = owner
                .reader(limits.clone(), Budget::standard(), cancel)
                .await?;
            let source = Reader {
                upload: &row,
                store: store.as_ref(),
                planning: None,
                cancel,
            };
            let (manifest, fields, mut cursor) = source.open(&catalog.manifest).await?;
            let mut identity = DatasetIdentityBuilder::new(&fields, limits)?;
            let mut header = fields.fields;
            header["dataset_id"] = json!(manifest.dataset_id);
            let mut remaining = SOURCE_CAP;
            line(
                output,
                json!({"schema":"vigilo/dataset-upload/v1","fields":header}),
                limits.source_bytes,
                &mut remaining,
            )
            .await?;
            while let Some((entry, bytes)) = cursor.next(&source).await? {
                let proof = entry.object.verify(&bytes, limits)?;
                let mut reader = decode_case_segment(&proof)?.validate(limits)?;
                ensure!(
                    reader.header().dataset_id == manifest.dataset_id
                        && reader.header().ordinal_start == entry.range_start
                        && reader.header().ordinal_end == entry.range_end,
                    "segment/index membership mismatch"
                );
                while let Some((record, id)) = identity.next_record(&mut reader)? {
                    ensure!(!cancel.is_cancelled(), "dataset download cancelled");
                    let mut case = record.source;
                    case["id"] = json!(id);
                    line(output, case, limits.segment.max_bytes, &mut remaining).await?;
                }
            }
            identity.verify(&manifest, limits)?;
            output.flush().await?;
            Ok(DatasetIdentity::from(&row.identity.0))
        });
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            result = download => result.map_err(|e| workflow::error(e, Some(id), cancel)),
        }
    }
}

async fn line(
    output: &mut (impl AsyncWrite + Unpin),
    value: Value,
    cap: usize,
    remaining: &mut u64,
) -> anyhow::Result<()> {
    let mut bytes = serde_json::to_vec(&value)?;
    bytes.push(b'\n');
    ensure!(
        bytes.len() <= cap,
        "resolved download line exceeds input limit"
    );
    *remaining = remaining
        .checked_sub(bytes.len() as u64)
        .context("resolved download exceeds input limit")?;
    output.write_all(&bytes).await?;
    Ok(())
}
