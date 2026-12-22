//! Caller-scoped, read-only export. Resolve authority before opening storage.
//! Stream one verified segment at a time and verify the requested range before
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
    blob_storage::{
        BlobStorage,
        Budget,
    },
    contracts::case_storage::{
        ObjectRef,
        decode_case_segment,
        identity::DatasetIdentityBuilder,
        validate_source_path,
    },
    dataset_ingestion::{
        input::SOURCE_CAP,
        reader::Reader,
    },
};

pub(super) struct Export {
    row: super::ledger::Upload,
    pub(super) manifest: ObjectRef,
    store: Box<dyn BlobStorage>,
}
impl Export {
    pub(super) fn reader<'a>(&'a self, cancel: &'a CancellationToken) -> Reader<'a> {
        Reader {
            upload: &self.row,
            store: self.store.as_ref(),
            planning: None,
            cancel,
        }
    }
}
impl DatasetClient {
    pub(super) async fn open_export(
        &self,
        id: Uuid,
        cancel: &CancellationToken,
    ) -> anyhow::Result<Export> {
        if id.is_nil() {
            return Err(Error::InvalidInput("dataset upload ID must be nonnil").into());
        }
        let (row, catalog) = workflow::inspect(self.access(self.pool().await?), id).await?;
        ensure!(row.status == "finalized", "dataset is not finalized");
        let catalog = catalog.context("missing finalized dataset")?;
        ensure!(catalog.id == id, "dataset publication mismatch");
        let owner = self.storage(&row, DatasetStoragePurpose::Export)?;
        let limits = &row.limits.0;
        let store = owner
            .reader(limits.clone(), Budget::standard(), cancel)
            .await?;
        Ok(Export {
            row,
            manifest: catalog.manifest.0,
            store,
        })
    }

    /// Write one exact cases.files path as headerless JSONL with resolved
    /// case IDs. Discard partial output on failure. Identity describes the
    /// entire publication, as for the single-stream download.
    pub async fn download_source(
        &self,
        id: Uuid,
        path: &str,
        output: &mut (impl AsyncWrite + Unpin),
        cancel: &CancellationToken,
    ) -> Result<DatasetIdentity, Error> {
        validate_source_path(path)
            .map_err(|_| Error::InvalidInput("invalid dataset source path"))?;
        self.export(id, Some(path), output, cancel).await
    }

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
        self.export(id, None, output, cancel).await
    }

    async fn export(
        &self,
        id: Uuid,
        path: Option<&str>,
        output: &mut (impl AsyncWrite + Unpin),
        cancel: &CancellationToken,
    ) -> Result<DatasetIdentity, Error> {
        // Keep storage SDK and traversal state off the embedding caller's
        // stack, including when a caller composes multiple dataset operations.
        let download = Box::pin(async {
            let publication = self.open_export(id, cancel).await?;
            let row = &publication.row;
            let limits = &row.limits.0;
            let source = publication.reader(cancel);
            let (manifest, fields, mut cursor) = source.open(&publication.manifest).await?;
            let mut remaining = SOURCE_CAP;
            let mut identity = if let Some(path) = path {
                anyhow::ensure!(
                    fields.files.iter().filter(|f| f.path == path).count() <= 1,
                    "ambiguous source path, use the full dataset export"
                );
                let index = fields
                    .files
                    .iter()
                    .position(|file| file.path == path)
                    .ok_or(Error::InvalidInput("unknown dataset source path"))?;
                let start = index.checked_sub(1).map_or(0, |i| fields.files[i].end);
                cursor = cursor.into_file(start, fields.files[index].end)?;
                None
            } else {
                let identity = DatasetIdentityBuilder::new(&fields, limits)?;
                let mut header = fields.fields;
                header["dataset_id"] = json!(manifest.dataset_id);
                line(
                    output,
                    json!({"schema":"vigilo/dataset-upload/v1","fields":header}),
                    limits.source_bytes,
                    &mut remaining,
                )
                .await?;
                Some(identity)
            };
            while let Some((entry, bytes)) = cursor.next(&source).await? {
                let proof = entry.object.verify(&bytes, limits)?;
                let mut reader = decode_case_segment(&proof)?.validate_at(
                    limits,
                    manifest.dataset_id,
                    entry.range_start,
                    entry.range_end,
                )?;
                while let Some((record, id)) = match &mut identity {
                    Some(builder) => builder.next_record(&mut reader)?,
                    None => reader.next_with_id().transpose()?,
                } {
                    ensure!(!cancel.is_cancelled(), "dataset download cancelled");
                    let mut case = record.source;
                    case["id"] = json!(id);
                    line(output, case, limits.segment.max_bytes, &mut remaining).await?;
                }
            }
            if let Some(builder) = identity {
                builder.verify(&manifest, limits)?;
            }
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
