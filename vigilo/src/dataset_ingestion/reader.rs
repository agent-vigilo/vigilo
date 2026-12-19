//! Height-bounded verified dataset traversal. Every descent checks the exact
//! advertised range, kind, level and owner; only one case segment is returned.
use anyhow::{
    Result,
    ensure,
};
use tokio_util::sync::CancellationToken;

use crate::{
    blob_storage::{
        BlobStorage,
        Budget,
    },
    contracts::case_storage::*,
    db::workflows::dataset_upload::Upload,
    run_planning::Session,
};

pub(crate) struct Reader<'a> {
    pub upload: &'a Upload,
    pub store: &'a dyn BlobStorage,
    pub cancel: &'a CancellationToken,
    pub planning: Option<&'a Session<'a>>,
}
impl Reader<'_> {
    async fn read(
        &self,
        object: &ObjectRef,
        kind: &str,
        level: u8,
        start: i32,
        end: i32,
    ) -> Result<Vec<u8>> {
        let expected = if kind == "segment" {
            self.upload.segment_key(&object.digest)
        } else {
            self.upload
                .publication_key(kind, i16::from(level), start, end, &object.digest)
        };
        ensure!(
            object.storage_alias == self.upload.storage_alias && object.key == expected,
            "dataset object outside publication"
        );
        object.validate(&self.upload.limits)?;
        let budget = Budget::standard();
        if let Some(session) = self.planning {
            session.keep_alive().await?;
        }
        super::read_bytes(self.store, object, budget, self.cancel).await
    }
    pub(crate) async fn open(
        &self,
        dataset: &ObjectRef,
    ) -> Result<(DatasetManifest, DatasetSourceFields, DatasetCursor)> {
        let upload = self.upload;
        let limits = &upload.limits.0;
        let bytes = self
            .read(dataset, "manifest", 0, 0, upload.identity.case_count)
            .await?;
        let manifest: DatasetManifest = decode(&dataset.verify(&bytes, limits)?)?;
        manifest.validate(limits)?;
        ensure!(
            self.planning.is_none() || manifest.asset_root.is_none(),
            "run planning cannot consume case assets"
        );
        ensure!(
            manifest.dataset_id == upload.identity.dataset_id
                && manifest.dataset_version == upload.identity.dataset_version
                && manifest.dataset_version_id == upload.identity.dataset_version_id
                && manifest.dataset_hash == upload.identity.dataset_hash
                && manifest.case_count == upload.identity.case_count
                && manifest.segment_limits == limits.segment,
            "catalog and dataset manifest disagree"
        );
        let bytes = self
            .read(&manifest.source_fields, "source", 0, 0, 1)
            .await?;
        let fields: DatasetSourceFields = decode(&manifest.source_fields.verify(&bytes, limits)?)?;
        fields.validate(limits)?;

        ensure!(
            fields.files_hash()? == upload.identity.files_hash
                && fields
                    .files
                    .last()
                    .is_none_or(|f| f.end == manifest.case_count),
            "dataset file membership mismatch"
        );
        let cursor = DatasetCursor::new(&manifest);
        Ok((manifest, fields, cursor))
    }
}

pub(crate) struct DatasetCursor {
    root: Option<IndexDescriptor>,
    stack: Vec<(IndexPage, usize, u64)>,
    resident_bytes: u64,
    start: i32,
    next: i32,
    end: i32,
}
impl DatasetCursor {
    pub(crate) fn new(manifest: &DatasetManifest) -> Self {
        Self {
            root: Some(manifest.segments.clone()),
            stack: Vec::new(),
            resident_bytes: 0,
            start: 0,
            next: 0,
            end: manifest.case_count,
        }
    }
    /// Restrict a fresh traversal to a nonempty file. The verified index
    /// must cover it exactly with whole segments, including both edges.
    pub(crate) fn into_file(mut self, start: i32, end: i32) -> Result<Self> {
        ensure!(
            self.root.is_some() && 0 <= start && start < end && end <= self.end,
            "invalid file range"
        );
        self.start = start;
        self.next = start;
        self.end = end;
        Ok(self)
    }
    pub(crate) async fn next(
        &mut self,
        source: &Reader<'_>,
    ) -> Result<Option<(IndexEntry, Vec<u8>)>> {
        if let Some(root) = self.root.take() {
            ensure!(
                root.object.byte_count <= 4 * 1024 * 1024,
                "index working set exceeds 4 MiB"
            );
            let bytes = source
                .read(
                    &root.object,
                    "index",
                    root.level,
                    root.range_start,
                    root.range_end,
                )
                .await?;
            let page: IndexPage = decode(&root.object.verify(&bytes, &source.upload.limits)?)?;
            root.validate_page(&page, IndexKind::DatasetSegments, &source.upload.limits)?;
            self.resident_bytes = root.object.byte_count;
            self.stack.push((page, 0, root.object.byte_count));
        }
        while let Some((page, index, size)) = self.stack.last_mut() {
            if *index == page.entries.len() {
                self.resident_bytes -= *size;
                self.stack.pop();
                continue;
            }
            let entry = page.entries[*index].clone();
            *index += 1;
            if entry.range_end <= self.start || entry.range_start >= self.end {
                continue;
            }
            if page.level == 0 {
                ensure!(
                    entry.range_start == self.next && entry.range_end <= self.end,
                    "dataset segment crosses requested range"
                );
            }
            if page.level > 0 {
                ensure!(
                    self.resident_bytes + entry.object.byte_count <= 4 * 1024 * 1024,
                    "index working set exceeds 4 MiB"
                );
            }
            let bytes = source
                .read(
                    &entry.object,
                    if page.level == 0 { "segment" } else { "index" },
                    page.level.saturating_sub(1),
                    entry.range_start,
                    entry.range_end,
                )
                .await?;
            if page.level > 0 {
                let child: IndexPage =
                    decode(&entry.object.verify(&bytes, &source.upload.limits)?)?;
                page.validate_child(*index - 1, &child, &source.upload.limits)?;
                self.resident_bytes += entry.object.byte_count;
                self.stack.push((child, 0, entry.object.byte_count));
            } else {
                self.next = entry.range_end;
                return Ok(Some((entry, bytes)));
            }
        }
        ensure!(
            self.next == self.end,
            "dataset index does not cover every case"
        );
        Ok(None)
    }
}
