//! Choose page boundaries from the pinned publication and the new authored
//! order. UUID matches only suggest cuts. The segment ledger compares complete
//! encoded digests and finalization re-reads every page before publication.
//!
//! Look ahead at most two page counts plus one batch of compact IDs. A moved
//! boundary follows the case. Losing one edge of a page leaves its neighbor's
//! edge available to stop edits from shifting the rest of the dataset.
use std::collections::{
    HashMap,
    VecDeque,
};

use tokio::fs::File;

use super::*;

pub(super) struct Layout<'a> {
    db: Access<'a>,
    upload: &'a Upload,
    ids: Option<File>,
    scanned: i32,
    previous_end: Option<i32>,
    cuts: VecDeque<i32>,
    files: std::slice::Iter<'a, SourceFile>,
    file_end: i32,
}
impl<'a> Layout<'a> {
    pub async fn new(db: Access<'a>, upload: &'a Upload, prepared: &'a Prepared) -> Result<Self> {
        let ids = if upload.base_upload_id.is_some() {
            Some(File::open(prepared.ids.path().join("ids")).await?)
        } else {
            None
        };
        let mut files = prepared.fields.files.iter();
        let file_end = files.next().map_or(upload.identity.case_count, |f| f.end);
        Ok(Self {
            db,
            upload,
            ids,
            scanned: 0,
            previous_end: None,
            cuts: VecDeque::new(),
            files,
            file_end,
        })
    }

    /// The last row of a file is deliberately left open for tail appends.
    pub fn is_tail(&self, end: i32) -> bool {
        end == self.file_end
    }

    pub async fn next_end(&mut self, start: i32, cancel: &CancellationToken) -> Result<i32> {
        if start == self.file_end {
            self.file_end = self
                .files
                .next()
                .context("unexpected end of file list")?
                .end;
        }
        ensure!(start < self.file_end, "invalid file page range");
        let cap = i32::try_from(self.upload.limits.segment.max_cases)?;
        let horizon = start.saturating_add(2 * cap).min(self.file_end);
        if let Some(input) = &mut self.ids {
            while self.scanned < horizon {
                ensure!(!cancel.is_cancelled(), "page planning cancelled");
                let count = (self.upload.identity.case_count - self.scanned).min(4096);
                ensure!(count > 0, "page lookup exceeds membership");
                let mut bytes = vec![0; count as usize * 20];
                input.read_exact(&mut bytes).await?;
                let mut ids = Vec::with_capacity(count as usize);
                for row in bytes.as_chunks::<20>().0 {
                    let ordinal = i32::from_be_bytes(row[16..].try_into()?);
                    ensure!(
                        ordinal == self.scanned + ids.len() as i32,
                        "case ID spool changed"
                    );
                    ids.push(Uuid::from_slice(&row[..16])?);
                }
                let mut first = HashMap::new();
                let mut last = HashMap::new();
                for edge in ledger::page_edges(self.db, self.upload, &ids).await? {
                    if let Some(id) = edge.first_case_id {
                        first.insert(id, edge.range_start.context("missing base start")?);
                    }
                    if let Some(id) = edge.end_case_id {
                        last.insert(id, edge.range_end.context("missing base end")?);
                    }
                }
                for id in ids {
                    if let Some(&old_start) = first.get(&id) {
                        // An insertion between adjacent pages belongs to the
                        // page on the right. Only use its start as a fallback
                        // if the previous end was deleted or moved elsewhere.
                        if self.previous_end.take() != Some(old_start) {
                            self.cuts.push_back(self.scanned);
                        }
                    }
                    self.scanned += 1;
                    if let Some(&old_end) = last.get(&id) {
                        self.cuts.push_back(self.scanned);
                        self.previous_end = Some(old_end);
                    }
                }
            }
        }
        while self.cuts.front().is_some_and(|n| *n <= start) {
            self.cuts.pop_front();
        }
        let boundary = self
            .cuts
            .front()
            .copied()
            .unwrap_or(self.file_end)
            .min(self.file_end);
        let span = boundary - start;
        // Balance a local overflow between surviving boundaries. At a file
        // tail keep full pages packed, allowing only the last page to grow.
        let count = if boundary < self.file_end && span > cap && span < 2 * cap {
            span / 2
        } else {
            span.min(cap)
        };
        Ok(start + count)
    }
}
