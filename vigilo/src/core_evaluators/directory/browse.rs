//! Read-only traversal of authenticated directory ranges. A call holds one
//! reader slot and shares one scan budget across name lookup and history.
//! Cursors address the next unexamined row, including on sparse pages.
//! No release proof, archive or companion is necessary for browsing.
use std::{
    io,
    sync::{
        Arc,
        OnceLock,
    },
    time::{
        Duration,
        Instant,
    },
};

use anyhow::{
    Context,
    Result,
    ensure,
};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::{
    Name,
    Range,
    Snapshot,
    Trust,
    budget::{
        Limits,
        Operation,
    },
};
use crate::{
    contracts::official::{
        AsOf,
        BrowsePage,
        Change,
        Page,
        Position,
        Query,
        ResolvedSnapshot,
        Search,
        SnapshotPin,
        Summary,
        Version,
        paging::PageRequest,
    },
    core_evaluators::source::{
        Budget,
        Reader,
        Source,
    },
};

impl Reader {
    pub(crate) async fn browse(
        &self,
        trust: Arc<Trust>,
        request: PageRequest,
        cancel: &CancellationToken,
    ) -> Result<AsOf<BrowsePage>> {
        self.directory_read(
            trust,
            request.pin(),
            Operation::Search,
            cancel,
            move |source, root, limits, snapshot| match request.query() {
                Query::Versions(name) => versions(source, root, limits, &request, name.as_str())
                    .and_then(|batch| batch.finish(&request, snapshot))
                    .map(BrowsePage::Versions),
                Query::List | Query::Search(_) => names(source, &root, limits, &request)
                    .and_then(|batch| batch.finish(&request, snapshot))
                    .map(BrowsePage::Names),
            },
        )
        .await
    }

    /// Admit one bounded directory operation. All reads share a source,
    /// snapshot, transfer allowance and deadline, including bulk preflight.
    pub(super) async fn directory_read<T: Send + 'static>(
        &self,
        trust: Arc<Trust>,
        pin: Option<SnapshotPin>,
        operation: Operation,
        cancel: &CancellationToken,
        work: impl FnOnce(&mut Source, Snapshot, &mut Limits, SnapshotPin) -> Result<T> + Send + 'static,
    ) -> Result<AsOf<T>> {
        let mut limits = operation.limits();
        let budget = Budget {
            reads: limits.reads,
            bytes: limits.bytes,
            deadline: Instant::now() + Duration::from_secs(limits.seconds),
        };
        let reader = self.scoped(pin, limits.exchanges())?;
        let historical = reader.pinned();
        let accepted = reader.accepted;
        let observed = Arc::new(OnceLock::new());
        let worker_pin = observed.clone();
        let (_, page) = reader
            .read_with_pin(
                trust.clone(),
                budget,
                cancel,
                move |source, root, selected| {
                    let snapshot = SnapshotPin::parse(selected)?;
                    worker_pin
                        .set(snapshot)
                        .expect("one snapshot per operation");
                    let (root, change) = if historical {
                        (root, Change::Historical)
                    } else {
                        let (root, current) =
                            source.compare_head(root, snapshot, accepted, &trust)?;
                        (root, current.change)
                    };
                    let generation = root.generation();
                    let result = work(source, root, &mut limits, snapshot)?;
                    Ok(AsOf {
                        snapshot,
                        generation,
                        change,
                        result,
                    })
                },
            )
            .await
            .map_err(|error| match observed.get() {
                Some(pin) => error.context(ResolvedSnapshot(*pin)),
                None => error,
            })?;
        Ok(page)
    }
}

// Reserve space for the compact JSON envelope, both pins and separators.
// Count each serialized row without retaining a second copy of the result.
const ITEM_BYTES: usize = (4 << 20) - 512;
#[derive(Default)]
struct Size(usize);
impl io::Write for Size {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(buf.len())
            .ok_or_else(|| io::Error::other("output size overflow"))?;
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) struct Batch<T> {
    pub(super) items: Vec<T>,
    pub(super) next: Option<Position>,
    left: usize,
    limit: usize,
}

impl<T: Serialize> Batch<T> {
    fn new(request: &PageRequest) -> Self {
        Self {
            items: Vec::new(),
            next: None,
            left: ITEM_BYTES,
            limit: request.limit(),
        }
    }
    fn stop(&mut self, pos: Position, scan_exhausted: bool) -> bool {
        if scan_exhausted || self.items.len() == self.limit || self.left == 0 {
            self.next = Some(pos);
            return true;
        }
        false
    }
    fn push(&mut self, pos: Position, item: T) -> Result<bool> {
        let mut size = Size(1); // Include a comma even for the first row.
        serde_json::to_writer(&mut size, &item)?;
        ensure!(
            size.0 <= ITEM_BYTES,
            "official result item exceeds output limit"
        );
        let Some(left) = self.left.checked_sub(size.0) else {
            self.next = Some(pos);
            return Ok(false);
        };
        self.left = left;
        self.items.push(item);
        Ok(true)
    }
    fn finish(self, req: &PageRequest, pin: SnapshotPin) -> Result<Page<T>> {
        Ok(Page {
            items: self.items,
            next: self.next.map(|p| req.continuation(pin, p)).transpose()?,
        })
    }
}

pub(super) fn load(source: &mut Source, limits: &mut Limits, range: &Range) -> Result<Vec<u8>> {
    limits.page(range.count, range.page.bytes)?;
    source.page(&range.page)
}

impl Batch<Summary> {
    fn scan(
        &mut self,
        source: &Source,
        rows: &[Name],
        start: usize,
        page: Option<usize>,
        filter: Option<&Search>,
    ) -> Result<bool> {
        for (offset, row) in rows.iter().enumerate().skip(start) {
            source.check()?;
            let pos = page.map_or(Position::Inline(offset), |index| Position::Page {
                index,
                offset,
            });
            if self.stop(pos, false) {
                return Ok(false);
            }
            if filter.is_none_or(|q| q.matches(&row.name, &row.task_types, &row.collections))
                && !self.push(pos, row.summary()?)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

pub(super) fn names(
    source: &mut Source,
    root: &Snapshot,
    limits: &mut Limits,
    request: &PageRequest,
) -> Result<Batch<Summary>> {
    let filter = match request.query() {
        Query::Search(search) => Some(search),
        Query::List => None,
        Query::Versions(_) => anyhow::bail!("expected name query"),
    };
    let mut batch = Batch::new(request);
    if let Some(pos) = request.position() {
        root.check_name_position(pos)?;
    }
    let (start, mut offset) = match request.position().unwrap_or(Position::Inline(0)) {
        Position::Inline(i) => {
            if !batch.scan(source, root.inline(), i, None, filter)? {
                return Ok(batch);
            }
            (0, 0)
        }
        Position::Page { index, offset } => (index, offset),
    };
    for (index, range) in root.root.pages.iter().enumerate().skip(start) {
        let pos = Position::Page { index, offset };
        if batch.stop(pos, limits.pages == 0) {
            break;
        }
        let rows = root.page(index, &load(source, limits, range)?)?;
        if !batch.scan(source, &rows, offset, Some(index), filter)? {
            break;
        }
        offset = 0;
    }
    Ok(batch)
}

/// Resolve by exact byte order and inclusive signed bounds. A gap cannot
/// trigger a scan or fallback to another name page.
pub(super) fn lookup(
    source: &mut Source,
    mut root: Snapshot,
    limits: &mut Limits,
    name: &str,
) -> Result<Name> {
    if let Ok(i) = root
        .inline()
        .binary_search_by_key(&name, |n| n.name.as_str())
    {
        return Ok(root.root.names.swap_remove(i));
    }
    let i = root.root.pages.partition_point(|r| r.last.as_str() < name);
    let range = root
        .root
        .pages
        .get(i)
        .filter(|r| r.first.as_str() <= name)
        .context("unknown official evaluator")?;
    let mut rows = root.page(i, &load(source, limits, range)?)?;
    let j = rows
        .binary_search_by_key(&name, |n| n.name.as_str())
        .ok()
        .context("unknown official evaluator")?;
    Ok(rows.swap_remove(j))
}

fn versions(
    source: &mut Source,
    root: Snapshot,
    limits: &mut Limits,
    request: &PageRequest,
    target: &str,
) -> Result<Batch<Version>> {
    let name = lookup(source, root, limits, target)?;
    let mut batch = Batch::new(request);
    let (start, mut offset) = match request.position() {
        None => (0, 0),
        Some(pos @ Position::Page { index, offset }) => {
            name.check_version_position(pos)?;
            (index, offset)
        }
        Some(Position::Inline(_)) => anyhow::bail!("invalid history cursor"),
    };
    for (index, range) in name.history.iter().enumerate().skip(start) {
        let pos = Position::Page { index, offset };
        if batch.stop(pos, limits.pages == 0) {
            break;
        }
        let history = name.history(index, &load(source, limits, range)?)?;
        for offset in offset..range.count {
            source.check()?;
            let pos = Position::Page { index, offset };
            if batch.stop(pos, false) || !batch.push(pos, history.version(offset)?)? {
                return Ok(batch);
            }
        }
        offset = 0;
    }
    Ok(batch)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_bound_preserves_whole_items_and_rejects_unreturnable_rows() -> Result<()> {
        let request = PageRequest::new(Query::List, None, None, None)?;
        let pin = SnapshotPin {
            manifest: [1; 32],
            root: [2; 32],
        };
        let mut batch = Batch::new(&request);
        let item = "x".repeat(ITEM_BYTES - 3);
        assert!(batch.push(Position::Inline(0), item.as_str())?);
        assert!(!batch.push(Position::Inline(1), "next")?);
        let response = AsOf {
            snapshot: pin,
            generation: u64::MAX,
            change: crate::contracts::official::Change::Historical,
            result: batch.finish(&request, pin)?,
        };
        assert_eq!(response.result.items, [item.as_str()]);
        assert!(serde_json::to_vec(&response)?.len() <= 4 << 20);
        let cursor = response.result.next.unwrap();
        let resumed = PageRequest::new(Query::List, None, None, Some(cursor.as_str()))?;
        assert_eq!(resumed.position(), Some(Position::Inline(1)));
        assert!(
            Batch::new(&resumed)
                .push(Position::Inline(1), format!("{item}x"))
                .is_err()
        );
        Ok(())
    }
}
