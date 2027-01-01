//! Aggregate allowances for one pinned directory operation. Charge page
//! validation even on a cache hit. Reserve proof and archive capacity before
//! requesting original evidence. An incomplete plan cannot be applied.
use anyhow::{
    Result,
    ensure,
};

use crate::contracts::official::{
    MAX_PLANNED_BYTES,
    MAX_SELECTIONS,
};

pub(super) const HISTORY_PAGES: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Operation {
    Search,
    Exact,
    Latest,
    Bulk,
}

pub(super) struct Limits {
    pub pages: usize,
    pub rows: usize,
    pub page_bytes: u64,
    pub proofs: usize,
    selections: usize,
    pub archives: u64,
    pub reads: u64,
    pub bytes: u64,
    pub seconds: u64,
}

impl Operation {
    pub(super) fn selection(selection: &crate::contracts::official::Selection) -> Self {
        use crate::contracts::official::Selection;
        match selection {
            Selection::All => Self::Bulk,
            Selection::Exact(_) => Self::Exact,
            Selection::LatestCompatible(_) => Self::Latest,
        }
    }
    pub fn limits(self) -> Limits {
        let (pages, proofs, mib, seconds) = match self {
            Self::Search => (4, 0, 24, 30),
            Self::Exact => (2, 1, 20, 30),
            Self::Latest => (1 + HISTORY_PAGES, 1, 36, 30),
            Self::Bulk => (32, MAX_SELECTIONS, 128, 120),
        };
        Limits {
            pages,
            rows: pages * super::WIDTH,
            page_bytes: pages as u64 * super::PAGE_BYTES,
            proofs,
            selections: MAX_SELECTIONS,
            archives: if self == Self::Bulk {
                MAX_PLANNED_BYTES
            } else {
                super::PackageLimits::DEFAULT.archive_bytes
            },
            reads: 3 + 2 * pages as u64 + 3 * proofs as u64,
            bytes: mib << 20,
            seconds,
        }
    }
}

impl Limits {
    pub fn exchanges(&self) -> u64 {
        self.reads * crate::core_evaluators::online::EXCHANGES_PER_READ
    }

    pub fn page(&mut self, count: usize, bytes: u64) -> Result<()> {
        ensure!(
            self.pages > 0 && count <= self.rows && bytes <= self.page_bytes,
            "directory scan budget exhausted"
        );
        self.pages -= 1;
        self.rows -= count;
        self.page_bytes -= bytes;
        Ok(())
    }

    pub fn reserve(&mut self, bytes: u64) -> Result<()> {
        ensure!(self.selections > 0, "too many selected releases");
        ensure!(self.proofs > 0, "proof budget exhausted");
        ensure!(bytes <= self.archives, "planned archive budget exhausted");
        self.selections -= 1;
        self.proofs -= 1;
        self.archives -= bytes;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::Operation;
    #[test]
    fn aggregate_limits_include_cache_hits_and_bound_preflight() {
        for (op, pages, proofs, reads, mib, seconds) in [
            (Operation::Search, 4, 0, 11, 24, 30),
            (Operation::Exact, 2, 1, 10, 20, 30),
            (Operation::Latest, 5, 1, 16, 36, 30),
            (Operation::Bulk, 32, 16, 115, 128, 120),
        ] {
            let mut cap = op.limits();
            assert_eq!(
                (cap.reads, cap.bytes, cap.seconds),
                (reads, mib << 20, seconds)
            );
            assert_eq!(cap.exchanges(), reads * 15);
            assert!(cap.page(pages * 200 + 1, 1).is_err());
            assert!(cap.page(1, cap.page_bytes + 1).is_err());
            for _ in 0..pages {
                cap.page(200, 4 << 20).unwrap();
            }
            assert!(cap.page(1, 1).is_err());
            for _ in 0..proofs {
                cap.reserve(1).unwrap();
            }
            assert!(cap.reserve(1).is_err());
        }
        let mut cap = Operation::Bulk.limits();
        for _ in 0..6 {
            cap.reserve(80 << 20).unwrap();
        }
        assert!(cap.reserve((32 << 20) + 1).is_err());
        cap.reserve(32 << 20).unwrap();
        assert!(cap.reserve(1).is_err());
    }
}
