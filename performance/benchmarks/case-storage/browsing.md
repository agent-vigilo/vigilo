# Browsing published cases

[Case storage benchmarks](README.md) · Recorded 2026-12-12

**Decision.** Favor a metadata list backed by a publication-specific
PostgreSQL index. Load full case bodies when a reader opens a case.
Preserve authored order as the default. Keep all four layouts in the
storage comparison. None made full sorted pages cheap.

## Where the time goes

Sorting barely changed the median time to list metadata. Loading the
corresponding bodies took **9.5 times as long** in revision order as
in authored order. Cases next to each other in the sorted list often
live in different objects. A single page touched nearly the entire
dataset in this fixture. Restricting the sort to one file brought the
number of objects per page back below two on average.

Times are p50 / p95 milliseconds per page across all layouts. Each column
measures a separate operation. Warm replay repeats the decoding work and
does not issue a second database query.

| Order | Pages | Index | Read and decode | Warm replay | Objects per page |
| --- | ---: | ---: | ---: | ---: | ---: |
| Authored | 1,000 | 1.34 / 1.90 | 5.66 / 10.98 | 5.19 / 10.33 | 1.39 |
| Revision, then UUID | 1,000 | 1.44 / 2.10 | 53.95 / 60.46 | 52.09 / 59.06 | 10.62 |
| Revision within one file | 128 | 1.28 / 1.78 | 6.00 / 11.60 | 5.42 / 10.68 | 1.69 |

## Comparing layouts

Each row covers 250 authored pages and 250 sorted pages with the same
membership. MB are decimal and include only the objects fetched to load
case bodies. An object read on two pages counts twice.

| Layout | Authored reads | Authored MB | Sorted reads | Sorted MB | Sorted body p50 / p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sequential | 250 | 30.54 | 2,557 | 313.83 | 54.15 / 60.46 |
| Independent files | 328 | 36.86 | 2,641 | 310.78 | 53.92 / 59.20 |
| Copy-on-write | 329 | 36.69 | 2,683 | 310.36 | 53.78 / 60.62 |
| Append-only | 481 | 37.47 | 2,734 | 308.96 | 54.10 / 60.71 |

Sequential storage aligned with every 50-case page. Independent files and
copy-on-write had nearly identical authored read counts. Append-only
required 46% more authored reads than copy-on-write. The differences in
sorted latency are too small to choose a storage layout from this run.

## What a page contains

The [benchmark](../../../xtask/src/perf/case_storage/browsing.rs) asks PostgreSQL
for up to 50 cases and one lookahead row. The response includes the case
UUID, ordinal, source file number, revision, segment digest and record slot.
The cursor starts after the last returned key and UUID. The lookahead row
belongs to the next page.

- Authored order follows the manifest across all ten files.
- Sorted order uses the fixture revision number, then case UUID. Most
  revisions are zero. A tie can span many pages and source files.
- Filtered order uses the same sort within the first file.

The fixture scopes the cursor to the caller, exact publication, sort and
file filter. The tests reject malformed tokens and changes to any of these
fields. This is a benchmark of pagination behavior. It does not implement a
public API or test authorization.

## Verification and sampling

Ten equal files start with 1,000 cases in total. Each layout replays
100 rotating appends, 100 middle insertions and 100 scattered edits in
separate histories. At steps 1, 10, 50 and 100 the fixture builds a fresh
index of the live cases, including the latest physical location of each
revision. Append-only uses the existing eight-object compaction rule.

For each order, a second session commits a reversed publication between
pages one and two of the verification pass. Each page runs in its own
transaction. Traversal must return exactly the original IDs, order,
revisions, locations and bodies. After all three passes, the benchmark
refreshes planner statistics and measures each traversal once with four
publications visible. Every measured page repeats the checks.

Index time includes the local round trip, decoding the metadata and handling
the cursor. Segment time covers reading and decoding each distinct object
once per page. Local OS and database caches stay enabled. Warm replay decodes
the same buffers in batches of up to four objects. No application buffer is
shared across pages. Setup, index writes, statement preparation, correctness
checks and cleanup are outside these timers.

All 144 verification traversals and 144 measured traversals passed. The
2,128 measured pages contained 104,084 case appearances across the three
orders and four layouts. No pages skipped or repeated a case within a
traversal. The database table and local segments were removed.

The tables pool individual pages using nearest-rank percentiles. A single
local run in fixed layout order cannot establish a production latency budget.
The revision sort deliberately spreads ties across files. Results may
differ for keys correlated with authored order. Larger indexes, remote
object reads, retained history costs and concurrent readers remain open.

## Reproduce

Follow the [case browsing instructions](reproduction.md#case-browsing) using the
Cargo dev profile, local disk, PostgreSQL 16.16, seed 20261024, 1,024 bytes of
padding and segments capped at 100 cases or 8 MiB. The benchmark reports
only measurements and fixture parameters.

Base revision `045ad614a76a051d97a9aa0036fb53141c260e6a` plus this benchmark.
BLAKE3 of `case_storage.rs`, `append_only.rs`, `alignment.rs` and `browsing.rs`
in that order is
`7718552d0f27753a2b8df61ef6c59ff0ec5a2ee580524b4cd07159db5b15cdeb`.
BLAKE3 of `case-browsing.json` is
`5937fc1dfce819c0648eac1686540656152ced2de2cc218b9e788b3713f8d595`.
