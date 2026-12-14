# Storage layout for multi-file datasets · 2026-12-13

**Decision.** Use ordered copy-on-write pages within each source file.
Keep execution chunks at 100 consecutive cases, with a shorter final chunk.
List case metadata by cursor and fetch bodies on demand.

This design prioritizes people who organize cases by topic, insert records
in the middle of a file and keep older publications for reproducible runs.
An insertion can change the position of every later case. It should only
require writing the affected case pages and updating the publication index.

## What a publication owns

1. Read files in manifest order and cases in authored order. Leave source
   files untouched. Enforce unique case UUIDs across the publication.
   A case ID, a content digest and a position serve different purposes.
2. Keep file boundaries in storage. A page holds consecutive records
   numbered from zero. The immutable publication index maps those local
   positions to contiguous global ranges. After an insertion, a later page
   can keep its bytes and digest even when its global range changes.
3. Respect both admitted segment limits. The defaults are 100 cases and
   8 MiB. Grow a partial tail on append. Split an overflowing page locally,
   keeping records whole. Drop empty pages on deletion. Verify exact
   content and ownership before reusing a page. A matching UUID alone
   cannot authorize reuse.
4. Publish the verified ordered root atomically. Pin that root for each
   run. Cleanup can reclaim a page only after all publication, run and
   in-progress upload references release it. Deleting a case from a new
   publication leaves earlier snapshots readable.
5. Schedule by global position across file and page boundaries. A worker
   verifies the referenced pages and consumes its exact range once in
   order. A storage split creates no extra execution task.

For example, inserting into a full 100-case page with room under the byte
limit produces pages of 50 and 51 cases in the benchmark. A subsequent
unchanged page starts one position later. The first execution chunk can
read 50 cases from each new page. The next chunk starts at the last case
of the second page. That overlap explains the extra cold reads.

## What the trade costs

The reference workload gives equal weight to three independent histories
of 100 changes each. Each starts with 10,000 cases in ten equal files and
1 KiB of input padding. Changes are rotating appends, scattered edits or
repeated middle inserts. Assume one cold run per publication, metadata-only
browsing and a final prune to the last ten publications plus pins on the
original and publication 50. Actual usage and retention policies vary.

| Layout | Write and maintenance MB | MB including runs | Requests including final prune | Retained MB |
| --- | ---: | ---: | ---: | ---: |
| Sequential | 589.94 | 1,840.31 | 19,034 | 82.92 |
| Independent file segments | 27.24 | 2,017.07 | 16,773 | 18.61 |
| **Ordered copy-on-write** | **7.51** | **2,014.25** | **16,640** | **16.37** |
| Append-only with compaction | 21.29 | 2,029.21 | 18,745 | 15.55 |

Values are means per 100-change history, rounded after averaging. The
first two columns use the [workload projections](2026-12-12-case-crossover.md)
at zero and one run. The last two use the matching
[delayed cleanup policy](2026-12-12-case-retention.md). Transfers exclude
the initial upload. Retention counts unique live object bytes. Requests
count GET, PUT and DELETE operations separately from byte volume.

- **Sequential** transfers about 9% fewer bytes than copy-on-write in
  this mix. With 100 middle insertions it rewrites 1,190.22 MB versus
  9.40 MB. Prefer locality for human edits and pinned history. Reconsider
  sequential storage for repeated full scans with little retained history.
  In the equal mix, its transfer advantage starts above 0.77 runs per
  publication. At ten runs it transfers 13.09 GB versus 20.07 GB.
- **Independent file segments** isolate files but still shift later
  segments inside a file. The same middle inserts write 68.56 MB.
- **Append-only** publishes incremental changes with less client CPU.
  The eight-object compaction policy saves 0.82 MB of retained space in
  this mix but adds 2,105 requests. Without compaction the latest log
  still needs every object in the tested histories, including tombstones.
  The extra replay, deletion and compaction work outweighs that advantage.

## Execution and browsing

Packing whole pages into tasks reduces duplicate reads. It also creates
short tasks that each need dispatch, leases and settlement. Across 100
middle inserts at the reference size, packing saves 1,164 MB for 49
extra tasks. Across 100 appends it adds 855 tasks. In the
[concurrent comparison](2026-12-12-case-workers.md), packing slowed all
12 small append pairs. At 10,000 cases with four workers the result
changed direction with payload size. Keep fixed chunks. Revisit packing
if repeated runs with representative caching and evaluation costs reduce
elapsed time consistently.

Keep the publication index authoritative for membership and order.
A browsing index supplies metadata and locations. Bind each cursor to
the caller, immutable publication, ordering and filters. Use a unique
case ID to break sort ties. Listing a page requires zero case-body GETs.
At the reference size, opening the first authored page at four checkpoints
cost four GETs. Opening the first revision-sorted page each time cost 144.

The physical SQL index design remains open. The [scale report](2026-12-12-case-scale.md)
pools four layouts for a 0.68 ms sorted metadata p95 at 50,000 cases.
For copy-on-write alone the nearest-rank p95 was 12.62 ms across 12,010
pages. All 869 pages over 5 ms came from the scattered-edit checkpoint
at publication 50. One traversal cannot establish the cause. Repeat that
query with plan capture before setting a latency target. No deployment
latency guarantee follows from these local results.

## Evidence and limits

Reviewed revision `c1a3d5e4a7c7c8ceeb92b599bc707964556f2c06`.
The [comparison protocol and evidence index](case-storage.md) links the
commands, source revisions and BLAKE3 report digests. All five offline
crossover reports reproduced byte for byte. To reproduce the table,
average the three histories by layout in the 10,000-case, 1 KiB report.
Use `metadata` for transfer totals and `ten_with_pins` for request totals
and retained bytes. For the latency check, select unfiltered `Revision`
pages for `copy-on-write` in the 50,000-case browsing report and sort
`index_ns` before taking the nearest rank.

The fixtures model one change at a time, keep compact metadata in memory
and exclude media transfers. The
[publication benchmark](2026-12-12-case-publication.md) re-encodes every
copy-on-write page and loads a complete SQL index.

## Implementation check · 2026-12-14

The [publication regression](../../vigilo/src/db/workflows/dataset_upload/postgres_tests/sharing.rs)
uses the production ingestion pipeline, a fresh PostgreSQL database and an
in-memory storage transport that records each segment PUT. It publishes
1,000 cases with distinct IDs, 1,024 prompt bytes each and a 100-case page
limit, then inserts one case at zero-based position 450. The unchanged
pages must retain both their object keys and digests. Run with a disposable
test database configured as described in [CONTRIBUTING](../../CONTRIBUTING.md).

```sh
cargo test -p vigilo --locked --lib middle_edits_reuse_shifted_pages -- --ignored --nocapture
```

| Layout | Page PUTs for insertion | Encoded case bytes written |
| --- | ---: | ---: |
| Global segment ordinals at `99e9e5b` | 7 | 738,916 |
| Page-local ordinals and retained boundaries | 2 | 124,154 |

The original fifth page splits into two pages. Nine pages retain their
bytes, including five whose global ranges move. The
[segment contract](../../web/docs/architecture/case-storage/formats.mdx)
keeps global order in the index. The [worker reader](../../vigilo/src/case_reader.rs)
maps local positions into that order before checking chunk membership.

These counts cover case objects only. The client still scans the full
source, builds the publication index and verifies every stored page.
Metadata writes, verification reads, storage latency and CPU are outside
this comparison.
