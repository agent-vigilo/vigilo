# Case storage across dataset publications

**Decided 2026-12-13.** Use ordered copy-on-write pages per file, fixed
100-case execution chunks and cursor-based metadata lists with case bodies
on demand. The [architecture decision](2026-12-13-case-storage.md) explains
the reference workload, the cost of extra reads and when to revisit the
choice. The physical browsing index remains a separate implementation decision.

## Benchmark evidence

| Question | Comparisons |
| --- | --- |
| How far does an edit propagate? | [Sequential](2026-12-12-sequential-storage.md), [per-file](2026-12-12-per-file-storage.md), [ordered pages](2026-12-12-ordered-pages.md), [append-only](2026-12-12-append-only.md) |
| Should tasks follow storage boundaries? | [Chunk alignment](2026-12-12-chunk-alignment.md), [database work](2026-12-12-chunk-cost.md), [concurrent workers](2026-12-12-case-workers.md) |
| How much does reading cost? | [Cursor browsing](2026-12-12-case-browsing.md), [larger datasets](2026-12-12-case-scale.md), [Ceph requests](2026-12-12-case-ceph.md) |
| What changes the layout choice? | [Retention](2026-12-12-case-retention.md), [publication resources](2026-12-12-case-publication.md), [workload crossover](2026-12-12-case-crossover.md) |

## Alternatives

| Layout | What changes on a middle insertion | What to measure |
| --- | --- | --- |
| Sequential segments (control) | Later records shift in the flattened dataset. | How many bytes get rewritten? |
| Independent file segments | Positions shift inside one source file. | How much does organizing cases by category help? |
| Ordered copy-on-write pages | The affected page and index path change. A full page can split. | How well do pages stay packed after repeated edits? |
| Append-only segments per file | New revisions append, tombstones mark deletions, and an index preserves authored order. | How many objects does a worker read before and after compaction? |

## Comparison protocol

Use the same case IDs, content, order and edit history for every layout.
Flatten files in manifest order for the control. Account separately for
source preparation, publication, reads and maintenance. Hold the storage
backend, segment limits, cache budgets and snapshot retention constant.

1. Start with the [ingestion baseline](../profiles/ingestion-baseline-v1.toml)
   sizes and payloads. Compare one large file, balanced files and uneven files
   with a few frequently edited categories.
2. Measure fresh and unchanged uploads. Replay three histories of 100
   publications each. Append to individual categories, scatter edits, and
   repeatedly insert at the first file's midpoint. Isolate single inserts, deletions,
   file reordering and moves between files so their costs remain visible.
3. At publications 1, 10, 50 and 100, read cold and warm 100-case chunks
   within and across file boundaries. Measure full scans and cursor traversal
   in authored order and by a shared indexed sort key with a case ID tie breaker.
4. Measure the same reads immediately before and after compaction. Record its
   trigger, duration, peak storage and bytes rewritten. Measure space reclaimed
   only after releasing the designated historical references.

Before timing, independently reconstruct each expected snapshot and verify
exact membership, order, revisions and content. Recheck pinned publications
after compaction. Check for skipped or repeated cases while paging across a
concurrent publication. Reject samples with incorrect results or incomplete
cleanup. Exclude verification traffic from the measurements.

## How to decide

Compare publication latency, client CPU and peak memory, SQL work, object
requests, bytes transferred and retained storage. Include source scans and
index I/O. Report worker and browsing p50/p95 latency, requests per chunk
and full-scan throughput. Show sample counts and uncertainty for each comparison.

For each history, compare total measured work at different run frequencies.
For example, compute bytes transferred per publication as upload traffic plus
amortized maintenance traffic plus the number of runs times traffic per run.
Repeat for requests and report the crossover separately. Keep browsing load
explicit. Never add unlike units into a single score.

Record the target workload mix and acceptable read latency before comparing
results. Prefer the simplest correct layout that meets those targets when
differences fall within measurement noise. If the choice changes with the
workload, document where it changes and why the selected workload matters.

## Evidence and outcome

Keep a dated comparison beside this record for each decision or reassessment.
Link it here and preserve earlier results. Include the following in Git.

- The tested revisions, reproducible commands, build profile, fixture seed,
  storage backend, cache policy, retention and compaction settings.
- A compact table of measured values by layout and workload, including the
  control, failed checks, uncertainty and any unmeasured cases.
- Identify source reports by their BLAKE3 digests. Keep raw runs under
  `target/perf/runs`. Omit local run IDs, machine details, absolute paths,
  personal identifiers and credentials from published records.
- The decision, evidence for it, trade-offs, rejected alternatives and
  conditions that would justify revisiting it. Record an inconclusive result
  when the evidence cannot distinguish the alternatives.
