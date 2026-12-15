# Execution chunk alignment

[Case storage benchmarks](../README.md) · Recorded 2026-12-12

**Decision.** Favor packed chunks for further testing with ordered copy-on-write
pages. They preserve the read savings from page boundaries and avoid a separate
task for every short run. Keep fixed chunks as the production control. A
deployment decision needs the cost of dispatching, leasing and settling extra
tasks, especially when many files grow independently.

## Comparison across layouts

Ten files start with 100 cases each. The table shows traffic for 100
publications and one cold scan per publication with packed chunks. It includes
publication writes and compaction reads and writes. Each column represents a
separate history. File order, case order and storage contents stay identical
across policies within each layout.

| Storage | Appends | Middle insertions | Scattered edits |
| --- | ---: | ---: | ---: |
| Sequential | 193.15 MB | 261.63 MB | 136.97 MB |
| Independent files | 131.51 MB | 149.45 MB | 136.86 MB |
| Copy-on-write | 131.50 MB | 140.17 MB | 136.86 MB |
| Append-only | 132.68 MB | 147.87 MB | 131.15 MB |

The lowest byte count can hide extra requests. For scattered edits, packed
append-only tasks fetched 3,930 objects versus 1,000 for copy-on-write.
For appends, both layouts created 1,955 tasks, but append-only needed
4,265 reads versus 1,955 for copy-on-write.

## Experiment

The [four chunk policies](../reproduction.md#execution-chunk-alignment) use the
same immutable snapshot and preserve authored order. Tasks hold at most
100 live cases. Fixed chunks cross file and segment boundaries. File chunks
restart in each file. Segment chunks stop whenever the storage object changes.
Packed chunks combine neighboring runs of records from the same or different
objects without splitting a run. They never skip over cases to fill a task.

Each task fetches each required object once. The model shares no buffers
between tasks. A storage object can reappear after an intervening revision
in the append-only log. In that case strict segment alignment can fetch the
same object several times. A warm replay decodes the same buffers, in batches
of up to four objects.

The comparison projects a full cold scan per publication. It checks those
projections against local reads at steps 1, 10, 50 and 100, and immediately
before and after compaction. Totals use the final layout at each step.
All tables use decimal MB and exclude the initial publication.

## Why storage boundaries matter

With sequential storage, 100-case chunks already match the physical segments.
Restarting the count at each source file raised cold traffic from 130.81 MB
to 342.82 MB across 100 appends to ten equal files. File boundaries cut
through existing objects, causing adjacent tasks to fetch them again.
Both segment policies reproduced the fixed plan.

Copy-on-write pages can split anywhere in a file. The table shows 100
successive insertions at the midpoint of the first of ten equal files.

| Policy | Tasks | Segment reads | Cold read MB | Read + write MB |
| --- | ---: | ---: | ---: | ---: |
| Fixed | 1,100 | 2,140 | 250.83 | 260.29 |
| File | 1,100 | 1,249 | 139.98 | 149.44 |
| Segment | 1,150 | 1,150 | 130.71 | 140.17 |
| Packed | 1,149 | 1,150 | 130.71 | 140.17 |

Packing reduced bytes read by 47.9% for 4.5% more tasks. With four uneven
files of 500, 250, 125 and 125 cases, packing reduced cold reads from
218.45 MB to 130.73 MB, but tasks rose from 1,100 to 1,349. The benefit
depends on how many short pages each file contributes.

## When a shorter task helps

Ten equal files start with exactly 100 cases each. Appending one case to
each file eventually produces ten full segments and ten short tails under
per-file storage. Each tail sits between full segments, so even packing
cannot combine it with a neighbor under the 100-case cap.

| Per-file storage, ten files | Fixed | File-aligned |
| --- | ---: | ---: |
| Tasks across 100 appends | 1,100 | 1,955 |
| One-case tasks | 1 | 100 |
| Segment reads | 2,848 | 1,955 |
| Cold read traffic | 241.92 MB | 130.82 MB |
| Tasks across 100 middle insertions | 1,100 | 1,100 |
| Segment reads | 1,991 | 1,100 |
| Cold read traffic | 241.56 MB | 130.71 MB |

In the insertion history only the first file grows, so only one file has a
partial tail. Aligning that tail avoids shifting all subsequent task boundaries
without adding any tasks. In the append history, each of the ten files grows.
The final snapshot requires 20 aligned tasks and 20 reads versus 11 fixed
tasks and 29 reads. One full local scan took 59.77 ms aligned and 109.53 ms
fixed. Warm replay took 56.35 ms and 102.94 ms respectively. These totals
exclude the cost of scheduling and settling the nine extra tasks.

## Fragmented logs

An edit in the middle of a segment leaves the original object on both sides
of the new record. Strict alignment schedules three tasks. The first and last
fetch the same object. A packed chunk that fits all three runs fetches the
original object once and the new record once.

| Ten equal files, 100 scattered edits | Tasks | One-case tasks | Reads | Cold read MB |
| --- | ---: | ---: | ---: | ---: |
| Fixed | 1,000 | 0 | 3,930 | 128.41 |
| File | 1,000 | 0 | 3,930 | 128.41 |
| Segment | 6,749 | 2,955 | 6,749 | 479.14 |
| Packed | 1,000 | 0 | 3,930 | 128.41 |

The final compaction in this history reduced packed reads from 29 to 21
without changing the ten tasks. With four uneven files, file alignment used
126.23 MB and 1,200 tasks for scattered edits versus 138.80 MB and 1,111 tasks
for packing. There is no universal winner.

## Evidence limits

All four layouts passed verification for 935 snapshots each. Fixed traffic,
publication counts and maintenance bytes matched the
[prior reports](../layouts/append-only.md#evidence-and-scope). The harness
read and checked all four policies at 247 post-publication checkpoints and
103 pre-compaction checkpoints. It verified the ordered cases, byte counts
and distinct object reads within each task.

For the final ten-file copy-on-write middle-insert snapshot, the 12 packed
tasks had cold p50/p95 of 5.03/5.94 ms and warm p50/p95 of 4.83/5.31 ms.
With 12 tasks p95 is the maximum. One local debug run in fixed policy order
cannot establish a speedup. Compare task counts and bytes first.

The [planner](../../../../vigilo/src/run_planning/accumulator.rs) and
[reader](../../../../vigilo/src/case_reader.rs) currently assume fixed chunks.
The benchmark models alternate boundaries locally. It excludes production
worker caches, queue and database traffic, index I/O, remote storage and
end-to-end execution latency.

## Reproduce

Run all four [case storage commands](../reproduction.md#case-storage-layouts) in
the Cargo dev profile with 1,000 initial cases, 1,024 bytes of padding and
100 publications. Use the same seed (20261024), local disk, 100-case or
8 MiB segments, initial and latest snapshot retention, and the eight-object
compaction threshold for append-only logs. The OS page cache stays enabled.

Base revision `0d1edc3c57b9ce56d3d5d01d9da7e4b9544dc086` with this benchmark.
Source BLAKE3 over `case_storage.rs`, `case_storage/append_only.rs` and
`case_storage/alignment.rs` in order is
`81d49cb267d810fbf0267e49302be659717f193c8b7257419860145635da26ff`.

| Layout | Report BLAKE3 |
| --- | --- |
| Sequential | `79477e14b53fa4b20fd893178826cee1a7813b6ab5336ee631260007d86709e5` |
| Per-file | `419e5d19cdaff254037f96b7a5133b069cc7fb731155db42c6b49f6f221e9bab` |
| Copy-on-write | `df328075d4b936d12c03fd1c6dde17688f03ec0041c446ff56be42282eee2f66` |
| Append-only | `cdc42d85df3dbeb9269cd956a05fcd35d0a7ff0b6c016c70434407bc48c8ce33` |
