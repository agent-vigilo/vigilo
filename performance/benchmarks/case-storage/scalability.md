# Case storage and browsing at scale

[Case storage benchmarks](README.md) · Recorded 2026-12-12

**Decision.** Favor ordered copy-on-write pages for the next storage test.
Keep authored order and list metadata first. Compare fixed 100-case tasks
with tasks packed along page boundaries on object storage. Measure both
with concurrent workers before changing the execution policy.

## Copy-on-write keeps middle-insert writes nearly constant

A repeated insertion into the first file shifts almost every subsequent
case in sequential storage. Independent files contain the shift. With
copy-on-write, the changed page can split without moving later pages.

The table covers 100 middle insertions and excludes initial publication.
Values are decimal MB of foreground writes. The final column adds both
reads and writes from append-only compaction to its foreground writes.

| Cases | Padding | Sequential | Independent files | Copy-on-write | Append-only | Append-only with maintenance |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1 KiB | 130.81 | 18.74 | 9.46 | 0.14 | 6.18 |
| 10,000 | 1 KiB | 1,190.22 | 68.56 | 9.40 | 0.14 | 31.56 |
| 50,000 | 1 KiB | 5,930.22 | 317.87 | 9.40 | 0.14 | 151.00 |
| 1,000 | 16 KiB | 1,744.38 | 249.90 | 126.21 | 1.67 | 82.18 |
| 10,000 | 16 KiB | 15,859.79 | 914.13 | 125.41 | 1.67 | 420.91 |

The append-only log had the smallest foreground writes. At 50K its
eight-object trigger repacked a file of roughly 5,000 cases for every
eight insertions. That made its total publication and maintenance traffic
16 times that of copy-on-write. This finding applies to whole-file compaction.

## The worker plan can absorb the write savings

At 50K with 1 KiB padding, the table below adds one projected full cold
scan per publication to foreground writes and maintenance. Each history
runs separately. Fixed tasks take the next 100 cases. Packed tasks combine
whole neighboring runs of records up to the same cap. Each task fetches
each object it needs once. The model shares no buffers between tasks.

| Layout | Appends, fixed | Appends, packed | Middle inserts, fixed | Middle inserts, packed | Edits, packed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sequential | 9,054 MB | 9,054 MB | 12,172 MB | 12,172 MB | 6,248 MB |
| Independent files | 11,801 MB | 6,237 MB | 12,106 MB | 6,554 MB | 6,243 MB |
| Copy-on-write | 11,783 MB | 6,228 MB | 12,081 MB | 6,236 MB | 6,233 MB |
| Append-only | 11,845 MB | 6,290 MB | 12,194 MB | 6,388 MB | 6,297 MB |

For category appends, sequential storage won with fixed tasks. It avoided
repeated reads between adjacent tasks. Packing changed the result. For
copy-on-write, 95,605 object reads fell to 50,955, with tasks rising from
50,100 to 50,955. At 1K the same 855 extra tasks increased work from 1,100
to 1,955 tasks. At 50K they added only 1.7%.

For middle insertions, packing copy-on-write pages cut total traffic by
48.4% with 49 additional tasks across 100 scans. The [database benchmark](execution/chunk-cost.md)
measured smaller runs with one chunk per shard. At 50K multiple chunks
share each shard. The earlier timings cannot predict elapsed time here.

## Listing cases stays cheap while loading sorted bodies grows costly

Each page returns up to 50 cases. The first two columns of measurements
give mean projected objects and MB per sorted page. Times are milliseconds
per page, pooled across four layouts and three histories. Index and body
times cover separate operations. Body time includes cold reads and decoding.

| Cases | Padding | Objects | MB | Sorted index p50 / p95 | Sorted bodies p50 / p95 | Authored bodies p50 / p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1 KiB | 10.62 | 1.24 | 0.80 / 1.33 | 5.53 / 6.95 | 0.62 / 1.34 |
| 10,000 | 1 KiB | 39.63 | 4.92 | 0.22 / 1.72 | 21.27 / 25.07 | 0.75 / 1.50 |
| 50,000 | 1 KiB | 47.65 | 5.93 | 0.22 / 0.68 | 25.42 / 31.37 | 0.74 / 1.56 |
| 1,000 | 16 KiB | 10.62 | 16.60 | 0.98 / 1.52 | 33.51 / 37.88 | 3.26 / 6.49 |
| 10,000 | 16 KiB | 39.63 | 65.67 | 0.24 / 1.75 | 131.61 / 170.24 | 3.62 / 7.17 |

At 50K, sorted pages touched almost one object per case in all four
layouts. Even sorting within the first file touched 31.75 objects per
page. Authored pages averaged 1.17 objects. The revision sort deliberately
creates ties that spread UUIDs across files. A key correlated with authored
order can produce a different result.

At 10K, larger bodies raised projected traffic for a sorted page from
4.92 MB to 65.67 MB. Eagerly loading a sorted page would incur that cost
even if the reader opened just one case. Loading details on demand keeps
this work out of the list request.

## How to reproduce the comparison

Use the [scale commands](reproduction.md#case-storage-at-scale) with PostgreSQL
16 and the Cargo release profile. Each fixture starts with ten equal files,
seed 20261024 and 100-case segments capped at 8 MiB. Each of four layouts
replays three independent histories of 100 publications. Appends rotate
among files. Insertions target the midpoint of the first file. Edits change
one existing case per step. The initial publication stays pinned. Append-only
compacts a file after eight new objects.

Each history verifies membership, revisions, source content and order.
Object counts and bytes come from the [storage comparison](README.md).
At steps 1, 10, 50 and 100 the harness retains verified objects by hard link.
Six histories share preparation time, so publication timers and filesystem
occupancy during preparation are unsuitable for comparisons.

The serial [cursor benchmark](browsing.md) follows every page
of each checkpoint in authored order, in revision and UUID order, and in
revision and UUID order within the first file. A second session publishes
between page requests during verification. Every location is checked.
The benchmark projects one fetch per distinct object per page and verifies
that projection against actual reads on the sampled pages.

Index timings cover every page. Body timings cover every page at 1K and
five per traversal at 10K and 50K. For a traversal with N pages, the selected
zero-based positions are the integer parts of i × (N − 1) / 4 for i from
0 to 4. This includes partial last pages. Timings use nearest-rank percentiles
and include local caches. One run per fixture in fixed order gives descriptive
latencies. Use the release control here for timing comparisons. Earlier reports
used the Cargo dev profile.

## Evidence

All 6,000 incremental publications and 240 checkpoints passed verification.
Across 720 measured traversals the benchmark checked 145,712 index pages
and 7,274,020 case appearances. It fetched and verified 6,416 pages of
bodies during measurement. The untimed verification passes are excluded.

| Initial cases | Index pages per full order | Filtered pages | Body samples per full order | Filtered body samples |
| ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1,000 | 128 | 1,000 | 128 |
| 10,000 | 9,640 | 992 | 240 | 240 |
| 50,000 | 48,040 | 4,832 | 240 | 240 |

Counts are per fixture. Each has two full orders and one filtered order.
The index holds four publications at measurement time. The comparison
excludes index creation cost, retained history growth, remote object
latency and concurrent worker throughput. It cannot establish a speedup
in production or a general latency bound.

Base revision `08e4cfaf09145f86d2f4c2f9cd285b0859393864` plus this benchmark.
Source BLAKE3 over `case_storage.rs`, `append_only.rs`, `alignment.rs` and
`browsing.rs` in order is
`986a93b159295c2a5243ff44eb949d86ac117346cbce2ba5d1d46bbe74231887`.

| Cases | Padding | Report BLAKE3 |
| ---: | ---: | --- |
| 1,000 | 1 KiB | `d00914e0688402667728d25fea1d6ae27c88dd360855ebec69cf299206ad58a0` |
| 10,000 | 1 KiB | `58b8c64160832e18e5472681bb89290762f634010e2531199dfcb54447892f84` |
| 50,000 | 1 KiB | `d3fc9ee82a873eb4be83095cec3444b7350923ab6362ba03cf11f2234347be2c` |
| 1,000 | 16 KiB | `3d08ff428283a231e199881b0e5fc1238348c3d98f29a4f7c9cae4c5f3a1537a` |
| 10,000 | 16 KiB | `878e6d9a9082d6fa57a9053449b624b6deadc46bae9ccf92a040d1181b239bf4` |
