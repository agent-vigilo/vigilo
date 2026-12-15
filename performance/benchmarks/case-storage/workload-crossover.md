# When execution reads outweigh publication savings

[Case storage benchmarks](README.md) · Recorded 2026-12-12

**Decision.** Keep sequential storage as the read-heavy control alongside
ordered copy-on-write. With fixed 100-case tasks, sequential storage moves
fewer bytes across the append history at one full run per publication.
Copy-on-write limits the cost of middle edits and retained history. It also
uses fewer requests than the compacted log in every scenario tested here.
Compare those benefits against the task count before choosing a default.

## How often does a publication run?

Ten equal files receive 100 changes. Each history rotates appends across
files, edits scattered records or inserts at the midpoint of the first
file. A rate of 0.5 represents one cold scan every two publications on
average, with equal weight on each publication. The base scenario lists
metadata without fetching case bodies. It counts segment GETs and PUTs,
including compaction. Cleanup is considered separately.

The table compares copy-on-write with sequential storage. Below each
threshold copy-on-write costs less on that measure. Above it sequential
costs less. At equality the two tie. The thresholds count runs per
publication, with bytes and requests compared independently.

| Initial cases | KiB | Append bytes | Append requests | Middle insert bytes | Middle insert requests |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1 | 0.555 | 0.257 | 1.011 | 0.960 |
| 10,000 | 1 | 0.511 | 0.460 | 1.016 | 1.005 |
| 50,000 | 1 | 0.508 | 0.494 | 1.016 | 1.009 |
| 1,000 | 16 | 0.554 | 0.257 | 1.009 | 0.960 |
| 10,000 | 16 | 0.509 | 0.460 | 1.013 | 1.005 |

Scattered edits have no such crossover. Both layouts write one object per
edit and read the same number of objects. Copy-on-write transfers slightly
fewer bytes because it uses page-relative ordinals.

## All four layouts at 10,000 cases

The following totals cover all 100 publications at 1 KiB of padding.
Each cell shows decimal MB transferred and object requests. Fixed tasks
take the next 100 cases in authored order.

| History | Runs each | Sequential | Per-file | Copy-on-write | Compacted log |
| --- | ---: | ---: | ---: | ---: | ---: |
| Append | 0 | 567.13 / 4,600 | 0.70 / 100 | 0.70 / 100 | 12.79 / 290 |
| Append | 1 | 1,819.60 / 14,700 | 2,364.17 / 19,985 | 2,362.24 / 19,985 | 2,374.61 / 22,485 |
| Append | 10 | 13,091.85 / 105,600 | 23,635.46 / 198,950 | 23,616.15 / 198,950 | 23,631.06 / 222,240 |
| Edit | 0 | 12.46 / 100 | 12.45 / 100 | 12.44 / 100 | 19.53 / 335 |
| Edit | 1 | 1,258.63 / 10,100 | 1,257.60 / 10,100 | 1,256.59 / 10,100 | 1,267.73 / 13,305 |
| Edit | 10 | 12,474.17 / 100,100 | 12,463.98 / 100,100 | 12,453.88 / 100,100 | 12,501.48 / 130,035 |
| Middle insert | 0 | 1,190.22 / 9,600 | 68.56 / 600 | 9.40 / 102 | 31.56 / 459 |
| Middle insert | 1 | 2,442.69 / 19,700 | 2,429.44 / 19,610 | 2,423.92 / 19,656 | 2,445.30 / 20,248 |
| Middle insert | 10 | 13,714.94 / 110,600 | 23,677.33 / 190,700 | 24,154.58 / 195,642 | 24,168.97 / 198,349 |

For an illustrative mix of one history of each kind, sequential beats
copy-on-write above 0.77 runs per publication on bytes and 0.73 on requests.
This weights the three histories equally. It does not predict the effect of
interleaving changes in one file.

### Where the log saves bytes

At 1,000 cases and 1 KiB padding the compacted log transfers fewer bytes
than copy-on-write below 2.43 runs per publication for scattered edits and
1.91 for middle inserts. One run per edit takes 131.15 MB and 4,130
requests with the log versus 136.86 MB and 1,100 requests with copy-on-write.
At 16 KiB those thresholds rise to 2.65 and 1.96 runs.

At 10,000 and 50,000 cases, copy-on-write uses fewer bytes than the log
at every rate for appends and scattered edits. For middle inserts the log
eventually gains a small advantage over copy-on-write at 28.51 and 5.03
runs respectively with 1 KiB padding. Sequential storage already uses
fewer bytes than either at those rates. These results use the existing
eight-object compaction trigger.

## Sensitivity to task boundaries, browsing and retention

These examples use 10,000 initial cases, 1 KiB padding and one run per
publication. Each changes one assumption from the base scenario.

- **Task boundaries.** Packing whole pages into tasks of up to 100 cases
  cuts copy-on-write traffic after middle inserts from 2,423.92 to
  1,259.83 MB. It adds 49 tasks to the original 10,100. For appends,
  packing cuts traffic from 2,362.24 to 1,251.22 MB but adds 855 tasks.
  The [concurrent worker runs](execution/concurrency.md) show that extra
  tasks can increase elapsed time even when fewer bytes move.
- **Browsing.** Loading the first authored page at each of four middle-insert
  checkpoints adds four GETs for copy-on-write. Loading the first page
  sorted by revision and case ID adds 144. Traversing all sorted bodies
  adds 31,927 GETs and 3,953.05 MB. Keeping bodies on demand avoids this
  cost when a user only needs metadata.
- **Retention.** Keeping all middle-insert publications takes 1,202.68 MB
  sequentially and 21.84 MB with copy-on-write. Retaining only the latest
  after publication 100 raises total requests including deletes to 29,299
  versus 19,756. The request crossover moves from 1.005 to 2.009 runs.
  Retaining the last ten plus pins on 0 and 50 costs 28,244 versus 19,745
  requests. Retained bytes measure capacity and are separate from transfers.

## Reproduce and interpret

Run the [offline comparison](reproduction.md#case-storage-crossover) once per
verified [scale report](scalability.md#evidence) and supply the
matching [retention report](retention.md#evidence) for
1,000 cases at both payloads and 10,000 at 1 KiB. The other two sizes
have no retention estimate. Each output records the exact input digests.

For each layout, total traffic equals foreground writes plus maintenance
reads and writes, plus browsing reads, plus the run rate times the sum of
one full scan of each changed publication. The initial upload is excluded.
Every cold task or page fetches each distinct object it needs once, without
reuse between tasks or pages. The first-page and full traversal scenarios
use publications 1, 10, 50 and 100. The packed and retention scenarios
use metadata-only browsing. Retention keeps all publications until the
final prune. Count unique new objects plus the verified staging delta per
compaction, then add a DELETE per discarded object. This accounts for
objects a shorter history would have evicted and later rewritten.

These are deterministic projections from 60 layout histories, 6,000
incremental publications and 240 browsing checkpoints. The reports
cover 111 scenarios and 1,332 pairwise comparisons across both measures.
There is no sampling interval for the arithmetic. The model excludes
cache hits across tasks, SQL traffic, network overhead, provider pricing
and client CPU. Use the [publication measurements](publication.md)
for client and index costs. No operator latency target or observed
production workload mix was supplied.

## Evidence

Base revision `da91350a295e750ff0ba28d8125187dc2279a525` plus this analysis
and the publication fixture. Source BLAKE3 of `crossover.rs` is
`1b1eaec985d965a274abab72d4258a082a21d43b33da69808b16b30228757512`.
The offline command used the dev profile with release input reports and
seed 20261024. It performs integer arithmetic and records exact fractions.

| Initial cases | Padding | Report BLAKE3 |
| ---: | ---: | --- |
| 1,000 | 1 KiB | `a6652983a484c12530bd89c819a5277584ab2ab8a5de747d4b8db6c1c0a7425b` |
| 10,000 | 1 KiB | `1049eb0010a0ad0c7d5a5f77152dc482fb5015958e88e9a2ef0bdb0147a72aff` |
| 50,000 | 1 KiB | `86e06fc70f4dc5bb2bd1e240a584dabd44438d04db77b0a6767a998bfe3b2013` |
| 1,000 | 16 KiB | `82b9a639474dba1932f97cfdbd26c6e956a87b3411be1726ca5ac4005f192d8c` |
| 10,000 | 16 KiB | `cdc5113a0b2d0ffae4b50010c606e54f1564e2117fee7c14cf4fe4e7557ab44c` |
