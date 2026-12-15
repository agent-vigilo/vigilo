# Case storage on local Ceph

[Case storage benchmarks](README.md) · Recorded 2026-12-12

**Decision.** Take ordered copy-on-write pages into the concurrent worker
test. Compare fixed and packed tasks when the two plans differ substantially.
Keep a near-aligned control. The cost of scheduling more tasks can matter
even when packing saves storage requests.

## How much packing helps at 50K

Ten source files start with 5,000 cases each and 1 KiB of padding per case.
Fixed tasks take the next 100 records. Packed tasks combine neighboring runs
from storage objects up to the same cap. The table shows complete scans on
copy-on-write storage. Counts and bytes are exact for each scan. Times
are medians of four scans per policy.

| Change | Step | Tasks, fixed → packed | GETs, fixed → packed | MB, fixed → packed | Seconds, fixed → packed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Appends | 50 | 501 → 510 | 960 → 510 | 118.26 → 62.27 | 2.80 → 1.85 |
| Appends | 100 | 501 → 510 | 960 → 510 | 118.32 → 62.33 | 2.77 → 2.15 |
| Middle inserts | 50 | 501 → 501 | 976 → 501 | 121.31 → 62.27 | 2.86 → 2.15 |
| Middle inserts | 100 | 501 → 502 | 503 → 502 | 62.40 → 62.33 | 2.19 → 2.37 |
| Scattered edits | 100 | 500 → 500 | 500 → 500 | 62.21 → 62.21 | 2.11 → 2.32 |

After 100 rotating appends, packing saved 523–880 ms in every pair. The
extra nine tasks remain a consideration for the worker test. After 50
middle inserts, the first file ended halfway through a fixed task. Each
subsequent file began out of alignment. Packing saved 426–1,010 ms per pair
with no extra tasks. Another 50 inserts brought the files back into alignment.
At step 100 the difference ranged from 240 ms slower to 86 ms faster.
Scattered edits gave identical request counts. Timing differences there
illustrate the noise in the experiment.

## What changed between uploads

This comparison uses the same 50K fixture. Each cell reports PUT requests
and decimal MB for the step 100 upload after retaining step 50.

| Layout | Appends | Middle inserts | Scattered edits |
| --- | ---: | ---: | ---: |
| Sequential | 451 / 56.248 | 476 / 59.364 | 50 / 6.236 |
| Independent files | 10 / 0.126 | 26 / 3.240 | 50 / 6.230 |
| Copy-on-write | 10 / 0.125 | 2 / 0.185 | 50 / 6.221 |
| Append-only | 30 / 0.128 | 30 / 3.235 | 100 / 9.980 |

For middle inserts, copy-on-write kept most objects unchanged. Independent
files also contained the shift, but the second half of the first file still
needed new segments. Append-only carried a mix of compacted objects and
revision records. After scattered edits, its packed scan read 62.23 MB in
520 requests and took a median 3.17 s. Copy-on-write read 62.21 MB in 500
requests and took 2.32 s. Similar payload totals can hide a difference in
how many small objects the client must retrieve.

## Request latency and throughput

For a consistent request mix, latency below uses the first upload after
50 middle inserts on copy-on-write storage and the packed scans of that
same snapshot. Each upload and each scan handles 11, 101 or 501 objects
at 1K, 10K or 50K respectively. PUT values are nearest-rank p50 and p95.
GET values are the medians of the four scans' respective percentiles.

| Cases | Padding | PUT p50 / p95 (ms) | GET p50 / p95 (ms) |
| ---: | ---: | ---: | ---: |
| 1,000 | 1 KiB | 5.39 / 14.91 | 1.20 / 10.94 |
| 10,000 | 1 KiB | 6.01 / 7.16 | 1.44 / 34.55 |
| 50,000 | 1 KiB | 5.96 / 7.13 | 1.62 / 14.17 |
| 1,000 | 16 KiB | 15.81 / 21.22 | 4.05 / 73.39 |
| 10,000 | 16 KiB | 20.13 / 23.67 | 5.46 / 79.62 |

Throughput below pools all four layouts, three histories and two checkpoints
per fixture. The mix includes small revision objects. Request counts exclude
the verification pass. No requests were issued concurrently by the client.

| Cases | Padding | PUTs | PUT MB/s | GETs | GET MB/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1 KiB | 388 | 9.04 | 3,924 | 5.01 |
| 10,000 | 1 KiB | 1,774 | 18.90 | 24,168 | 21.77 |
| 50,000 | 1 KiB | 7,412 | 20.82 | 114,168 | 33.11 |
| 1,000 | 16 KiB | 388 | 74.91 | 3,924 | 95.35 |
| 10,000 | 16 KiB | 1,774 | 54.84 | 24,168 | 76.26 |

Larger objects delivered more bytes per second while taking longer per
request. At 10K after 100 rotating appends, both payload sizes dropped
from 200 GETs to 110 with packing. Median copy-on-write scan time fell
from 585 to 413 ms with 1 KiB padding and from 4.45 to 2.56 s with 16 KiB.

## What was measured

Follow the [Ceph benchmark commands](reproduction.md#ceph-case-traffic) with
Docker Compose and a release build. The [harness](../../../xtask/src/perf/case_storage/ceph.rs)
uses the [scale fixtures](scalability.md) with ten balanced files,
seed 20261024 and a maximum of 100 cases or 8 MiB per segment. Histories
rotate appends across files, insert at the midpoint of the first file or
edit existing cases. All four layouts process the same changes.

Each history gets an isolated key prefix. The client uploads each live
object once at step 50. At step 100 it uploads only missing digests and
keeps the earlier checkpoint pinned. A conditional PUT rejects collisions.
These are two real uploads separated by 50 local changes. They exclude
intermediate uploads, compaction traffic and unreferenced log objects.

For each checkpoint a fixed scan retrieves and verifies the entire snapshot.
Four timed pairs follow. Fixed goes first twice and packed goes first twice,
alternating. Each task requests each object it needs once. The next task
starts with empty application buffers. The client reuses connections and the
gateway and OS can cache data. Every scan verifies object size, BLAKE3,
decoded membership, order, revisions and content. The earlier local replay
checks each plan against its projected traffic before the Ceph comparison.

Task times include signed GETs, body consumption, digest checks, decoding and
record selection. The scan total sums those times. Planning and comparison
with expected source records sit outside the timers. Request timings end
after the PUT acknowledgement or full GET body. Payload throughput divides
verified decimal MB by summed request seconds. It excludes HTTP overhead
from the byte count. Verification scans are excluded from timed statistics.

This is a serial client on a local single-node gateway over loopback HTTP.
The benchmark excludes broker delivery, database work, worker contention,
remote network latency and evaluation. Four pairs in a fixed layout order
cannot establish general latency targets. Compare requests and bytes first.

## Gateway accounting

The initial 1K run failed the exact byte check. The client received
337,098,732 bytes over 4,456 GETs. The gateway reported 337,094,276 bytes.
The benchmark discarded the run. Independent probes on fresh stacks then
returned complete bodies of 8 and 131,073 bytes with counter increments
of 7 and 131,072. The harness checks this convention before each campaign
and records both probes, unmodified gateway counters and verified payload
totals. A different discrepancy invalidates the run. Setup and calibration
requests are outside the counter window.

## Evidence

The five accepted reports cover 120 checkpoints, 960 timed scans,
11,736 PUTs and 170,352 timed GETs. Another 24,263 GETs verified the
checkpoints before timing. All five runs passed the gateway accounting
checks and removed their owned stacks.

Base revision `a09bc85e8334d921538e4c358fdb7f1376794f29` plus this benchmark.
Source BLAKE3 over `case_storage.rs`, `append_only.rs`, `alignment.rs`,
`browsing.rs`, `ceph.rs`, `storage.rs` and `service.rs` in order is
`4020795f4e974959d5f811b224dd6b0c7df3c8177497f8ef3b1e40b6122c2dff`.

| Cases | Padding | Report BLAKE3 |
| ---: | ---: | --- |
| 1,000 | 1 KiB | `e80f7a51a578575a232bf46af967ff3a4a5a1c33e85b5ed7e85dfe1fc7749e33` |
| 10,000 | 1 KiB | `8df1c0ef46bfa0344a4c5c5fd6bb3f4bbc9da4e8da7399be4737b2f5f2580dc7` |
| 50,000 | 1 KiB | `d5165e367fd74629c1b9d44328209564fe62cf955105136d119ea5adb8dfb53f` |
| 1,000 | 16 KiB | `6cc67a35ef2e7aa94ffe7f200ca427fe28828022054dc4cffa3ddb936c42b7bb` |
| 10,000 | 16 KiB | `a3fe8c6df0c6d6ab67a7235a0b80773606d17bfc3f33ef06f56dd97aba02cc33` |
