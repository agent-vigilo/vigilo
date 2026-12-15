# Concurrent case workers

[Case storage benchmarks](../README.md) · Recorded 2026-12-12

**Decision.** Keep fixed chunks of up to 100 cases as the default.
When comparing storage layouts, keep packed chunks as a candidate where
they avoid duplicate reads without increasing the number of tasks.

## When does packing help?

Ten files start with equal numbers of cases. Each edit adds one case.
Appending to each file in turn creates ten short tails. Packing those
tails separately creates nine extra tasks. At 1,000 initial cases, packing
made the append workload slower in all twelve measured pairs across both
payload sizes, even though workers read about 45% fewer bytes.

At 10,000 initial cases those nine extra tasks matter less. With four
workers, packing added 0.42 seconds on average at 1 KiB and saved 0.65
seconds at 16 KiB. The larger payload saved 149 MB of reads per run.

After 50 middle inserts, fixed chunks split many pages. Packing reads
each page once and keeps the task count unchanged. At 10,000 cases and
16 KiB, the four-worker mean fell from 9.54 to 9.03 seconds. After 100
inserts the boundaries nearly line up again. Packing saves just one GET.

Each pair below shows fixed → packed. Counts and decimal MB are per run
and include every overlapping page read.

| Initial cases | Changes | Tasks | GETs | MB at 1 KiB | MB at 16 KiB |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1,000 | 100 appends | 11 → 20 | 29 → 20 | 2.49 → 1.37 | 33.21 → 18.27 |
| 1,000 | 50 inserts | 11 → 11 | 21 → 11 | 2.55 → 1.31 | 34.04 → 17.43 |
| 1,000 | 100 inserts | 11 → 12 | 13 → 12 | 1.49 → 1.37 | 19.91 → 18.26 |
| 10,000 | 100 appends | 101 → 110 | 200 → 110 | 23.76 → 12.57 | 317.14 → 167.70 |
| 10,000 | 50 inserts | 101 → 101 | 196 → 101 | 24.26 → 12.50 | 323.80 → 166.87 |
| 10,000 | 100 inserts | 101 → 102 | 103 → 102 | 12.63 → 12.57 | 168.55 → 167.70 |

## How much does concurrency change elapsed time?

Each cell shows mean seconds for serial dispatch plus worker wall time
across two rounds, fixed → packed. The last column gives both four-worker
differences in milliseconds. Negative values favor packing.

| Initial cases | KiB | Changes | One worker | Two workers | Four workers | Δ ms, four workers |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 1,000 | 1 | 100 appends | 2.91 → 3.83 | 1.67 → 2.08 | 1.16 → 1.51 | +478 / +233 |
| 1,000 | 1 | 50 inserts | 3.28 → 2.81 | 1.89 → 1.72 | 1.01 → 0.98 | -60 / +5 |
| 1,000 | 1 | 100 inserts | 3.10 → 2.82 | 1.78 → 1.85 | 0.96 → 1.04 | -8 / +172 |
| 10,000 | 1 | 100 appends | 29.01 → 27.62 | 15.17 → 16.66 | 8.32 → 8.74 | +306 / +523 |
| 10,000 | 1 | 50 inserts | 30.47 → 28.38 | 16.66 → 16.20 | 9.26 → 9.12 | -179 / -103 |
| 10,000 | 1 | 100 inserts | 32.99 → 34.06 | 21.67 → 16.93 | 10.25 → 9.35 | -1,588 / -212 |
| 1,000 | 16 | 100 appends | 3.46 → 4.11 | 1.92 → 2.32 | 1.16 → 1.61 | +506 / +393 |
| 1,000 | 16 | 50 inserts | 3.55 → 3.17 | 2.14 → 1.80 | 1.20 → 1.11 | -101 / -89 |
| 1,000 | 16 | 100 inserts | 3.15 → 3.04 | 1.65 → 1.85 | 1.11 → 1.06 | -89 / -7 |
| 10,000 | 16 | 100 appends | 31.15 → 30.31 | 17.44 → 15.86 | 10.36 → 9.71 | -891 / -402 |
| 10,000 | 16 | 50 inserts | 31.43 → 27.72 | 16.76 → 16.49 | 9.54 → 9.03 | -651 / -368 |
| 10,000 | 16 | 100 inserts | 29.25 → 29.05 | 16.39 → 16.58 | 10.12 → 9.64 | -781 / -177 |

More workers reduced elapsed time for every workload on average.
Serial dispatch limited the gain. For the 1,000-case append workload
at 16 KiB with four workers, dispatch alone rose from 110 to 250 ms
when packing. Draining the queue took another 1.05 versus 1.36 seconds.
The penalty persisted even with multiple workers sharing the extra tasks.

Two rounds can expose large reversals. For example, on the nearly aligned
10,000-case control with 1 KiB padding and two workers, packing saved
9.42 seconds in one round and 0.05 seconds in the other. Saving one GET
cannot reliably explain that difference. Treat small timing differences
and isolated wins as inconclusive. Revisit the default if repeated runs
with representative cache hit rates, network latency and evaluator costs
show consistent savings.

## What the fixture exercises

The [reproduction commands](../reproduction.md#concurrent-case-workers) use seed
20261024, ordered copy-on-write pages and a local Ceph gateway. Both
policies consume the same immutable pages in authored order. Fixed chunks
take the next 100 cases. Packed chunks combine adjacent whole pages up to
100 cases. The second insert checkpoint retains the first checkpoint's
objects. Publication, compaction and cleanup are outside the timers.

Each trial seeds a fresh run and dispatches one chunk per shard through
PostgreSQL. After dispatch, one, two or four asynchronous workers in one
process pull from a shared queue. Each has its own single-connection pool
and storage client. Every chunk claims and extends its lease, reads and
verifies the required pages, allocates attempts, renews leases once,
persists synthetic passing aggregates and settles. Worker timings overlap.
Run seeding, connection setup and final database checks are excluded.

The test fixture supplies ranges and direct page references. It bypasses
the production planner, index traversal and shared object cache. Service
and OS caches can stay warm. The experiment excludes broker delivery,
agent calls, Wasm evaluation and multi-host contention. The 50,000-case
fixture exceeds the one-chunk-per-shard limit of this experiment.

## Evidence

For each checkpoint, both plans run with four workers before timing.
The measured rounds reverse both policy order and worker count order.
The fixture checks object digests, ordered IDs, exact case assignments,
one completed first attempt and passing aggregate per case, drained
dispatch cursors and settlement counts. Client requests and bytes must
match independent projections and calibrated gateway counters.

All four campaigns passed their checks and removed their stacks.
Together the 144 measured trials and 24 verification trials settled
938,000 cases. The gateway recorded 492 PUTs and 12,852 GETs. Workers
received 10,932,264,196 bytes.

Base revision `dc6ad0c03a7ae2487223a9d7c0e50f701251e8e2` plus this benchmark.
The driver and SQLx fixture use release builds. The fixture disables LTO
and uses 16 code generation units. The combined benchmark source BLAKE3
recorded by the driver is
`4d7a49cfad01a1e3b284dd6bc258fc30e4c52111ec9019be1863223acdf10098`.

| Initial cases | Padding | Report BLAKE3 |
| ---: | ---: | --- |
| 1,000 | 1 KiB | `1aebd524c35a971d7280d8edcbc078280ba9e5cb91b69bb5388f23ea91ad4d41` |
| 10,000 | 1 KiB | `cbe9f9e88c7fbd0b434764585cdb1bf42a414488c40ef3109cfceb52801b104e` |
| 1,000 | 16 KiB | `cde1a3a3dfac97ed21b9aac3f6cc7bb10e738b38f31f61daa1ed3814ddc21dbc` |
| 10,000 | 16 KiB | `46d721cb794e707e65658d37aa5aa2343ce653206a152eaf36216bb191386a03` |
