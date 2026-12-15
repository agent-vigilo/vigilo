# Execution chunk database cost

[Case storage benchmarks](../README.md) · Recorded 2026-12-12

**Decision.** Keep 100 cases as the default. Allow for an occasional page
split in further experiments. Avoid creating a task for every short file
tail or individual revision. A policy that can cross a storage boundary to
fill a chunk is worth testing where tails accumulate.

## How much extra work do smaller chunks create?

For 1,100 cases, the 20-chunk plan took an extra 340 ms to schedule, lease
and settle compared with 11 fixed chunks. The 40-chunk plan added a second.
Both cost more in every round. With one extra chunk, the difference changed
sign across rounds. This sample cannot resolve that smaller effect.

Times are milliseconds per run. Each phase and the combined time are
independent medians. The last column subtracts the fixed control in the
same round before taking the median and range.

| Plan | Schedule | Lease | Settle | Combined | Extra vs fixed (min to max) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fixed | 109 | 63 | 443 | 611 | — |
| Split page | 124 | 76 | 449 | 663 | +29 (−197 to +213) |
| File tails | 207 | 129 | 637 | 973 | +340 (+135 to +489) |
| Uniform 50 | 232 | 133 | 624 | 966 | +334 (+249 to +551) |
| Short segments | 411 | 248 | 1,023 | 1,676 | +1,000 (+816 to +1,290) |
| Uniform 25 | 485 | 268 | 1,036 | 1,803 | +1,178 (+906 to +1,266) |
| Uniform 10 | 1,415 | 660 | 2,375 | 4,536 | +3,830 (+3,035 to +4,197) |

### What else changes?

The largest added cost came from allocating attempts in more batches.
For file tails, the median extra time grew to 866 ms when we included
allocation and result persistence. The roughly similar costs for 20 and
22 chunks suggest task count matters even when all chunks are evenly sized.

| Plan | Allocate attempts | Persist results | One heartbeat per chunk | All phases except heartbeat |
| --- | ---: | ---: | ---: | ---: |
| Fixed | 1,407 | 386 | 132 | 2,464 |
| Split page | 1,533 | 405 | 133 | 2,624 |
| File tails | 2,026 | 437 | 169 | 3,439 |
| Uniform 50 | 1,998 | 408 | 160 | 3,335 |
| Short segments | 3,072 | 537 | 272 | 5,253 |
| Uniform 25 | 3,472 | 529 | 266 | 5,662 |
| Uniform 10 | 7,484 | 873 | 562 | 12,910 |

The last column excludes the heartbeat timer. All runs actually renewed
leases, so any subsequent effects of those writes remain in the sample.
Revisit the choice with concurrent workers and real object reads if fewer
reads or faster distribution of slow cases can offset the extra work.

## What each plan does

All plans process the same 1,100 ordered cases. The first four model
boundaries from the [storage comparison](chunk-alignment.md).
The uniform plans isolate the effect of lowering the cap.

| Plan | Cases per chunk in order | Chunks |
| --- | --- | ---: |
| Fixed | 11 × 100 | 11 |
| Split page | 50, 99, 51, then 9 × 100 | 12 |
| File tails | 10 × (100, 10) | 20 |
| Short segments | 10 × (100, 8, 1, 1) | 40 |
| Uniform 50 | 22 × 50 | 22 |
| Uniform 25 | 44 × 25 | 44 |
| Uniform 10 | 110 × 10 | 110 |

## What the comparison measures

The [PostgreSQL test](../../../../vigilo/src/db/workflows/execution_processing/postgres_tests/chunk_cost.rs)
starts with pending chunks. Each gets its own logical shard under the current
round-robin rule. One connection processes all work serially on the same
database. This captures the additional shard windows as the plan grows.
Above 128 chunks, shards can share dispatch windows and these figures may
no longer apply.

- Scheduling claims each dispatch cursor, prepares the shard snapshot and
  writes the chunk-ready outbox event.
- Leasing verifies the worker's accepted work, claims the chunk and extends
  its lease at processing start.
- Settlement commits terminal attempts, reads the remaining execution state
  and completes the chunk with a durable receipt.
- Each chunk also allocates one batch of attempts, renews all active leases
  once and persists passing aggregates without individual evaluator rows.
  A heartbeat is conditional in a real worker, so its cost is shown separately.

Fixture setup, plan construction and final verification sit outside the
timers. Every run checks the dispatched chunk count, ready events, claimed
ranges, renewal counts, first-attempt completions, passing aggregates,
case-to-chunk mapping, drained cursors and receipt ranges and pass counts.
The test rejects a sample if any check fails.

## Scope and reproduction

Follow the [database benchmark instructions](../reproduction.md#execution-chunk-database-cost)
with PostgreSQL 16.16 and the Cargo test profile. A warm-up round verifies
all seven plans. Seven further rounds rotate the starting plan by one
position each time. Each sample uses a fresh run in the same test database.
Caches remain enabled. Durations include client time and local round trips.

This comparison excludes broker delivery, storage reads, evaluator work,
retries, competing workers and run finalization. It measures serial work.
Concurrent workers can overlap some of that time. The storage benchmark
uses a different workload and its timings cannot be added to these results.

Base revision `d0cc74192a4f42a80be275068e6dd10800c64bf0` plus this benchmark.
BLAKE3 of the test followed by the [dispatch fixture](../../../../vigilo/src/db/workflows/run_dispatch/postgres_tests.rs)
is `4883c7a8b9cc3ac25b818313e642a546b4474e16c458e46fa481fc8f26c8b90f`.
All 56 runs passed, including seven warm-ups. The 49 measured samples
cover 53,900 completed cases. BLAKE3 of `samples.json` is
`b972fa4c9574a0e15084c79a036f78c80d8939d67d66e1a339357b7ac3bcda34`.
