# Extending retention on Ceph

[Asset storage benchmarks](README.md)

## Governance retention under read load

**Keep four renewals in flight per maintenance worker.** Four concurrent
requests extended and verified 30,000 versions in 55.8 seconds on average.
Eight cut that to 34.5 seconds, but the foreground reader saw higher tail
latency and lower throughput in both passes. Four keeps more capacity for
reads while finishing the measured work in under a minute.

| In flight | Update + check (s) | Foreground p95 (ms) | Foreground p99 (ms) | Reads/s |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 201.82 | 2.38 | 3.31 | 625 |
| 4 | 55.01 | 2.57 | 3.59 | 600 |
| 8 | 35.15 | 4.04 | 6.76 | 456 |
| 8 | 33.78 | 3.46 | 5.20 | 485 |
| 4 | 56.59 | 2.84 | 4.31 | 561 |
| 1 | 200.79 | 2.56 | 3.88 | 599 |

The reader repeatedly fetched and verified the same 4 KiB range from a
separate pinned version during each pass. The initial 2,000 reads without
renewals measured 3.72 ms at p95 and 474 reads/s. That short baseline was
slower than some loaded passes. The comparison between repeated passes is
more useful than a percentage change from the baseline. Other local build
and test activity overlapped the measurement.

The fixture used the payloads, deadline sequence and final integrity check
described below, with governance locks. All 180,000 extensions and checks
passed. The final 58.6 GiB matched byte for byte. Timings exclude the
coordinator's initial version check, database work and bucket audit. This
measures metadata contention with one hot reader. Cold reads, concurrent
uploads and multiple coordinators need separate measurements.

| Artifact | BLAKE3 |
| --- | --- |
| Benchmark sources | `88726a0d2ae0cb7ebcf0d73b4c62786cdc4727f955720b36ac856461ff3833d7` |
| Governance JSON | `8f4a0b4c44741a935eb66518cfc90e24ae15443e8e263248a5347a82e986f9d5` |

## Earlier compliance measurement on an idle gateway

**Eight requests in flight extended and verified 30,000 protected versions
in 28.2 seconds on average.** The same work took 51.4 seconds with four
requests in flight and 189.7 seconds sequentially. All 180,000 updates
and corresponding deadline checks passed. The final payloads matched the
original bytes.

### Cost per 30,000 objects

Each row averages two passes. Verified throughput divides the object count
by the combined time for updates and checks.

| In flight | Update (s) | Check (s) | Total (s) | Updates/s | Verified objects/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 149.09 | 40.59 | 189.68 | 201 | 158 |
| 4 | 41.84 | 9.56 | 51.40 | 717 | 584 |
| 8 | 22.66 | 5.59 | 28.24 | 1,324 | 1,062 |

The request count stays at 30,000 metadata writes and 30,000 metadata
reads per verified pass. Neither operation transfers the asset bodies.

The measurements cover one idle local gateway running Ceph 20.2.4.
They exclude scheduling, database checkpoints, client contention and
remote network latency. Two passes per setting provide a local comparison.
They cannot establish a production throughput ceiling or the cost of
renewal on another provider.

### Individual passes

Deadlines are offsets from the same starting instant. Latencies below
refer to individual retention updates, in milliseconds.

| Pass | In flight | Deadline (days) | Update (s) | Check (s) | p50 (ms) | p95 (ms) | p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 365 | 140.78 | 40.39 | 3.91 | 8.40 | 10.59 |
| 2 | 4 | 700 | 42.10 | 9.24 | 5.13 | 8.07 | 11.55 |
| 3 | 8 | 1035 | 22.24 | 5.43 | 5.52 | 8.48 | 11.12 |
| 4 | 8 | 1370 | 23.07 | 5.74 | 5.59 | 9.61 | 11.82 |
| 5 | 4 | 1705 | 41.57 | 9.89 | 5.08 | 8.06 | 11.30 |
| 6 | 1 | 2040 | 157.39 | 40.80 | 4.81 | 7.68 | 10.32 |

### Method

The fixture uses the same payload sizes and deterministic bytes as the
[full CLI upload](scale.md#full-transfer). It writes 30,000 distinct
2 MiB objects (58.6 GiB) into a fresh Object Lock bucket on the project's
single-node Ceph gateway. Each upload sets seven days of compliance
retention and returns a version ID. The client checks every initial
deadline and pins each subsequent request to its original version.

Before collecting samples, a separate test object must accept an extension,
reject a version-specific delete with HTTP 403 and return its original
bytes. The Rust SDK uses loopback HTTP with retries disabled. The harness
keeps one client and bounds outstanding operations for each pass.

- Each pass issues one `PutObjectRetention` per version. The first changes
  the deadline from day 7 to day 365. Each subsequent pass advances the
  deadline another 335 days, equivalent to renewing a year of protection
  with 30 days left. All passes run back to back against the same versions.
- Each update pass is followed by a separately timed `HeadObject` pass at
  the same concurrency. Every response must match the version, compliance
  mode, exact new deadline and length. The next update starts only after
  verification completes.
- The concurrency sequence is 1, 4, 8, 8, 4, 1. Wall time includes task
  scheduling and draining. Latencies measure individual SDK operations
  using nearest-rank percentiles. Setup, initial uploads and a final
  byte-for-byte read of every pinned version are outside the timers.
- A failed request, incorrect response, payload mismatch or failed cleanup
  invalidates the campaign. The fixture removes its own disposable volume
  during teardown. It never attempts to expire the protected dataset.

## Running the benchmark

The current harness uses governance mode with a concurrent reader. Use
commit `890f3583b3e6` for the earlier compliance measurement. The workload
changed, so the timings cannot isolate the cost of the lock mode.

Run on Linux with Docker Compose and enough space for the isolated 96 GiB
sparse Ceph volume. The command accepts no external storage endpoint.

```bash
cargo build --release --locked -p xtask
target/release/xtask perf asset-retention
```

The command prints the BLAKE3 digest and the path to the JSON artifact
under `target/perf/runs` after successful teardown.

## Compliance evidence

| Artifact | BLAKE3 |
| --- | --- |
| Benchmark sources | `7671412ff736b2855d7ee5c97537c6000122e9e85acdb7b5c4f759bb52bc0af2` |
| Retention JSON | `c6bef38d1e6bade6eeb375df7c2c2c4f5ddeaebcafb463b05e4afaec8366f5b9` |
