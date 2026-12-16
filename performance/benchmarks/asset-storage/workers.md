# Reading assets during chunk processing

[Asset storage benchmarks](README.md) · Recorded 2026-12-15

**Read adjacent members together and use ranges for partially used packs.**
For 64 KiB assets after scattered edits, four readers fetched 50 MiB in
93 ms using ranges. Reading whole packs fetched 198 MiB in 179 ms with
exactly the same number of requests. Every original pack still held live
data, and several chunks needed different parts of the same pack.

With 4 KiB assets, request count mattered more. In the edited fixture,
ranges cut transfer from 28 MiB to 3.125 MiB but added 31 requests and
took about 45 ms either way. In sparse reads, fetching whole packs took
13 ms versus 19 ms for ranges, at over 22 times the bytes. Consider a
whole small pack when many disjoint reads would be needed and the
transfer budget allows it. Two asset sizes give too little evidence
for a universal cutoff.

## Worker measurements

Each row shows medians from four trials per concurrency level after one
discarded warmup. The comparison covers 112 measured trials. The two rows without assets use identical case bytes
and are repeated alongside each size. Asset GETs and MiB count payloads
only. Every scan also reads eight case objects. Asset-bearing scans add
one binding root and 20 page GETs. Peak MiB is the median process peak
with four lanes. The highest individual peak was 30.55 MiB.

| Asset size | Selection | Fetch | Asset GETs | Asset MiB | 1 lane ms | 4 lanes ms | 4 lanes cases/s | 4 lanes peak MiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | None | — | 0 | 0.000 | 8.36 | 2.96 | 269,944 | 12.66 |
| 4 KiB | Dense | Whole | 20 | 4.875 | 40.90 | 14.41 | 55,500 | 16.87 |
| 4 KiB | Dense | Ranges | 20 | 3.125 | 40.74 | 14.14 | 56,596 | 15.59 |
| 4 KiB | Edited | Whole | 139 | 28.062 | 134.04 | 45.09 | 17,741 | 17.22 |
| 4 KiB | Edited | Ranges | 170 | 3.125 | 140.00 | 45.47 | 17,596 | 13.82 |
| 4 KiB | Sparse | Whole | 18 | 4.375 | 37.14 | 13.40 | 59,685 | 16.02 |
| 4 KiB | Sparse | Ranges | 50 | 0.195 | 54.76 | 19.28 | 41,496 | 13.29 |
| 64 KiB | None | — | 0 | 0.000 | 8.62 | 3.34 | 239,777 | 12.59 |
| 64 KiB | Dense | Whole | 56 | 56.000 | 163.06 | 60.14 | 13,303 | 26.12 |
| 64 KiB | Dense | Ranges | 56 | 50.000 | 165.09 | 62.85 | 12,729 | 25.93 |
| 64 KiB | Edited | Whole | 211 | 197.875 | 487.19 | 178.90 | 4,472 | 28.94 |
| 64 KiB | Edited | Ranges | 211 | 50.000 | 285.57 | 93.27 | 8,578 | 19.13 |
| 64 KiB | Sparse | Whole | 50 | 50.000 | 145.28 | 55.55 | 14,401 | 24.78 |
| 64 KiB | Sparse | Ranges | 50 | 3.125 | 67.35 | 21.05 | 37,999 | 14.19 |

## What creation costs

The [current case parser](../../../vigilo/src/contracts/case_storage/formats.rs)
rejects top-level asset declarations. Two measurements answer separate
questions.

**Pinning an existing publication in the fixture.** A single control
statement copies a version and its binding reference into one run row.
With or without assets, that took one insert and zero execution statements.
Median statement WAL grew from 64 bytes without assets to 222–231 bytes
for the 64 KiB fixtures. Workers needed no further database lookups for
assets. These counts cover the modeled pin only. They exclude publishing
new bytes and do not establish the cost of asset support in Vigilo.

**Creating runs with the Vigilo CLI.** The unchanged
[creation profiles](../../guides/results.md#creation-statement-budgets)
measure real asset-free runs. A combined database reports shared SQL.
Only the two-placement fixture separates control from execution statements.

**All 15 scenarios met their original statement ceilings on the December 16
recheck.** Five exceeded their ceilings in the original run. All 60 samples
in each campaign passed the correctness checks. Each count below held for
all four samples of that scenario.

Each run lock now sets the transaction's tenant, actor, run and batch in
one statement. The row lock follows in the same request. That saves three
statements per lock, or 45 statements for a run that takes 15 locks. The
number of network round trips stays the same.

| Cases | Creation | Original | Recheck | Ceiling | Remaining |
| ---: | --- | ---: | ---: | ---: | ---: |
| 50,000 | Fresh | 568 | 520 | 600 | 80 |
| 50,000 | Reused source | 330 | 285 | 300 | 15 |
| 50,000 | Finalized reference | 328 | 283 | 300 | 17 |
| 99 | Fresh | 337 | 292 | 300 | 8 |
| 101 | Fresh | 337 | 292 | 300 | 8 |
| 3,100 | Fresh | 340 | 295 | 350 | 55 |
| 3,300 | Fresh | 340 | 295 | 350 | 55 |
| 6,300 | Fresh | 343 | 298 | 400 | 102 |
| 6,500 | Fresh | 363 | 318 | 400 | 82 |
| 25,500 | Fresh | 414 | 369 | 500 | 131 |
| 25,700 | Fresh | 492 | 444 | 500 | 56 |
| 50,000 | One gate | 610 | 550 | 700 | 150 |
| 50,000 | Eight gates | 610 | 550 | 700 | 150 |
| 50,000 | Two placements | 607 | 559 | 750 | 191 |
| 50,000 | Four creators | 1,309 | 1,129 | 1,200 | 71 |

With two placements, the control database went from 463 to 415 statements.
Each execution database held steady at 72. Four creators used the same
finalized dataset reference for four distinct runs. The smallest datasets
have just eight statements to spare. These budgets measure statement counts
and do not establish a latency improvement.

## How the worker comparison works

The [retrieval fixture](../../../xtask/src/perf/asset_catalog/publication/index/workers.rs)
runs against disposable PostgreSQL and Ceph. Each publication has eight
100-case chunks. Each chunk has a 100 KiB synthetic case body. The same
case objects are read in all trials, including the asset-free baseline.

- **Dense** reads all 800 assets in original order.
- **Edited** reads all 800 after 15 rounds of scattered replacements.
  Each round changes every sixteenth asset at a different offset. One
  original in 16 remains live. Earlier publications stay readable.
- **Sparse** requests every sixteenth original asset, 50 in total.

Each asset is 4 KiB or 64 KiB. The fixture uses immutable packs capped at
1 MiB and 64 members. An ordered binding page contains at most 64 entries.
A lane processes one chunk at a time with one request in flight. Lanes
share the binding root. Each chunk reads its own pages and payloads without
a cross-chunk cache. The whole-pack reader fetches each touched pack once
per chunk. The range reader combines adjacent members without crossing
unrequested bytes. Both verify each member with BLAKE3. Complete reads
also verify the pack digest.

Each sample runs in a fresh process with a 120-second watchdog. The timer
covers case, binding and asset reads, hashing and worker coordination.
It excludes process startup, client construction, fixture preparation and
the control database pin. Peak resident memory covers the child process,
including the client and threads. The parent independently reconstructs
the expected ordered digests, request counts and bytes from the source
ordinals. Calibrated gateway counters must reconcile with the entire
campaign, including warmups, writes and verification reads.

The fixture measures read throughput. It excludes agent calls, decoding,
Wasm evaluation, scheduling, leasing and settlement. Sparse trials still
read all 800 cases. The cases/s column counts cases scanned.

## Reproduce

Run on Linux with Docker and Compose available. Choose unused output
directories for each run.

```bash
cargo build --release --locked -p xtask
target/release/xtask perf asset-workers
build=target/perf/builds/asset-workers
target/release/xtask perf build --output "$build"
for profile in creation-query-v1 creation-query-matrix-v1; do
  dir=target/perf/runs/asset-workers-$profile
  target/release/xtask perf run --profile "$profile" \
    --workload run.create-ingestion.v1 --bin "$build/release/vigilo" \
    --build-manifest "$build/build-manifest.json" --output "$dir"
  target/release/xtask perf check-queries --run-dir "$dir"
done
```

## Evidence

The original release snapshot uses revision `094d271248e81d0a274b0c81f90708f43980dffd`
with local benchmark and documentation changes. The creation profiles and
statement ceilings were unchanged. The storage verifier checks each
page's local ordinals before applying its publication offset.

| Artifact | BLAKE3 |
| --- | --- |
| Vigilo executable | `0eb63deabd3865729d032548ba29b62fa8695102ab1002aa26a19db776a361f3` |
| Worker sources in campaign digest order | `c96848d67e55635dc3abe2d4832c1d9866cb4a1754b7243471d4c544abfebce3` |
| Optimized worker report | `7416a369cd93197b5e96943c66daddedf836cbefd0d004986f442a08e4f19ad7` |
| Creation samples | `ccca9610cc4f09b3e886b53442f492ea2982aa587089a6e44f8d7c7295ea580c` |
| Matrix samples | `2b453444eddf8abc3da38c885080b102629bfabeb0968f377c990143de07a902` |

The December 16 recheck uses revision
`cc52a7205330d3315fe336098463cd89fcb49fe8` with the local run lock change.
It repeats only the two CLI creation profiles.

| Recheck artifact | BLAKE3 |
| --- | --- |
| Vigilo executable | `a8cacbf1e6350412d2b1983f17a8392bff440cfbdedad579660fa5e909737b45` |
| Creation samples | `53c21cf094c15910eef37f02f0a1b334035df5d670337affe743b8413b7ce9a6` |
| Matrix samples | `c0d2760b784375fa8a0d04fd36f0228c1d2b47992e3dc57faa0292b4ce4ec050` |
