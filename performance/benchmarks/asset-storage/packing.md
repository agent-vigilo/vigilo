# Individual assets and immutable packs

[Asset storage benchmarks](README.md) · Recorded 2026-12-15

**Start with 1 MiB packs for assets up to 256 KiB, capped at 64 members.**
Keep larger assets separate. Use byte ranges for isolated lookups and fetch
each pack once for a full scan. These are candidates for workload testing.
The largest packable asset in this comparison was 256 KiB.

## Trade-offs

- **Writes and scans.** The 1 MiB layout beat individual objects in all
  16 paired initial writes and all 32 paired scans across both versions.
  For 128 assets of 64 KiB each, the initial upload dropped from 128 PUTs
  to eight and the original scan fell from 38.94 to 9.95 ms.
- **Single reads.** Individual objects won 10 of 16 comparisons against
  exact reads from 1 MiB packs. For a 64 KiB asset, the median rose from
  1.19 to 1.80 ms. Fetching the entire 1 MiB pack took 2.75 ms and moved
  16 times as many bytes as the range.
- **Random reads.** Whole objects helped when eight 4 KiB selections
  shared two packs. With 64 KiB selections the 1 MiB layout transferred
  512 KiB using ranges and a median of 5 MiB using whole packs. Consider
  how many requested bytes share each pack when choosing a read strategy.
- **Larger packs.** At 256 KiB per asset, 4 MiB packs used eight initial
  PUTs and 1 MiB packs used 32. The larger packs had a slower median
  edit and slower exact reads. The 4 KiB and mixed fixtures produced
  identical layouts under both caps, so their timing differences show
  run-to-run variation.
- **Retention.** Every layout wrote exactly the changed payload on edit.
  For the 64 KiB fixture, both versions together retained 8.5 MiB.
  A full scan of the edited version read 8 MiB with individual objects
  and 8.5 MiB with packs because the original packs still contained
  unchanged neighbors. Longer histories could increase that overhead.

## Publication and scan costs

Times are medians in milliseconds. Writes include pack construction, conditional
PUTs and verification GETs. Each cell gives time followed by the object count.
Each written object costs two requests and each scanned object costs one.
The last column counts payload KiB retained across both publications.

| Payload | Layout | Initial ms / PUTs | Edit ms / PUTs | Original ms / GETs | Edited ms / GETs | Retained KiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | Individual | 197.92 / 128 | 11.51 / 8 | 32.85 / 128 | 31.62 / 128 | 544 |
| 4 KiB | 1 MiB | 11.00 / 2 | 5.17 / 1 | 1.73 / 2 | 1.80 / 3 | 544 |
| 4 KiB | 4 MiB | 10.38 / 2 | 5.41 / 1 | 1.39 / 2 | 1.74 / 3 | 544 |
| 64 KiB | Individual | 302.17 / 128 | 16.86 / 8 | 38.94 / 128 | 38.66 / 128 | 8,704 |
| 64 KiB | 1 MiB | 63.16 / 8 | 12.54 / 1 | 9.95 / 8 | 10.94 / 9 | 8,704 |
| 64 KiB | 4 MiB | 70.41 / 2 | 11.86 / 1 | 13.58 / 2 | 12.54 / 3 | 8,704 |
| 256 KiB | Individual | 369.66 / 128 | 23.28 / 8 | 72.16 / 128 | 69.41 / 128 | 34,816 |
| 256 KiB | 1 MiB | 203.50 / 32 | 20.41 / 2 | 44.92 / 32 | 52.63 / 34 | 34,816 |
| 256 KiB | 4 MiB | 197.14 / 8 | 30.99 / 1 | 41.81 / 8 | 48.26 / 9 | 34,816 |
| Mixed | Individual | 287.83 / 128 | 12.21 / 8 | 53.00 / 128 | 51.09 / 128 | 10,336 |
| Mixed | 1 MiB | 67.35 / 5 | 8.89 / 1 | 15.85 / 5 | 15.12 / 6 | 10,336 |
| Mixed | 4 MiB | 68.38 / 5 | 11.08 / 1 | 15.64 / 5 | 13.93 / 6 | 10,336 |

## Sparse reads

Each cell gives median time in milliseconds followed by median transferred KiB.
The single lookup reads the original asset at index 37. The random lookup selects
eight distinct original assets with the same seed per round across layouts.
Exact reads fetch each selected member separately. Whole reads fetch each touched
object once. For individual objects the two paths make equivalent requests.

| Payload | Layout | Single exact | Single whole | Random exact | Random whole |
| --- | --- | ---: | ---: | ---: | ---: |
| 4 KiB | Individual | 0.95 / 4 | 1.04 / 4 | 2.45 / 32 | 2.65 / 32 |
| 4 KiB | 1 MiB | 1.34 / 4 | 1.36 / 256 | 2.85 / 32 | 1.53 / 512 |
| 4 KiB | 4 MiB | 1.68 / 4 | 1.44 / 256 | 3.35 / 32 | 1.72 / 512 |
| 64 KiB | Individual | 1.19 / 64 | 1.41 / 64 | 2.69 / 512 | 2.26 / 512 |
| 64 KiB | 1 MiB | 1.80 / 64 | 2.75 / 1,024 | 3.49 / 512 | 6.44 / 5,120 |
| 64 KiB | 4 MiB | 2.03 / 64 | 7.43 / 4,096 | 4.68 / 512 | 11.27 / 8,192 |
| 256 KiB | Individual | 1.60 / 256 | 2.07 / 256 | 3.54 / 2,048 | 4.51 / 2,048 |
| 256 KiB | 1 MiB | 1.93 / 256 | 3.36 / 1,024 | 4.94 / 2,048 | 9.79 / 8,192 |
| 256 KiB | 4 MiB | 2.85 / 256 | 8.52 / 4,096 | 7.14 / 2,048 | 28.14 / 20,480 |
| Mixed | Individual | 1.31 / 16 | 1.35 / 16 | 2.87 / 128 | 3.17 / 128 |
| Mixed | 1 MiB | 1.83 / 16 | 2.48 / 1,008 | 5.81 / 128 | 4.40 / 2,016 |
| Mixed | 4 MiB | 1.85 / 16 | 2.97 / 1,008 | 5.36 / 128 | 3.44 / 2,016 |

## What changed between publications?

Each fixture starts with 128 unique binary assets from a deterministic
BLAKE3 XOF stream. The mixed fixture contains 126 assets of 16 KiB and two
of 4 MiB at positions 31 and 95, counting from zero. Both pack sizes allow
up to 64 members. An asset larger than 256 KiB always occupies its own
object. For 4 KiB members both caps produce the same two packs.

The second publication replaces eight assets of the same sizes, starting
at index 5 and stepping by 16. Their new bytes go into separate immutable
objects, packed together when the layout allows. Existing objects stay
untouched. The benchmark reads both versions after the edit and checks
each selected asset against the original fixture or its replacement.

Retained bytes count unique object payloads. They exclude object metadata,
replication and filesystem allocation. This experiment starts with unique
content after deduplication. It excludes source I/O, catalog work, database
calls, media decoding, worker scheduling and network paths outside local Ceph.
The fixture keeps bounded test payloads in memory for comparison. Its memory
use does not estimate worker memory.

## Reproduce

From the repository root on Linux with Docker and Compose available, run

```bash
cargo build --release --locked -p xtask
target/release/xtask perf asset-packs
```

The [benchmark](../../../xtask/src/perf/asset_packs.rs) uses a disposable
Ceph gateway and up to four concurrent signed operations. Each layout first
completes a discarded verification round. Four measured rounds rotate layout
order and alternate exact and whole reads. Random selections use seed
20261215 plus the round number. Each trial writes into its own namespace.

Each new object receives a full verification GET. Whole pack reads verify
the pack digest and selected members. Range reads verify the returned bounds,
length and selected bytes. The campaign reconciles GET and PUT counts and
bytes with calibrated gateway counters including warmups. The command prints
the digest and report path under `target/perf/runs` after service teardown.

## Evidence

Base revision `f14776c4b66a045ec3ef5651c65c5324254ee260` plus the benchmark.
The BLAKE3 digest of `asset_packs.rs`, `storage.rs`, `case_storage/ceph.rs` and
`service.rs` under `xtask/src/perf` in that order is
`b903d69689f120a40c2dcf9a7c6a408afd770c3c01ac00d9f9c0989ff3bf09e4`.
The optimized `asset-packs.json` report has BLAKE3 digest
`9cbd97c92baabe4ec8dc6da8739e68f805331d12cde40a0e2a5cbb133ce84b24`.
