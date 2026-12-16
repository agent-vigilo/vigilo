# Publishing and replaying dataset assets

[Asset storage benchmarks](README.md) · Recorded 2026-12-15

**Keep immutable packs and reuse assets across publications.** In the
4,096-file fixture, an unchanged publication dropped from 434 ms to 52 ms
and wrote no objects. Replacing one file wrote only its 4 KiB of payload
plus four metadata objects. Restoring every original reused the stored
bytes and catalog, but rewrote the ordered references to those assets.

The benchmark verified 160 publications and replayed 24 earlier versions
after restoration. Every publication used five control SQL statements,
changed two rows and issued no execution SQL.

## What drives the cost?

- **Edit distribution.** Changing every sixteenth file touched all 64
  binding pages in the larger fixture. Even though only 256 assets changed
  in that step, it wrote all 64 pages and their root.
- **Reading old bytes.** With 93.75% of files replaced, every original
  pack still contained live data. Reading 16 MiB of current assets fetched
  31 MiB. Once the last originals were replaced, reads returned to 16 MiB.
  Compare whole packs with byte ranges under worker traffic before choosing
  how to read sparsely used packs.
- **Finding one asset.** At 8,192 retained assets, digest prefixes reduced
  a single lookup from nine GETs to two. For 64 requests, both methods
  read the entire catalog. Use routing for sparse lookups and keep the
  root size bounded.

Percentages below show cumulative replacements. Each timed step after
the first group replaces another 6.25% of the files until restoration.
Four trials show local costs with some variability. For example, restoring
4,096 originals took 143–426 ms.

## Publication costs

Times are medians of four histories, in milliseconds. Total time runs from
the first source read through the PostgreSQL commit. Source time includes
both file passes. Each PUT also incurs one verification GET. Discovery
GETs include the previous binding root and exclude those verification reads.
The two metadata PUT columns include pages and roots.

| Assets | Publication | Total ms | Source ms | Discovery GETs | Pack PUTs | Catalog PUTs | Binding PUTs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | Fresh | 89.20 | 5.76 | 0 | 8 | 2 | 3 |
| 128 | Unchanged | 14.08 | 5.87 | 3 | 0 | 0 | 0 |
| 128 | One edit | 45.18 | 5.63 | 3 | 1 | 2 | 2 |
| 128 | 50% replaced | 47.25 | 5.31 | 3 | 1 | 2 | 3 |
| 128 | 93.75% replaced | 55.24 | 6.48 | 3 | 1 | 2 | 3 |
| 128 | All replaced | 50.84 | 5.76 | 3 | 1 | 2 | 3 |
| 128 | Originals restored | 28.07 | 7.00 | 3 | 0 | 0 | 3 |
| 4,096 | Fresh | 433.84 | 45.83 | 0 | 64 | 5 | 65 |
| 4,096 | Unchanged | 52.09 | 40.54 | 6 | 0 | 0 | 0 |
| 4,096 | One edit | 89.51 | 45.96 | 6 | 1 | 2 | 2 |
| 4,096 | 50% replaced | 188.63 | 44.72 | 8 | 4 | 2 | 65 |
| 4,096 | 93.75% replaced | 197.04 | 44.96 | 10 | 4 | 2 | 65 |
| 4,096 | All replaced | 191.08 | 42.81 | 8 | 4 | 2 | 65 |
| 4,096 | Originals restored | 169.78 | 49.10 | 8 | 0 | 0 | 65 |

## Full scans after scattered edits

Each replay starts from a saved PostgreSQL publication reference. Scan
time includes metadata and payload reads and verification. GETs and MiB
below count only payloads. Retained MiB counts all unique asset bytes,
including earlier versions. It excludes metadata and storage allocation.

| Assets | Publication | Scan ms | Pack GETs | Read MiB | Retained MiB |
| ---: | --- | ---: | ---: | ---: | ---: |
| 128 | Fresh | 13.39 | 8 | 8 | 8 |
| 128 | One edit | 12.64 | 9 | 8.0625 | 8.0625 |
| 128 | 50% replaced | 17.26 | 17 | 12 | 12 |
| 128 | 93.75% replaced | 22.01 | 24 | 15.5 | 15.5 |
| 128 | All replaced | 20.67 | 17 | 8 | 16 |
| 128 | Originals restored | 13.77 | 8 | 8 | 16 |
| 4,096 | Fresh | 57.19 | 64 | 16 | 16 |
| 4,096 | One edit | 57.89 | 65 | 16.0039 | 16.0039 |
| 4,096 | 50% replaced | 86.14 | 97 | 24 | 24 |
| 4,096 | 93.75% replaced | 112.33 | 125 | 31 | 31 |
| 4,096 | All replaced | 63.92 | 65 | 16 | 32 |
| 4,096 | Originals restored | 60.40 | 64 | 16 | 32 |

## Can sparse lookups skip catalog pages?

Each pair resolves the same seeded selection from all retained digests.
Both start with the same root. Full reads visit every page. Routed reads
visit pages with a matching 24-bit prefix and check the full digest.
Each result shows median GETs including the root, transferred KiB and
elapsed milliseconds. Four paired trials per row give a local comparison.

| Retained assets | Requested | Full GETs / KiB / ms | Routed GETs / KiB / ms | Faster routed trials |
| ---: | ---: | ---: | ---: | ---: |
| 4,096 | 1 | 5 / 370.0 / 4.49 | 2 / 118.0 / 3.65 | 4/4 |
| 4,096 | 8 | 5 / 370.0 / 4.25 | 5 / 370.0 / 4.13 | 2/4 |
| 4,096 | 64 | 5 / 370.0 / 4.01 | 5 / 370.0 / 4.57 | 1/4 |
| 6,144 | 1 | 7 / 555.0 / 5.63 | 2 / 135.0 / 3.93 | 4/4 |
| 6,144 | 8 | 7 / 555.0 / 6.09 | 5.5 / 429.0 / 5.62 | 3/4 |
| 6,144 | 64 | 7 / 555.0 / 6.45 | 7 / 555.0 / 6.80 | 1/4 |
| 8,192 | 1 | 9 / 740.0 / 7.21 | 2 / 152.0 / 4.29 | 4/4 |
| 8,192 | 8 | 9 / 740.0 / 6.39 | 6 / 488.0 / 4.91 | 4/4 |
| 8,192 | 64 | 9 / 740.0 / 7.10 | 9 / 740.0 / 6.78 | 2/4 |

## How the fixture works

The [client](../../../xtask/src/perf/asset_catalog/publication.rs) generates
deterministic files in a private scratch directory. One history uses 128
files of 64 KiB each. The other uses 4,096 files of 4 KiB each. All start
with distinct contents. Each file represents one ordered binding. Both
sources remain local throughout the test.

1. Publish the original files and then publish them unchanged.
2. Replace one file. Replace the rest of that first group in a separate
   publication. Each group contains every sixteenth file starting at a
   different offset. This spreads edits across packs and binding pages.
3. Replace the other 15 groups in order. Every original file has now
   changed exactly once. Restore the entire original set in one publication.
4. Replay three earlier pins after the restoration, covering the original,
   halfway and completely replaced versions.

Every publication takes two local passes. The first computes BLAKE3 digests.
The second reopens the files and rechecks their bytes before sending new
content. Newly discovered assets enter packs of at most 1 MiB and 64 members.
The fixture holds one bounded batch of new assets and verifies the complete
contents of every conditional PUT. The client uses up to four simultaneous
Ceph operations. No database transaction spans storage I/O.

The [index](../../../xtask/src/perf/asset_catalog/publication/index.rs)
uses separate immutable catalog and binding roots. Catalog pages append
up to 1,024 locations and replace a partial tail as needed. Ordered binding
pages hold 64 locations and reuse matching pages from the immediately
preceding publication. A location takes 84 bytes including asset and pack
digests, pack version, slot, byte length and member offset. Uniform member
length comes from the fixture. Full catalog pages are 84 KiB and full
binding pages are 5.25 KiB. The earlier [catalog comparison](catalog.md)
used 40-byte records without packed locations.

The JSON catalog root records each entry's first three digest bytes as
a number grouped by page. A collision can cause an extra read. It cannot
authorize reuse without the full digest. The fixture bounds roots at
256 KiB and histories at eight catalog pages. Even a single lookup reads
the root. This experiment does not establish constant lookup cost for
unbounded histories.

## Verification and scope

The benchmark uses real PostgreSQL and Ceph with an isolated single writer.
It measures the asset portion of publication. It excludes case parsing,
worker execution, network uploads from another machine, concurrent writers
and recovery of abandoned staging objects. The fixture keeps expected data
for verification. Its memory use does not estimate production requirements.

Each step verifies ordered source digests, the precise set of new assets,
pack counts and bytes, the committed version and root, and a complete
scan against independently generated expectations. Unchanged publication
must reuse both roots. Restoring old assets must leave the catalog untouched.
The full inventory is checked at three checkpoints. Lookup pairs use the same
shuffled selection with seed 20261215 plus the round number, alternating order.

The [control collector](../../../xtask/src/perf/asset_catalog/database.rs)
requires five SQL statements including transaction commands, one inserted
publication row and one head update. It rejects any execution database calls.
The separate replay and lookup probes run outside publication timing.
Calibrated gateway counters must match every request and byte, including
verification and warmups.

## Reproduce

Run from the repository root on Linux with Docker and Compose available.

```bash
cargo build --release --locked -p xtask
target/release/xtask perf asset-publication
```

Each fixture runs one discarded history and four measured histories of
20 publications each. Fixture creation, source edits, setup and teardown
are outside the timers. The command prints the report digest and path
under `target/perf/runs` after cleanup.

## Evidence

Base revision `d64ef8cd729c9272061b882febb43074ac984f3e` plus the benchmark.
The BLAKE3 digest of `asset_catalog/publication.rs`,
`asset_catalog/publication/index.rs`, `asset_catalog/database.rs`,
`asset_catalog.rs`, `storage.rs`, `case_storage/ceph.rs` and `service.rs`
under `xtask/src/perf` in that order is
`6e2ca70120ed49ccf50a7efd3be656b4cc04317aa12bf3fe6f1d0dc8d1367e48`.
The optimized `asset-publication.json` report has BLAKE3 digest
`25e62fc64bc3350cf072be3355ea3aacdc27d0e3459beb585e123d7cdb753022`.
