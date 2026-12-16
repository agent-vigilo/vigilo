# Asset catalog discovery and publication

[Asset storage benchmarks](README.md) · Recorded 2026-12-15

**Use the blob-backed catalog to bound control database writes.** With
4,096 fresh entries the indexed PostgreSQL registry finished 9.22 ms
sooner than the larger Ceph pages. It also changed 4,098 rows and generated
990,900 bytes of statement WAL. Both Ceph variants changed two rows and
generated 408 bytes of statement WAL.

## Choosing a page size

For a full 4,096-entry lookup, 1,024 records per page reduced catalog GETs
from 65 to five. The larger pages beat PostgreSQL in all four unchanged
pairs and three of four edits. The edit timings overlap. PostgreSQL won
every fresh and subset pair and had the lowest medians for small catalogs.

Larger pages increase the cost of replacing a partially filled tail. Adding
one entry to a 64-entry catalog wrote 2,640 bytes with the larger page
and 120 bytes with the smaller page. The 1,024-entry result applies to
compact digest records. Path and case binding indexes have different
record sizes and access patterns.

A subset of 64 entries still fetched 164,080 bytes with the larger pages.
A dataset retaining many generations could grow far beyond its active asset
count. Limit catalog reads by routing digest lookups to relevant pages
before relying on these timings for larger histories.

## Reading the results

The tables summarize 84 measured publications. Times are medians and full
ranges across four trials. SQL counts include transaction commands. Rows
written include one publication insert and one head update, plus one insert
per new registry entry for PostgreSQL. No trial deleted rows or issued
execution database statements. WAL is the median control statement WAL in
bytes, rounded to the nearest byte. GET and PUT totals count only catalog
objects. Request bytes exclude protocol overhead.

The 21 warmup probes observed three granted relation locks in
`RowExclusiveLock` mode before commit, rising to four when the PostgreSQL
registry also received inserts. These counts do not measure lock waits.

## 4,096 initial entries

| Publication | Catalog | Median ms | Range ms | SQL | Rows written | WAL bytes | GET / PUT | Read / written bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Fresh | PostgreSQL | 22.38 | 17.36–24.12 | 37 | 4,098 | 990,900 | 0 / 0 | 0 / 0 |
| Fresh | Ceph 64 | 353.39 | 288.36–445.03 | 5 | 2 | 408 | 65 / 65 | 166,400 / 166,400 |
| Fresh | Ceph 1,024 | 31.60 | 25.24–33.88 | 5 | 2 | 408 | 5 / 5 | 164,000 / 164,000 |
| Unchanged | PostgreSQL | 17.87 | 13.46–35.53 | 21 | 2 | 232 | 0 / 0 | 0 / 0 |
| Unchanged | Ceph 64 | 59.43 | 53.34–100.71 | 5 | 2 | 272 | 65 / 0 | 166,400 / 0 |
| Unchanged | Ceph 1,024 | 8.40 | 8.13–9.60 | 5 | 2 | 272 | 5 / 0 | 164,000 / 0 |
| Edit | PostgreSQL | 21.64 | 15.78–32.28 | 22 | 3 | 436 | 0 / 0 | 0 / 0 |
| Edit | Ceph 64 | 130.15 | 96.85–150.23 | 5 | 2 | 313 | 67 / 2 | 169,040 / 2,640 |
| Edit | Ceph 1,024 | 17.53 | 14.16–20.35 | 5 | 2 | 313 | 7 / 2 | 164,240 / 240 |
| Subset | PostgreSQL | 2.92 | 2.65–4.16 | 6 | 2 | 232 | 0 / 0 | 0 / 0 |
| Subset | Ceph 64 | 73.27 | 49.82–83.15 | 5 | 2 | 272 | 66 / 0 | 166,480 / 0 |
| Subset | Ceph 1,024 | 8.74 | 6.97–11.40 | 5 | 2 | 272 | 6 / 0 | 164,080 / 0 |

## 64 initial entries

| Publication | Catalog | Median ms | Range ms | SQL | Rows written | WAL bytes | GET / PUT | Read / written bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Fresh | PostgreSQL | 3.06 | 2.26–3.56 | 7 | 66 | 13,378 | 0 / 0 | 0 / 0 |
| Fresh | Ceph 64 | 12.19 | 11.35–13.87 | 5 | 2 | 408 | 2 / 2 | 2,600 / 2,600 |
| Fresh | Ceph 1,024 | 11.81 | 10.72–14.58 | 5 | 2 | 408 | 2 / 2 | 2,600 / 2,600 |
| Unchanged | PostgreSQL | 1.98 | 1.66–2.26 | 6 | 2 | 232 | 0 / 0 | 0 / 0 |
| Unchanged | Ceph 64 | 4.30 | 3.22–5.15 | 5 | 2 | 272 | 2 / 0 | 2,600 / 0 |
| Unchanged | Ceph 1,024 | 4.10 | 3.67–5.26 | 5 | 2 | 272 | 2 / 0 | 2,600 / 0 |
| Edit | PostgreSQL | 2.41 | 1.80–2.57 | 7 | 3 | 436 | 0 / 0 | 0 / 0 |
| Edit | Ceph 64 | 14.41 | 13.95–14.80 | 5 | 2 | 313 | 4 / 2 | 2,720 / 120 |
| Edit | Ceph 1,024 | 13.91 | 11.80–15.43 | 5 | 2 | 312 | 4 / 2 | 5,240 / 2,640 |

## What the comparison measures

Each trial starts with the same ordered, distinct digest and length pairs.
One synthetic dataset owns the inventory. A 40-byte record contains a
BLAKE3 digest and a little-endian 64-bit length. A fixture object key
can be derived from the scope and digest. All layouts publish the same
ordered membership fingerprint. The experiment begins at the head lookup
and ends after committing the publication. It excludes source hashing,
asset payload transfers, binding manifests, retries and worker execution.

- **PostgreSQL** reads batches of up to 256 entries using an indexed
  scope and record key. New entries use batched inserts in the publication
  transaction. An unchanged asset needs no ownership write.
- **Ceph** stores a root and immutable pages of 64 or 1,024 records.
  The control database stores the root reference. The client reads the
  full catalog serially, checks lengths and digests, appends new entries
  and rewrites only the affected tail and root. Each PUT uses conditional
  creation followed by a verification GET. The two page sizes correspond
  to 2.5 KiB and 40 KiB of records when full.

Both layouts read the current head, start a transaction, advance the head
only if its version still matches, insert a publication and commit. These
five statements include the transaction commands. No transaction spans
object I/O. The experiment forces a new publication even for unchanged
assets to isolate catalog reuse from a whole-publication shortcut.

Each history publishes all entries, repeats the same set and then replaces
the first entry with a new one. The old asset remains discoverable. The
larger history ends with a publication selecting the original 64 entries
from 4,097 retained records. The experiment bounds the full catalog in
memory at that size. Larger histories need a separate lookup strategy
and measurements.

## Measurement and verification

The [campaign](../../../xtask/src/perf/asset_catalog.rs) uses disposable
PostgreSQL and Ceph services. It runs a discarded warmup history for each
layout and size before four measured rounds with rotating layout order.
The [database collector](../../../xtask/src/perf/asset_catalog/database.rs)
uses a separate observer database and checks for statement resets and
evictions. It records the following measurements.

- Control and execution statement counts come from `pg_stat_statements`.
  A separate idle execution database checks for unexpected SQL. The
  workload targets only control. No distributed run is created.
- Insertions, updates and deletions are deltas from `pg_stat_user_tables`
  after forcing a statistics flush outside the timed interval.
- Statement WAL comes from `pg_stat_statements.wal_bytes`. The raw report
  also records the cluster WAL insertion position delta, which includes
  commit records and can include background work.
- The warmup samples granted `RowExclusiveLock` relation locks immediately
  before commit via `pg_locks`. These include index locks. The snapshot
  measures neither individual row locks nor contention between publishers.
- Request counts cover catalog discovery and write verification. Independent
  inventory reads and warmups also count toward the reconciliation with
  calibrated gateway request and byte counters. They are excluded from
  the measured trial totals.

The oracle checks each hit set, complete retained inventory, committed root,
ordered membership, SQL calls, row changes and request counts. The warmup
also rejects a stale head update and checks that a second scope cannot
supply a registry match. Only a complete campaign that passes verification
and service teardown produces a report.

## Reproduce

Run from the repository root on Linux with Docker and Compose available.

```bash
cargo build --release --locked -p xtask
target/release/xtask perf asset-catalog
```

The command prints the report digest and path under `target/perf/runs`.
Round zero contains the lock probes. Exclude it from all timing summaries.

## Evidence

Base revision `484eda4a5ebb388aba26c7d27d5d6115e623866b` plus the benchmark.
The BLAKE3 digest of `asset_catalog.rs`, `asset_catalog/database.rs`,
`storage.rs`, `case_storage/ceph.rs` and `service.rs` under `xtask/src/perf`
in that order is
`8afeafd0a441fb4ce2413dceec7b017ccd8615f4fe54ff8b301431b6dfa5489f`.
The optimized report `asset-catalog.json` has BLAKE3 digest
`29649114cd49ec5fb63288dcbd341d54817e7ef59eb344ff8175521786e9f02c`.
