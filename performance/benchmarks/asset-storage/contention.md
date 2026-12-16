# Concurrent asset publication and recovery

[Asset storage benchmarks](README.md) · Recorded 2026-12-15

**Retry against the winning catalog and keep each upload's objects separate.**
When two writers started from the same version, both changes were published
in a median of 101 ms, compared with 74 ms when submitted in order.
The second publication reused half of its replacements on retry. All 48
versions across 16 measured trials remained readable after cleanup.

## Cost of publishing two changes

Each row shows four local trials. Times and write-ahead log (WAL) bytes
are medians. Cleanup is included in total time. Request counts, statements
and row changes were identical across the four trials in each scenario.
The statement count includes the forced deadline change in both failure
scenarios. No execution SQL ran.

| Scenario | Total ms | Cleanup ms | PUTs | GETs | DELETEs | Control SQL | Inserts / updates | SQL WAL bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Sequential | 74.40 | 0.00 | 10 | 16 | 0 | 4 | 4 / 4 | 3,295 |
| Same version | 101.32 | 19.76 | 15 | 24 | 5 | 8 | 5 / 7 | 4,413 |
| Partial upload | 100.94 | 9.85 | 11 | 19 | 5 | 8 | 5 / 7 | 4,359 |
| Expired lease | 145.26 | 21.77 | 15 | 24 | 6 | 10 | 5 / 8 | 4,409 |

Both writers won twice. In each race, one complete candidate was discarded,
adding five PUTs and five DELETEs. Cleanup took about 20 ms. These measurements
include synchronous cleanup and one retry. They do not predict how often
writers will collide.

Each SQL count covers both changes and includes reservations, publication
decisions and any recovery. The [publication history benchmark](publication.md)
uses separate SQL statements and explicit transaction commands. Its statement
counts have a different scope.

## What the writers do

The [fixture](../../../xtask/src/perf/asset_catalog/publication/contention.rs)
starts with 128 distinct 4 KiB assets in two packs. Each writer retains the
first 64 and replaces the other 64. The two writers share 32 replacements.
Both publication orders produce three readable versions and 224 distinct
assets in the final catalog. Each version keeps its own ordered bindings.

- **Sequential.** The second writer reads the first writer's committed
  catalog. Together they upload 384 KiB of asset bytes.
- **Same version.** Both sessions finish staging against the same head
  before either attempts to publish. One advances the head. The other
  cleans up its rejected generation, reloads the catalog and uploads only
  its 32 remaining assets. Together they upload 640 KiB.
- **Partial upload.** Stop after the first writer verifies its pack and
  before writing metadata. Expire the lease, clean up the five reserved
  keys, then retry with a fresh generation and publish the second change.
  Four of the five reserved objects were never written.
- **Expired lease.** Expire a fully staged writer and attempt to publish.
  Require rejection. Stop cleanup after one deletion, then restart from
  the complete inventory. The repeated deletion must be safe. Finish both
  publications as in the partial upload trial.

The [control database](../../../xtask/src/perf/asset_catalog/publication/contention/ledger.rs)
records the request digest and exact keys before any PUT. One SQL statement
reserves a generation and reads the head. Another locks the head, checks
the deadline and commits the publication, catalog and upload state together
or records a conflict. Each candidate writes to its own generation.
No SQL transaction stays open during object I/O.

## Verification and scope

Each trial reopens all three publications, verifies every ordered digest
and pack, checks the retained catalog and compares the exact remaining
object keys with the expected set. An unrelated object under the upload
prefix must survive. Listing is only used for this bounded audit.
Cleanup uses the durable inventory. Independent gateway counters cover
warmups, writes, verification reads, deletes and replay.

Additional probes reject cleanup of live, committed or foreign uploads,
changed retries, duplicate publication and stale completion after replacement.
A receipt lookup recovers the published version by request digest and
generation. The fixture moves deadlines in PostgreSQL to exercise expiry
without relying on sleep durations.

These trials use two local sessions, one dataset, one cleaner and a fixed
inventory. All outstanding writes finish before cleanup. The results do
not establish safety for a PUT that finishes after cleanup, competing
cleaners, an actual process crash or a network partition. The fixture
simulates interruption between operations. It excludes source preparation,
worker execution and retry backoff.

## Reproduce

Run from the repository root on Linux with Docker and Compose available.

```bash
cargo build --release --locked -p xtask
target/release/xtask perf asset-contention
```

Each scenario runs once as a correctness warmup and four times for
measurement. The order rotates each round. PostgreSQL statement and lock
timeouts are 30 and 5 seconds. The writers wait up to 30 seconds for
each other outside transactions. The command prints the report digest
and local path after teardown.

## Evidence

Base revision `094d271248e81d0a274b0c81f90708f43980dffd` plus this benchmark.
The BLAKE3 digest of the benchmark sources in the order passed to
`asset_campaign`, including its three shared sources, is
`5033102d571fdb64b742795a1e5cffcee2360ee328c62398d9048c14b63e697c`.
The optimized `asset-contention.json` report has BLAKE3 digest
`30fa2039b55bd280ea9f135e632695738827b01cf9f907f190ab94a193fb8386`.
