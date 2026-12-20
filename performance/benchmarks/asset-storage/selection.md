# Selecting and reusing evaluator cases

[Asset storage benchmarks](README.md) · [Full imports](distribution.md)

**Use independent collection volumes with ordinary tar for media.** Include
authenticated member offsets so a client with verified local files can
request only the missing bytes. Keep whole-file downloads available.
A custom indexed format saved less than 0.2 MiB on a 125 MiB shared
suite and gave the same 2 MiB download for a 1% edit.

Group files that have the same consumers when sharing is substantial.
This cut the full download by 37.5% and cost one extra request. A single
collection gained no byte savings. For repetitive text, the full import
measurements favor independently compressed volumes.

## Selecting collections

Each cell shows MiB transferred, GET count and elapsed milliseconds.
Half the assets in each collection are shared in this comparison.

| Layout and access | One | Two | All four |
| --- | ---: | ---: | ---: |
| Separate gzip tar | 50.05 / 1 / 204 | 100.11 / 2 / 460 | 200.22 / 4 / 857 |
| Separate plain tar | 50.07 / 1 / 80 | 100.14 / 2 / 148 | 200.28 / 4 / 332 |
| Shared tar, whole | 50.07 / 2 / 75 | 75.12 / 3 / 120 | 125.21 / 5 / 211 |
| Shared tar, ranges | 50.07 / 2 / 75 | 75.11 / 3 / 104 | 125.20 / 5 / 178 |
| Indexed, whole | 50.02 / 2 / 75 | 75.04 / 3 / 115 | 125.08 / 5 / 202 |
| Indexed, ranges | 50.02 / 2 / 64 | 75.04 / 3 / 101 | 125.08 / 5 / 177 |

With disjoint assets, grouped tar needed one GET per selected collection.
Whole downloads took 80, 166 and 320 ms for 50.07, 100.14 and 200.28 MiB.
A collection never needed a different collection's private files.
A separate test rejects conflicting bytes at one path within an origin
and accepts the same path in independent origins.

## Updating a cached selection

The second release edits one private asset in each collection. The third
inserts one case and a new asset at the start of the last collection.
This changes its JSONL page and shifts the following media offsets.
The receiver checks cached content by digest, independent of position.

| Shared fixture | Four edits, MiB / ms | Insert, MiB / ms | Repair one corrupt file, MiB / ms |
| --- | ---: | ---: | ---: |
| Separate gzip tar | 200.22 / 805 | 50.56 / 242 | 50.05 / 258 |
| Separate plain tar | 200.28 / 269 | 50.57 / 109 | 50.07 / 108 |
| Shared tar, whole | 100.18 / 195 | 25.55 / 85 | 25.05 / 95 |
| Shared tar, ranges | 2.00 / 62 | 0.52 / 60 | 0.50 / 52 |
| Indexed, whole | 100.08 / 171 | 25.52 / 84 | 25.02 / 81 |
| Indexed, ranges | 2.00 / 67 | 0.52 / 53 | 0.50 / 56 |

Every layout used four GETs for the edit and one each for insertion
and repair. With disjoint files, tar ranges reduced the edit from
200.28 MiB to 2 MiB and from 311 to 89 ms. The cache still read
198.08 MiB locally, spending 75 ms verifying retained content.

**Publisher cost stays separate.** Each release uploads and verifies all
volumes and its inventory. The shared tar baseline took 133 ms to package
and sign, 886 ms to upload and 115 ms to verify. Its inventory was 70,090
bytes, compared with 70,081 for indexed files. The same tar layout with
disjoint assets used 91,003 bytes of inventory, about 10 KiB more than
separate tar without offsets.

| Shared tar release | Payload uploaded (MiB) | Volumes with new digests (MiB) | Cached range download (MiB) |
| --- | ---: | ---: | ---: |
| Initial | 125.21 | 125.21 | 125.20 |
| Four edits | 125.21 | 100.18 | 2.00 |
| Insert | 125.71 | 25.55 | 0.52 |

The size of changed volumes estimates the upload cost for an origin
that can reuse identical volumes. The experiment actually uploaded all
files. Payload figures exclude the small inventory and signature.

## Interruption and offline recovery

- The receiver cancels the second transfer after accepting up to 1 KiB
  of its body. It discards the partial file and refuses offline use.
  For shared tar with ranges, resume rechecked 25.02 MiB locally and
  fetched 100.16 MiB in four requests, taking 161 ms. The completed
  first volume needed zero repeat requests. The fault injection covers client cancellation. Network timeouts
  and process crashes remain unmeasured.
- Unchanged replay fetched zero bytes. Reopening the complete shared tar
  selection with ranges checked 125.08 MiB locally in 51 ms. Offline
  verification took 47 ms. The original selection remained available
  offline after both updates.
- Replacing a cached 512 KiB asset with equal-length invalid bytes caused
  offline verification to fail in 48 ms. Online repair rechecked the cache
  and replaced the damaged member. The table above includes this verification.

## Dataset publication and later reads

The production CLI imported the complete shared-tar reconstruction for
each fixture. The benchmark counts dataset I/O separately from companion
transfers. CLI time excludes reconstructing the local source tree and
the independent audit of committed cases, bindings and storage objects.

| Assets | Import | Seconds | SQL calls | PUT / GET | MiB written / read |
| --- | --- | ---: | ---: | ---: | ---: |
| Disjoint | Fresh | 7.49 | 193 | 410 / 413 | 200.48 / 200.67 |
| Disjoint | Unchanged | 0.35 | 3 | 0 / 0 | 0 / 0 |
| Disjoint | Four edits | 2.05 | 122 | 14 / 414 | 2.49 / 200.96 |
| Shared | Fresh | 4.75 | 157 | 260 / 263 | 125.38 / 125.57 |
| Shared | Unchanged | 0.35 | 3 | 0 / 0 | 0 / 0 |
| Shared | Four edits | 1.60 | 122 | 14 / 264 | 2.38 / 125.75 |

**Retained asset verification dominates incremental I/O.** Both edits
added just four new assets. Faster distribution leaves the dataset's
full verification read in place. For the shared edit, adding the CLI
time to the range download gives about 1.66 seconds for either format.

After each import, eight reads from already resolved dataset locations
returned and verified 4 MiB in 18–20 ms. They used no companion files.
This isolates the data transfer a worker needs after catalog lookup.

## What the benchmark measures

Each of four collections contains 100 JSONL cases with one 512 KiB
incompressible asset per case. One fixture has 400 distinct assets. In
the other, the last 50 assets in each collection have identical bytes
across collections. All 400 paths remain distinct. A selection requests
the fourth collection, the second and fourth, or all four.

- **Separate tar** keeps each collection self-contained. Gzip compresses
  each such archive independently.
- **Shared tar** groups assets by the exact set of collections that need
  them. This fixture has four private volumes and at most one shared
  volume. The signed inventory records byte offsets in ordinary tar.
- **Indexed** uses the same grouping and concatenates member bytes
  without tar headers. Both grouped layouts support whole downloads and
  coalesced ranges. Adjacent missing members share one request.

The receiver starts with a verified inventory. A disposable signing key
authenticates it directly in this experiment. A scorer-only selection
reads no payload. [Full imports](distribution.md) measure descriptor
discovery separately. Cold reads include network transfer, disk staging,
verification and populating a local cache keyed by content digest.
A whole download checks the complete object and its members. A range
checks the pinned version, exact response bounds and each member digest.
Both modes use the same local Ceph service with automatic retries disabled.

The benchmark warms up each format with 4 KiB assets and checks the
result before measuring. It repeats the matrix in reverse order, checks
that each inventory is reproducible and reports arithmetic means. The
filesystem cache stays warm. Two rounds can reveal large differences but
give little confidence in close latency rankings. Timings exclude service
startup, fixture generation, independent audits and teardown.

The signed companions, cache and receiver are benchmark prototypes.
The CLI, PostgreSQL and Ceph operations are real. No release host,
registry, public download or running worker participates. The fixture
holds a bounded inventory in memory and streams one volume to disk at
a time. More complex sharing patterns can produce many small groups.
A production design needs a group budget and a limit on total release
files before extending these results to large catalogs.

## Reproduce

Use Linux, Docker Compose and space for the disposable services, including
the sparse 96 GiB Ceph volume. Run from the repository root.

```sh
cargo build --locked --release -p vigilo --bin vigilo
cargo build --locked --release -p xtask
target/release/xtask perf asset-scale --profile selection --bin target/release/vigilo
```

The command prints the digest and location of
`evaluator-distribution-selection.json` under `target/perf/runs`.

## Evidence

Base revision `d3bf857968e5215cfb03dae8cbdc3874d6b403b0` with the benchmark changes.

| Artifact | BLAKE3 |
| --- | --- |
| Vigilo binary | `06cc36649d032470238c887294cfae1d823c4868d5479797f6e0aadf3b386d84` |
| Benchmark sources | `1e6f14f26ae20dac68efcfc1600c63832f8d410b1e0d096fa08a5fb0ada2dd75` |
| Selection JSON | `aa3a2abcae83e8dfe11ccce0589d7ba326429f2619d194ee802675345a3a0edc` |
