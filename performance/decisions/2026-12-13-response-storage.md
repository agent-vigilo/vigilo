# Response storage comparison · 2026-12-13

**Decision.** Store retained response bodies in immutable objects. Pack
small responses together within one ownership boundary. Give each body
above the packing limit its own object. Keep the authorized lookup index,
offsets, lengths and BLAKE3 digests in PostgreSQL. Use
[adaptive retrieval](2026-12-13-response-ranges.md#read-policy).

PostgreSQL gave the fastest access to small responses.
Packing reduced object requests enough to approach the hybrid layout for
64 KiB and mixed batches. Keeping each response in its own object was the
slowest way to write all five batches containing small responses.

## Trade-offs

- **Immutable retention.** Each pack moves and archives as a unit. Keep
  responses together only within one tenant, run, shard, storage binding
  and access policy. Track the exact objects in each migration unit.
- **Database footprint.** For 100 responses of 64 KiB, the PostgreSQL
  relation used 6,768 KiB in the hybrid layout and 64 KiB in each object
  layout. The latter also stored 6,400 KiB in Ceph. Packing changes where
  bytes live and how many requests retrieve them.
- **Read patterns.** The first 64 KiB response in Pack 100 required a
  4 MiB GET. Pack 10 fetched 640 KiB. The hybrid layout retrieved only the
  selected row. The [range comparison](2026-12-13-response-ranges.md)
  measures how much of a pack a reader can skip.
- **Analytics.** Metadata queries needed no object reads in any layout.
  Full scans reflect the cost of retrieving bodies for content analysis.
  These measurements do not predict analytics over millions of rows.

## Local results

Medians of eight rounds with `tcp_nodelay=1` on the shared Ceph gateway,
in milliseconds.
Writes cover one complete batch, including verification. Each object costs
one PUT and one verification GET. The first four workloads have 100 responses
of the stated size. The final two are described below.

| Batch | Layout | Objects | Write | One read | Scan | Metadata | One read from Ceph (KiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | Hybrid | 0 | 2.55 | 0.25 | 0.62 | 0.34 | 0 |
| 1 KiB | Individual | 100 | 173.53 | 2.45 | 32.53 | 0.38 | 1 |
| 1 KiB | Pack 10 | 10 | 24.56 | 2.23 | 4.78 | 0.38 | 10 |
| 1 KiB | Pack 100 | 1 | 11.79 | 2.53 | 2.84 | 0.39 | 100 |
| 4 KiB | Hybrid | 0 | 6.56 | 0.27 | 2.26 | 0.37 | 0 |
| 4 KiB | Individual | 100 | 162.35 | 2.43 | 34.12 | 0.34 | 4 |
| 4 KiB | Pack 10 | 10 | 22.00 | 2.24 | 5.37 | 0.38 | 40 |
| 4 KiB | Pack 100 | 1 | 15.29 | 2.89 | 3.32 | 0.31 | 400 |
| 16 KiB | Hybrid | 0 | 16.22 | 0.36 | 4.62 | 0.41 | 0 |
| 16 KiB | Individual | 100 | 156.20 | 2.76 | 37.75 | 0.47 | 16 |
| 16 KiB | Pack 10 | 10 | 31.10 | 2.65 | 6.68 | 0.37 | 160 |
| 16 KiB | Pack 100 | 1 | 29.12 | 4.47 | 5.95 | 0.31 | 1,600 |
| 64 KiB | Hybrid | 0 | 67.25 | 0.67 | 15.15 | 0.50 | 0 |
| 64 KiB | Individual | 100 | 250.03 | 2.88 | 39.63 | 0.40 | 64 |
| 64 KiB | Pack 10 | 10 | 58.66 | 3.64 | 12.49 | 0.37 | 640 |
| 64 KiB | Pack 100 | 2 | 63.68 | 9.34 | 13.51 | 0.36 | 4,096 |
| Mixed | Hybrid | 2 | 104.48 | 0.28 | 25.61 | 0.40 | 0 |
| Mixed | Individual | 100 | 303.00 | 2.95 | 64.40 | 0.43 | 1 |
| Mixed | Pack 10 | 12 | 122.08 | 2.68 | 30.70 | 0.38 | 10 |
| Mixed | Pack 100 | 4 | 104.98 | 2.85 | 27.53 | 0.46 | 49 |
| Large | Hybrid | 4 | 182.03 | 15.93 | 47.02 | 0.50 | 5,120 |
| Large | Individual | 4 | 182.32 | 18.65 | 54.78 | 0.54 | 5,120 |
| Large | Pack 10 | 4 | 174.65 | 16.44 | 48.00 | 0.50 | 5,120 |
| Large | Pack 100 | 4 | 153.89 | 16.84 | 51.68 | 0.55 | 5,120 |

### Effect of the gateway change

For 100 separate 1 KiB objects, the median verified write fell from
1,198.93 to 173.53 ms. One read fell from 43.05 to 2.45 ms. The
[transport experiment](2026-12-13-response-ranges.md#small-response-latency)
isolates the delay on short GETs. Each object write requires one such
verification read. Packing these bodies into one object still cut the
tuned write time from 173.53 to 11.79 ms.

The expanded and tuned runs had identical request counts and payload
totals. Timing varied even in the large control, where every layout
stores the same four objects. Treat small differences between packed
and hybrid writes at 64 KiB and in the mixed workload as inconclusive.

## How to read the comparison

Each sample represents one completed settlement batch from one run. All
layouts write one row per response with its ordinal, length and BLAKE3 digest.
They differ in where they keep the response bytes.

| Layout | Location of each body |
| --- | --- |
| Hybrid | PostgreSQL through 4 MiB, otherwise a separate Ceph object |
| Individual | One Ceph object per response |
| Pack 10 | Up to 10 consecutive responses per Ceph object |
| Pack 100 | Up to 100 consecutive responses per Ceph object |

Both packing layouts start a new object before exceeding 4 MiB. A larger
response occupies an object by itself. Packs contain concatenated bytes.
PostgreSQL holds the key and offset for each member. A verified read fetches
the entire object, as the current storage adapter does. The paired range
experiment measures single reads with per-member verification.

The fixture generates deterministic printable bytes for small bodies and
binary bytes for large ones. They represent storage sizes, independent of
file format. The mixed batch has 98 responses of 1 KiB, a 5 MiB response at
position 50 and an 8 MiB response at position 100. The large control uses
5, 8, 5 and 8 MiB. All four layouts place those four bodies identically.
Differences in that control show timing noise.

## Measurement boundary

Run [the benchmark](../README.md#response-storage) with the optimized
binary. Each campaign creates isolated PostgreSQL and Ceph services.
One warm-up batch per layout and workload must pass before the eight timed
rounds. Each layout occupies each position twice. Samples have fresh keys
and a truncated table. Layouts share the same database connection and
object client. Server and OS caches can stay warm.

- **Write** includes building locations and packs, conditional PUTs with a
  complete verification GET per object, and one committed PostgreSQL array
  insert. Up to four transfers run concurrently.
- **One read** retrieves the first response by primary key. It is a small
  response in the mixed workload.
- **Scan** reads all rows and retrieves each referenced object once.
  Object reads include thread startup and BLAKE3 checks. Both read paths
  check membership, offsets, digests and exact bytes against the source.
- **Metadata** computes count, total bytes and maximum size in PostgreSQL.
  It never opens a blob. Relation size includes indexes and TOAST. Object
  bytes exclude provider metadata and replication.

This isolates storage costs. The fixture holds a bounded batch in memory
and uses the performance client's signed requests. It excludes capture,
temporary-file staging, mapping, Wasm, lease checks, production schema
constraints, retry recovery and retention cleanup. No result establishes
a safe streaming limit or an end-to-end worker throughput target.

## Evidence

All three optimized campaigns reconciled all PUTs, GETs and bytes, including the
warm-ups. Calibration found that this gateway reports one byte less per
complete GET. All campaigns removed their owned resources before publishing.
The initial campaign omitted the 4 KiB and 16 KiB batches.

| Campaign | Timed batches | PUTs | GETs | Report BLAKE3 |
| --- | ---: | ---: | ---: | --- |
| Initial | 128 | 3,213 | 6,543 | `f90a4e4c4bdd4e44a21fe98a68e6b107b8c8e934c494da5dec3df9aa43013bc7` |
| Expanded | 192 | 5,211 | 10,593 | `74b3be0fd8a993d324a1a1d78f765ef875f2ffd39df8fdbb2ef7affd1c803e30` |
| TCP_NODELAY | 192 | 5,211 | 10,593 | `6bbb951bd7f5984e823017990b8a083559387de5d46c408616a38b1aa6d7e9eb` |

The tuned run uses the [range benchmark source](2026-12-13-response-ranges.md#evidence)
with BLAKE3 `05eeab76d54934c6119bafc7c93e6fcc0b828d00d208141535b8200e9b2c86b8`.

Base revision `b0e8720851bdeb3c091e8d81a85990aaa5ca412d` plus the benchmark.
The expanded source BLAKE3 is
`e8a4241cfab24cd2b2468e734a2874971553719ffc9819084d9d94274ba16f96`
over `response_storage.rs`, `storage.rs`, `case_storage/ceph.rs` and
`service.rs` under `xtask/src/perf`, in that order.

## Worker capture and verification

Five concurrent cases shared a single object for the four-byte binary
fixture. Each PNG and MP4 received its own object. Across three runs the
highest observed worker memory use rose by about 2.2 MiB over the small
fixture. Temporary file use reached 28 MiB. Size the worker volume for
both capture files and upload staging.

| Body | Bytes each | Objects | Expected PUT + verification GET | Median batch time | Cases/s | Peak RSS (MiB) | Peak temporary bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Binary | 4 | 1 | 1 + 1 | 6.769 s | 0.74 | 131.0 | 20 |
| PNG | 4,321,948 | 5 | 5 + 5 | 9.861 s | 0.51 | 133.3 | 10,686,917 |
| MP4 | 4,196,429 | 5 | 5 + 5 | 6.353 s | 0.79 | 133.0 | 29,375,003 |

Run the [media scenario](../../vigilo/tests/multi_database_e2e/media.rs)
once for correctness, then repeat it three times.

```bash
bash scripts/testing/distributed-e2e.sh --exact media::raw_media_scores_and_retains_verified_objects
```

Each sample uses five cases in one chunk, a 5 MiB media ceiling, a debug
worker and a release Wasm evaluator. The HTTP fixture generates each PNG
on demand. The one-second MP4 uses a free space box to exercise byte
transfer without expensive video generation. The evaluator checks the
original bytes through bounded reads. The test requires passing scores,
exact object counts and an independent read of every retained response.

Batch time covers coordinator and worker commands through terminal status.
It includes process startup and idle worker passes. The three times in
milliseconds were 6514, 6769, 7330 for binary, 9861, 7929, 10818 for PNG
and 8683, 6270, 6353 for MP4. The rate divides five by median batch time.
The mock agent serves one request at a time. Fixture generation, concurrent
machine activity and process startup limit comparisons between formats.

The Linux observer sampled the worker's resident high-water mark and the
logical sizes of open temporary files about every 10 ms, counting each
inode once. Brief peaks may fall between samples. Request counts describe
the successful storage path derived from verified object counts. They
exclude retries, run inputs and test reads. The storage-only comparison
above measures gateway traffic directly.

## Concurrent capture and archive replay

Run `bash scripts/testing/distributed-e2e.sh media-soak` on Linux with
Docker and Compose. The [workload](../../vigilo/tests/multi_database_e2e/media_soak.rs)
uses the same fixtures and 5 MiB ceiling as the five-case check above.
It prepares the bodies once so PNG generation stays outside the timer.

Each format runs through two chunks of 100 and 20 cases. One resident
debug worker can process both chunks concurrently. The HTTP fixture
pairs the first two requests before responding, then serves requests
as they arrive. The test requires all 120 case ordinals exactly once,
a correct original digest and passing Wasm score on the first attempt,
a passing run gate and no outstanding upload reservations.

After capture, the operator copies the completed run to another prefix
in the same Ceph bucket. A fresh verification pass checks the inventory.
A second run reads each archived member by its exact byte range, checks
the range, bytes and digest, then returns it over HTTP to another worker.
That worker scores the bytes again and publishes its own retained objects.
This exercises replay through the test agent. It doesn't measure cold-tier
retrieval or grant end users direct access to stored responses.

### Measurements

Three independent clusters each ran the five-case check before the six
120-case batches. Times include worker startup through observed chunk
completion, with database polling about every 110 ms. They exclude run
preparation, finalization and the separate archive phases. Rates use the
median of three batch times. Memory and temporary files show the highest
observations across the three batches. Sampling open files in the worker’s
temporary directory about every 10 ms can miss brief peaks.

| Batch | Times (ms) | Cases/s | Peak RSS (MiB) | Peak temporary bytes | Gateway GETs |
| --- | --- | ---: | ---: | ---: | --- |
| Binary capture | 2441, 2196, 1939 | 54.64 | 142.5 | 6,826 | 16, 14, 14 |
| Binary replay | 3086, 2235, 2106 | 53.69 | 140.9 | 400 | 135, 135, 134 |
| PNG capture | 9040, 7869, 7402 | 15.25 | 149.4 | 34,575,584 | 134, 132, 133 |
| PNG replay | 9896, 8000, 7550 | 15.00 | 150.6 | 34,575,584 | 254, 253, 252 |
| MP4 capture | 8500, 7256, 7228 | 16.54 | 149.7 | 33,571,432 | 132, 135, 132 |
| MP4 replay | 9722, 7772, 7948 | 15.10 | 150.1 | 33,571,432 | 253, 253, 253 |

### Gateway checks

Each cluster calibrates its Ceph gateway against known 8-byte and
131,073-byte objects. Some builds report one fewer byte per GET. The
test accepts that convention only when both probes agree. It compares
request counts and bytes before and after each phase and rejects counter
resets, unexpected traffic and deletes.

Each capture or replay batch wrote two small packs or 120 individual
media objects. Each write required a full verification GET. Replay added
120 range GETs per batch. Run input GETs varied with reuse across chunks.
An input-only proxy counted them separately so the total still had to
match the gateway exactly. Across all three clusters the measured
worker and archive phases accounted for 2,277 PUTs and 5,239 GETs.

The archive includes dataset and run plan files. Copying each object
required a source GET, a conditional PUT and a verification GET. The
independent verification pass added one GET per object.

| Body | Objects | Bytes | Median copy (ms) | Median verification (ms) |
| --- | ---: | ---: | ---: | ---: |
| Binary | 13 | 50,893 | 834 | 205 |
| PNG | 131 | 518,682,459 | 7,390 | 1,842 |
| MP4 | 131 | 503,620,179 | 6,863 | 1,906 |

Keep streamed media opt-in. These observations cover a 5 MiB setting,
four simultaneous media handlers and two chunks per worker. They don't
establish capacity at the 16 MiB ceiling, over long retention periods
or on other storage and network configurations.
