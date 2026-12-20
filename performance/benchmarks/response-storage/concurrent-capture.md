# Worker capture and replay

[Response storage benchmarks](README.md) · Recorded 2026-12-13 and 2026-12-14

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

Run the [media scenario](../../../vigilo/tests/multi_database_e2e/media.rs)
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
exclude retries, run inputs and test reads. The [storage comparison](storage-layouts.md)
measures gateway traffic directly.

## Concurrent capture and archive replay

Run `bash scripts/testing/distributed-e2e.sh media-soak` on Linux with
Docker and Compose. The [workload](../../../vigilo/tests/multi_database_e2e/media_soak.rs)
uses the same fixtures and 5 MiB ceiling as the five-case check above.
It prepares the bodies once so PNG generation stays outside the timer.

Each format runs through two chunks of 100 and 20 cases. One resident
debug worker can process both chunks concurrently. The HTTP fixture
pairs the first two requests before responding, then serves requests
as they arrive. The test requires all 120 case ordinals exactly once,
a correct original digest and passing Wasm score on the first attempt,
a passing run gate and no outstanding upload reservations.

After capture, the operator copies the completed run to another prefix
in the same Ceph bucket. Before switching the active location, a restore
drill reads every pinned version using only the destination. A fresh
verification pass then checks the active inventory. A second run uses
the archive's version receipts to read each member by byte range, checks
the range, bytes and digest, then returns it over HTTP to another worker.
That worker scores the bytes again and publishes its own retained objects.
This exercises replay through the test agent. It doesn't measure cold-tier
retrieval or grant end users direct access to stored responses.

### Destination-only restore drill

Each newly copied object costs one source GET, one conditional PUT, one
verification GET and one destination-only GET before activation. The
independent check after activation adds one more GET. One local qualification
run verified all 360 archived responses and scored all 360 replays on their
first attempt. Timings below are single observations, including the drill
in the copy time.

| Body | Objects | Bytes | Copy and drill (ms) | Independent check (ms) |
| --- | ---: | ---: | ---: | ---: |
| Binary | 13 | 52,512 | 1,456 | 287 |
| PNG | 131 | 518,684,048 | 12,873 | 2,471 |
| MP4 | 131 | 503,621,768 | 13,571 | 2,183 |

### Baseline without a pre-activation drill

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
