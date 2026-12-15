# Response storage benchmarks

[Performance](../../README.md) · [Storage decision](../../decisions/response-storage.md)

| Question | Local result |
| --- | --- |
| [How much does packing save?](storage-layouts.md) | Packing 100 responses of 1 KiB cut write time from 173.53 ms for separate objects to 11.79 ms for one pack. PostgreSQL took 2.55 ms. |
| [When do ranges help?](range-retrieval.md) | A single 64 KiB lookup in a 4 MiB pack transferred 98.4% fewer bytes. Whole objects won all 80 full scans. |
| [What does the worker need?](concurrent-capture.md) | Five concurrent MP4 captures used up to 28 MiB of temporary space. The larger test covers 120 cases per format and archive replay. |

## Reproduce the benchmarks

Run these commands from the repository root. The local Ceph gateway uses
`tcp_nodelay`. See the [transport measurements](range-retrieval.md#small-response-latency)
before comparing results from another gateway.

### Response storage

Run each comparison separately with Docker and Compose available.

```bash
cargo build --locked --release -p xtask
target/release/xtask perf response-storage
target/release/xtask perf response-ranges
```

The [storage comparison](storage-layouts.md)
measures retention of a completed batch on a disposable PostgreSQL
database and Ceph gateway. Each trial writes response locations and digests
in one SQL statement. Width zero keeps responses up to 4 MiB in PostgreSQL.
Widths 1, 10 and 100 store every body in Ceph, with at most that many
consecutive responses per object and a 4 MiB packing limit. Larger bodies
always get their own object.

The command checks each layout before timing eight rounds in rotating order.
It measures the write including verification, a metadata aggregate, the first
response and the complete batch. Each read verifies the original response
identity and bytes. The JSON report under `target/perf/runs` includes
nanoseconds, PostgreSQL relation sizes and object traffic. Publication
requires matching gateway counters and successful topology cleanup.
Use these samples to compare storage costs. They exclude agent calls,
Wasm execution, mapping and streaming capture.

The [range retrieval comparison](range-retrieval.md)
uses the same packed layouts. It pairs full object GETs with exact byte ranges
for one response, ten randomly selected responses and a full scan. Each
lookup checks tenant, run, shard and response identity. Each range must
match the requested bounds, object size, byte count and response digest.
The benchmark uses one local storage principal. It tests fixture ownership
and retrieval costs without evaluating deployment access policies.

### Concurrent response capture and replay

On Linux with Docker and Compose, run the [media qualification](concurrent-capture.md#concurrent-capture-and-archive-replay)
on its own disposable cluster.

```bash
bash scripts/testing/distributed-e2e.sh media-soak
```

The five-case correctness test runs first. The longer workload then scores
120 cases per format, copies the completed run, verifies the archive and
scores every archived response again. This uses several GiB of local
storage. The runner removes the cluster and its volumes on exit.

Use the `media_qualification` and `media_archive` lines from a successful
run in `target/e2e-logs/run.*/tests.log`. The command fails on a missing
case, incorrect score, byte mismatch or unexpected Ceph traffic. Timing
and resource peaks are observations. The ordinary distributed suite
keeps the five-case test.
