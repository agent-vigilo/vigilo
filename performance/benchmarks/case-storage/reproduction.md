# Reproduce the case storage benchmarks

[Case storage benchmarks](README.md)

Run commands from the repository root.

- [Case storage layouts](#case-storage-layouts)
- [Publication retention](#publication-retention)
- [Execution chunk alignment](#execution-chunk-alignment)
- [Execution chunk database cost](#execution-chunk-database-cost)
- [Case browsing](#case-browsing)
- [Case publication resources](#case-publication-resources)
- [Case storage at scale](#case-storage-at-scale)
- [Ceph case traffic](#ceph-case-traffic)
- [Concurrent case workers](#concurrent-case-workers)
- [Case storage crossover](#case-storage-crossover)

## Case storage layouts

```bash
cargo perf case-storage --layout sequential --cases 1000 --payload 1024 --publications 100
cargo perf case-storage --layout per-file --cases 1000 --payload 1024 --publications 100
cargo perf case-storage --layout copy-on-write --cases 1000 --payload 1024 --publications 100
cargo perf case-storage --layout append-only --cases 1000 --payload 1024 --publications 100
```

This service-free command measures segment rewrites on local disk. Choose
1,000 or 10,000 cases with 1,024 or 16,384 bytes of padding, or 50,000 cases
with 1,024 bytes. Each append, edit and middle-insert history accepts 1–100
publications. Repeated middle inserts target the midpoint of the first file.
The command prints the BLAKE3 digest and workspace-relative path of `case-storage.json` under
`target/perf/runs`. It removes the temporary segments after each history.

| Layout | How it places cases |
| --- | --- |
| `sequential` (default) | Flatten files in authored order and segment the whole dataset. |
| `per-file` | Restart segment boundaries and record positions at each file. |
| `copy-on-write` | Keep each file's previous page boundaries. Number records within each page so later pages can move without changing their bytes. |
| `append-only` | Append new and revised cases to each file's log. Use deletion markers and an ordered index of live records. |

The copy-on-write benchmark tracks ordered IDs and page lengths in memory.
It supports one insertion or deletion per file per step, in-place edits and
whole-file reordering. A middle insertion into a full page splits it into 50
and 51 cases. Appending fills the tail or starts a new page. Deletion removes
empty pages and leaves partially filled pages in place.

The first three layouts re-encode every case. The append-only benchmark
compares fixture IDs and revision numbers in memory and encodes changed cases.
A cross-file move writes a deletion marker in the old file and a record in the
new one. After eight new objects in a file, the benchmark reads its live
records in authored order and packs them into fresh segments. All layouts
write only missing digests. The encoder must match the canonical fixture.
Verification rereads each publication outside the write timer.

## Publication retention

The [retention comparison](retention.md) counts
unique object bytes on local disk as publications and run pins expire.
It uses ten equal files, 100 changes per history and all four layouts.
The append-only comparison also runs without compaction.

```bash
cargo build --locked --release -p xtask --jobs 8
target/release/xtask perf case-retention --cases 1000 --payload 1024
target/release/xtask perf case-retention --cases 10000 --payload 1024
target/release/xtask perf case-retention --cases 1000 --payload 16384
```

These three sizes bound scratch usage while retaining full histories.
The fixture keeps the initial publication and publication 50 pinned as
it narrows the history to the last ten publications and then the latest.
It releases both pins before removing the latest publication. At each
step it checks the exact object inventory and replays every survivor.
The report under `target/perf/runs` records bytes, object counts,
compaction traffic and deletion time. Deletion time excludes verification.

## Execution chunk alignment

Each command compares four ways of grouping the same cases into worker tasks.
Every task receives 1–100 consecutive cases in authored order. A run of records
from one segment ends when the next case comes from a different storage object.
The same object can appear again later in a revision log.

| Policy | Where a new task starts |
| --- | --- |
| `fixed` | Every 100 cases across the dataset, matching the current worker plan. |
| `file` | At each source file and every 100 cases within it. |
| `segment` | At each change of storage object. |
| `packed` | When adding the next whole run of records would exceed 100 cases. |

Each publication's `alignment` section reports tasks (`chunks`), one-case tasks
(`singletons`), total cases, object reads and bytes per policy. These are
projections for a full scan with no buffer shared between tasks. The original
`cold_scan_reads` and `cold_scan_bytes` fields describe the fixed control. At
publications 1, 10, 50, 100 and the final step of each repeated history,
the benchmark checks each policy against actual local reads and verifies
case order and content. Warm reads decode the same buffers again in batches
of up to four objects. Both paths can benefit from the OS page cache.
Compare full-scan time as well as per-task latency when task counts differ.

For append-only runs, `sample.written_bytes` counts foreground writes.
Add `maintenance.written_bytes` and `maintenance.read.bytes` for the total
publication traffic. On compaction steps, `before_alignment` and `alignment`
measure each policy before and after compaction. The projected cold scan uses the final
layout. Cleanup counts only objects released after verifying the replacement
and excluding anything pinned by the original publication.

Use these results to compare segment counts and bytes. The local timings
include fixture encoding or parsing and exclude production ingestion, SQL,
index writes and object storage network traffic. Use the ingestion profiles
for service-backed creation measurements.

## Execution chunk database cost

Use an isolated PostgreSQL 16 test server with the SQLx test `DATABASE_URL`
and permission to create databases. Run this comparison alone. Each sample
dispatches and settles 1,100 cases on one connection. SQLx owns the temporary
database. The [benchmark report](execution/chunk-cost.md) defines
the seven plans and the timing boundaries.

```bash
set -eo pipefail
mkdir -p target/perf/runs
out=$(mktemp -d target/perf/runs/chunk-cost-XXXXXXXX)
VIGILO_CHUNK_BENCHMARK=1 cargo test -p vigilo --locked --lib chunk_lifecycle_cost \
  -- --ignored --nocapture --test-threads=1 | grep '^CHUNK_COST ' | cut -d' ' -f2- > "$out/samples.json"
b3sum "$out/samples.json"
```

The test verifies every plan before the timed rounds and validates each
sample before emitting the report. Without the environment variable the
PostgreSQL tier checks one uneven plan and emits no measurements.

## Case browsing

`cargo perf case-browsing` compares metadata pages from a PostgreSQL index
and the extra storage work to fetch the cases on each page. It replays the
same ten-file histories on all four layouts. The [benchmark report](browsing.md)
describes the workload, cursor checks and timing boundaries.

Use an isolated PostgreSQL 16 instance on loopback. The benchmark connects
as `postgres` to `vigilo_perf_browse` and uses a randomly named table.
The following Bash example creates a disposable database.

```bash
(
  set -eu
  export VIGILO_PERF_PG_PASSWORD=$(openssl rand -hex 24)
  db=$(docker run --rm -d -p 127.0.0.1::5432 \
    -e POSTGRES_DB=vigilo_perf_browse -e POSTGRES_PASSWORD="$VIGILO_PERF_PG_PASSWORD" \
    postgres:16-alpine)
  trap 'docker stop "$db" >/dev/null' EXIT
  export VIGILO_PERF_PG_PORT=$(docker port "$db" 5432/tcp | cut -d: -f2)
  for attempt in {1..30}; do
    docker exec "$db" pg_isready -h 127.0.0.1 -U postgres -d vigilo_perf_browse && break
    sleep 1
  done
  cargo perf case-browsing
)
```

The command prints the BLAKE3 digest and workspace-relative path of
`case-browsing.json`. The report includes the underlying publication histories
in `storage` and the cursor traversals in `samples`. The command removes its
fixture objects and drops its table before writing the report. The
service-free `case-storage` command needs no database.

## Case publication resources

The [publication comparison](publication.md)
measures the work to scan ten JSONL files, write local segments, build
case locations and load the PostgreSQL browsing index. Use the disposable
PostgreSQL example above. Replace its `cargo perf case-browsing` line
with the following commands.

```bash
cargo build --locked --release -p xtask --jobs 8
for size in 1000 10000 50000; do
  target/release/xtask perf case-publication --cases "$size" --payload 1024
done
for size in 1000 10000; do
  target/release/xtask perf case-publication --cases "$size" --payload 16384
done
```

Each sample runs in its own client process. The command verifies each
layout before four measured rounds and rotates layout order each round.
Every sample checks the stored cases and reads back the complete index
before the parent clears the table. The report `case-publication.json`
records wall time and Unix client CPU time in nanoseconds. Linux also
reports client peak resident bytes through the index load, including
fixture preparation. Unsupported resource counters are null.

## Case storage at scale

For the [scale comparison](scalability.md), replace the
`cargo perf case-browsing` line in the preceding example with these commands.
Use a local filesystem that supports hard links under `target/perf/runs`.

```bash
cargo build --release --locked -p xtask
for size in 1000 10000 50000; do
  target/release/xtask perf case-browsing --cases "$size" --payload 1024
done
for size in 1000 10000; do
  target/release/xtask perf case-browsing --cases "$size" --payload 16384
done
```

Each run prepares six independent histories at a time. Use their object
counts and bytes for storage comparisons. Their preparation times include
contention. Hard links retain verified checkpoint objects until the serial
browsing pass finishes.

Every page records `index_ns` and projected cold `traffic` in object reads
and bytes. At 1,000 cases every page also records `cold_ns` and `warm_ns`.
Larger fixtures fetch the first and last page and the three intervening
quartiles per traversal. Each fetch must match the projected traffic and
source content. Missing timing fields indicate an unsampled page.

## Ceph case traffic

The [Ceph comparison](ceph.md) measures signed
object requests against the local performance Compose stack. Run it alone
with Docker and Compose available. Use a filesystem that supports hard
links under `target/perf/runs`. Each invocation provisions and removes its
own stack. It accepts the same dimensions as `case-browsing`.

```bash
cargo build --locked --release -p xtask
for size in 1000 10000 50000; do
  target/release/xtask perf case-ceph --cases "$size" --payload 1024
done
for size in 1000 10000; do
  target/release/xtask perf case-ceph --cases "$size" --payload 16384
done
```

Each layout and edit history gets its own object prefix. Step 50 uploads
the live objects. Step 100 uploads only new digests relative to step 50.
The command verifies the snapshot, then alternates fixed and packed scans
over four pairs. It checks GET and PUT counts and payload bytes against
Ceph gateway counters, including the verification GETs. Before measurement,
two known payloads must establish the same GET byte counter convention,
either an exact count or one fewer byte per request. The report preserves
the probes, raw counters and received bytes. Any discrepancy from that
convention or cleanup failure prevents publication of `case-ceph.json`.

Request latency covers the signed operation through acknowledgement or
body consumption. Task latency also includes digest verification, decoding
and reordering. Each distribution records p50, p95 and total nanoseconds.
Divide payload bytes by summed request seconds for serial payload throughput.
The report includes verification counts separately so they can be excluded
from timed comparisons.

## Concurrent case workers

The [worker comparison](execution/concurrency.md) measures
serial dispatch followed by one, two or four concurrent workers. It owns
an isolated Docker Compose stack and runs the optimized PostgreSQL test
fixture through Cargo. Run from the workspace root with Docker available.

```bash
cargo build --locked --release -p xtask --jobs 8
for size in 1000 10000; do
  target/release/xtask perf case-workers --cases "$size" --payload 1024
  target/release/xtask perf case-workers --cases "$size" --payload 16384
done
```

Choose 1,000 or 10,000 initial cases and 1,024 or 16,384 padding bytes.
Both sizes keep each chunk on a separate shard. The fixture verifies both
plans with four workers in round zero. Exclude that round from timing.
The two measured rounds reverse worker count and policy order.

`case-workers.json` records microseconds for dispatch, worker wall time
and their sum. Per-worker timings overlap. Each worker uses its own
database connection and storage client. Workers pull dispatched chunks
from an in-memory queue and persist synthetic passing results. This
excludes broker delivery, agent calls and evaluator runtime. The harness
checks case membership, first attempts, results, settlement receipts and
gateway traffic before publishing a report under `target/perf/runs`.

## Case storage crossover

The [workload comparison](workload-crossover.md) uses
existing release reports. Set `BROWSING` to a verified
[case browsing](#case-storage-at-scale) report. Set `RETENTION` to a
[retention](#publication-retention) report with the same initial count
and payload size when comparing delayed cleanup.

```bash
cargo perf case-crossover --browsing "$BROWSING"
cargo perf case-crossover --browsing "$BROWSING" --retention "$RETENTION"
```

The offline command reads up to 32 MiB per input and writes
`case-crossover.json` under `target/perf/runs`. Each history contains
the publication and scan totals for 100 changes in `layouts` order.
Each scenario reports bytes and requests at zero, one and ten full runs
per publication. Pairwise thresholds are exact fractions. A null threshold
means the lines never switch order for nonnegative run counts. Check
`at_zero` and `eventual` for the cheaper side or a tie.
