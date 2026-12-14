# Vigilo Performance Harness

`cargo perf` is a repository-local Cargo alias backed by the `xtask` workspace
package. It is not installed globally and it is not shipped with Vigilo.

The harness includes component scaling models, canonical noise analysis,
bounded one/two-worker capacity calibration, reviewed budget publication,
named deployment capacity projections with limit provenance, and confirmed
regression gates. It also owns resident-process soak and controlled-recovery
checks. Startup remains service-free; run creation,
coordinator, HTTP agent, worker/Wasm, persistence, and lifecycle measurements
use a fresh run-owned PostgreSQL database clone, RabbitMQ vhost/namespace,
campaign-owned Ceph bucket, and
deterministic HTTP agent for every sample.
Cancellation, terminal reads, exports, shard movement, rebalance, and logical
placement workloads add routed database clones only when their selected tuple
requires them. Their setup remains outside the measured process boundary.

## Benchmark decisions

The [case storage decision](decisions/2026-12-13-case-storage.md) selects
ordered copy-on-write pages for multi-file datasets and keeps execution
chunks independent of page boundaries. The [evidence index](decisions/case-storage.md)
links the measurements and comparison protocol.

### Response storage

Run each comparison separately with Docker and Compose available.

```bash
cargo build --locked --release -p xtask
target/release/xtask perf response-storage
target/release/xtask perf response-ranges
```

The [storage comparison](decisions/2026-12-13-response-storage.md)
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

The [range retrieval comparison](decisions/2026-12-13-response-ranges.md)
uses the same packed layouts. It pairs full object GETs with exact byte ranges
for one response, ten randomly selected responses and a full scan. Each
lookup checks tenant, run, shard and response identity. Each range must
match the requested bounds, object size, byte count and response digest.
The benchmark uses one local storage principal. It tests fixture ownership
and retrieval costs without evaluating deployment access policies.

### Concurrent response capture and replay

On Linux with Docker and Compose, run the [media qualification](decisions/2026-12-13-response-storage.md#concurrent-capture-and-archive-replay)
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

### Case storage layouts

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

### Publication retention

The [retention comparison](decisions/2026-12-12-case-retention.md) counts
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

### Execution chunk alignment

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

### Execution chunk database cost

Use an isolated PostgreSQL 16 test server with the SQLx test `DATABASE_URL`
and permission to create databases. Run this comparison alone. Each sample
dispatches and settles 1,100 cases on one connection. SQLx owns the temporary
database. The [decision record](decisions/2026-12-12-chunk-cost.md) defines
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

### Case browsing

`cargo perf case-browsing` compares metadata pages from a PostgreSQL index
and the extra storage work to fetch the cases on each page. It replays the
same ten-file histories on all four layouts. The [decision record](decisions/2026-12-12-case-browsing.md)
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

### Case publication resources

The [publication comparison](decisions/2026-12-12-case-publication.md)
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

### Case storage at scale

For the [scale comparison](decisions/2026-12-12-case-scale.md), replace the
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

### Ceph case traffic

The [Ceph comparison](decisions/2026-12-12-case-ceph.md) measures signed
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

### Concurrent case workers

The [worker comparison](decisions/2026-12-12-case-workers.md) measures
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

### Case storage crossover

The [workload comparison](decisions/2026-12-12-case-crossover.md) uses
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

## Module Overview

- `build` snapshots the release executable and workspace-independent setup
  assets, then records their digests and supported CLI capabilities.
- `config` and `model` own typed registry, profile, sample, comparison,
  calibration, scaling, and diagnostic contracts.
- `workload`, `fixture`, and `service` prepare isolated databases and broker
  scopes, run supported release commands, collect external observations, and
  enforce exact oracles.
- `process` bounds and reaps process trees; `schedule` and `stats` implement
  counterbalanced sampling and comparison estimates.
- `scaling` accepts fixed-plus-slope or explicit stepped models only from
  repeated valid samples; `diagnostics` renders non-gating PostgreSQL statement,
  planning, buffer, and WAL evidence captured after process timing.
- `calibration`, `command`, `report`, `artifact`, and `check` analyze evidence,
  orchestrate campaigns, persist artifacts, render results, and enforce
  repository isolation.
- `projection` combines raw bounded-capacity evidence with a named workload mix,
  jointly bootstraps worker and dependency demand, and rejects unsupported
  capacity labels.
- `reliability` evaluates interval progress, process resources, exact terminal
  work, queue settlement, amplification, and recovery deadlines independently
  from ordinary timing statistics.

## Layout And Configuration

- `performance/registry/workloads-v1.toml` defines the available workload
  contracts: fixture tuples, correctness oracles, required metrics, limits, and
  implementation status.
- `performance/profiles/*.toml` select workload tuples and define block counts,
  scheduling, timing policy, and campaign limits.
- `performance/environments/*.toml` describe hosts on which results may be
  considered comparable.
- `performance/fixtures/*.toml` define deterministic logical input shapes.
  The `mvp-v1` fixture derives dataset and case UUIDv8 identifiers from BLAKE3.
- `performance/deployments/*.toml` define named workload mixes, topology,
  amplification assumptions, boundedness, and independently sourced limits.
- `performance/suppressions-v1.toml` is the only suppression registry. Entries
  must identify one workload tuple and metric, owner, issue, reason, and expiry.
- `infra/performance/compose.yml` defines the private PostgreSQL, RabbitMQ, and Ceph object-storage
  topology created for one campaign; infrastructure definitions remain under
  `infra`.
- `infra/performance/aws/template.yaml` provisions the pinned ephemeral EC2 host
  implementing the canonical AWS environment contract.
- `xtask` implements `cargo perf`; generated builds and results stay under
  `target/perf`.

The `performance` directory is for the external process and service harness.
Criterion targets are added under `vigilo/benches` only when production already
has a stable library surface worth measuring. Vigilo keeps runtime and database implementation modules library-private. The
CLI adapter and typed operations share those workflows; no API is widened solely
for benchmarking.

See [`schemas/README.md`](schemas/README.md) for the registry, profile,
environment, and generated-artifact field reference.

## Profiles

| Profile | Purpose |
| --- | --- |
| `developer-v1` | Fast local diagnosis of explicitly selected workloads using two balanced blocks. |
| `ingestion-reference-v1` | Creation from finalized dataset references, without submitting source files again. |
| `creation-query-v1` | 50,000-case fresh, reused-source and finalized-reference creation with absolute SQL statement budgets. |
| `creation-query-matrix-v1` | File/checkpoint/index-page boundaries, gates, separate execution databases and four concurrent creators. |
| `ingestion-baseline-v1` | Initial run creation across case counts, payload sizes, and reuse of a finalized dataset, with physical row-write counters and independently verified immutable case files. |
| `pr-v1` | Pull-request correctness checks and short, informative timing canaries. |
| `reference-v1` | Broader repeatable comparison across the complete MVP workload matrix. |
| `calibration-v1` | Stable no-change campaign used to measure canonical-host and harness noise. |
| `capacity-v1` | Bounded one/two-worker load staircase, separate from fixed-load comparisons. |
| `component-smoke-v1` | Explicitly selected, small exact-oracle checks for each component driver. |
| `component-reference-v1` | Repeated samples at every registered model point and batching boundary. |
| `component-nightly-v1` | Broader orthogonal payload, latency, and large-cardinality diagnostics. |
| `admin-smoke-v1` | Explicitly selected exact-oracle checks for routed administration and large-data drivers. |
| `admin-nightly-v1` | Scheduled cancellation, read/export, movement, placement, and creation-boundary evidence. |
| `recovery-v1` | One controlled RabbitMQ restart with resident worker/coordinator reconnect and exact pre/post-fault work. |
| `soak-v1` | One 30-minute steady resident topology with interval progress and resource bounds. |

`reference-v2` is generated only after a canonical calibration passes review.
It references a versioned budget policy and contains only tuples whose block
counts and wall-time budgets have calibration evidence. Generated candidates
remain under `target/perf/baselines` until their profile and budget files are
reviewed and checked into `performance/`.

Profiles configure campaigns; they do not implement workloads. A selection
fails before provisioning if its workload, tuple, fixture, or binary capability
is unavailable.

Calibration compares identical immutable builds under a stable workload and
sampling configuration. Because the expected product difference is zero, its
observed A/B effects estimate normal environmental and measurement variation.
`cargo perf calibrate noise` converts the comparison into repeatability,
orientation, noise-bound, estimated-power, and recommended-block evidence. The
block recommendation uses the observed 95% bootstrap interval width and the
reviewed power target; it is an approximation over independent blocks, not a
claim that executions inside one block are independent. Reviewed practical
budgets come from `performance/budgets/review-targets-v1.toml`; calibration
validates that the host can resolve those budgets and never raises them to make
noise pass.

## Quick Start

### 1. Validate The Harness

Validate the harness, package boundary, profiles, scheduler, and process cleanup:

```bash
cargo perf check
```

### 2. Create A Test Subject

`cargo perf build` does not run a performance test. It compiles one Vigilo
revision outside the measured interval and saves everything needed to test that
exact revision together:

```bash
cargo perf build --output target/perf/builds/current
```

Here, `current` is only a local name for the snapshot. The command creates:

| Path | Purpose |
| --- | --- |
| `target/perf/builds/current/release/vigilo` | Release executable that is measured; it ends in `.exe` on Windows. |
| `target/perf/builds/current/build-manifest.json` | Binary digest, source revision, toolchain, dependencies, capabilities, and setup-asset digests. |
| `target/perf/builds/current/setup-assets/` | Frozen migrations, evaluator contract, evaluator source, and evaluator Wasm used by service workloads. |

The default `--source .` means the current checkout. For A/B testing,
`--source` can instead name a separate baseline worktree. `--output` must be a
unique directory below this workspace's `target/perf/builds`; it is not the
test-results directory. Use `--force` only when deliberately replacing a local
snapshot.

A clean production release can take several minutes because Vigilo enables LTO
and one codegen unit. Build once per revision and reuse the snapshot. `run` and
`compare` verify its manifest and never invoke Cargo inside a measured campaign.

### 3. Run The First Test

On Linux and macOS, run:

```bash
cargo perf run \
  --profile developer-v1 \
  --workload startup.cli-help.v1 \
  --bin target/perf/builds/current/release/vigilo \
  --build-manifest target/perf/builds/current/build-manifest.json \
  --output target/perf/runs/first-startup
```

On Windows, use the same command with
`target/perf/builds/current/release/vigilo.exe`. The `--bin` and
`--build-manifest` paths must come from the same snapshot directory.

This startup test is service-free. A pass means the executable identity,
capability, process, output, and exact help oracle all passed. Its timing is
informative rather than a performance-regression verdict.

### 4. Compare Two Revisions

Compare two immutable snapshots on the same host:

```bash
cargo perf compare \
  --profile developer-v1 \
  --workload startup.cli-help.v1 \
  --baseline-bin <baseline-vigilo-binary> \
  --baseline-build-manifest <baseline-build-manifest.json> \
  --candidate-bin <candidate-vigilo-binary> \
  --candidate-build-manifest <candidate-build-manifest.json>
```

Each comparison uses two counterbalanced blocks: one `ABBA` and one `BAAB`, for
eight measured executions. Readiness and the one-per-binary startup
preconditioning runs are recorded separately and excluded from measurements.
The schedule seed and logical block index make position order reproducible.

Select any workload present in the chosen profile. Docker is provisioned
lazily, so startup-only campaigns do not start services.

### Recommended First Run

Start with a correctness smoke rather than the full reference or soak profile:

1. Run `cargo perf check`. Resolve missing tools or invalid contracts before
   measuring anything.
2. Build one immutable snapshot as shown above. Reuse that snapshot for every
   command in this first run.
3. Run `developer-v1` with `startup.cli-help.v1`. This proves manifest,
   subprocess, output-bound, and reporting behavior without Docker.
4. With Docker Engine and Compose available, run the small production-path
   profile:

   ```bash
   cargo perf run --profile pr-v1 \
     --bin <vigilo-binary> \
     --build-manifest target/perf/builds/current/build-manifest.json \
     --output target/perf/runs/first-production-path
   ```

5. Read `summary.md` and inspect any failed workload's raw sample and exact
   oracle before looking at timing. Regenerate the view with:

   ```bash
   cargo perf report --run-dir target/perf/runs/first-production-path
   ```

An exit `0` from `pr-v1` establishes that the selected release commands and
service paths completed exact work under the harness. Its timing is
informative; it does not establish that performance is unchanged. Do not begin
with `reference-v1`, capacity, recovery, or soak unless the small production-
path run is already reliable.

Fit the registered component models after a complete component reference run:

```bash
cargo perf model --run-dir target/perf/runs/<component-run>
```

The command writes `component-models.json` and rejects missing repetitions,
exact-count drift, negative coefficients, or residuals above the registered
tolerance. Render the post-timing database evidence separately:

```bash
cargo perf diagnose --run-dir target/perf/runs/<component-run>
```

`diagnostics.md` is investigative output and never changes a correctness,
comparison, budget, or model verdict.

## Ingestion Measurements

`run.create-ingestion.v1` measures one initial `run create` invocation on a
single PostgreSQL placement that owns both control and execution data. The
`ingestion-baseline-v1` profile uses 1,000/10,000/50,000-case points, 1/16 KiB
per-case padding, and fresh/reused datasets. Reuse preparation creates the first
run before collector reset; only the second run is measured. All selected runs
reach `pending`; the oracle verifies exact metadata admission before accepting a
sample.

```bash
cargo perf run --profile ingestion-baseline-v1 \
  --workload run.create-ingestion.v1 \
  --bin target/perf/builds/current/release/vigilo \
  --build-manifest target/perf/builds/current/build-manifest.json \
  --output target/perf/runs/ingestion-measurement
```

On Linux, memory is sampled from the child's `/proc` high-water mark only after
the kernel clears `PF_FORKNOEXEC`. Spawn can return before that transition;
sampling earlier would count the harness's inherited address space. Missing or
malformed exec state is not accepted as a memory observation. `wait4` provides
CPU and exit status. If RSS cannot be observed, it stays
unavailable and workloads requiring it fail validation.

The exact oracle reads immutable case files and checks their hashes, contiguous
membership, payload bytes, catalog reuse, chunk counts, completed creation, absence
of SQL case tables, and zero premature execution/dispatch. External counters are
captured before these oracle reads.
`sql_rows` includes reads; `table_writes` reports physical inserted/updated/deleted
tuples independently of bulk statement grouping. SQL calls include the collector's
WAL-position query, and WAL includes server background work in the isolated
PostgreSQL instance. Input padding is repeated `x`, so PostgreSQL compression can
make WAL and database growth much smaller than submitted bytes. Retain this
fixture characteristic when comparing results; it is not an incompressible-data
capacity test. Reuse is data reuse in a freshly cloned sample database, not a
promise of warm operating-system caches.

The `reuse` tuples resubmit the source file and reuse its finalized catalog.
The separate `ingestion-reference-v1` profile selects `reference` tuples of the
same workload: setup creates a finalized dataset, and the measured command sends
only its upload ID and the profile. This separates source validation cost from
reference-based creation. Both variants use the same independent stored-case oracle.

`sample.external.storage_counters` records Ceph gateway object GET/PUT/DELETE
operations and GET/PUT payload bytes. Counters are captured before and after the
measured command, before oracle reads. They include capability probes and metadata
objects; they exclude bucket health checks and HTTP framing. Counter resets,
missing fields or collector failure invalidate the measurement. They describe the
campaign-owned Ceph gateway, not cloud billing or physical disk operations.

Local runs provide informative evidence with raw samples and provenance. They do
not establish fleet throughput or satisfy canonical publication requirements.

## Calibration And Baselines

Publishable campaigns require the `aws-m6i-2xlarge-al2023-v1` Linux host contract
and an externally validated `VIGILO_PERF_CANONICAL_VALIDATED=1` declaration.
Do not set that declaration on local or shared CI hosts. Local runs may produce
informative diagnostics, but publication rejects their evidence.

Run `calibration-v1` as a same-build comparison, then analyze it:

```bash
cargo perf compare --profile calibration-v1 \
  --baseline-bin <vigilo-binary> --baseline-build-manifest <build-manifest.json> \
  --candidate-bin <same-vigilo-binary> --candidate-build-manifest <same-build-manifest.json>
cargo perf calibrate noise --run-dir target/perf/runs/<calibration-run>
```

Run the separately bounded capacity staircase for the same build:

```bash
cargo perf run --profile capacity-v1 \
  --bin <vigilo-binary> --build-manifest <build-manifest.json>
cargo perf calibrate capacity --run-dir target/perf/runs/<capacity-run>
```

Capacity steps use one and two workers at predeclared load multipliers
`1`, `2`, `4`, `8`, and `16`. The analyzer identifies the first step with less
than 10% throughput gain and more than 25% p95 terminal-latency growth, or 90%
normalized per-worker process CPU. Shared-service CPU at or above 85%
invalidates the staircase instead of being labeled as worker capacity. When no
knee appears, the artifact records only an observed rate lower bound.

After review, publish an immutable candidate baseline:

```bash
cargo perf calibrate publish \
  --calibration target/perf/runs/<calibration-run>/calibration.json \
  --capacity target/perf/runs/<capacity-run>/capacity.json \
  --build-manifest <build-manifest.json> \
  --approved-by <review-identity>
```

Publication refuses mismatched build digests, unrepeatable noise, invalid
capacity evidence, and an existing output directory. It emits digested evidence,
`reference-v2`, its budget policy, and the frozen build manifest beneath
`target/perf/baselines/reference-v2`.

## Regression Verification

`cargo perf` measures the real release executable and its PostgreSQL, RabbitMQ,
object-storage, HTTP, and Wasmtime dependencies. Samples contribute timing only
after their exact correctness oracle passes. Virtual or simulated durations do
not qualify as performance evidence.

For a candidate change:

1. Run the affected correctness tiers from the [test-tier guide](../CONTRIBUTING.md#test-tiers).
2. Build immutable baseline and candidate snapshots for the exclusive canonical host.
3. Compare the affected workload contracts under a published gating profile:

   ```bash
   cargo perf compare \
     --profile <published-gating-profile> \
     --workload <affected-workload-id> \
     --baseline-bin <baseline-vigilo-binary> \
     --baseline-build-manifest <baseline-build-manifest.json> \
     --candidate-bin <candidate-vigilo-binary> \
     --candidate-build-manifest <candidate-build-manifest.json> \
     --output target/perf/runs/candidate-comparison
   ```

4. If the first over-budget interval exits `2`, repeat the identical campaign
   with an independent schedule using
   `--confirmation-of target/perf/runs/candidate-comparison`. Only the matching
   second interval establishes a regression. Keep the budget fixed.
5. For outage or sustained-operation changes, also run `recovery-v1` or `soak-v1`.
   Their operational safety bounds complement the A/B latency and throughput
   comparison.

Acceptance requires the applicable correctness tiers, exact workload oracles,
published regression budgets, and recovery or soak bounds to pass. A passing
comparison means no regression was detected at the published budget and
confidence; it does not establish unlimited capacity or identical performance.

## Capacity Projection

After `cargo perf calibrate capacity` creates `capacity.json`, project one named
deployment from the same run directory:

```bash
cargo perf project \
  --run target/perf/runs/<capacity-run> \
  --deployment performance/deployments/planning-example-v1.toml
```

The deployment input declares peak and average traffic, run/payload/evaluator
mixes, agent latency, retry and message amplification, concurrency and placement
configuration, operational boundedness, and resource limits. Every limit has a
raw capacity, usable fraction, date, hardware/configuration, and `measured`,
`provider_documented`, or `operator_declared` provenance. The checked-in file is
an illustrative shape whose limits must be replaced before use.

The command reproduces the reduced capacity points from `samples.jsonl`, rejects
materially falling throughput and shared-service saturation, and resamples all
workload points together. `projections.json` records one/two-worker knees,
scale efficiency, worker count, CPU, memory, PostgreSQL, RabbitMQ, HTTP, Wasm,
storage, retry, and coordinator demand with formulas and 95% intervals.
`projection.md` includes the complete resolved input and a limit/bottleneck
table.

Projection confidence is explicit:

- `invalid` means required behavior is unbounded, evidence is inconsistent,
  nonlinear or saturated, or a supplied staging point exceeds its error limit.
- `directional` means demand is useful but a required limit is missing, the
  workload differs from the measured fixture, or the worker estimate exceeds
  the measured one/two-worker range.
- `planning` means the model is accepted inside the measured range with complete
  limits, but it is not a direct canonical staging match.
- `calibrated` additionally requires canonical matching evidence and an accepted
  staging observation.

The coordinator RabbitMQ publish/confirm operation has no encompassing
deadline. The checked-in deployment therefore declares that path unbounded and
cannot receive a supported confidence label. A real staging observation may be
added as `[staging]`; its projected and observed rate, relative error, and
acceptance limit are retained in the result. Estimates beyond two workers
remain directional even when that small staging check passes.

## Reliability Runs

Reliability profiles are single-build operational checks. They execute once and
never enter `ABBA`/`BAAB` comparison statistics:

```bash
cargo perf run --profile recovery-v1 \
  --bin <vigilo-binary> --build-manifest <build-manifest.json>
cargo perf run --profile recovery-v1 --rabbitmq-tls \
  --bin <vigilo-binary> --build-manifest <build-manifest.json>
cargo perf run --profile soak-v1 \
  --bin <vigilo-binary> --build-manifest <build-manifest.json>
```

The soak keeps one real `coordinator start` and one real `worker start` process
alive, creates small terminal runs at fixed intervals for at least 30 minutes,
and samples liveness, RSS, and Linux file descriptors. It requires monotonic
useful progress, retained end-window throughput, exact completed cases and
attempts, a drained broker scope, bounded delivery amplification, and orderly
harness-owned shutdown.

The recovery workload completes useful work, restarts the run-owned RabbitMQ
application without replacing its container, ports, volume, or ownership
identity, and requires the same resident processes to complete new useful work
before the configured deadline. Fault injection and recovery time are explicit
evidence; an early process exit, lost work, stranded delivery, or excess
amplification fails.
`reliability/<workload>-<tuple>.json` is the machine contract and
`reliability.md` is its derived operator view. The absolute resource ceilings
are safety bounds, not reviewed regression budgets; trend-based leak budgets
remain subject to canonical repeatability evidence.

Pass `--rabbitmq-tls` to run recovery on a native TLS 1.3 listener restricted
to X25519MLKEM768. Once the exact recovery checks pass, the harness records 12
fresh, verified TLS handshakes in `rabbitmq-tls.json`. It starts each handshake
timer after TCP connects and measures recovery separately.

## GitHub Actions

The normal `Build` workflow keeps `cargo perf check` and the service ownership
fixture active on hosted runners. `.github/workflows/performance.yaml` defines
the real canonical comparison, nightly component/recovery/capacity run, an
optional configured projection, and weekly soak on an exclusive Linux runner
labelled `vigilo-performance`.

The self-hosted jobs are inert in a new repository. Provision the canonical AWS
host with `infra/performance/aws/template.yaml` as documented in
`infra/performance/aws/README.md`, then install a Linux Actions runner version
`2.327.1` or newer:

1. Confirm it matches `performance/environments/aws-m6i-2xlarge-al2023-v1.toml`
   and carries the `self-hosted`, `linux`, `x64`, and `vigilo-performance`
   labels.
2. Set repository variable `VIGILO_PERF_RUNNER_ENABLED=true`; this enables only
   manual `workflow_dispatch` runs.
3. Run `canonical`, `nightly`, `recovery`, and `soak` manually and review their
   job summaries and artifacts.
4. After external host certification, set
   `VIGILO_PERF_CANONICAL_VALIDATED=true` so evidence may identify as canonical.
5. To add nightly capacity projections, commit a reviewed deployment input and
   set `VIGILO_PERF_DEPLOYMENT` to its repository-relative path. Leaving the
   variable unset skips projection while retaining capacity evidence; the
   checked-in planning example is intentionally invalid and must not be used.
6. Calibrate, review, and commit a generated gating profile and budget policy,
   then set `VIGILO_PERF_REFERENCE_PROFILE` to that profile ID. Until then it
   defaults to informative `reference-v1`.
7. Set `VIGILO_PERF_SCHEDULES_ENABLED=true` to activate main, nightly, and
   weekly triggers.

The workflow uses Node 24 releases of `actions/checkout` and
`actions/upload-artifact`; an older runner will not execute them. No workflow
edit is required during activation.

No performance badge or required status check is installed until canonical
runs have established repeatability. The jobs serialize through one workflow
concurrency group, append Markdown results to the Actions summary, and retain
bounded artifacts for 14 or 30 days. Suppressions cannot disable a job and are
rejected when blank, wildcarded, unowned, issue-free, or expired.

## MVP Workloads

| Workload | Measured region | Exact postcondition |
| --- | --- | --- |
| `startup.cli-help.v1` | One release process executing `--help` | Exit `0` and frozen help signatures. |
| `run.create.v1` | `run create` for 1,001 cases | One pending run, 1,001 case memberships, zero executions, and 11 chunks. |
| `coordinator.dispatch.v1` | One `coordinator once` cycle | One legal start and all 512 chunks dispatched to the run-owned broker scope. |
| `worker.execute-wasm.v1` | One `worker once` pass | Exact attempts/results for either 8x1 or 1x8, one completed chunk, and drained delivery. |
| `system.lifecycle.v1` | Create through terminal state with one or two worker processes | One completed passing run, exact execution/result counts, and drained delivery. |

## Component Workloads

The component registry crosses selected production discontinuities without
generating a Cartesian product:

| Family | Registered boundaries | Exact observations |
| --- | --- | --- |
| Run creation | Case/page/group points from 1 through 10,000 | Runs, chunks, cases, and zero premature executions. |
| Dispatch | 1, 512, and 513 chunks | Dispatched chunks, durable events, and worker deliveries. |
| HTTP agent | 1, 8, and 16 requests; 1/64 KiB payloads; 0/10 ms delay | Requests, bytes, peak concurrency, attempts, and results. |
| Wasm and persistence | Evaluators 1/8/9 and cases 1/8/9/100 | Attempts, evaluator results, HTTP calls, and drained work. |
| Outbox | Batches 1/64/65/256/1,000 with parallelism 1/8/64 | Exact published worker deliveries and durable event rows. |
| Recovery | Expired leases 1/1,000/1,001 | Recovery counts, recovery events, and redeliveries. |
| Finalization | Terminal runs 1/64/65 | Completed runs, evaluator results, and completion events. |
| Cancellation | 1/4/17 logical routes and 1,024/8,192 open executions | Exact cancelled rows, terminal state, and idempotent replay. |
| Status and results | 250/251 terminal executions over one/two routes | Completed status plus exact execution, result, and diagnostic counts. |
| JSON and JSONL export | 250/251 terminal executions with a 250-row page | Exact record types/counts, output bytes, first/last byte, and peak RSS. |
| Shard move | 1,000/1,001 narrow rows and payloads around 4 MiB | Verified route switch, idempotent replay, and actual per-table rows, bytes, and page counts. |
| Rebalance | One/eight persisted items across two databases | One claimed item per resumable apply pass, exact verification, and every route on the target. |
| Placement | 1/8/16/32 logical placements on one PostgreSQL server | Exact bounded dispatch work and a fixed-cost-plus-placement slope. |
| Creation limits | Both sides of grouping and the 64-page handoff | Exact pending or recoverable-creating state and materialized case count. |

The router/cache contract remains registered but unavailable because the
release CLI cannot keep its process-local cache alive across calls. Adding a
benchmark-only command or exposing library-private modules would measure a new
path rather than the shipped one, so selection fails closed until a legitimate
reusable production boundary exists.

Migration, evaluator publication, fixture creation, database cloning, and
worker queue preparation occur before collector reset and are excluded from
measurement. Lifecycle intentionally includes creation and every runtime
process.

Routed samples reset and aggregate PostgreSQL statement counts, rows, database
growth, and diagnostics across every participating database. Cluster WAL is
counted once because the reference topology uses one PostgreSQL server. JSONL
must remain below its 256 MiB peak-RSS contract at the registered page boundary;
JSON intentionally materializes one document and has a separate 512 MiB tested
limit. These limits are correctness guards for the registered fixture size, not
reviewed regression budgets or production capacity claims.

## Performance Test Tier

The service ownership/reset/cleanup integration test is explicit and opt-in:

```bash
cargo test -p xtask --locked --features performance-services --test performance_services -- --nocapture
```

It verifies a collector sentinel is visible once, absent after reset in the
next sample, and followed by exact resource cleanup. It is not part of normal
unit, PostgreSQL, migration, or end-to-end tiers.

## Results

### Creation Statement Budgets

Run creation measurements with `creation-query-v1` and
`creation-query-matrix-v1`, then check their frozen statement budgets:

```bash
cargo perf check-queries --run-dir target/perf/runs/<campaign>
```

The checker reads the campaign's frozen registry `statement_budgets` and requires
every selected tuple and repetition to have passed its correctness oracle. Every
sample must fit its absolute ceiling. Exit `0` means the statement budgets pass,
`1` means at least one budget fails, and `2` means evidence is invalid or incomplete.
The separate report records source digests and the exact budget registry without
modifying the campaign. A normal `cargo perf run` pass establishes correctness;
it does not establish statement-budget acceptance.

The 50,000-case / 1 KiB-padding ceilings are 600 statements for fresh creation
and 300 for reused-source or finalized-reference creation. These are acceptance
targets, not measured capacity promises. They count transaction commands and
both database planes, and exclude execution/settlement and blob requests. Other
tuples have explicit ceilings in the registry. None of these counts estimates
fleet concurrency by itself. `--retrospective` explicitly applies current registry
budgets to historical total-only samples; that report cannot establish separate
control/execution attribution.

`sample.external.sql_databases` contains complete syntactic statement categories
per distinct database: `read`, `dml`, `mixed` (`WITH`), `transaction`, and `other`.
Unknown syntax stays in `other`; CTEs may mutate data and stay in `mixed`.
SELECT functions may also write, so these categories do not replace physical
`table_writes`. Category totals reconcile exactly with `sql_calls` and are
independent of the truncated top-query diagnostics. Database roles are `control`,
`execution`, or `shared`; shared placement counts cannot be assigned to one plane.
Repeated database URLs are counted once. Database names, not connection URLs,
appear in these observations.

The collector requires top-level statement and utility-command tracking. Counter
resets or statement-entry eviction invalidate the measurement. Its historical
SQL-call filter and one post-process WAL-position read remain unchanged; setup
validation runs before reset and exact idle-counter tests guard collector overhead.

The matrix keeps default 100-case files and execution chunks. It tests both sides
of a file boundary, 32/64-file checkpoint group sizes, and a 256-chunk plan-page
boundary; it also exercises one/eight gates, a control-only database with two
execution placements, and four simultaneous creators of distinct runs from one
finalized dataset. Tuple suffixes record gates, execution placements and creator
count; zero placements denotes the combined default database. Each creator must
produce a distinct run with exact stored cases, scheduling coverage and frozen
gate denominators. The concurrent tuple counts all four creations together.
Its wall time covers the group and CPU is summed; peak RSS is the largest child
peak, not total concurrent resident memory. Setup and independent verification
remain outside measurement, and every child is bounded and reaped.

Run output is written only below `target/perf/runs`. Each directory contains:

- `campaign.json` and `environment.json` for execution identity and host provenance
- `provenance/` with the validated registry, exact resolved profile, optional
  budget policy, and build-manifest metadata frozen before measurement
- `readiness.jsonl`, `samples.jsonl`, and `blocks.jsonl` for raw evidence
- `comparisons.jsonl` and per-workload comparison JSON for A/B results
- `report.json` as the report contract
- `summary.md` as the concise human-readable result
- `component-models.json` after `cargo perf model`
- `diagnostics.md` after `cargo perf diagnose`
- `projections.json` and `projection.md` after `cargo perf project`
- `reliability/*.json` and `reliability.md` for soak or recovery evidence
- `rabbitmq-tls.json` for fresh handshake samples with `--rabbitmq-tls`

Use `cargo perf report --run-dir <run-directory>` to regenerate the terminal and
Markdown views from `report.json` and, when present, `projections.json` and
reliability evidence.

Exit `0` means all required correctness checks passed. Exit `1` means a
candidate crash, timeout, output overflow, or exact-oracle failure. Exit `2`
means the campaign was invalid, unsupported, inconclusive, or incomplete.
Timing remains informative in profiles without a reviewed budget; reviewed
numerical regression budgets apply only through a published gating profile. An
initial over-budget confidence interval exits `2`; repeat it with
`--confirmation-of <prior-run-directory>`. The confirmation must match the
frozen registry, resolved profile, budget policy, build digests, and canonical
environment and uses an independent schedule seed. A second over-budget
interval exits `1`.

## Isolation

- `xtask` has no dependency on the `vigilo` crate.
- `vigilo` has no normal or build dependency on performance tooling.
- The startup workload uses only the supported release executable and `--help`.
- Service workloads accept only dynamically assigned loopback endpoints.
- Each campaign gets a unique Compose project, network, labelled volumes,
  database-name prefix, RabbitMQ vhost, and queue namespace.
- Build snapshots include digested migrations, WIT, evaluator metadata, and
  evaluator Wasm; the harness never mutates the source copies.
- Offline calibration, projection, and confirmation load campaign inputs from
  the retained run-relative `provenance/` snapshot, not mutable repository or
  build-directory files.
- Process output, time, and artifacts are bounded. Timeout cleanup targets the
  Windows Job Object or Unix process group and always reaps the child.
- A workspace host lease prevents release builds and measurement campaigns from
  overlapping and contaminating one another; a stale owner is recovered by PID.

Normal teardown compares the complete live container, network, and volume
inventory to `services.json` and rechecks the run, performance, Compose project,
and component labels. Failed startup permits only a bounded subset of that fixed
topology before rollback. Both paths verify that no project-owned or run-owned
resources remain after Compose removal; any unexpected resource refuses
destructive cleanup.

The service topology owns its Ceph container and volume under the same checked
campaign inventory as PostgreSQL and RabbitMQ. Child commands receive a generated
storage-owner configuration. Large dataset fixtures use JSONL admission; small
YAML fixtures retain the same logical source fields. Ingestion correctness checks
verify stored byte counts, BLAKE3 digests, normalized case hashes, ordinal order,
payload sizes, catalog reuse, and absence of per-case SQL tables after timing
counters are frozen. Synthetic administration fixtures read the same verified
files before seeding execution evidence. Cleanup removes only the exact recorded
campaign resources, including its object-storage volume.

### Worker Protocol Observations

Worker execution workloads also record `external.postgres_protocol`: frontend
PostgreSQL Query/Sync exchange counts, connection counts, and frontend protocol bytes. A bounded
plaintext loopback proxy observes only the measured child. Setup, server-statistics
collection, and correctness-oracle queries bypass it. These are protocol exchanges,
not TCP packets, individual SQL statements, or latency measurements. Authentication
frames contribute bytes but not Query/Sync counts. The shared-database worker
fixture cannot attribute its traffic separately to control and execution planes.

The proxy is limited to 128 connections and 64 MiB per protocol frame, streams
payloads in 8 KiB blocks, and retains no SQL, credentials, or parameter contents.
Malformed/truncated traffic invalidates the observation. Its sockets and threads
are closed and joined on normal completion or failure. Timing includes proxy
forwarding overhead; compare timings only between equally instrumented samples.

Fixture catalogs default `response_mapping` to true, selecting `/text` explicitly.
A preserved build that predates response mapping uses an explicitly separate
catalog snapshot with `response_mapping = false`. Record both catalog identities;
keep case bytes, agent responses, evaluator counts, and correctness expectations
identical. Such profiles establish equivalent-work comparisons, not identical
configuration or evaluator artifacts. Never silently infer a fixture mode from a
binary version or downgrade a failed mapping to raw data.

The historical worker SQL window also includes its fixed correctness-oracle SQL
before collector finalization. Keep that overhead explicit when interpreting the
50-statement baseline; it is not 50 application-only statements. Protocol counters
exclude oracle connections. The routed response-query service test snapshots server
counters immediately around the worker, before its oracle, and reports control and
execution categories separately. Run that opt-in matrix alone on its PostgreSQL
server so resets or statistics eviction cannot invalidate its observations.

With the [distributed test services](../CONTRIBUTING.md#test-tiers) configured and
`pg_stat_statements` installed in `public` on both databases, run the routed matrix:

```bash
VIGILO_E2E_MULTI_DATABASE=1 VIGILO_RESPONSE_QUERY_MATRIX=1 \
  cargo test -p vigilo --locked --test multi_database_e2e \
  response_queries::routed_response_query_matrix -- --exact --nocapture
```

It asserts statement categories and Query/Sync budgets for success, multiple
bindings and decoded content, evaluator failure, agent failure, mapping failure,
and a two-attempt retry. Empty broker passes are reported separately. Each runtime
connection adds two timeout-configuration reads and five Query/Sync exchanges.

The mapped fixture counts upload reservations separately. The successful
single-object case adds one short transaction on the execution database,
four workload executions and six Query/Sync exchanges. Eight evaluator
bindings share that reservation. Failed agent calls reserve no objects.
The fixture checks exact execution counts and allows one extra prepare
exchange when a statement runs on a different pooled connection.
The matrix holds the current greenfield schema constant. An explicit
`VIGILO_RESPONSE_QUERY_BINARY` and `VIGILO_E2E_SENTIMENT_WASM_PATH` select immutable
artifacts. `VIGILO_RESPONSE_QUERY_PROFILE=raw` selects the preserved baseline
fixture, which expects no mapped configuration or retained response packets.
This is a test fixture choice, not a runtime compatibility mode.
