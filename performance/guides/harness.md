# Harness configuration and workloads

[Performance](../README.md)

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

Service workloads selected by `run` or `compare` require the
`cli.resource-first.v1` capability on each
snapshot. `cargo perf build` probes publisher-key registration, database
activation, run export, shard movement and rebalance before recording it.
Each snapshot must also include migration
`0047_record_evaluator_publication_signatures.sql` in its frozen migrations
for signed evaluator publication. If either requirement is missing, the
harness stops before provisioning services. Build a fresh snapshot in a separate
directory. The startup workload
only requires the root help command. The asset scale matrix takes a binary
directly and checks `dataset UPLOAD_ID resume` before provisioning services.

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

See [`schemas/README.md`](../schemas/README.md) for the registry, profile,
environment, and generated-artifact field reference.

## Profiles

| Profile | Purpose |
| --- | --- |
| `developer-v1` | Fast local diagnosis of explicitly selected workloads using two balanced blocks. |
| `ingestion-reference-v1` | Creation from finalized dataset references, without submitting source files again. |
| `creation-query-v1` | 50,000-case fresh, reused-source and finalized-reference creation with absolute SQL statement budgets. |
| `creation-query-matrix-v1` | File/checkpoint/index-page boundaries, gates, separate execution databases and four concurrent creators. |
| `creation-assets-v1` | Fresh publication and exact reuse with matched text controls, shared files and distinct files. Checks [SQL overhead and batch counts](results.md#creation-statement-budgets). |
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
