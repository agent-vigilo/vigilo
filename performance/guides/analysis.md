# Analyze performance

[Performance](../README.md)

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

1. Run the affected correctness tiers from the [test-tier guide](../../CONTRIBUTING.md#test-tiers).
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
