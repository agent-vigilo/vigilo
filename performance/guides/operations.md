# Operate the performance harness

[Performance](../README.md)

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

## Performance Test Tier

The service ownership/reset/cleanup integration test is explicit and opt-in:

```bash
cargo test -p xtask --locked --features performance-services --test performance_services -- --nocapture
```

It verifies a collector sentinel is visible once, absent after reset in the
next sample, and followed by exact resource cleanup. It is not part of normal
unit, PostgreSQL, migration, or end-to-end tiers.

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

With the [distributed test services](../../CONTRIBUTING.md#test-tiers) configured and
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
