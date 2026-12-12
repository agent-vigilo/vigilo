[![Build](https://github.com/agent-vigilo/vigilo/actions/workflows/build.yaml/badge.svg?event=pull_request)](https://github.com/agent-vigilo/vigilo/actions/workflows/build.yaml)
[![Coverage Status](https://codecov.io/gh/agent-vigilo/vigilo/graph/badge.svg?token=CL93O7DW9C)](https://codecov.io/gh/agent-vigilo/vigilo)
[![Crates.io](https://img.shields.io/crates/v/vigilo.svg)](https://crates.io/crates/vigilo)
[![Documentation](https://img.shields.io/badge/docs-agentvigilo.com-blue.svg)](https://agentvigilo.com/docs/guides/getting-started)
[![FSL-1.1-ALv2 licensed](https://img.shields.io/badge/license-FSL--1.1--ALv2-blue.svg)](LICENSE)

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="web/static/img/logo-dark.svg" />
    <img src="web/static/img/logo.svg" alt="Agent Vigilo logo" width="160" height="95" />
  </picture>
</p>

# Agent Vigilo

**Distributed AI evaluation infrastructure and deployment gating for generative AI systems.**

Agent Vigilo provides versioned WASM evaluators, durable evaluation runs, worker/coordinator execution, normalized results, and pass/fail gates that can sit in CI or release workflows.

It focuses on the parts of AI evaluation that become hard as systems grow: idempotent distributed work, durable event delivery, evaluator isolation, retry-safe persistence, and auditable results.

## Why It Matters

- **Run evaluations like infrastructure**: Immutable datasets and run plans in object storage, PostgreSQL-backed state, RabbitMQ work distribution, and Rust workers.
- **Ship versioned evaluators**: publish WASI Preview 2 WebAssembly evaluators with strict WIT contracts.
- **Protect the runtime**: Wasmtime fuel, memory, timeout, log, and concurrency limits isolate evaluator execution.
- **Protect evaluation traffic** with post-quantum TLS on supported standalone connections. [Verified connections](web/docs/architecture/security.mdx#verified-connections).
- **Avoid lost events**: durable outbox ledger plus hot delivery queue, RabbitMQ publisher confirms, and idempotency keys.
- **Gate deployments**: turn evaluator measurements and host-owned profile policy into dimension scores, total aggregate scores, and auditable release decisions.

## Harnesses And Evaluators

The **Direct Probe (Direct Execution of Target Agent)** harness invokes the target
and captures evidence. A **Delegated Trial (Harness-Orchestrated Session)** gives
the interaction to a separate harness and collects its evidence. Both support
inline or polling completion through the CLI, and callback completion through the
library. **Deterministic (Code Scorer)** and **Model-as-a-Judge** evaluators
measure evidence. Host policy owns normalization and release gates.
See the [canonical vocabulary](https://agentvigilo.com/docs/glossary#harnesses-and-evaluators)
for session ownership, evaluator types and completion-delivery boundaries.

## How Results Are Calculated

Each evaluator invocation returns one measurement or abstention plus optional diagnostics. The profile binding owns normalization, threshold, dimension, weight, requiredness, and blocking policy. Missing, errored, abstained, duplicated, or invalid required output produces an errored execution aggregate with no score. An execution passes when completeness is satisfied, `aggregate_score >= min_execution_score`, and the configured blocking policy permits it.

Run scorecard gates enforce dimension or evaluator thresholds across the full run, including configured case-group and tag slices. Shards publish bounded rollups; the coordinator merges those rollups and persists the authoritative scorecard without scanning execution rows centrally.

See [Measurement Normalization](web/docs/configuration/measurement-normalization.mdx) for copyable binary, numeric, curve, threshold, and ordinal policy examples.

A run completes after exact chunk settlement, including when retained results are partial. Missing coverage or failed evaluation policy fails the release gate. Immutable admission conflicts can mark the run failed before dispatch.

## Start Here

- [Docker Compose quickstart](https://agentvigilo.com/docs/guides/getting-started#docker-compose-quickstart) runs your first evaluator in about five minutes with cached images and a cached build.
- [Use your own services](https://agentvigilo.com/docs/guides/getting-started#use-your-own-services) with the installed CLI and a `System.toml` for your deployment.
- [CLI reference](https://agentvigilo.com/docs/guides/cli-reference): canonical commands for evaluators, runs, databases, and rebalancing.
- [Architecture overview](https://agentvigilo.com/docs/architecture/structure/): containers, components, flows, and state diagrams.
- [Scale-out and shard migration](https://agentvigilo.com/docs/architecture/scaling): 128 logical run shards and expansion guidance.
- [Worker runtime](https://agentvigilo.com/docs/architecture/structure/components/worker/): chunk claiming, evaluator execution, and result persistence.
- [Runtime settings](https://agentvigilo.com/docs/configuration/runtime-settings): service connections, TLS policy, and worker limits.
- [Outbox lifecycle](https://agentvigilo.com/docs/architecture/state/outbox-lifecycle/): durable event publication and retry behavior.
- [Publishing evaluators](https://agentvigilo.com/docs/guides/publishing): build and publish versioned WASM evaluators.
- [Evaluator compatibility](https://agentvigilo.com/docs/guides/evaluator-compatibility): versioned WIT ABIs, host adapters, and immutable run pinning.

## Core Stack

Rust, Tokio, PostgreSQL, SQLx, RabbitMQ, S3-compatible object storage, Wasmtime, WASI Preview 2, WIT, Docusaurus.

## Development Checks

GitHub Actions is the source of truth for build verification. To install the optional local Git hooks:

```bash
chmod +x scripts/hooks/pre-commit scripts/hooks/pre-push
git config core.hooksPath scripts/hooks
```

### Test Tiers

| Tier | Scope | Required services | GitHub Actions job |
| --- | --- | --- | --- |
| Unit and contract | Service-free Rust behavior across the workspace | None | `Unit and Contract Tests` |
| Database integration | SQL, migrations, transactions, advisory locks, leases, concurrency, and portable evaluator publication | One PostgreSQL server; `DATABASE_URL` must use a role that can create test databases. Portable publication also uses the built evaluator Wasm fixture | `Database Integration Tests` |
| Migration | Greenfield schema application through the CLI setup path | One fresh PostgreSQL database | `Migration Tests` |
| End-to-end | Routing and the real distributed runtime across process and protocol boundaries | Two PostgreSQL servers, RabbitMQ, S3-compatible object storage, evaluator Wasm, and the test HTTP agent | `End-to-End Tests` |
| Blob storage integration | Signed object I/O, transport faults, upload/run-plan recovery, and exact cleanup | PostgreSQL and disposable Ceph Object Gateway | `Blob Storage Integration Tests` |
| Performance service integration | Perf topology ownership, collector reset, and cleanup integration | Docker Engine with Compose; images are declared in `infra/performance/compose.yml` | `Performance Service Integration Tests` |
| Evaluator compatibility | Fixture-backed evaluator ABI and portable artifact compatibility | Built Wasm fixtures; no live services | `Evaluator Compatibility Tests` |
| Documentation | Website typecheck and production build | Node.js and installed website dependencies | `Documentation Checks` |

Run the service-free tier with:

```bash
cargo test --workspace --locked --lib --bins
```

The repository-local performance harness is a separate opt-in workflow. Its
static check remains service-free and validates that performance tooling stays
out of the shipped dependency graph:

```bash
cargo perf check
```

The explicit live-service integration tier is:

```bash
cargo test -p xtask --locked --features performance-services --test performance_services -- --nocapture
```

It is feature-gated and therefore does not expand normal workspace, database,
migration, or end-to-end test commands. Build, workload, artifact, and
isolation details are in [`performance/README.md`](performance/README.md).

The signed object-storage tier is also explicitly opt-in. Configure the endpoint,
bucket, and credentials using the [development storage instructions](infra/dev/README.md#local-object-storage), then run:

```bash
cargo test -p vigilo --locked --features blob-storage-services --test blob_storage_services -- --nocapture
```

This tier checks Ceph persistence and transport faults. Dataset ingestion also
uses a disposable PostgreSQL database initialized through `setup`:

```bash
cargo build -p sentiment-basic-en --target wasm32-wasip2 --release --locked
cargo test -p vigilo --locked --features blob-storage-services --test dataset_ingestion_services -- --nocapture
```

Set `VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG` to a registry owner TOML for
tests that publish evaluators or stage Wasm, including dataset run planning,
evaluator operations, and multi-database routing.

The ingestion tier kills and resumes real upload and run-plan CLI processes,
checks frozen inputs and finalized reuse, verifies the dispatch boundary, and
checks exact cleanup. The evaluator registry tier uses the same services to
verify versioned asset access, removed-release retention, signed uploads,
exact archive retention, concurrent publication, and bounded cleanup.

```bash
cargo build -p response-resource-fixture --target wasm32-wasip2 --release --locked
cargo test -p vigilo --locked --features blob-storage-services --test evaluator_registry_services -- --nocapture
```

These storage tiers contribute to the same aggregate
coverage report and 80% gate.

Agent and evaluator HTTP transport tests use disposable loopback servers and run separately
from service-free tests:

```bash
cargo test -p vigilo --locked --features agent-http-services --test agent_http_services
cargo build -p http-request-fixture --locked --target wasm32-wasip2 --release
cargo test -p vigilo --locked --features evaluator-http-services --test evaluator_http_services
```

The public evaluator-operation tier also requires disposable PostgreSQL and the
existing sentiment and HTTP Wasm fixtures:

```bash
cargo build -p sentiment-basic-en -p http-request-fixture --locked --target wasm32-wasip2 --release
cargo test -p vigilo --locked --features evaluator-http-services --test evaluator_operations_services -- --nocapture
```

It verifies immutable publication, caller-bound registry access and test-specific
HTTP policy/credentials through the public library. CI includes these transport
and operation tests in the end-to-end coverage report and the same 80% gate.

### Native service TLS qualification

Run the evaluator release downloader and SDK credential bootstrap against
disposable TLS peers without contacting external services:

```bash
cargo test -p vigilo --locked --features bootstrap-tls-services --test bootstrap_tls_services -- --nocapture
```

The probes report which TLS 1.3 key-exchange groups each client accepts and
check hostname and certificate verification. The credential probe also verifies
that credentials obtained from its fixture sign a separate object-storage request.

Run each opt-in check independently. The runner requires Bash, Python 3, GNU
`timeout`, Docker, and an OpenSSL build that supports `X25519MLKEM768`,
`MLKEM1024`, and `ML-DSA-87`. Make the local images `postgres:18.6` and
`rabbitmq:4.4.1-management` available for their respective checks. The Ceph
check builds the development gateway image and requires the `wasm32-wasip2`
Rust target for the registry fixture.

```bash
bash scripts/testing/native-tls-qualification.sh postgres
bash scripts/testing/native-tls-qualification.sh rabbitmq
bash scripts/testing/native-tls-qualification.sh ceph
bash scripts/testing/native-tls-qualification.sh deployment
```

Each run uses disposable loopback listeners and generated certificates. The
PostgreSQL check runs Vigilo setup with hostname and certificate verification.
It checks the server's key-exchange allowlist and records whether the Vigilo
client can use the strict listener. PostgreSQL enforces the key-exchange
minimum on the listener. The RabbitMQ check runs a one-shot Vigilo worker on
native AMQPS and verifies the negotiated algorithms and peer rejection. The
Ceph check exercises signed reads and writes on native RGW TLS listeners. It
also uses a disposable PostgreSQL registry to issue and finish presigned
uploads on both strict and hybrid listeners and verify that each rejects a
classical uploader.
The deployment check runs the cross-shard evaluation and JSONL export against
two PostgreSQL servers, RabbitMQ, Ceph, and a test agent. Each listener uses
ML-DSA-87 server authentication. RabbitMQ and Ceph use the strict `cnsa2`
profile. PostgreSQL and the test agent use hybrid key exchange. The shard
also requires an ML-DSA-87 TLS client certificate.
The [performance recovery workload](performance/README.md#reliability-runs)
checks a broker restart with the worker and coordinator kept running.
Logs are stored under `target/tls-qualification/`.

Use the database connection settings from `.github/workflows/build.yaml` for
`DATABASE_URL`; direct fixture SQL needs the same explicit connection defaults as
the runtime. Run every PostgreSQL-backed SQLx test with:

```bash
cargo test -p vigilo --locked --lib -- --ignored --nocapture --test-threads=4
```

Within the `vigilo` library target, `#[ignore]` is reserved for this database
integration tier so the command remains complete.

The independent library consumer fixture lives in `vigilo/tests/fixtures/library-consumer`.
CI seeds its lockfile from the workspace lockfile and builds it as a separate package
using only the supported public API. It checks typed operation results, `Send`
futures and host resolver implementations across run, export, dataset, evaluator
and daemon interfaces. These service-free checks construct and drop I/O futures;
the named integration tiers verify live authority, persistence and execution.

The crate release workflow also verifies the actual package outside the checkout,
including its library/binary tests and operation doctests. With Python 3.12+, run:

```bash
cargo fetch --locked
python3 scripts/releases/verify_package.py --allow-dirty
```

The verification step runs offline after dependency preparation and does not publish.

The end-to-end tier runs `multi_database_routing` and `multi_database_e2e`
separately because they require the complete distributed dependency set. The
workflow builds the evaluator Wasm and supplies the required database,
messaging, storage-owner configuration (`VIGILO_STORAGE_CONFIG`), and opt-in environment variables.
CI runs worker storage cases in their own job, distributes the remaining
`multi_database_e2e` cases across three runners, and runs routing, HTTP transport,
and evaluator registry checks in separate jobs. Each group contributes a
required report to aggregate coverage.
It exercises the public hosted library with restricted database roles, injected
resources, two owners, concurrent coordinators and workers, forged queue hints,
pause/resume, revocation, and lease recovery. Synthetic row policies belong to the
test fixture; they are not installed by the runtime.

The pre-commit hook runs nightly rustfmt only. The pre-push hook runs clippy, the service-free Rust tier, and the web typecheck. Database integration, blob storage integration, performance service integration, migration, end-to-end, evaluator compatibility, and documentation checks run as separate required CI jobs.

Run the affected distributed scenario locally before pushing runtime or fixture
changes. The shared runner builds the Wasm fixture, waits for test services on
disposable loopback ports, and migrates one database template on each
PostgreSQL server. Tests clone those templates into isolated databases. The
runner fails if the requested test is absent. It requires Bash 4 or later,
Python 3, Docker Compose, and the `wasm32-wasip2` Rust target.
Coverage runs also require `cargo-llvm-cov` and the `llvm-tools-preview` component.

```bash
bash scripts/testing/distributed-e2e.sh --exact unavailable_shard_does_not_block_healthy_placement_work
bash scripts/testing/distributed-e2e.sh --coverage distributed-2
```

The coverage command selects the same tests as the corresponding CI job and
uses the same four test threads. Use
`--coverage all` to run every distributed scenario in one local pass. Each run
records the selected tests and output under `target/e2e-logs/`. CI failures
include a replay command and attach the logs to the failed job.

The unit and contract, performance service integration, database integration,
blob storage integration, and end-to-end jobs collect coverage in parallel. The
Linux unit pass includes the service-free performance contract check; Docker-backed
service ownership tests run in their own integration job. A final job merges
the five reports, requires at least 80% aggregate line
coverage, and uploads that report under the `rust-all` Codecov flag. Project
coverage and the repository badge therefore reflect code reached through unit,
integration, and distributed runtime tests.
Only PostgreSQL test fixture sources are excluded; production query and table
modules remain in the coverage denominator.

SQLx creates each isolated PostgreSQL test database with `CREATE DATABASE`,
which clones PostgreSQL's built-in `template1` database. The PostgreSQL coverage
job migrates `template1` once, so each test validates the recorded migrations
instead of rebuilding every partition and index. The separate migration job
applies the complete migration set to an empty database. The
[migration layout](vigilo/migrations/README.md) documents dependency order and file ownership.

Accumulate the same reports locally after starting the services and setting the
environment variables required by each tier:

```bash
cargo llvm-cov clean --workspace
cargo llvm-cov --no-report --workspace --locked --lib --bins
cargo llvm-cov run --no-report -p xtask --locked -- perf check
cargo llvm-cov --no-report -p xtask --locked --features performance-services --test performance_services -- --nocapture
cargo llvm-cov --no-report -p vigilo --locked --features blob-storage-services --test blob_storage_services -- --nocapture
cargo llvm-cov --no-report -p vigilo --locked --features blob-storage-services --test dataset_ingestion_services -- --nocapture
cargo llvm-cov --no-report -p vigilo --locked --features blob-storage-services --test evaluator_registry_services -- --nocapture
cargo llvm-cov --no-report -p vigilo --locked --features agent-http-services --test agent_http_services
cargo llvm-cov --no-report -p vigilo --locked --features evaluator-http-services --test evaluator_http_services
cargo llvm-cov --no-report -p vigilo --locked --features evaluator-http-services --test evaluator_operations_services
cargo llvm-cov --no-report -p vigilo --locked --lib -- --ignored --nocapture --test-threads=4
cargo llvm-cov --no-report -p vigilo --locked --test multi_database_routing -- --nocapture
VIGILO_E2E_MULTI_DATABASE=1 cargo llvm-cov --no-report -p vigilo --locked --test multi_database_e2e -- --nocapture
cargo llvm-cov report --fail-under-lines 80 --ignore-filename-regex '[/\\]postgres_tests(\.rs|[/\\])' --lcov --output-path lcov.info
```

The integration commands require the database, messaging, evaluator Wasm, and
test agent dependencies described above. Configure the repository secret
`CODECOV_TOKEN` for the aggregate CI upload.

## Crate Releases

**Build** runs on pull requests to `main`. Publishing a GitHub release tagged
`vX.Y.Z` runs **Publish Vigilo Crate**. It checks the tag against
`vigilo/Cargo.toml` and reuses a successful **Build** only if it tested the exact
tagged commit. If verification is missing, the release runs **Build** before
publishing any artifacts. It publishes or reuses a signed core evaluator
collection, verifies that the packaged CLI installs it into a clean registry,
and publishes the `vigilo` crate. The release run records the collection it
verified.

Configure the GitHub environment `crates-io` with the required reviewers and
release-tag deployment restrictions for your repository. Add the secret
`CARGO_REGISTRY_TOKEN` with a crates.io token authorized to publish `vigilo`.
The token is exposed only to the publish step. Referencing an environment in the
workflow does not configure its protection rules.

Release procedure:

1. Commit the release changes, including the crate version and lockfile. Run
   `bash scripts/testing/distributed-e2e.sh --coverage all` on that commit
   before pushing it.
2. Wait for the pull request's **Build** to pass, then merge it.
3. Tag the landed commit as `vX.Y.Z` and publish its GitHub release.
4. Approve the `crates-io` environment deployment when required, then check the
   publish job's result.

Rerunning the job skips a version already present on crates.io. Registry errors
fail the job instead of being treated as an absent version. To verify locally
without uploading, run `cargo publish -p vigilo --dry-run --locked`.

The crate workflow calls **Release Core Evaluators** to build and sign the
collection. [Publishing Evaluators](https://agentvigilo.com/docs/guides/publishing#core-evaluators).

## Project Status

Agent Vigilo is an active systems project focused on reliable AI evaluation, LLM evaluation workflows, agent testing, and deployment gates. The implementation favors explicit contracts, durable state transitions, and operational diagrams over black-box orchestration.

## License

Agent Vigilo is source-available under the [Functional Source License, Version 1.1,
ALv2 Future License (FSL-1.1-ALv2)](LICENSE). Internal use and self-hosting are
permitted; competing commercial offerings are restricted by the license. Each
version becomes available under Apache 2.0 two years after it is first made available.

Public evaluators and templates under [`evaluators/`](evaluators/LICENSE), and
interface definitions under [`vigilo/wit/`](vigilo/wit/LICENSE), are licensed under
Apache 2.0. They can be used, modified, and redistributed commercially under those
terms. Independently authored evaluators choose their own licenses.

The root `LICENSE` governs the remaining repository-owned content. Crate-local
license copies and evaluator collection licenses are checked against their
respective authoritative license files in CI. Third-party components retain their
own licenses.
