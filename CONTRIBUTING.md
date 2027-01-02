# Contributing to Agent Vigilo

Run the commands in this guide from the repository root. See the [development infrastructure](infra/dev/README.md) for local services and [Releasing Vigilo](.github/RELEASING.md) for the crate release procedure.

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
cargo test -p vigilo --locked --test cli_grammar
cargo test -p vigilo --locked --test evaluator_publication_id --test evaluator_transfer
```

The [publication ID vectors](vigilo/fixtures/examples/evaluator-publication-id/README.md)
specify the expected byte frames. Library tests compare the encoder with these
frames and a deterministic 4,096-case corpus. The service-free
`evaluator_publication_id` target checks the public library, local CLI,
signature validation and package mutations. The `evaluator_transfer` target
checks complete offline bundles, external trust and filesystem boundaries. Use the same commands and
unchanged fixtures on each platform. Keep the WIT contract and vector files
byte-exact. A changed WIT digest changes the package commitment.

The native jobs check Linux and Windows on x86_64 and macOS on arm64.
Each records its runner architecture, Rust host and Cargo version. Linux
collects coverage for the dedicated integration target. To run the focused
checks on a native host with Python 3.12 or later, use

```bash
rustc -vV
cargo -V
cargo test -p vigilo --locked --lib publication_id_
cargo test -p vigilo --locked --test evaluator_publication_id --test evaluator_transfer
cargo fetch --locked
python3 scripts/releases/verify_package.py --identity-only --allow-dirty
```

Omit `--allow-dirty` on a clean checkout. After dependency preparation the
verifier runs offline. It extracts the crate outside the workspace, checks
all 28 frozen frames and IDs, and runs the dedicated integration target
against the extracted code. A separate Rust consumer links to the extracted
library. It and the packaged CLI verify the same 27 standalone archives
against the frozen IDs. The companion example needs external objects, so
its frame is checked by the library. The database and storage tiers cover
live publication, companion recovery, uniqueness and restricted access.
The focused command cannot produce release artifacts.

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

This tier checks Ceph persistence and transport faults. Dataset ingestion and
evaluator registry tests also need a dedicated disposable PostgreSQL server.
Run `setup` against the control database and its server's `template1` as in the
[storage job](.github/workflows/build.yaml). Parallel migrations can exhaust the
server's shared lock table. Only migrate `template1` on a disposable server
because every new database inherits its schema.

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

### Local evaluator distribution rehearsal

Use a local Docker socket, recent Docker Compose, Bash, GNU `timeout`, Python
3.10+, `b3sum` and OpenSSL with ML-DSA-87. Cache the Cargo dependencies,
`postgres:16-alpine`, the registry digest pinned in the script and a Ceph
image built from `infra/dev/ceph`. Set `VIGILO_TEST_CEPH_IMAGE` to that local
image name.

```bash
cargo build --offline --locked --release -p vigilo --bin vigilo
cargo build --offline --locked --release -p sentiment-basic-en --target wasm32-wasip2
bash scripts/testing/evaluator-oci.sh
```

The rehearsal sends a signed evaluator through a disposable OCI registry,
publishes the retrieved archive locally and runs the Wasm. A separate test
checks signed collection installation. The gateway simulates authorization,
redirects and rate limits. Hosted permissions and TLS require separate checks.

The OCI read tier runs independently with Docker, Python 3.10+, `b3sum`,
OpenSSL with ML-DSA-87 and the cached registry image pinned in
`scripts/testing/evaluator_oci_reads.py`.

```bash
cargo test --offline -p vigilo --locked --features evaluator-oci-services --test evaluator_oci_services -- --nocapture
```

It publishes fixtures to a disposable loopback registry, runs garbage
collection and checks pinned reads against the offline mirror. It advances
the signed directory between list requests and checks that a continuation
stays on its original snapshot while a fresh request sees the new head.
The operations client checks replay, rollback, forks and signed catch-up at
16 and 17 successors. The tier compares browse, show and resolution results
across both sources and cancels stalled reads.
Separate loopback origins exercise token scope, redirects, range validation and
retry budgets. The tier [measures pinned directory reads](performance/benchmarks/asset-storage/oci-callers.md)
after checking exact selection and accounting on both backends. During
preflight the gateway permits only directory metadata and original proof
reads, including on failure paths. The fixture checks that Docker removes
its container.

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
The [performance recovery workload](performance/guides/operations.md#reliability-runs)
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
Development builds can omit official trust. Requesting a binary or checksum
output requires both [public key sets](vigilo/trust/README.md) in the checkout
and identical files in the crate. The packaged library checks the embedded
authorities with the official CLI's verifier. Keep signing keys out of the
checkout and the package.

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
all eleven reports, requires at least 80% aggregate line
coverage, and uploads that report under the `rust-all` Codecov flag. Project
coverage and the repository badge therefore reflect code reached through unit,
integration, and distributed runtime tests.
Only PostgreSQL test fixture sources are excluded; production query and table
modules remain in the coverage denominator.

SQLx creates each isolated PostgreSQL test database with `CREATE DATABASE`,
which clones PostgreSQL's built-in `template1` database. The PostgreSQL and storage
coverage jobs each migrate `template1` once, so tests validate the recorded migrations
instead of rebuilding every partition and index. The separate migration job
applies the complete migration set to an empty database. The
[migration layout](vigilo/migrations/README.md) documents dependency order and file ownership.

Accumulate the same reports locally after starting the services and setting the
environment variables required by each tier:

```bash
cargo llvm-cov clean --workspace
cargo llvm-cov --no-report -p vigilo --locked --test evaluator_publication_id --test evaluator_transfer
cargo llvm-cov --no-report --workspace --locked --lib --bins
cargo llvm-cov --no-report -p vigilo --locked --test cli_grammar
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
