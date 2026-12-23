# Dev Infrastructure

This directory defines two local Docker Compose topologies:

| Topology | Env file | Compose files |
| --- | --- | --- |
| Single database | `infra/dev/.env.single` | `infra/dev/docker-compose.single.yml` |
| Sharded database | `infra/dev/.env.sharded` | `infra/dev/docker-compose.single.yml` + `infra/dev/docker-compose.sharded.yml` |

There is no default `.env` file in this directory. Always pass `--env-file`
so the active topology is explicit.

Compose is idempotent for the same project and file set. Running the same
`docker compose up` command again reuses or recreates the same services; it
does not create a second copy of `postgres`, `coordinator`, or `worker`.

## Service Groups

- Infrastructure: `postgres`, `postgres-shard-001`, `rabbitmq`, `ceph`
- Bootstrap: `setup`, `setup-shard-001`, `configure-shard-001`
- Runtime: `agent`, `coordinator`, `worker`

Bootstrap services are one-shot jobs. Runtime services depend on bootstrap, so
starting `coordinator` or `worker` may also start setup/config services.
In the sharded topology, shard setup waits for primary setup so the shared
Cargo cache is not written by two setup jobs at once.

Compose passes configuration by service responsibility: all Vigilo services
receive database-client settings, only setup receives placement-bootstrap
settings, only the coordinator receives creation and coordinator settings, and
only coordinator and worker services receive `MESSAGING_URL`. This mirrors the
CLI command scopes and prevents unrelated configuration from becoming a
startup dependency.

## Agent Model

The `agent` service runs llama.cpp and expects this host file:

```text
models/qwen2.5-0.5b-instruct-q4_k_m.gguf
```

Set `VIGILO_AGENT_MODEL` in the selected env file when using a different GGUF
filename. Start database-only or bootstrap-only commands when you do not need
the local agent container.

## Single Database

Start Postgres, RabbitMQ, and local S3 storage:

```bash
docker compose --env-file infra/dev/.env.single \
  -f infra/dev/docker-compose.single.yml \
  up -d postgres rabbitmq ceph
```

Run setup:

```bash
docker compose --env-file infra/dev/.env.single \
  -f infra/dev/docker-compose.single.yml \
  up setup
```

Compose passes `--skip-evaluators` to its database setup jobs. The
[quickstart](../../web/docs/guides/getting-started.mdx#docker-compose-quickstart)
shows how to install the signed official collection and test the bundled
evaluator from inside Compose.

Start the full single-database runtime:

```bash
docker compose --env-file infra/dev/.env.single \
  -f infra/dev/docker-compose.single.yml \
  up -d
```

Host-side commands use published ports and the credentials in `.env.single`.
Load the environment before running Vigilo from your host. In Bash:

```bash
set -a
. infra/dev/.env.single
set +a
export VIGILO_SYSTEM_CONFIG="$PWD/System.toml"
```

In PowerShell:

```powershell
Get-Content infra/dev/.env.single | ForEach-Object {
  if ($_ -match '^([A-Z_][A-Z0-9_]*)=(.*)$') {
    Set-Item -Path "Env:$($Matches[1])" -Value $Matches[2]
  }
}
$env:VIGILO_SYSTEM_CONFIG = (Resolve-Path System.toml).Path
```

## Local Evaluator Bootstrap

The optional bootstrap exercises namespace-restricted publication with a
disposable key. Use the signed official collection for evaluation runs. To
exercise the publication path after the Compose database setup succeeds:

```bash
docker compose --env-file infra/dev/.env.single \
  -f infra/dev/docker-compose.single.yml run --rm local-bootstrap
```

Use the sharded stack's Compose files and environment file for that topology.
The bootstrap publishes `local/sentiment-basic-en:0.2.0` for registry tests.
Repeating it reuses a version with matching content. The quickstart and
[image editing example](../../example/image-edit/README.md) require the
official `vigilo` namespace installed by `vigilo setup`.

The provisioning service reaches PostgreSQL through the Compose volume's Unix
socket. It installs a capability for a passwordless, peer-authenticated login
that is restricted to publishing in `local`. The bootstrap signs an archive
with an in-memory ML-DSA-87 key. The publication transaction registers its
public key, verifies the signature, records the release, and revokes the key.
The regular `vigilo setup` command verifies official evaluator releases using
its bundled public key. See the [publishing guide](../../web/docs/guides/publishing.mdx#sign-and-publish-an-archive)
for operator-managed publisher keys.

Run `bash scripts/testing/local-bootstrap.sh` to exercise the bootstrap boundary
against disposable PostgreSQL and Ceph containers.

## Sharded Database

Start Postgres primary, Postgres shard, RabbitMQ, and local S3 storage:

```bash
docker compose --env-file infra/dev/.env.sharded \
  -f infra/dev/docker-compose.single.yml \
  -f infra/dev/docker-compose.sharded.yml \
  up -d postgres postgres-shard-001 rabbitmq ceph
```

Bootstrap both databases and register `shard_001` in the control DB:

```bash
docker compose --env-file infra/dev/.env.sharded \
  -f infra/dev/docker-compose.single.yml \
  -f infra/dev/docker-compose.sharded.yml \
  up setup setup-shard-001 configure-shard-001
```

Start the full sharded runtime:

```bash
docker compose --env-file infra/dev/.env.sharded \
  -f infra/dev/docker-compose.single.yml \
  -f infra/dev/docker-compose.sharded.yml \
  up -d
```

Host-side tests and CLI commands use published ports:

```bash
export DATABASE_URL=postgresql://postgres:password@localhost:5432/agent_vigilo
export VIGILO_TEST_SHARD_001_DATABASE_URL=postgresql://postgres:password@localhost:5433/agent_vigilo
export VIGILO_SHARD_001_DATABASE_URL=postgresql://postgres:password@localhost:5433/agent_vigilo
export MESSAGING_URL=amqp://guest:guest@localhost:5672
export VIGILO_STORAGE_CONFIG="$PWD/infra/dev/storage.toml"
export VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG="$PWD/infra/dev/registry-storage.toml"
```

Run integration tests against infrastructure and bootstrap services only. Stop
runtime services first so `coordinator` and `worker` do not mutate test runs:

```bash
docker compose --env-file infra/dev/.env.sharded \
  -f infra/dev/docker-compose.single.yml \
  -f infra/dev/docker-compose.sharded.yml \
  stop agent coordinator worker
```

Run the CI-equivalent routing test after exporting the host-side variables:

```bash
cargo test -p vigilo --locked --test multi_database_routing -- --nocapture
```

Run the end-to-end multi-database harness when RabbitMQ is also running and the
Wasm components have been built. The example targets use Python 3.

```bash
cargo build -p sentiment-basic-en -p image-exact -p response-resource-fixture -p case-asset-fixture --target wasm32-wasip2 --release --locked

VIGILO_E2E_MULTI_DATABASE=1 \
cargo test -p vigilo --locked --test multi_database_e2e -- --nocapture
```

To run just the video integrity test, append `media::video::` after
`--nocapture`. The local agent echoes a one-second MP4. A test-only Wasm
evaluator reads at most 64 KiB at a time and checks the media type, length
and BLAKE3 digest. The test covers buffered and streamed capture, including a
16 MiB streamed response with a raised Wasm budget. A complete but altered
clip scores `false`. Interrupted, oversized and wrong-type responses leave an
attempt record without a stored body or score.

The E2E harness uses a per-run `VIGILO_MQ_NAMESPACE`, so it does not consume
messages left by a previous local runtime stack.

The shared [System.toml](../../System.toml) selects the run and registry storage
bindings for host publication and runtime reads. [storage.toml](./storage.toml)
and [registry-storage.toml](./registry-storage.toml) describe the local Ceph
gateway and also supply bindings to the embedded API integration harnesses. Export
`DEV_S3_ACCESS_KEY_ID` and `DEV_S3_SECRET_ACCESS_KEY` from the selected env file
for host commands. The host reaches Ceph at `127.0.0.1:3900`. Inside
Compose, that address points back at the caller. The services use
`http://ceph:3900` for four distinct purposes.

| Container setting | Purpose |
| --- | --- |
| `VIGILO_S3_OWNER_ENDPOINT` | Dataset publication, run storage maintenance and retention |
| `VIGILO_S3_READ_ENDPOINT` | Input reads |
| `VIGILO_S3_RESPONSE_ENDPOINT` | Response writes and verification |
| `VIGILO_EVALUATOR_REGISTRY_ENDPOINT` | Evaluator publication, retrieval and registry retention |

All routes must reach the same physical storage as their respective host
bindings. If upload fails during the capability probe or the coordinator
reports a failed retention audit, check the owner route and Ceph health.
Changing the read route alone cannot fix a failed write.

When changing the development bucket, prefix or published port, update the
owner file to match. Coordinators and workers wait for healthy object storage.

## Local Object Storage

Both topologies include [Ceph Object Gateway](https://docs.ceph.com/en/tentacle/radosgw/)
backed by Ceph `v20.2.4`. A development image adds a pinned Python AWS SDK for S3
bucket bootstrap, readiness, and infrastructure tests. The container supervises
one monitor, manager, BlueStore OSD, and S3 gateway. It creates a local S3 user and
the bucket configured by `DEV_S3_ACCESS_KEY_ID`, `DEV_S3_SECRET_ACCESS_KEY`, and
`DEV_S3_BUCKET` in the selected env file. These are public development credentials.

Storage uses an 8 GiB sparse BlueStore file in the `agent_vigilo_ceph_data` named
volume; actual disk usage grows as data is written. No host disks, privileged
container, or host Ceph installation are required. The OSD targets 1 GiB memory;
allow approximately 4 GiB for the complete development service. The single-node,
single-copy layout provides no storage redundancy and is not a production
configuration. Ceph may report development-layout health warnings; Compose
readiness uses the signed S3 bucket check.

Development and performance stacks share the [Ceph configuration](ceph/ceph.conf).
The gateway uses `tcp_nodelay=1` to avoid delays when sending small response
bodies. Restart the Ceph service to pick up changes to this file.

- Host endpoint: `http://localhost:3900` (override `DEV_S3_PORT` if occupied).
- Container endpoint: `http://ceph:3900` on the Compose network.
- Default bucket: `vigilo-dev`.
- Clients use S3 path-style addressing and region `us-east-1`.

Start just object storage, without databases, Vigilo bootstrap jobs, or an agent
model (the first start builds the development image):

```bash
docker compose --env-file infra/dev/.env.single \
  -f infra/dev/docker-compose.single.yml \
  up -d ceph --build --wait --wait-timeout 240
```

The startup script uses a shared readiness deadline, reuses persisted cluster
identity, and checks stored user credentials. A daemon exit stops its peers;
shutdown waits for bounded cleanup. The healthcheck uses the AWS SDK to verify
that the configured credentials can access the configured bucket over S3.

Run the bounded S3 integration smoke suite:

```bash
docker compose --env-file infra/dev/.env.single \
  -f infra/dev/docker-compose.single.yml \
  exec -T ceph python3.12 /opt/vigilo-ceph/test-s3.py
```

To check response isolation, run the following test in the disposable
development gateway. It creates and removes two restricted users, a separate
bucket and an example prefix policy. It leaves the development bucket unchanged.

```bash
docker compose --env-file infra/dev/.env.single \
  -f infra/dev/docker-compose.single.yml \
  exec -T ceph python3.12 /opt/vigilo-ceph/test-response-scope.py
```

Run the Rust adapter acceptance suite from the host after starting Ceph:

```bash
. infra/dev/.env.single
export VIGILO_BLOB_TEST_ENDPOINT="http://127.0.0.1:$DEV_S3_PORT"
export VIGILO_BLOB_TEST_BUCKET="$DEV_S3_BUCKET"
export VIGILO_BLOB_TEST_ACCESS_KEY_ID="$DEV_S3_ACCESS_KEY_ID"
export VIGILO_BLOB_TEST_SECRET_ACCESS_KEY="$DEV_S3_SECRET_ACCESS_KEY"
export VIGILO_BLOB_TEST_INVALID_SECRET_ACCESS_KEY=deliberately-invalid
cargo test -p vigilo --locked --features blob-storage-services \
  --test blob_storage_services -- --nocapture
```

For dataset ingestion acceptance, also start the disposable PostgreSQL service,
set `DATABASE_URL`, and initialize it through `vigilo setup --skip-evaluators`.
Then run:

```bash
cargo test -p vigilo --locked --features blob-storage-services \
  --test dataset_ingestion_services -- --nocapture
```

This tier terminates its own upload and run-plan CLI processes, resumes recorded
work, checks frozen inputs and dispatch isolation, and verifies cleanup through
real PostgreSQL and Ceph. Cleanup targets only each invocation's exact run/upload
IDs and recorded object keys, including deliberately finalized fixtures. The plan
test seeds evaluator registry metadata for resolution; it does not execute Wasm.
See [Dataset Ingestion](https://agentvigilo.com/docs/architecture/case-storage/ingestion)
for the owner configuration and production command contract.

These variables select the test endpoint; they do not configure runtime commands.
The suite creates unique namespaces, checks real signing and immutable replay,
injects bounded transport faults, and removes only its exact keys. Missing test
configuration fails rather than silently skipping. `ceph_fault_contract` requires
the disposable local HTTP endpoint.

To verify service restart persistence, set `VIGILO_BLOB_TEST_RESTART_CONTAINER`
to the exact disposable Ceph container name and select `signed_storage_contract`.
Use a fixed, unused loopback port for `DEV_S3_PORT` when starting this stack.
Docker can reassign an automatic port on restart, leaving the client connected
to the old address. Run the restart test without other users of the service.
For AWS acceptance, set the endpoint variable to `aws`, select
`signed_storage_contract`, and supply a disposable general-purpose bucket with Object Lock enabled,
`VIGILO_BLOB_TEST_REGION`, and credentials scoped to that test namespace. Temporary
credentials also use `VIGILO_BLOB_TEST_SESSION_TOKEN`. Do not set the restart
container variable for AWS. A local Ceph pass does not establish AWS acceptance
or production Ceph redundancy.

With the AWS CLI installed, connect from the repository root:

```bash
. infra/dev/.env.single
export AWS_ACCESS_KEY_ID="$DEV_S3_ACCESS_KEY_ID"
export AWS_SECRET_ACCESS_KEY="$DEV_S3_SECRET_ACCESS_KEY"
export AWS_DEFAULT_REGION=us-east-1

aws --endpoint-url "http://localhost:$DEV_S3_PORT" \
  s3api list-objects-v2 --bucket "$DEV_S3_BUCKET" --max-keys 10
```

Use `.env.sharded` and the sharded overlay instead for that topology. The selected
env file supplies Compose settings; it does not automatically export credentials
to host clients. Data survives container recreation and ordinary `down`;
`down -v` deletes it. Changing credentials for an initialized volume fails
startup rather than silently rotating the existing user's keys.

Both local stacks create a versioned Ceph bucket with Object Lock enabled.
Readiness fails for an existing bucket without these capabilities. Keep that
bucket intact and select a fresh `DEV_S3_BUCKET` for a new disposable stack.
Retained test versions use seven days of governance protection. A key-only
delete can hide a version without freeing space. Destroying a disposable
volume destroys the entire store, including protected records.
`DEV_S3_*` settings configure the development endpoint and its credentials.
Each provider is validated through the same
[storage contract](https://agentvigilo.com/docs/architecture/case-storage/);
local smoke tests exercise the Ceph endpoint.

## Runtime Dependencies

This command starts the runtime services:

```bash
docker compose --env-file infra/dev/.env.sharded \
  -f infra/dev/docker-compose.single.yml \
  -f infra/dev/docker-compose.sharded.yml \
  up -d agent coordinator worker
```

Compose may also start `setup`, `setup-shard-001`, `configure-shard-001`,
`postgres`, `postgres-shard-001`, and `rabbitmq` because they are dependencies.
That is expected. `postgres` and `postgres-shard-001` are shared database
services, not separate databases for the coordinator and worker.

Inside containers, database URLs use Compose DNS names:

```text
postgres:5432
postgres-shard-001:5432
rabbitmq:5672
```

Host-side tests and CLI commands use `localhost` and the published ports.

## Reset

Use the same file set for shutdown that you used for startup.

Single database:

```bash
docker compose --env-file infra/dev/.env.single \
  -f infra/dev/docker-compose.single.yml \
  down --remove-orphans
```

Sharded database:

```bash
docker compose --env-file infra/dev/.env.sharded \
  -f infra/dev/docker-compose.single.yml \
  -f infra/dev/docker-compose.sharded.yml \
  down --remove-orphans
```

Add `-v` when you need fresh databases, queues, and object storage:

```bash
docker compose --env-file infra/dev/.env.sharded \
  -f infra/dev/docker-compose.single.yml \
  -f infra/dev/docker-compose.sharded.yml \
  down -v --remove-orphans
```

If a setup job failed while Cargo was downloading crates, clear only the Cargo
registry cache and rerun setup:

```bash
docker compose --env-file infra/dev/.env.sharded \
  -f infra/dev/docker-compose.single.yml \
  -f infra/dev/docker-compose.sharded.yml \
  down --remove-orphans

docker volume rm agent_vigilo_dev_agent_vigilo_cargo_registry
```
