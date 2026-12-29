#!/usr/bin/env bash
# Exercise the dev-only signing boundary on disposable PostgreSQL and Ceph.
set -euo pipefail
cd "$(dirname "$0")/../.."

scratch=$(mktemp -d)
project="vigilo-bootstrap-test-${scratch##*.}"
project=${project,,}
export VIGILO_CONTAINER_DATABASE_URL='postgresql://postgres:password@postgres:5432/agent_vigilo'
export DEV_S3_ACCESS_KEY_ID=vigilo-bootstrap-test DEV_S3_SECRET_ACCESS_KEY=vigilo-bootstrap-fixture-key
export DEV_S3_BUCKET=vigilo-dev
unset VIGILO_CONTROL_DATABASE_ALIAS VIGILO_DEFAULT_SHARD_DATABASE_ALIAS VIGILO_SHARD_ASSIGNMENT_POLICY
cat >"$scratch/compose.yml" <<'YAML'
services:
  setup:
    environment:
      CARGO_PROFILE_DEV_DEBUG: "0"
  local-bootstrap:
    environment:
      CARGO_PROFILE_DEV_DEBUG: "0"
  postgres:
    ports: !reset []
  ceph:
    ports: !reset []
YAML

compose() {
    docker compose -p "$project" --env-file infra/dev/.env.single \
        -f infra/dev/docker-compose.single.yml -f "$scratch/compose.yml" \
        --profile local-bootstrap "$@"
}

cleanup() {
    local result=$?
    trap - EXIT
    if (( result )); then
        compose logs --tail 20 postgres local-bootstrap-provision >&2 || true
    fi
    compose down --volumes --remove-orphans --rmi local >/dev/null || result=1
    rm -rf -- "$scratch"
    exit "$result"
}
trap cleanup EXIT

reject() {
    local expected=$1
    shift
    if "$@" >"$scratch/rejection.log" 2>&1 || ! grep -Eq "$expected" "$scratch/rejection.log"; then
        cat "$scratch/rejection.log" >&2
        printf 'Expected rejection with %s\n' "$expected" >&2
        return 1
    fi
}

db() {
    compose exec -T -u postgres postgres psql -XAt -v ON_ERROR_STOP=1 -d agent_vigilo -c "$1"
}

bootstrap_sql() {
    compose run --rm -T --no-deps --user 0:0 --entrypoint psql local-bootstrap-provision \
        -X -h /var/run/postgresql -U vigilo_local_bootstrap -d agent_vigilo -v ON_ERROR_STOP=1 -c "$1"
}

counts() {
    db 'SELECT (SELECT count(*) FROM evaluator_publisher_keys),
               (SELECT count(*) FROM evaluator_package_releases),
               (SELECT count(*) FROM evaluator_package_claims)'
}

compose up -d --wait --wait-timeout 240 postgres ceph
compose run --rm -T --no-deps setup
[[ $(db "SELECT to_regnamespace('vigilo_dev_bootstrap') IS NULL AND NOT EXISTS
              (SELECT FROM pg_roles WHERE rolname='vigilo_local_bootstrap')") == t ]]

# Exercise the gate after successful peer authentication to a standard schema.
db 'CREATE ROLE vigilo_local_bootstrap LOGIN NOINHERIT PASSWORD NULL' >/dev/null
reject 'local bootstrap capability is absent' \
    compose run --rm -T --no-deps local-bootstrap
[[ $(counts) == '0|0|0' ]]
compose exec -T ceph python3.12 -c '
import os, sys
from contextlib import closing
sys.path.insert(0, "/opt/vigilo-ceph")
from bucket import client
with closing(client()) as s3:
    assert s3.list_objects_v2(Bucket=os.environ["DEV_S3_BUCKET"], MaxKeys=1)["KeyCount"] == 0
'

reject 'Invalid Argument: --local-evaluator' \
    compose run --rm -T --no-deps --entrypoint target/debug/vigilo local-bootstrap \
    setup --local-evaluator fixture

# Configuration passed from the host cannot retarget the database or object upload.
compose run --rm -T -e DATABASE_URL=postgresql://invalid@127.0.0.1:1/wrong \
    -e PGHOST=wrong.invalid -e VIGILO_EVALUATOR_REGISTRY_ENDPOINT=http://127.0.0.1:1 \
    local-bootstrap
[[ $(counts) == '1|1|1' ]]
[[ $(db 'SELECT count(*) FROM vigilo_dev_bootstrap.staged_keys') == 0 ]]
[[ $(db "SELECT count(*) FROM evaluator_package_releases r JOIN evaluator_publisher_keys k
          USING (namespace) WHERE r.namespace='local' AND r.name='sentiment-basic-en'
            AND r.version='0.2.0' AND r.publisher_key_id=k.key_id AND k.revoked_at IS NOT NULL
            AND r.descriptor->'publication_evidence'->>'kind'='publisher'
            AND convert_from(decode(r.descriptor->'publication_evidence'->>'payload','base64'),'UTF8')
                = concat_ws(chr(10), 'vigilo/evaluator-publication/v2',
                    r.namespace || '/' || r.name || ':' || r.version,
                    r.descriptor->'archive'->>'blake3', '')") == 1 ]]
# A signed local publication cannot satisfy the official evaluator in the quickstart.
reject "references unpublished evaluator 'vigilo/sentiment-basic-en:0[.]2[.]0'" \
    compose run --rm -T --no-deps --entrypoint target/debug/vigilo local-bootstrap \
    --database-url "$VIGILO_CONTAINER_DATABASE_URL" --config System.toml run validate \
    --profile-file example/profile.yaml --dataset-file example/dataset.yaml

compose run --rm -T --no-deps --entrypoint target/debug/xtask local-bootstrap __local-bootstrap
[[ $(counts) == '1|1|1' ]]
reject 'pg_hba.conf rejects connection' \
    compose exec -T postgres psql -w -h 127.0.0.1 -U vigilo_local_bootstrap -d agent_vigilo -c 'SELECT 1'
reject 'row-level security policy' bootstrap_sql "
    INSERT INTO evaluator_package_releases(namespace,name,version,attempt_id,fingerprint,descriptor,publisher_key_id,publication_id)
    SELECT 'vigilo',name,version,attempt_id,fingerprint,descriptor,publisher_key_id,publication_id FROM evaluator_package_releases"
reject 'bootstrap can only publish a local registry evaluator' \
    bootstrap_sql "INSERT INTO evaluators(namespace) VALUES ('vigilo')"
reject 'permission denied for table staged_keys' bootstrap_sql "
    DELETE FROM vigilo_dev_bootstrap.staged_keys"
reject 'invalid bootstrap publisher key ID' bootstrap_sql "
    BEGIN;
    SET LOCAL vigilo_dev_bootstrap.public_key='01';
    SELECT set_config('vigilo_dev_bootstrap.key_id', repeat('a',96), true);
    INSERT INTO evaluator_package_claims(attempt_id,published) VALUES(gen_random_uuid(),true);
    COMMIT;"
reject 'incomplete bootstrap publication' bootstrap_sql "
    BEGIN;
    SET LOCAL vigilo_dev_bootstrap.public_key='01';
    SELECT set_config('vigilo_dev_bootstrap.key_id', repeat('a',64), true);
    INSERT INTO evaluator_package_claims(attempt_id,published) VALUES(gen_random_uuid(),true);
    COMMIT;"
[[ $(counts) == '1|1|1' ]]
[[ $(db 'SELECT count(*) FROM vigilo_dev_bootstrap.staged_keys') == 0 ]]
printf 'Local bootstrap signed once and rejected missing capability, TCP, cross-namespace writes, and incomplete publication.\n'
