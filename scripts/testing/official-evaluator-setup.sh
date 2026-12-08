#!/usr/bin/env bash
# Exercise packaged setup on a clean registry and discard its database and objects.
set -euo pipefail

if [[ $# != 2 || ! $2 =~ ^[0-9]{4}\.[0-9]{2}\.[0-9]{2}\.[1-9][0-9]*$ ]]; then
    printf 'Usage: bash %s PATH_TO_PACKAGED_VIGILO YYYY.MM.DD.N\n' "$0" >&2
    exit 2
fi
binary=$(realpath -e -- "$1")
test -x "$binary"
collection=$2
root=$(cd "$(dirname "$0")/../.." && pwd)
scratch=$(mktemp -d)
project="vigilo-official-setup-${scratch##*.}"
project=${project,,}
export DEV_S3_ACCESS_KEY_ID=vigilo-official-fixture
export DEV_S3_SECRET_ACCESS_KEY=vigilo-official-fixture-secret
export DEV_S3_BUCKET=vigilo-dev
unset VIGILO_EVALUATOR_REGISTRY_ENDPOINT VIGILO_S3_READ_ENDPOINT

cat >"$scratch/compose.yml" <<'YAML'
services:
  postgres:
    ports: !override ["127.0.0.1::5432"]
  ceph:
    ports: !override ["127.0.0.1::3900"]
YAML

compose=(docker compose -p "$project" --env-file "$root/infra/dev/.env.single"
    -f "$root/infra/dev/docker-compose.single.yml" -f "$scratch/compose.yml")

cleanup() {
    local status=$?
    trap - EXIT
    if (( status )); then
        timeout -k 5 15 "${compose[@]}" logs --tail 30 postgres ceph >&2 || true
    fi
    timeout -k 5 90 "${compose[@]}" down --volumes --remove-orphans --rmi local >/dev/null || status=1
    rm -rf -- "$scratch"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

timeout -k 10 600 "${compose[@]}" up -d --build --wait --wait-timeout 240 postgres ceph
database=$(timeout -k 5 10 "${compose[@]}" port postgres 5432)
storage=$(timeout -k 5 10 "${compose[@]}" port ceph 3900)
[[ $database =~ ^127\.0\.0\.1:[0-9]+$ && $storage =~ ^127\.0\.0\.1:[0-9]+$ ]]

sed "s|http://127.0.0.1:3900|http://$storage|" \
    "$root/infra/dev/registry-storage.toml" >"$scratch/registry-storage.toml"
cat >"$scratch/System.toml" <<'TOML'
[stack]
tls_minimum = "classical12"

[services.storage.registry]
binding_file = "registry-storage.toml"
presigned_uploads = "disabled"
TOML

cd "$scratch"
timeout -k 10 600 "$binary" --config "$scratch/System.toml" \
    --database-url "postgresql://postgres:password@$database/agent_vigilo?options=-c%20vigilo.tenant_id%3D00000000-0000-0000-0000-000000000000" \
    setup --evaluators "$collection"
