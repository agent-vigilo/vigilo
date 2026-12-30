#!/usr/bin/env bash
# Measure only local disposable PostgreSQL. Never inherit a registry endpoint.
set -euo pipefail
cd "$(dirname "$0")/../.."
binary=${1:?provide a local vigilo binary}
fixture=${2:?provide a qualified evaluator identity run directory}
test -x "$binary"
test -f "$fixture/cleanup.ok"
mkdir -p target/perf/runs
out=$(mktemp -d "$PWD/target/perf/runs/resolution-XXXXXXXX")
echo "$out"
runner=scripts/testing/evaluator_resolution.py
if [[ ${4:-} == unique ]]; then
    runner=scripts/testing/evaluator_unique.py
    cargo build --locked --offline -p blake3 --target-dir target
    rustc --edition 2024 scripts/testing/evaluator_keys.rs -L dependency=target/debug/deps \
        --extern blake3=target/debug/libblake3.rlib -o "$out/keys"
elif [[ $# -gt 3 ]]; then
    exit 2
fi
docker_local=(docker --host unix:///var/run/docker.sock)
name="vigilo-${out##*/}"
name=${name,,}
id=$("${docker_local[@]}" run --rm --pull never -d --name "$name" \
    --tmpfs /var/lib/postgresql/data:rw,size=3g -p 127.0.0.1::5432 \
    -e POSTGRES_PASSWORD=password postgres:16-alpine postgres \
    -c shared_preload_libraries=pg_stat_statements -c max_locks_per_transaction=256)
cleanup() {
    local status=$? remaining
    trap - EXIT
    timeout 45 "${docker_local[@]}" stop -t 15 "$id" >/dev/null || status=1
    for _ in {1..50}; do
        remaining=$("${docker_local[@]}" ps -aq --filter "id=$id") || status=1
        [[ -n $remaining ]] || break
        sleep .1
    done
    [[ -z $remaining ]] || status=1
    if [[ $status == 0 ]]; then echo "$id" > "$out/cleanup.ok"; fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
"${docker_local[@]}" inspect --format '{{.Image}}' "$id" > "$out/image"
addr=$("${docker_local[@]}" port "$id" 5432/tcp)
[[ $addr =~ ^127\.0\.0\.1:[0-9]+$ ]]
export DATABASE_URL="postgresql://postgres:password@$addr/postgres?sslmode=disable&options=-c%20vigilo.tenant_id%3D00000000-0000-0000-0000-000000000000"
local_env=(env -i PATH="$PATH" HOME="$HOME" DATABASE_URL="$DATABASE_URL")
for i in {1..60}; do
    if "${local_env[@]}" psql -X "$DATABASE_URL" -c 'select 1' >/dev/null 2>&1; then break; fi
    sleep .5
done
timeout -k 10 180 "${local_env[@]}" "$binary" --config System.toml setup --skip-evaluators --migrations-dir vigilo/migrations >"$out/setup.log" 2>&1
cp "$fixture/inputs.json" "$out/inputs.json"
timeout -k 10 300 "${local_env[@]}" python3 -B -u "$runner" "$out" "${3:-60}" | tee "$out/report"
