#!/usr/bin/env bash
# Isolated local CLI measurements. The runner only receives endpoints from this
# unique Compose project. Reports are marked complete after exact teardown.
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${VIGILO_TEST_CEPH_IMAGE:?Select a cached Ceph image}"
binary=$(realpath "${1:-target/release/vigilo}")
test -x "$binary"
docker_local=(docker --host unix:///var/run/docker.sock)
export CEPH_IMAGE
CEPH_IMAGE=$("${docker_local[@]}" image inspect --format '{{.Id}}' "$VIGILO_TEST_CEPH_IMAGE")
[[ $CEPH_IMAGE =~ ^sha256:[a-f0-9]{64}$ ]]
export DEV_S3_ACCESS_KEY_ID=vigilo-id-test DEV_S3_SECRET_ACCESS_KEY=vigilo-id-test-secret DEV_S3_BUCKET=vigilo-dev
mkdir -p target/perf/runs
run=$(mktemp -d "$PWD/target/perf/runs/evaluator-identity-XXXXXXXX")
project="vigilo-${run##*/}"
project=${project,,}
echo "$run"
compose=("${docker_local[@]}" compose --env-file /dev/null -p "$project"
    -f infra/dev/docker-compose.single.yml -f infra/dev/docker-compose.e2e.yml -f "$run/compose.yml")
cleanup() {
    local status=$? resource flags remaining
    trap - EXIT
    timeout -k 10 100 "${compose[@]}" down --volumes --remove-orphans --timeout 45 || status=1
    for resource in container network volume; do
        flags=-q
        if [[ $resource == container ]]; then flags=-aq; fi
        remaining=$(timeout 15 "${docker_local[@]}" "$resource" ls "$flags" --filter "label=com.docker.compose.project=$project") || status=1
        [[ -z $remaining ]] || status=1
    done
    if [[ $status == 0 ]]; then echo "$project" > "$run/cleanup.ok"; fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cat >"$run/compose.yml" <<'YAML'
services:
  ceph:
    image: ${CEPH_IMAGE}
    build: !reset null
    ports: !override ["127.0.0.1::3900"]
  e2e-primary: &measured
    command: ["postgres","-c","max_locks_per_transaction=256","-c","shared_preload_libraries=pg_stat_statements"]
  e2e-shard: *measured
YAML
timeout -k 10 300 "${compose[@]}" up -d --pull never --no-build --wait --wait-timeout 240 e2e-primary e2e-shard ceph e2e-broker
endpoint() {
    local address
    address=$(timeout 10 "${compose[@]}" port "$1" "$2")
    [[ $address =~ ^127\.0\.0\.1:[0-9]+$ ]] || return 1
    echo "${address##*:}"
}
for svc in e2e-primary e2e-shard ceph e2e-broker; do
    echo "$svc $("${docker_local[@]}" inspect --format '{{.Image}}' "$("${compose[@]}" ps -q "$svc")")"
done > "$run/images"
env -i PATH="$PATH" HOME="$HOME" NO_COLOR=1 CARGO_NET_OFFLINE=true TOKIO_WORKER_THREADS=2 \
    DEV_S3_ACCESS_KEY_ID="$DEV_S3_ACCESS_KEY_ID" DEV_S3_SECRET_ACCESS_KEY="$DEV_S3_SECRET_ACCESS_KEY" \
    timeout -k 15 1800 python3 -Bu scripts/testing/evaluator_identity.py "$binary" "$run" \
    "$(endpoint e2e-primary 5432)" "$(endpoint e2e-shard 5432)" "$(endpoint ceph 3900)" "$(endpoint e2e-broker 5672)" \
    "${2:?Provide a frozen fixture directory}" "${3:-25}" "${4:-timing}"
