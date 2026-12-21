#!/usr/bin/env bash
# Local release rehearsal. Requires cached images and built release binaries.
# No remote Docker context, pulls, hosted endpoints or release credentials.
set -euo pipefail
cd "$(dirname "$0")/../.."
root=$PWD
binary="$root/target/release/vigilo"
test -x "$binary"
test -s target/wasm32-wasip2/release/sentiment_basic_en.wasm
: "${VIGILO_TEST_CEPH_IMAGE:?Select a cached image built from infra/dev/ceph}"
docker_local=(docker --host unix:///var/run/docker.sock)
# Resolve a local image ID before starting any disposable resources.
export CEPH_IMAGE
CEPH_IMAGE=$("${docker_local[@]}" image inspect --format '{{.Id}}' "$VIGILO_TEST_CEPH_IMAGE")
[[ $CEPH_IMAGE =~ ^sha256:[a-f0-9]{64}$ ]]
export DEV_S3_ACCESS_KEY_ID=vigilo-oci-test DEV_S3_SECRET_ACCESS_KEY=vigilo-oci-test-key DEV_S3_BUCKET=vigilo-dev
export CARGO_NET_OFFLINE=true
scratch=$(mktemp -d)
project="vigilo-oci-${scratch##*.}"
project=${project,,}
compose=("${docker_local[@]}" compose -p "$project" --env-file /dev/null
    -f infra/dev/docker-compose.single.yml -f "$scratch/compose.yml")
cleanup() {
    local status=$? resource remaining flags
    trap - EXIT
    timeout -k 5 90 "${compose[@]}" down --volumes --remove-orphans || status=1
    for resource in container network volume; do
        flags=-q
        if [[ $resource == container ]]; then flags=-aq; fi
        remaining=$(timeout 15 "${docker_local[@]}" "$resource" ls "$flags" --filter "label=com.docker.compose.project=$project") || status=1
        [[ -z $remaining ]] || status=1
    done
    rm -rf -- "$scratch"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cat >"$scratch/compose.yml" <<'YAML'
services:
  postgres:
    ports: !override ["127.0.0.1::5432"]
  ceph:
    image: ${CEPH_IMAGE}
    build: !reset null
    ports: !override ["127.0.0.1::3900"]
  distribution:
    image: registry@sha256:5899cc96578f6bebce9d7cf8a910ced5f15b42ca5914544d2552ba8e89cfb92a
    environment:
      REGISTRY_HTTP_RELATIVEURLS: "true"
      REGISTRY_LOG_LEVEL: error
    ports: ["127.0.0.1::5000"]
    tmpfs: ["/var/lib/registry:size=256m"]
YAML
timeout -k 10 300 "${compose[@]}" up -d --no-build --pull never --wait --wait-timeout 240 postgres ceph distribution
endpoint() {
    local address
    address=$(timeout 10 "${compose[@]}" port "$1" "$2")
    [[ $address =~ ^127\.0\.0\.1:[0-9]+$ ]] || return 1
    printf '%s' "$address"
}
database=$(endpoint postgres 5432)
storage=$(endpoint ceph 3900)
registry=$(endpoint distribution 5000)
sed "s|http://127.0.0.1:3900|http://$storage|" infra/dev/registry-storage.toml >"$scratch/registry-storage.toml"
cat >"$scratch/System.toml" <<'TOML'
[stack]
tls_minimum = "classical12"

[services.storage.registry]
binding_file = "registry-storage.toml"
presigned_uploads = "disabled"
TOML

# Set the database explicitly. Never inherit a deployment's storage or token overrides.
url="postgresql://postgres:password@$database"
options='?options=-c%20vigilo.tenant_id%3D00000000-0000-0000-0000-000000000000'
env -i PATH="$PATH" HOME="$HOME" CARGO_NET_OFFLINE=true \
    DEV_S3_ACCESS_KEY_ID="$DEV_S3_ACCESS_KEY_ID" DEV_S3_SECRET_ACCESS_KEY="$DEV_S3_SECRET_ACCESS_KEY" \
    DATABASE_URL="$url/agent_vigilo$options" \
    timeout -k 10 300 python3 -B scripts/testing/evaluator_oci.py "$scratch" "${registry##*:}"

# The official installer exercises its separate signed-catalog path against
# the existing SQLx fixture. Its network boundary uses fixture responses.
DATABASE_URL="$url/template1$options" timeout 90 "$binary" --config "$scratch/System.toml" setup --skip-evaluators
DATABASE_URL="$url/postgres$options" timeout -k 10 900 cargo test --offline --locked -p vigilo --lib \
    --features evaluator-abi-fixtures -- \
    core_evaluators::tests::pinned_collection_resumes_partial_install_and_preserves_registry_state \
    --ignored --exact --nocapture | tee "$scratch/result"
grep -q 'test result: ok. 1 passed' "$scratch/result"
