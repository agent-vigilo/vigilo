#!/usr/bin/env bash
# Run the same distributed suite locally and in the Build workflow.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

coverage=()
test_command=(cargo test)
setup_command=(cargo run)
if [[ ${1:-} == --coverage ]]; then
    coverage=(--coverage)
    test_command=(cargo llvm-cov --no-report)
    setup_command=(cargo llvm-cov run --no-report)
    shift
fi

unset VIGILO_E2E_MEDIA_GATEWAY VIGILO_E2E_ASSET_DELIVERY VIGILO_E2E_ASSET_SATURATION VIGILO_E2E_ASSET_CAPACITY
case "${1:-}" in
    media-soak|asset-delivery|asset-saturation|asset-capacity)
        [[ $# == 1 ]] || exit 2
        selector=(--exact media::raw_media_scores_and_retains_verified_objects)
        ;;
    all|distributed-1|distributed-2|distributed-3|distributed-storage)
        [[ $# == 1 ]] || exit 2
        selector=("$1")
        ;;
    --exact)
        [[ $# == 2 && -n $2 ]] || exit 2
        selector=("$1" "$2")
        ;;
    *)
        echo "Usage: bash scripts/testing/distributed-e2e.sh [--coverage] {all|media-soak|asset-delivery|asset-saturation|asset-capacity|distributed-1|distributed-2|distributed-3|distributed-storage|--exact TEST}" >&2
        exit 2
        ;;
esac

test_command+=(-p vigilo --locked --test multi_database_e2e --)
log_root="$PWD/target/e2e-logs"
mkdir -p "$log_root"
logs=$(mktemp -d "$log_root/run.XXXXXXXX")
project="vigilo-e2e-${logs##*.}"
project=${project,,}
compose=(docker compose -p "$project" -f infra/dev/docker-compose.single.yml -f infra/dev/docker-compose.e2e.yml)
scratch=$(mktemp -d)
started=0
replay=$(printf '%q ' bash scripts/testing/distributed-e2e.sh "${coverage[@]}" "${selector[@]}")

if [[ $1 == media-soak || $1 == asset-delivery || $1 == asset-saturation || $1 == asset-capacity ]]; then
    replay=$(printf '%q ' bash scripts/testing/distributed-e2e.sh "${coverage[@]}" "$1")
fi

cleanup() {
    local status=$?
    trap - EXIT
    if (( started )); then
        if (( status )); then
            "${compose[@]}" logs --no-color --tail 100 >"$logs/services.log" 2>&1 || true
        fi
        "${compose[@]}" down --volumes --remove-orphans --rmi local --timeout 45 >>"$logs/cleanup.log" 2>&1 || status=1
    fi
    rm -f -- "$scratch/storage.toml" "$scratch/registry-storage.toml"
    rmdir -- "$scratch" || status=1
    if (( status )); then
        local failed_test=
        if [[ -f $logs/tests.log ]]; then
            failed_test=$(sed -n 's/^test \(.*\) \.\.\. FAILED$/\1/p' "$logs/tests.log")
        fi
        if [[ -z ${VIGILO_E2E_MEDIA_GATEWAY:-} && -z ${VIGILO_E2E_ASSET_SATURATION:-} && -n $failed_test && $failed_test != *$'\n'* ]]; then
            replay=$(printf '%q ' bash scripts/testing/distributed-e2e.sh "${coverage[@]}" --exact "$failed_test")
        fi
        printf 'Distributed E2E failed. Replay: %s\nLogs: %s\n' "$replay" "$logs" >&2
        if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
            {
                printf '### Distributed E2E failed\n\n'
                printf '```sh\n%s\n```\n\n```text\n' "$replay"
                sed -E $'s/\x1b\\[[0-9;]*m//g' "$logs"/*.log |
                    awk '/^test .* FAILED$|panicked at|assertion .*failed|^Error:|^error:|^required |unhealthy/ {
                        print substr($0, 1, 500)
                        if (++shown == 8) exit
                    }' || true
                printf '```\n'
            } >> "$GITHUB_STEP_SUMMARY"
        fi
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

{
    git rev-parse HEAD
    rustc --version
    if (( ${#coverage[@]} )); then
        cargo llvm-cov --version
    fi
    docker compose version
    docker info --format '{{.ServerVersion}}'
} 2>&1 | tee "$logs/preflight.log"

# Build into Cargo's normal target directory so each local run can reuse it.
target_dir=$(cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
cargo build -p image-exact -p sentiment-basic-en -p response-resource-fixture -p case-asset-fixture --target wasm32-wasip2 --release --locked 2>&1 | tee "$logs/wasm.log"
export VIGILO_E2E_IMAGE_TARGET_DIR="$target_dir"
export VIGILO_E2E_CASE_ASSET_WASM_PATH="$target_dir/wasm32-wasip2/release/case_asset_fixture.wasm"
export VIGILO_E2E_RESPONSE_WASM_PATH="$target_dir/wasm32-wasip2/release/response_resource_fixture.wasm"
export VIGILO_E2E_SENTIMENT_WASM_PATH="$target_dir/wasm32-wasip2/release/sentiment_basic_en.wasm"
if [[ ! -s $VIGILO_E2E_SENTIMENT_WASM_PATH ]]; then
    echo "required evaluator Wasm artifact is missing: $VIGILO_E2E_SENTIMENT_WASM_PATH" | tee -a "$logs/wasm.log" >&2
    exit 1
fi

inventory=$("${test_command[@]}" --list --format terse 2> >(tee "$logs/inventory.log" >&2))
mapfile -t tests < <(printf '%s\n' "$inventory" | sed -n 's/: test$//p' | LC_ALL=C sort)
selected=()
runtime_index=0
for test in "${tests[@]}"; do
    if [[ ${selector[0]} == all ]]; then
        selected+=("$test")
    elif [[ ${selector[0]} == --exact ]]; then
        [[ $test != "${selector[1]}" ]] || selected+=("$test")
    elif [[ $test == worker_storage* ]]; then
        [[ ${selector[0]} != distributed-storage ]] || selected+=("$test")
    elif [[ ${selector[0]} != distributed-storage ]]; then
        if (( runtime_index % 3 == ${selector[0]##*-} - 1 )); then
            selected+=("$test")
        fi
        runtime_index=$((runtime_index + 1))
    fi
done
if (( ${#selected[@]} == 0 )); then
    printf 'required test selection is empty: %s\n' "${selector[*]}" | tee -a "$logs/inventory.log" >&2
    exit 1
fi
printf 'selected %s\n' "${selected[@]}" | tee "$logs/selected.log"

if [[ $1 == asset-capacity ]]; then export VIGILO_E2E_ASSET_CAPACITY=1; fi
if [[ $1 == asset-saturation ]]; then
    export VIGILO_E2E_ASSET_SATURATION=1
    cargo test -p vigilo --locked --lib -- --exact case_reader::tests::saturation::saturated_reads_cancel_and_refill --nocapture 2>&1 | tee "$logs/pressure.log"
    grep -q '^asset_pressure=' "$logs/pressure.log"
fi

# Use disposable databases and loopback ports, including on the CI runner.
export DEV_S3_ACCESS_KEY_ID=vigilo-ci-runtime
export DEV_S3_SECRET_ACCESS_KEY=vigilo-ci-runtime-secret
export DEV_S3_BUCKET=vigilo-ci-runtime
export DEV_S3_PORT=0
started=1
"${compose[@]}" up -d --build --wait --wait-timeout 240 e2e-primary e2e-shard e2e-broker ceph 2>&1 | tee "$logs/startup.log"
primary=$("${compose[@]}" port e2e-primary 5432)
shard=$("${compose[@]}" port e2e-shard 5432)
broker=$("${compose[@]}" port e2e-broker 5672)
storage=$("${compose[@]}" port ceph 3900)
if [[ $1 == media-soak || $1 == asset-delivery ]]; then
    VIGILO_E2E_MEDIA_GATEWAY=$("${compose[@]}" ps -q ceph)
    [[ $VIGILO_E2E_MEDIA_GATEWAY =~ ^[a-f0-9]{64}$ ]]
    export VIGILO_E2E_MEDIA_GATEWAY
    if [[ $1 == asset-delivery ]]; then export VIGILO_E2E_ASSET_DELIVERY=1; fi
fi
tenant_options='options=-c%20vigilo.tenant_id%3D00000000-0000-0000-0000-000000000000'
export DATABASE_URL="postgresql://postgres:password@$primary/agent_vigilo?$tenant_options"
export VIGILO_TEST_SHARD_001_DATABASE_URL="postgresql://postgres:password@$shard/agent_vigilo?$tenant_options"
export MESSAGING_URL="amqp://guest:guest@$broker"
export DEV_S3_PORT="${storage##*:}"
export VIGILO_BLOB_TEST_ENDPOINT="http://$storage"
export VIGILO_BLOB_TEST_BUCKET="$DEV_S3_BUCKET"
export VIGILO_E2E_MULTI_DATABASE=1
unset VIGILO_SYSTEM_CONFIG
export VIGILO_STORAGE_CONFIG="$scratch/storage.toml"
export VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG="$scratch/registry-storage.toml"
unset PGHOSTADDR PGHOST PGPORT PGUSER PGDATABASE PGPASSWORD PGSSLROOTCERT
unset PGSSLCERT PGSSLKEY PGSSLMODE PGAPPNAME PGOPTIONS
cat > "$VIGILO_STORAGE_CONFIG" <<CONFIG
adapter = 's3'
alias = 'cases'
bucket = 'vigilo-ci-runtime'
prefix = 'runtime-tests'
region = 'us-east-1'
endpoint = 'http://$storage'
allow_http = true
path_style = true
[credential_variables]
access_key = 'DEV_S3_ACCESS_KEY_ID'
secret_key = 'DEV_S3_SECRET_ACCESS_KEY'
CONFIG
sed "s/alias = 'cases'/alias = 'registry'/; s/prefix = 'runtime-tests'/prefix = 'registry-tests'/" \
    "$VIGILO_STORAGE_CONFIG" > "$VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG"

# Each server is disposable. Finish schema setup before any test can clone it
# or contend for locks with another fixture's migration.
for endpoint in "$primary" "$shard"; do
    DATABASE_URL="postgresql://postgres:password@$endpoint/template1?$tenant_options" \
        "${setup_command[@]}" -p vigilo --locked -- --config System.toml setup --skip-evaluators \
        2>&1 | tee -a "$logs/templates.log"
done
export VIGILO_E2E_USE_MIGRATED_TEMPLATE=1

# Exercise the colored output that the GitHub runner emits.
export NO_COLOR=
# Use the same fixture concurrency on developer machines and CI runners.
"${test_command[@]}" --test-threads 4 --exact --nocapture "${selected[@]}" 2>&1 | tee "$logs/tests.log"
