#!/usr/bin/env bash
# Exercise the packaged CLI against one empty, disposable PostgreSQL database.
# Supply no deployment credentials or object storage and refuse HTTP proxy traffic.
set -euo pipefail
if [[ $# != 1 ]]; then
    printf 'Usage: bash %s PATH_TO_PACKAGED_VIGILO\n' "$0" >&2
    exit 2
fi
binary=$(realpath -e -- "$1")
test -x "$binary"
scratch=$(mktemp -d)
cd "$scratch"
container=
cleanup() {
    local status=$?
    trap - EXIT
    if [[ -n $container ]]; then
        timeout 30 docker rm -f -v "$container" >/dev/null || status=1
    fi
    rm -rf -- "$scratch"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

container=$(docker run -d --pull=never -p 127.0.0.1::5432 \
    --tmpfs /var/lib/postgresql/data:rw -e POSTGRES_PASSWORD=fixture postgres:16-alpine)
address=$(docker port "$container" 5432/tcp)
[[ $address =~ ^127\.0\.0\.1:[0-9]+$ ]]
timeout 60 docker exec "$container" sh -ec \
    'until pg_isready -q -h 127.0.0.1 -U postgres; do sleep 1; done'

run_cli() {
    env -i PATH="$PATH" DATABASE_URL="postgresql://postgres:fixture@$address/postgres" \
        HTTPS_PROXY=http://127.0.0.1:1 HTTP_PROXY=http://127.0.0.1:1 \
        VIGILO_EVALUATOR_REGISTRY_ENDPOINT=http://127.0.0.1:1 \
        timeout -k 5 180 "$binary" "$@"
}

history() {
    timeout 15 docker exec "$container" psql -XAt -v ON_ERROR_STOP=1 -U postgres \
        -c 'SELECT version, checksum, installed_on FROM _sqlx_migrations WHERE success ORDER BY version'
}

run_cli setup
history >before
test -s before
run_cli setup
history >after
cmp before after
if run_cli setup --default-shard-database-alias absent >invalid 2>&1; then
    echo 'Setup accepted a missing placement' >&2
    exit 1
else
    test "$?" = 1
    grep -q VIGILO_DEFAULT_SHARD_DATABASE_ALIAS invalid
fi
for flag in --skip-evaluators --evaluators --evaluator-package-max-files; do
    args=("$flag")
    case $flag in
        --evaluators) args+=(2026.01.01.1) ;;
        --evaluator-package-max-files) args+=(128) ;;
    esac
    if run_cli setup "${args[@]}" >invalid 2>&1; then
        echo "Setup accepted $flag" >&2
        exit 1
    else
        test "$?" = 2
    fi
done
count=$(timeout 15 docker exec "$container" psql -XAt -v ON_ERROR_STOP=1 -U postgres \
    -c 'SELECT (SELECT count(*) FROM evaluators) + (SELECT count(*) FROM evaluator_package_releases)')
test "$count" = 0
echo 'Verified packaged migrations, replay, placement validation and empty evaluator registry'
