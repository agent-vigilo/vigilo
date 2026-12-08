#!/usr/bin/env bash
# Qualify one native service listener with the open-core clients and OpenSSL.
set -euo pipefail
cd "$(dirname "$0")/../.."

if [[ $# != 1 || ( $1 != postgres && $1 != rabbitmq && $1 != ceph && $1 != deployment ) ]]; then
    printf 'Usage: bash %s {postgres|rabbitmq|ceph|deployment}\n' "$0" >&2
    exit 2
fi
service=$1
export LC_ALL=C
for command in cargo docker openssl python3 timeout; do
    command -v "$command" >/dev/null
done
unset RUST_LOG VIGILO_SYSTEM_CONFIG VIGILO_MESSAGING_TLS_PROFILE VIGILO_MESSAGING_TLS_CA_FILE
unset PGHOST PGHOSTADDR PGPORT PGUSER PGDATABASE PGSSLMODE PGSSLROOTCERT
unset PGSSLCERT PGSSLKEY PGSSLNEGOTIATION PGCHANNELBINDING PGOPTIONS

mkdir -p target/tls-qualification
logs=$(mktemp -d "$PWD/target/tls-qualification/$service.XXXXXXXX")
scratch=$(mktemp -d)
container=
registry_database=
ceph_image=
deployment_containers=()

stop_service() {
    if [[ -n $container ]]; then
        timeout 20 docker rm -f -v "$container" >/dev/null
        container=
    fi
}

cleanup() {
    local status=$?
    trap - EXIT
    if (( status )) && [[ -n $container ]]; then
        timeout 10 docker logs --tail 100 "$container" >"$logs/service.log" 2>&1 || true
    fi
    stop_service || status=1
    local id
    for id in "${deployment_containers[@]}"; do
        if (( status )); then
            timeout 10 docker logs --tail 100 "$id" >"$logs/$id.log" 2>&1 || true
        fi
        timeout 20 docker rm -f -v "$id" >/dev/null || status=1
    done
    if [[ -n $registry_database ]]; then
        timeout 20 docker rm -f -v "$registry_database" >/dev/null || status=1
    fi
    if [[ -n $ceph_image ]]; then
        timeout 20 docker image rm "$ceph_image" >/dev/null || status=1
    fi
    rm -rf -- "$scratch" || status=1
    printf '%s TLS qualification evidence: %s\n' "$service" "$logs"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

target_dir=$(cargo metadata --locked --no-deps --format-version 1 |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
cargo build -p vigilo --locked --bin vigilo
vigilo="$target_dir/debug/vigilo"

{
    git rev-parse HEAD
    openssl version
    "$vigilo" --version
} >"$logs/versions.log"

# Send only disposable fixture leaf material to the service containers.
certificate() {
    local name=$1 algorithm=$2 path="$scratch/$1"
    shift 2
    mkdir -m 755 "$path"
    openssl req -x509 -newkey "$algorithm" "$@" -noenc -days 2 \
        -subj "/CN=Vigilo $name fixture CA" -addext 'basicConstraints=critical,CA:TRUE' \
        -addext 'keyUsage=critical,keyCertSign,cRLSign' \
        -out "$path/root.pem" -keyout "$scratch/$name-ca.key"
    openssl req -new -newkey "$algorithm" "$@" -noenc -subj '/CN=localhost' \
        -keyout "$path/server.key" -out "$scratch/$name.csr"
    cat >"$scratch/leaf.ext" <<'CERT'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost
CERT
    openssl x509 -req -in "$scratch/$name.csr" -CA "$path/root.pem" \
        -CAkey "$scratch/$name-ca.key" -set_serial 1 -days 2 \
        -extfile "$scratch/leaf.ext" -out "$path/server.pem"
    chmod 444 "$path/"{root.pem,server.pem,server.key}
}
{
    certificate strict ML-DSA-87
    certificate hybrid EC -pkeyopt ec_paramgen_curve:secp384r1
    certificate untrusted EC -pkeyopt ec_paramgen_curve:secp384r1
    cp -R "$scratch/hybrid" "$scratch/classical"
} >"$logs/certificates.log" 2>&1

ready() {
    local deadline=$((SECONDS + 75))
    until timeout 5 "$@" >/dev/null 2>&1; do
        if (( SECONDS >= deadline )) || [[ $(timeout 5 docker inspect -f '{{.State.Running}}' "$container") != true ]]; then
            printf '%s listener did not become ready\n' "$service" >&2
            return 1
        fi
        sleep 1
    done
}

accept() {
    local name=$1
    shift
    if ! "$@" >"$logs/$name.log" 2>&1; then
        cat "$logs/$name.log" >&2
        return 1
    fi
}

reject() {
    local name=$1 diagnostic=$2 status
    shift 2
    if "$@" >"$logs/$name.log" 2>&1; then
        printf '%s unexpectedly succeeded\n' "$name" >&2
        return 1
    else
        status=$?
    fi
    if (( status >= 124 )) || ! grep -Eiq "$diagnostic" "$logs/$name.log"; then
        cat "$logs/$name.log" >&2
        printf '%s failed without the expected rejection evidence (status %s)\n' "$name" "$status" >&2
        return 1
    fi
}

verify_log() {
    if ! grep -Eq "$2" "$logs/$1.log"; then
        cat "$logs/$1.log" >&2
        printf '%s omitted expected TLS evidence: %s\n' "$1" "$2" >&2
        return 1
    fi
}

handshake() {
    local name=$1 root=$2 group=$3
    shift 3
    accept "$name" timeout 10 openssl s_client -brief -tls1_3 -connect "$address" \
        -servername localhost -verify_hostname localhost -verify_return_error \
        -CAfile "$root" -groups "$group" "$@" </dev/null
    verify_log "$name" 'Protocol version: TLSv1.3'
    verify_log "$name" "Negotiated TLS1.3 group: $group$|Peer Temp Key: $group,"
    verify_log "$name" 'Verification: OK'
}

start_postgres() {
    local profile=$1 group=$2
    shift 2
    if [[ ! -f $scratch/$profile/pg_hba.conf ]]; then
        cat >"$scratch/$profile/pg_hba.conf" <<'HBA'
local     all all              trust
hostssl   all all 0.0.0.0/0     scram-sha-256
hostssl   all all ::/0          scram-sha-256
hostnossl all all 0.0.0.0/0     reject
hostnossl all all ::/0          reject
HBA
        chmod 444 "$scratch/$profile/pg_hba.conf"
    fi
    container=$(docker run -d --pull never --publish 127.0.0.1::5432 \
        --mount "type=bind,src=$scratch/$profile,dst=/tls,readonly" \
        -e POSTGRES_PASSWORD=fixture-password --entrypoint bash postgres:18.6 \
        -ec 'install -o postgres -m 600 /tls/server.key /tmp/vigilo-server.key
             if [[ -f /tls/postgres-openssl.cnf ]]; then
                 export OPENSSL_CONF=/tls/postgres-openssl.cnf
             fi
             exec docker-entrypoint.sh postgres "$@"' fixture \
        -c ssl=on -c ssl_cert_file=/tls/server.pem -c ssl_key_file=/tmp/vigilo-server.key \
        -c hba_file=/tls/pg_hba.conf -c ssl_min_protocol_version=TLSv1.3 \
        -c "ssl_groups=$group" -c ssl_tls13_ciphers=TLS_AES_256_GCM_SHA384 -c log_connections=on "$@")
    ready docker exec "$container" pg_isready -h 127.0.0.1 -U postgres
    address=$(docker port "$container" 5432/tcp)
    printf '%s listener\n' "$profile" >>"$logs/versions.log"
    docker exec "$container" postgres --version >>"$logs/versions.log"
    docker exec "$container" openssl version >>"$logs/versions.log"
}

postgres_setup() {
    local host=$1 root=$2 mode=$3
    local url="postgresql://postgres:fixture-password@$host:${address##*:}/postgres?sslmode=$mode&sslrootcert=$root&application_name=vigilo-tls-qualification"
    timeout 60 "$vigilo" -v --database-acquire-timeout-seconds 3 --database-url "$url" setup --skip-evaluators
}

qualify_postgres() {
    start_postgres strict MLKEM1024
    handshake strict-server "$scratch/strict/root.pem" MLKEM1024 -starttls postgres \
        -ciphersuites TLS_AES_256_GCM_SHA384 -sigalgs mldsa87
    verify_log strict-server 'Ciphersuite: TLS_AES_256_GCM_SHA384'
    verify_log strict-server 'ML-DSA-87|mldsa87'
    if postgres_setup localhost "$scratch/strict/root.pem" verify-full >"$logs/strict-vigilo.log" 2>&1; then
        printf 'Vigilo completed setup against the strict PostgreSQL listener\n'
    else
        (( $? < 124 ))
        verify_log strict-vigilo 'HandshakeFailure|handshake failure|no suitable key share|NoKxGroupsInCommon|channel binding'
        printf 'The native strict PostgreSQL listener passed the OpenSSL probe. Vigilo could not use it.\n'
    fi
    timeout 10 docker logs "$container" >"$logs/strict-postgres-server.log" 2>&1
    stop_service

    start_postgres hybrid X25519MLKEM768
    local root="$scratch/hybrid/root.pem"
    handshake hybrid-server "$root" X25519MLKEM768 -starttls postgres
    accept hybrid-vigilo postgres_setup localhost "$root" verify-full
    timeout 10 docker logs "$container" >"$logs/hybrid-postgres-server.log" 2>&1
    verify_log hybrid-postgres-server 'application_name=vigilo-tls-qualification.*TLSv1.3|TLSv1.3.*application_name=vigilo-tls-qualification'
    reject classical-client 'handshake failure|no suitable key share' \
        timeout 10 openssl s_client -brief -starttls postgres -tls1_3 -connect "$address" \
            -CAfile "$root" -verify_return_error -groups X25519 </dev/null
    reject wrong-host 'not valid for name|NotValidForName|does not match|hostname mismatch' \
        postgres_setup 127.0.0.1 "$root" verify-full
    reject untrusted-ca 'UnknownIssuer|unknown issuer|unable to get local issuer' \
        postgres_setup localhost "$scratch/untrusted/root.pem" verify-full
    reject plaintext 'pg_hba.conf rejects connection.*no encryption|no pg_hba.conf entry.*no encryption' \
        postgres_setup localhost "$root" disable
    stop_service

    start_postgres classical X25519
    handshake classical-server "$root" X25519 -starttls postgres
    accept classical-server-vigilo postgres_setup localhost "$root" verify-full
    timeout 10 docker logs "$container" >"$logs/classical-postgres-server.log" 2>&1
    verify_log classical-postgres-server 'application_name=vigilo-tls-qualification.*TLSv1.3'
}

start_rabbitmq() {
    local profile=$1 group=$2
    cat >"$scratch/$profile/rabbitmq.conf" <<'RABBIT'
listeners.tcp = none
listeners.ssl.default = 5671
RABBIT
    cat >"$scratch/$profile/advanced.config" <<RABBIT
[{rabbit, [{ssl_options, [
    {cacertfile, "/tls/root.pem"},
    {certfile, "/tls/server.pem"},
    {keyfile, "/tls/server.key"},
    {versions, ['tlsv1.3']},
    {ciphers, ["TLS_AES_256_GCM_SHA384"]},
    {supported_groups, [$group]},
    {verify, verify_none},
    {fail_if_no_peer_cert, false}
]}]}].
RABBIT
    chmod 444 "$scratch/$profile/"{rabbitmq.conf,advanced.config}
    container=$(docker run -d --pull never --publish 127.0.0.1::5671 \
        --mount "type=bind,src=$scratch/$profile,dst=/tls,readonly" \
        -e RABBITMQ_CONFIG_FILE=/tls/rabbitmq.conf -e RABBITMQ_ADVANCED_CONFIG_FILE=/tls/advanced.config \
        -e RABBITMQ_DEFAULT_USER=qualification -e RABBITMQ_DEFAULT_PASS=fixture-password \
        -e 'ERL_FLAGS=+S 2:2' \
        rabbitmq:4.4.1-management)
    ready docker exec --user rabbitmq "$container" rabbitmq-diagnostics -q check_running
    address=$(docker port "$container" 5671/tcp)
    printf '%s listener\n' "$profile" >>"$logs/versions.log"
    docker exec --user rabbitmq "$container" rabbitmq-diagnostics -q server_version >>"$logs/versions.log"
    docker exec --user rabbitmq "$container" rabbitmq-diagnostics -q erlang_version >>"$logs/versions.log"
    docker exec "$container" openssl version >>"$logs/versions.log"
}

rabbitmq_worker() {
    local host=$1 root=$2 profile=$3
    timeout 20 "$vigilo" -v --database-url postgresql://127.0.0.1:1/unused worker \
        --messaging-url "amqps://qualification:fixture-password@$host:${address##*:}?connection_timeout=5000" \
        --messaging-tls-ca-file "$root" --messaging-tls-profile "$profile" once
}

qualify_rabbitmq() {
    start_rabbitmq strict mlkem1024
    handshake strict-server "$scratch/strict/root.pem" MLKEM1024 \
        -ciphersuites TLS_AES_256_GCM_SHA384 -sigalgs mldsa87
    verify_log strict-server 'Ciphersuite: TLS_AES_256_GCM_SHA384'
    verify_log strict-server 'ML-DSA-87|mldsa87'
    accept strict-vigilo rabbitmq_worker localhost "$scratch/strict/root.pem" cnsa2
    verify_log strict-vigilo 'negotiated RabbitMQ TLS.*TLSv1_3.*MLKEM1024.*TLS13_AES_256_GCM_SHA384'
    verify_log strict-vigilo 'no worker messages available'
    stop_service

    start_rabbitmq hybrid x25519mlkem768
    local root="$scratch/hybrid/root.pem"
    handshake hybrid-server "$root" X25519MLKEM768
    accept hybrid-vigilo rabbitmq_worker localhost "$root" post-quantum
    verify_log hybrid-vigilo 'negotiated RabbitMQ TLS.*TLSv1_3.*X25519MLKEM768.*TLS13_AES_256_GCM_SHA384'
    verify_log hybrid-vigilo 'no worker messages available'
    reject classical-client 'handshake failure|insufficient security|no suitable key share' \
        timeout 10 openssl s_client -brief -tls1_3 -connect "$address" \
            -CAfile "$root" -verify_return_error -groups X25519 </dev/null
    reject wrong-host 'not valid for name|NotValidForName|does not match|hostname mismatch' \
        rabbitmq_worker 127.0.0.1 "$root" post-quantum
    reject untrusted-ca 'UnknownIssuer|unknown issuer|unable to get local issuer' \
        rabbitmq_worker localhost "$scratch/untrusted/root.pem" post-quantum
    stop_service

    start_rabbitmq classical x25519
    handshake classical-server "$root" X25519
    reject classical-server-vigilo 'handshake failure|HandshakeFailure|insufficient[ _]?security|no suitable key share|NoKxGroupsInCommon' \
        rabbitmq_worker localhost "$root" post-quantum
}

start_ceph() {
    local profile=$1 group=$2
    local fixture="$scratch/$profile"
    cp -R infra/dev/ceph "$fixture/bootstrap"
    sed -i '/^rgw frontends =/c\rgw frontends = beast port=3900 ssl_port=3901 ssl_certificate=/tls/server.pem ssl_private_key=/tls/server.key ssl_options=no_tlsv1_2' \
        "$fixture/bootstrap/ceph.conf"
    cat >"$fixture/openssl.cnf" <<OPENSSL
openssl_conf = vigilo_init
[vigilo_init]
ssl_conf = vigilo_tls
[vigilo_tls]
system_default = vigilo_listener
[vigilo_listener]
MinProtocol = TLSv1.3
Groups = $group
Ciphersuites = TLS_AES_256_GCM_SHA384
OPENSSL
    container=$(docker run -d --pull never --init --hostname dev-ceph --memory 4g \
        --publish 127.0.0.1::3900 --publish 127.0.0.1::3901 \
        --mount "type=bind,src=$fixture/bootstrap,dst=/opt/vigilo-ceph,readonly" \
        --mount "type=bind,src=$fixture,dst=/tls,readonly" \
        --mount type=volume,destination=/var/lib/ceph/dev \
        -e OPENSSL_CONF=/tls/openssl.cnf -e DEV_S3_ACCESS_KEY_ID -e DEV_S3_SECRET_ACCESS_KEY -e DEV_S3_BUCKET \
        --entrypoint /bin/bash "$ceph_image" /opt/vigilo-ceph/start.sh)
    ready docker exec "$container" python3.12 /opt/vigilo-ceph/bucket.py check
    address=$(docker port "$container" 3901/tcp)
    export VIGILO_BLOB_TEST_ENDPOINT="https://localhost:${address##*:}"
    # Bootstrap and the test's independent corruption/cleanup client use this
    # loopback-only port. The client and presigned uploader being qualified use TLS.
    export VIGILO_BLOB_TEST_ORACLE_ENDPOINT="http://$(docker port "$container" 3900/tcp)"
    export VIGILO_BLOB_TEST_TLS_CA_FILE="$fixture/root.pem"
    printf '%s listener\n' "$profile" >>"$logs/versions.log"
    docker exec "$container" radosgw --version >>"$logs/versions.log"
    docker exec "$container" openssl version >>"$logs/versions.log"
}

prepare_ceph() {
    unset VIGILO_BLOB_TEST_SESSION_TOKEN VIGILO_BLOB_TEST_RESTART_CONTAINER
    export NO_PROXY=localhost,127.0.0.1,::1 no_proxy=localhost,127.0.0.1,::1
    export DEV_S3_ACCESS_KEY_ID=vigilo-tls-fixture DEV_S3_SECRET_ACCESS_KEY=vigilo-tls-fixture-secret
    export DEV_S3_BUCKET=vigilo-tls-qualification VIGILO_BLOB_TEST_REGION=us-east-1
    export VIGILO_BLOB_TEST_ACCESS_KEY_ID="$DEV_S3_ACCESS_KEY_ID"
    export VIGILO_BLOB_TEST_SECRET_ACCESS_KEY="$DEV_S3_SECRET_ACCESS_KEY"
    export VIGILO_BLOB_TEST_BUCKET="$DEV_S3_BUCKET" VIGILO_BLOB_TEST_INVALID_SECRET_ACCESS_KEY=invalid-secret
    local image="vigilo-ceph-qualification:${logs##*.}"
    accept ceph-build docker build --pull=false -t "$image" infra/dev/ceph
    ceph_image=$image
}

qualify_ceph() {
    prepare_ceph
    cargo build -p response-resource-fixture --target wasm32-wasip2 --release --locked

    registry_database=$(docker run -d --pull never --publish 127.0.0.1::5432 \
        -e POSTGRES_PASSWORD=fixture-password postgres:18.6)
    # Readiness and cleanup for the registry database are separate from Ceph.
    timeout 30 bash -c 'until docker exec "$1" pg_isready -h 127.0.0.1 -U postgres; do sleep 1; done' \
        fixture "$registry_database" >"$logs/registry-database.log" 2>&1
    export DATABASE_URL="postgresql://postgres:fixture-password@$(docker port "$registry_database" 5432/tcp)/postgres"

    start_ceph strict MLKEM1024
    handshake strict-server "$VIGILO_BLOB_TEST_TLS_CA_FILE" MLKEM1024 \
        -sigalgs mldsa87 -ciphersuites TLS_AES_256_GCM_SHA384
    verify_log strict-server 'Ciphersuite: TLS_AES_256_GCM_SHA384'
    verify_log strict-server 'ML-DSA-87|mldsa87'
    export VIGILO_BLOB_TEST_TLS_MINIMUM=cnsa2
    accept strict-signed-storage cargo test -p vigilo --locked --features blob-storage-services \
        --test blob_storage_services -- signed_storage_contract --exact --nocapture
    accept presigned-strict cargo test -p vigilo --locked --features blob-storage-services \
        --test evaluator_registry_services -- registry_publication_and_cleanup --exact --nocapture
    stop_service

    start_ceph hybrid X25519MLKEM768
    local root="$VIGILO_BLOB_TEST_TLS_CA_FILE"
    handshake hybrid-server "$root" X25519MLKEM768
    export VIGILO_BLOB_TEST_TLS_MINIMUM=post-quantum
    accept hybrid-signed-storage cargo test -p vigilo --locked --features blob-storage-services \
        --test blob_storage_services -- signed_storage_contract --exact --nocapture
    reject classical-client 'handshake failure|insufficient security|no suitable key share' \
        timeout 10 openssl s_client -brief -tls1_3 -connect "$address" \
            -CAfile "$root" -verify_return_error -groups X25519 </dev/null
    reject wrong-host 'hostname mismatch|IP address mismatch' \
        timeout 10 openssl s_client -brief -tls1_3 -connect "$address" \
            -CAfile "$root" -verify_return_error -verify_ip 127.0.0.1 -groups X25519MLKEM768 </dev/null
    reject untrusted-ca 'unable to get local issuer|unable to verify' \
        timeout 10 openssl s_client -brief -tls1_3 -connect "$address" \
            -CAfile "$scratch/untrusted/root.pem" -verify_return_error -verify_hostname localhost \
            -groups X25519MLKEM768 </dev/null

    accept presigned-hybrid cargo test -p vigilo --locked --features blob-storage-services \
        --test evaluator_registry_services -- registry_publication_and_cleanup --exact --nocapture
}

verify_deployment_listener() {
    local name=$1 root=$2 group=$3
    shift 3
    handshake "$name-server" "$root" "$group" "$@"
    verify_log "$name-server" '^Signature type: mldsa87$'
    reject "$name-classical-signature" 'handshake failure|insufficient security|no suitable signature algorithm' \
        timeout 10 openssl s_client -brief -tls1_3 -connect "$address" -servername localhost \
        -CAfile "$root" -verify_return_error -groups "$group" \
        -sigalgs ecdsa_secp384r1_sha384 "$@" </dev/null
    reject "$name-classical-client" 'handshake failure|insufficient security|no suitable key share' \
        timeout 10 openssl s_client -brief -tls1_3 -connect "$address" -servername localhost \
        -CAfile "$root" -verify_return_error -groups X25519 "$@" </dev/null
    reject "$name-untrusted-client" 'unable to get local issuer|unable to verify|self-signed certificate in certificate chain' \
        timeout 10 openssl s_client -brief -tls1_3 -connect "$address" -servername localhost \
        -CAfile "$scratch/untrusted/root.pem" -verify_return_error -groups "$group" "$@" </dev/null
}

qualify_deployment() {
    cargo build -p sentiment-basic-en --target wasm32-wasip2 --release --locked
    cargo test -p vigilo --locked --test multi_database_e2e --no-run
    prepare_ceph
    export VIGILO_E2E_SENTIMENT_WASM_PATH="$target_dir/wasm32-wasip2/release/sentiment_basic_en.wasm"
    export VIGILO_E2E_MULTI_DATABASE=1
    export VIGILO_E2E_TLS_BROKER_CA_FILE="$scratch/strict/root.pem"
    local root=$VIGILO_E2E_TLS_BROKER_CA_FILE

    cat >"$scratch/strict/postgres-openssl.cnf" <<'OPENSSL'
openssl_conf = vigilo_init
[vigilo_init]
ssl_conf = vigilo_tls
[vigilo_tls]
system_default = vigilo_listener
[vigilo_listener]
SignatureAlgorithms = mldsa87
OPENSSL
    start_postgres strict X25519MLKEM768
    deployment_containers+=("$container")
    container=
    verify_deployment_listener primary "$root" X25519MLKEM768 -starttls postgres
    export DATABASE_URL="postgresql://postgres:fixture-password@localhost:${address##*:}/postgres?sslmode=verify-full&sslrootcert=$root"

    # Only the shard requires a TLS client certificate. Every other service
    # retains its own application authentication over TLS.
    cp -R "$scratch/strict" "$scratch/shard"
    sed -i '/^hostssl/s/$/ clientcert=verify-full/' "$scratch/shard/pg_hba.conf"
    (
        umask 077
        openssl req -new -newkey ML-DSA-87 -noenc -subj '/CN=postgres' \
            -keyout "$scratch/client.key" -out "$scratch/client.csr"
        printf 'keyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\n' >"$scratch/client.ext"
        openssl x509 -req -in "$scratch/client.csr" -CA "$root" \
            -CAkey "$scratch/strict-ca.key" -set_serial 2 -days 2 \
            -extfile "$scratch/client.ext" -out "$scratch/client.pem"
    ) >"$logs/postgres-client-certificate.log" 2>&1
    start_postgres shard X25519MLKEM768 -c ssl_ca_file=/tls/root.pem
    deployment_containers+=("$container")
    container=
    verify_deployment_listener shard "$root" X25519MLKEM768 -starttls postgres \
        -cert "$scratch/client.pem" -key "$scratch/client.key"
    reject shard-without-client-cert 'requires a valid client certificate' \
        postgres_setup localhost "$root" verify-full
    export VIGILO_TEST_SHARD_001_DATABASE_URL="postgresql://postgres:fixture-password@localhost:${address##*:}/postgres?sslmode=verify-full&sslrootcert=$root&sslcert=$scratch/client.pem&sslkey=$scratch/client.key"

    start_rabbitmq strict mlkem1024
    deployment_containers+=("$container")
    container=
    verify_deployment_listener broker "$root" MLKEM1024
    export MESSAGING_URL="amqps://qualification:fixture-password@localhost:${address##*:}?connection_timeout=5000"

    start_ceph strict MLKEM1024
    deployment_containers+=("$container")
    container=
    verify_deployment_listener storage "$root" MLKEM1024
    local role
    for role in cases registry; do
        cat >"$scratch/$role.toml" <<CONFIG
adapter = 's3'
alias = '$role'
bucket = '$DEV_S3_BUCKET'
prefix = 'deployment/$role'
region = 'us-east-1'
endpoint = '$VIGILO_BLOB_TEST_ENDPOINT'
path_style = true
tls_minimum = 'cnsa2'
tls_ca_file = '$root'
server_certificate = 'ml-dsa-87'
[credential_variables]
access_key = 'DEV_S3_ACCESS_KEY_ID'
secret_key = 'DEV_S3_SECRET_ACCESS_KEY'
CONFIG
    done
    export VIGILO_STORAGE_CONFIG="$scratch/cases.toml"
    export VIGILO_EVALUATOR_REGISTRY_STORAGE_CONFIG="$scratch/registry.toml"
    accept cross-shard timeout 180 cargo test -p vigilo --locked --test multi_database_e2e \
        -- cross_shard_run_completes_and_exports_results --exact --nocapture
    verify_log cross-shard 'test cross_shard_run_completes_and_exports_results \.\.\. ok'
    verify_log cross-shard 'native deployment agent TLS: .*TLSv1_3.*X25519MLKEM768'
}

qualify_"$service"
