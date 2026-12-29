#!/usr/bin/env bash
# Freeze four real Wasm versions and the public evidence used by both builds.
set -euo pipefail
cd "$(dirname "$0")/../.."
binary=$(realpath "${1:-target/release/vigilo}")
mkdir -p target/perf/runs
out=$(mktemp -d "$PWD/target/perf/runs/identity-fixture-XXXXXXXX")
echo "$out"
d=$(mktemp -d)
trap 'rm -rf -- "$d"' EXIT
mkdir -p "$d/evaluators" "$d/vigilo"
cp -r vigilo/wit "$d/vigilo/"
cp Cargo.lock "$d/"
echo '[workspace]
resolver="3"
members=["evaluators/sentiment-basic-en"]' > "$d/Cargo.toml"
src="$d/evaluators/sentiment-basic-en"
cp -r evaluators/sentiment-basic-en "$src"
export CARGO_NET_OFFLINE=true CARGO_TARGET_DIR="$d/target"
openssl genpkey -algorithm ML-DSA-87 -out "$d/key"
openssl pkey -in "$d/key" -pubout -out "$out/public.pem"
for i in 0 1 2 3; do
    sed -i -E "s/^version = \"0.2.[0-9]\"/version = \"0.2.$i\"/" "$src/Cargo.toml"
    cargo build --manifest-path "$d/Cargo.toml" --offline --target wasm32-wasip2 --release
    archive="$out/$i.tar.gz"
    "$binary" -q evaluator package "$src" --release --output "$archive" >"$out/$i.json"
    digest=$(b3sum --no-names "$archive")
    for ns in vigilo $(printf 'trial%02d\n' {0..51}); do
        printf 'vigilo/evaluator-publication/v2\n%s/sentiment-basic-en:0.2.%d\n%s\n' "$ns" "$i" "$digest" > "$d/message"
        openssl pkeyutl -sign -rawin -inkey "$d/key" -in "$d/message" -out "$out/$ns-$i.sig"
    done
done
(cd "$out" && b3sum *.tar.gz *.json *.sig public.pem >BLAKE3SUMS)
