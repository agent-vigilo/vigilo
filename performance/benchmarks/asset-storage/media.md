# Image and video capacity

[Asset storage benchmarks](README.md)

**File size alone cannot tell you whether a case will finish.** Comparing two
2048 × 2048 patterned images took 4.45 billion fuel for lossless WebP,
2.17 billion for PNG and 701 million for BMP. A solid WebP of the same
dimensions took 1.61 billion. The guest must decode both images before
comparing their RGBA8 pixels.

For the tested images through 2048 × 2048, keep 64 MiB of Wasm memory and
the five-second deadline. A worker budget of **5.6 billion fuel** covered
all three formats with at least 25% over the highest observed fuel use.
This also covered a PNG reply padded to 16 MiB and all MP4 integrity checks.
Use this as a starting point for a worker running similar cases. Raising
fuel allows every guest on the worker to run more instructions.

| Worker settings tested | Memory | Fuel | Deadline | Completed |
| --- | ---: | ---: | ---: | ---: |
| Default | 64 MiB | 50 million | 5 s | 4 of 25 |
| Higher memory and deadline | 128 MiB | 250 million | 15 s | 8 of 25 |
| Higher fuel only | 64 MiB | 5.6 billion | 5 s | 19 of 25 |

**One case exceeded the hard fuel limit.** The 8192 × 2048 patterned WebP
exhausted 10 billion fuel at both 160 MiB and 1 GiB. The latter run allowed
600 seconds. A solid image at those dimensions passed. Treat the dimension
and pixel ceilings as admission checks. They cannot guarantee a score for
every legal encoding.

## Worker settings for the image benchmark

```toml
[runtime.worker.wasm]
max_memory_bytes = 67108864
fuel_per_evaluation = 5600000000
timeout_ms = 5000
```

## Results by workload

Each row shows the first passing memory tier, the median of three runs and
the fuel consumed per invocation. The last column gives a fuel budget
verified in a separate run. Both fuel columns use millions of units.
All verified budgets passed with a one-second deadline except the
4096 × 2048 WebP, which used two seconds and the full fuel ceiling.
That case left less than the target 25% fuel margin.

### PNG, lossless WebP and uncompressed 24-bit BMP

Each run compares a verified reference with a streamed response. The
pattern varies red and green with pixel position and blue with their
bitwise XOR. Solid images are opaque white and compress by more than 100:1.
The padded PNG adds an ancillary chunk to the response only. Its reference
is the same 5,850,467-byte PNG as the patterned 2048 × 2048 case.

| Case | Reply bytes | Memory MiB | Median ms | Fuel M | Verified M |
| --- | ---: | ---: | ---: | ---: | ---: |
| PNG 256 × 256 pattern | 91,862 | 16 | 3.3 | 34.9 | 50 |
| PNG 512 × 512 pattern | 366,336 | 16 | 11.3 | 136.5 | 200 |
| PNG 1024 × 1024 pattern | 1,463,468 | 16 | 45.1 | 542.8 | 700 |
| PNG 2048 × 2048 pattern | 5,850,467 | 48 | 176.9 | 2,168.5 | 2,750 |
| PNG 2048 × 2048 padded | 16,777,216 | 64 | 253.4 | 2,325.5 | 2,950 |
| PNG 2048 × 2048 solid | 21,122 | 48 | 49.9 | 501.8 | 650 |
| PNG 8192 × 2048 solid | 67,060 | 160 | 170.0 | 1,998.5 | 2,500 |
| PNG 8192 × 2048 pattern | 324,895 | 160 | 236.8 | 3,951.9 | 4,950 |
| WebP 256 × 256 pattern | 40,404 | 16 | 4.9 | 69.9 | 100 |
| WebP 512 × 512 pattern | 161,898 | 16 | 17.8 | 278.3 | 350 |
| WebP 1024 × 1024 pattern | 648,736 | 16 | 69.4 | 1,112.1 | 1,400 |
| WebP 2048 × 2048 pattern | 2,597,820 | 48 | 277.0 | 4,448.4 | 5,600 |
| WebP 2048 × 2048 solid | 1,742 | 48 | 93.8 | 1,613.5 | 2,050 |
| WebP 8192 × 2048 solid | 6,730 | 160 | 375.5 | 6,452.5 | 8,100 |
| WebP 4096 × 1536 pattern | 3,894,900 | 64 | 411.4 | 6,671.1 | 8,350 |
| WebP 4096 × 2048 pattern | 5,195,444 | 96 | 553.9 | 8,895.9 | 10,000 |
| WebP 8192 × 2048 pattern | 10,390,696 | — | — | >10,000 | — |
| BMP 256 × 256 pattern | 196,662 | 16 | 3.8 | 11.0 | 50 |
| BMP 512 × 512 pattern | 786,486 | 16 | 12.8 | 43.9 | 100 |
| BMP 1024 × 1024 pattern | 3,145,782 | 16 | 49.3 | 175.3 | 250 |
| BMP 2048 × 2048 pattern | 12,582,966 | 48 | 200.1 | 700.8 | 900 |
| BMP 4096 × 1365 pattern | 16,773,174 | 64 | 264.8 | 934.0 | 1,200 |

At 4096 pixels wide, a BMP with 1,365 rows fits in 16 MiB. Adding one row
exceeded the file limit and left no complete response. Increasing Wasm
memory cannot make an oversized response admissible.

### MP4 integrity

The test guest checks the media type, length and BLAKE3 digest of the
complete stream. It does not decode video. All three cases use the same
four-frame clip. An MP4 free-space box changes the transfer size.

| Case | Reply bytes | Memory MiB | Median ms | Fuel M | Verified M |
| --- | ---: | ---: | ---: | ---: | ---: |
| Short clip | 133,197 | 16 | 1.4 | 4.7 | 50 |
| 4 MiB | 4,194,304 | 16 | 31.2 | 149.0 | 200 |
| 16 MiB | 16,777,216 | 16 | 121.9 | 595.8 | 750 |

## How to interpret the measurements

- The harness compiles release Wasm guests once. Each sample uses a fresh
  store in a debug host. Timings include binding, reads, decoding or hashing,
  comparison and output mapping. They exclude fixture generation, asset
  preparation and stream capture. There is no network or database traffic
  in the timed section.
- The normal adapter must return the correct score before timing. The
  checks include a one-pixel change, truncated references and replies,
  invalid limits, corrupt and truncated MP4 data, and one byte over the
  stream limit. Unknown traps and unexpected budget failures fail the run.
- The memory sweep tries 16, 32, 48, 64, 96, 128, 160, 192, 256, 384, 512
  and 1024 MiB with 10 billion fuel and 60 seconds. Tiers below the retained
  input size are skipped. The first passing tier is a tested bound, not an
  exact allocation measurement.
- The replay rounds 125% of the largest measured fuel count up to the next
  50 million, capped at 10 billion. It rounds twice the slowest sample up to
  a whole second. Three samples cannot establish a production tail latency
  or a safe deadline under contention.
- On Linux, sampling the test process every 20 ms recorded 338.1 MiB peak
  RSS and 32.0 MiB of open temporary files. The process includes the host,
  fixture generation, compilation and guest memory. Its private temporary
  directory was empty on exit.

## Reproduce

Run from the workspace root with the Rust `wasm32-wasip2` target installed.
No external codecs or services are required.

```bash
set -eo pipefail
mkdir -p target/perf/runs
run=$(mktemp -d target/perf/runs/media-capacity-XXXXXXXX)
cargo build -p image-exact -p response-resource-fixture \
  --release --locked --target wasm32-wasip2
VIGILO_BENCH_MEDIA_CAPACITY=1 cargo test -p vigilo --locked --lib \
  --features evaluator-abi-fixtures -- --exact \
  evaluator_abi::tests::media_capacity_in_real_stores --nocapture |
  sed -n 's/^media_capacity=//p; s/^media_unqualified=//p' > "$run/samples.jsonl"
test "$(wc -l < "$run/samples.jsonl")" -eq 25
```

Check the `failure` field before using any row. A record of fuel exhaustion
has no timing samples. Omit the environment variable for the small
correctness checks alone.
