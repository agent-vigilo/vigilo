# Delivering case assets and reading one response

[Asset storage benchmarks](README.md) · Recorded 2026-12-22

**Keep buffered capture as the default for small replies.** Eight 128 KiB
replies occupied one 1 MiB object with buffering and eight objects with
streaming. Reading one reply transferred exactly 128 KiB in either case.
At 4 MiB, each reply filled a pack by itself. Choose streaming when replies
can exceed the buffered limit or the workload requires file-backed capture.

Use the request format the agent expects. If either format works, raw delivery
is the simplest way to send one file. Multipart lets the agent receive a
prompt alongside the file. Mapping two fields to the same asset sends the
file twice, even though both fields refer to one published asset.

## Request budget

Each row uses the same 128 KiB opaque binary file. The text part contains
22 UTF-8 bytes. Framing includes boundaries, part headers and separators.
The budget applies to the encoded HTTP body and excludes HTTP headers.

| Request | File bytes | Text bytes | Framing bytes | Required body budget | Median HTTP ms buffered / streamed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Raw | 131,072 | 0 | 0 | 131,072 | 8.5 / 6.5 |
| Multipart, one file | 131,072 | 22 | 291 | 131,385 | 17.5 / 11.0 |
| Multipart, same file twice | 262,144 | 22 | 435 | 262,601 | 24.5 / 12.0 |

For example, setting `harness.http.max_request_bytes` to 262,144 covers
the two file copies but leaves no room for the prompt or framing. The full
request needed 457 more bytes. Field names and media types affect that cost.

## Retention and retrieval

The 128 KiB rows combine 24 batches per mode, with 192 individual reads
each. The 4 MiB rows combine three batches per mode, with six reads each.
PUTs and worker GETs are per batch. Worker GETs include verification and
input reads. Every individual read issued one additional range GET.

| Responses per batch | Capture | PUTs | Worker GETs | Median worker ms | Median single read ms |
| --- | --- | ---: | ---: | ---: | ---: |
| 8 × 128 KiB | Buffered | 1 | 21 | 2,233 | 3.58 |
| 8 × 128 KiB | Streamed | 8 | 28 | 2,132 | 3.61 |
| 2 × 4 MiB | Buffered | 2 | 14 | 1,974 | 16.91 |
| 2 × 4 MiB | Streamed | 2 | 14 | 1,912 | 15.05 |

**The consistent saving was storage requests.** Worker times varied enough
to reverse the apparent speed advantage. In the first 128 KiB pass, median
worker time was 1,814 ms buffered and 1,694 ms streamed. In the second it
was 2,233 ms buffered and 2,388 ms streamed. Keep the same capture policy
across media types unless measurements on the intended workload justify
a change.

## Media type comparison

Each request selects one 128 KiB file twice and includes the text part.
Each response contains one copy. The HTTP and read columns show medians
across 24 attempts per capture mode, with buffered first.

| Media type | Request bytes | HTTP ms buffered / streamed | Single read ms buffered / streamed |
| --- | ---: | ---: | ---: |
| `image/png` | 262,571 | 18.0 / 10.0 | 2.62 / 3.59 |
| `video/mp4` | 262,571 | 14.0 / 11.0 | 3.62 / 3.56 |
| `application/pdf` | 262,583 | 17.5 / 13.0 | 3.19 / 3.99 |
| `audio/wav` | 262,571 | 19.5 / 10.0 | 3.85 / 3.77 |
| `application/octet-stream` | 262,601 | 24.5 / 12.0 | 3.66 / 3.55 |
| `application/vnd.example+binary` | 262,613 | 15.5 / 10.5 | 3.59 / 3.45 |

## What the benchmark measures

The [delivery fixture](../../../vigilo/tests/multi_database_e2e/asset_delivery.rs)
publishes cases with an input file and a private reference. A local Direct
Probe target checks the entire HTTP body against an independent encoding.
It returns one copy of the file. The test-only Wasm evaluator verifies the
media type, length and BLAKE3 digest. Each attempt must score true on its
first try, pass the run gate and commit a distinct range or object.

- **Worker time** starts at process launch and ends when `worker once` exits.
  It includes case retrieval, Wasm startup, delivery, capture, verified
  storage writes and settlement. Publication, coordinator work, final gate
  checks and subsequent reads are outside the timer.
- **HTTP time** comes from each attempt's HTTP send and body capture timer.
  It includes the loopback receiver's byte checks. The worker checks file
  boundaries and prepares the request before this timer starts.
- **Single read** times a version-pinned Ceph range GET, byte comparison,
  BLAKE3 verification and copy. It uses a shared SDK client and already
  resolved storage references. It excludes caller authorization and SQL
  routing. Calibrated gateway counters must show one GET per response and
  exactly the requested bytes across the batch.

Each format uses synthetic data. A private PNG chunk and an MP4 free space
box equalize transfer sizes without increasing image dimensions or video
duration. The PDF has a blank page and the WAV contains silence. The opaque
and custom types cycle through every byte value. These tests measure byte
delivery and integrity. They do not measure decoding or model inference.

## Failure checks

Before the timing rounds, both capture modes must pass six checks each.

- Set the request limit one byte below the complete body for each of the
  three request shapes. The worker must report a body limit failure and the
  listener must receive zero connections.
- Interrupt a response halfway through, exceed the response limit by one
  byte, or send a mismatched media type. Each must produce its expected
  failure category and a failed gate.

All failures retain attempt provenance with no original body, storage
location, binary score or pending upload. The gateway must
report zero object writes. Successful requests use the exact encoded budget.
The receiver checks the headers and complete body for unintended content,
including the private reference.

## Reproduce

Run from the workspace root with Docker Compose, Rust and the
`wasm32-wasip2` target installed.

```bash
set -o pipefail
mkdir -p target/perf/runs
run=$(mktemp -d target/perf/runs/asset-delivery-XXXXXXXX)
bash scripts/testing/distributed-e2e.sh asset-delivery |
  sed -n 's/^asset_delivery=//p' > "$run/samples.jsonl" &&
  test "$(wc -l < "$run/samples.jsonl")" -eq 54
```

Use results only after a successful exit. The script creates isolated
PostgreSQL, RabbitMQ and Ceph services and removes the stack and volumes
on exit. The first pass checks all 18 configurations. Three measured passes
alternate the order. Each JSON line contains one batch with per-attempt
HTTP and single-read samples. Worker GET counts include case and evaluator
reads as well as verification. Single reads are counted separately.

The run used a debug worker and a release Wasm guest on a single local
machine. Eight cases in one chunk share the same input. The 4 MiB check uses
two cases. Compare timings within a batch size. Three batches per configuration
are enough to illustrate the storage tradeoff. They cannot establish a
production throughput target or a universal streaming threshold.
