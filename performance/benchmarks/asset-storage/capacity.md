# Text and media on one worker

[Asset storage benchmarks](README.md)

**Keep four media slots for these workloads.** Four 2048 × 2048 WebP
comparisons settled in 501 ms after release with four slots and 1,507 ms
with one. The one-slot worker also had smaller staging budgets. It finished
all four cases without retries, with three transfers still to make after
release. The four-slot worker had already received nearly all four bodies.

The image tuning example (64 MiB of Wasm memory, 5.6 billion fuel and five
seconds) handled the tested 2048 × 2048 patterns under concurrency. This
does not justify giving every evaluator that much fuel. The default worker
handled the smaller 256 × 256 PNG.

## Did text slow down?

Text completed on the first attempt in every sample. MP4 was the only
workload with a higher median text time on both stacks. Its median increased
by 17 ms on the first stack and 108 ms on the second. The text-only baseline
also varied widely. Repeat this comparison with more samples before setting
a latency target, especially for workers handling large streamed replies.

Each cell shows milliseconds for a four-case text chunk. Each stack ran
three measured samples per row. Compare each mixed workload with the
text-only row for the same budget and stack.

| Budget | Concurrent media | Stack 1 median | Stack 2 median | All six, min–max |
| --- | --- | ---: | ---: | ---: |
| Default | None | 106.6 | 166.1 | 86.3–186.8 |
| Default | PNG | 93.9 | 107.9 | 91.4–160.9 |
| Raised | None | 60.7 | 129.9 | 57.7–570.0 |
| Raised | WebP | 99.8 | 98.8 | 77.8–121.5 |
| Raised | PNG | 86.4 | 117.7 | 68.3–282.8 |
| Raised | BMP | 107.0 | 129.8 | 94.2–297.1 |
| Raised | MP4 | 77.4 | 237.4 | 65.8–266.2 |
| Constrained | None | 88.6 | 99.8 | 85.4–219.0 |
| Constrained | WebP | 86.2 | 92.0 | 81.8–222.2 |

## Time and space for four media cases

Preparation and settlement are medians across both stacks. The last column
shows the largest open temporary file total observed at the hold point
on the second stack. It includes input files and partial responses.

| Budget | Media | Preparation (s) | Release to settlement (ms) | Held (MiB) |
| --- | --- | ---: | ---: | ---: |
| Default | PNG | 2.20 | 83.5 | 0 |
| Raised | WebP | 2.32 | 501.4 | 19.8 |
| Raised | PNG | 2.78 | 720.3 | 128.0 |
| Raised | BMP | 2.70 | 665.9 | 96.0 |
| Raised | MP4 | 2.78 | 467.7 | 64.0 |
| Constrained | WebP | 2.28 | 1,507.3 | 5.0 |

Worker peak RSS reached 201.6 MiB with defaults, 408.0 MiB with raised
limits and 231.6 MiB with constrained staging. Each peak covers the entire
worker lifetime, including warmup and all formats for that budget. The
raised worker ran more formats than the constrained worker.

## What the benchmark measures

Each disposable stack has two PostgreSQL databases, RabbitMQ and Ceph.
Each budget starts a new debug worker with two in-flight chunk slots and
release Wasm guests. One chunk contains four sentiment cases. The other,
when present, contains four media cases. Each uses a single shared source
file. Images also grant that file as the expected reference. The agent
echoes the exact raw request. The image evaluator compares decoded pixels.
The MP4 guest checks length, media type and BLAKE3 without decoding frames.

The harness holds the last byte of each admitted media response until the
first text request arrives. Timing starts at that point and ends separately
for each chunk when PostgreSQL reports settlement, polled every 5 ms.
With one slot, the remaining three transfers happen inside that interval.
Preparation includes local file setup, CLI publication, run creation,
coordinator dispatch and transfers up to the hold. It excludes the pause
to submit text. These intervals describe different phases of the same run.
Neither measures time spent waiting to admit text on a fully occupied worker.

Every workload passes once before sampling. Each sample checks the exact
request bytes, four first-attempt scores per chunk, aggregate outcomes,
retained media bytes read back from Ceph, and absence of pending uploads
and leftover temporary files. The harness repeats the text baseline before
each group of media samples. Timing variation is diagnostic. No latency
threshold gates correctness.

## Configuration checks

The benchmark checks all ten asset defaults in the root `System.toml`
example and the documented maxima against `vigilo dataset limits`. It checks
the effective value and source of every asset override. The report covers
asset limits only. The worker exercises the [image benchmark settings](media.md#worker-settings-for-the-image-benchmark)
and the [streaming example](../../../web/docs/configuration/runtime-settings.mdx#streamed-media).
The harness checks both examples against the configuration it runs.

- **Default** uses buffered 256 × 256 PNGs and four media slots.
- **Raised** allows 16 MiB per file and 32 MiB per case, counting both
  roles. HTTP request and streamed response ceilings are each 16 MiB.
  Wasm gets 64 MiB, 5.6 billion fuel and five seconds per invocation.
  The 2048 × 2048 images use the [patterned fixtures](media.md). The PNG
  and MP4 are padded to exactly 16 MiB each.
- **Constrained** keeps the raised HTTP and Wasm settings. It uses the
  default file and case limits, one media slot and 16 MiB each for packed
  memory and standalone spooling. It runs the same WebP as the raised worker.

This matrix measures worker concurrency. It does not qualify every accepted
encoding or establish publication throughput at the 64 GiB default or 1 TiB
ceiling. The [largest measured publication](scale.md) is 58.6 GiB.

## Reproduce

Run from the repository root on Linux with Docker Compose, Python 3 and
the Rust `wasm32-wasip2` target. Each invocation removes its own stack and
volumes. Keep samples only after a successful exit.

```bash
set -eo pipefail
mkdir -p target/perf/runs
for pass in 1 2; do
  run=$(mktemp -d target/perf/runs/asset-capacity-XXXXXXXX)
  bash scripts/testing/distributed-e2e.sh asset-capacity |
    sed -n 's/^asset_capacity=//p' > "$run/samples.jsonl"
  test "$(wc -l < "$run/samples.jsonl")" -eq 27
done
```
