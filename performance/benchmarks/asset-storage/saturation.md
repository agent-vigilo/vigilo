# Worker saturation

[Asset storage benchmarks](README.md)

Keep the default of four media attempts and four storage transfers. More
transfers help when storage is slow. On the local reader, eight simultaneous
transfers added overhead with no injected delay. Raising the asset budget
also leaves the worker's four streamed response slots unchanged.

## What limits a batch?

The main comparison uses eight cases from one pinned publication. Each case
selects the same 16 MiB file in two roles. It reserves one copy and makes
one payload request. The reader checks the digest and writes an actual
temporary file. An in-memory transport gates the payload requests and adds
the specified delay to each. This isolates admission and staging from Ceph,
HTTP and Wasm execution.

The attempt spool holds verified files until the case releases them. Transfer
staging covers a file while it downloads. Whichever budget fills first
limits new reads. The table reports simultaneous payload requests at the
gate, including requests held there before their first byte.

| Attempts | Transfers | Spool MiB | Staging MiB | Delay per read | Peak reads | Median batch | Cases/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 4 | 128 | 128 | 0 ms | 1 | 96 ms | 83.3 |
| 8 | 1 | 128 | 128 | 0 ms | 1 | 98 ms | 81.6 |
| 4 | 4 | 128 | 128 | 0 ms | 4 | 121 ms | 66.1 |
| 8 | 8 | 128 | 128 | 0 ms | 8 | 147 ms | 54.4 |
| 8 | 8 | 32 | 128 | 0 ms | 2 | 111 ms | 72.1 |
| 8 | 8 | 128 | 16 | 0 ms | 1 | 95 ms | 84.2 |
| 8 | 1 | 128 | 128 | 40 ms | 1 | 424 ms | 18.9 |
| 8 | 4 | 128 | 128 | 40 ms | 4 | 218 ms | 36.7 |
| 8 | 8 | 128 | 128 | 40 ms | 8 | 196 ms | 40.8 |

At 40 ms of delay, four transfers nearly halved batch time compared with
one. Increasing from four to eight saved another 22 ms. Without added
delay, one transfer finished faster than eight at the same attempt limit.
The test uses a single-threaded Tokio runtime, memory copies and local disk.
Use it to compare queueing behavior, not to size a network storage service.

Two additional workloads check the boundaries.

- **Maximum case size.** Eight cases each selected four distinct 16 MiB
  files. A 64 MiB attempt spool held one case and 16 MiB of staging held
  one file. All 32 reads finished, with a median batch time of 378 ms.
  Each file released its staging reservation before the next read.
- **Maximum attempt count.** With 64 transfer slots, 256 MiB of staging
  and a 1 GiB attempt spool, 17 cases reached 16 simultaneous reads.
  The remaining case waited. Median batch time was 356 ms. This verifies
  admission at the configured limit without driving 64 simultaneous transfers.

Each configuration first cancels a full queue and then completes a batch.
Three timed batches follow. Every batch must reach the expected concurrency,
release all active reads and finish within its deadline. Completed batches
must perform exactly one payload request per distinct file per case.
Three samples support a median comparison only.

## Can text work progress while responses are full?

Yes, with another chunk slot available. A single worker admitted two chunks
and allowed eight media attempts with 128 MiB of asset spool space. The
test sent raw 16 MiB files to a loopback agent. Each 16 MiB streamed reply
stopped one byte short until all four response slots were occupied. Four
text cases in another chunk finished while those slots remained full.

The same worker ran the sequence twice against disposable PostgreSQL,
RabbitMQ and Ceph, first to verify correctness and then to collect samples.
The worker used the debug build and a release Wasm evaluator. Each phase
started a fresh eight-case run. Open temporary files at the hold point
totaled 128 MiB minus four bytes in all three samples.

| Action while full | Time to cleanup | Observed result |
| --- | ---: | --- |
| Replace the leased chunk's claim token | 11.402 s | No fifth call or partial result |
| Cancel the run through the CLI | 14.467 s | No fifth call or partial result |
| Release the final bytes and serve the other four requests | 1.436 s | Eight first attempts scored correctly with matching lengths and BLAKE3 digests |

Each phase ended with zero open spool files, an empty temporary directory
and zero pending uploads. The last phase also waited for chunk settlement.
Peak worker RSS was 184.2 MiB across the sequence. That high-water mark
does not measure memory released. The recovery checks use file cleanup
and the ability to fill all slots again.

The worker observes loss of authority through its 15-second heartbeat.
The first two intervals include time waiting for that check. Cancellation
stops local work but cannot undo a request the agent has received. These
single observations are diagnostic. They do not set latency thresholds
or measure text progress when all chunk slots are busy.

## Reproduce

Run on Linux with Docker Compose, Rust and the `wasm32-wasip2` target.
The worker test inspects its own child process under `/proc` to count
temporary files, including anonymous response files.

```bash
set -eo pipefail
mkdir -p target/perf/runs
run=$(mktemp -d target/perf/runs/asset-saturation-XXXXXXXX)
bash scripts/testing/distributed-e2e.sh asset-saturation |
  sed -n 's/^asset_\(pressure\|saturation\)=//p' > "$run/samples.jsonl"
test "$(wc -l < "$run/samples.jsonl")" -eq 14
```

The script removes the disposable stack and volumes on exit. Use samples
only after a successful exit. To repeat just the reader measurements without
services, run the following command.

```bash
VIGILO_E2E_ASSET_SATURATION=1 cargo test -p vigilo --locked --lib -- \
  --exact case_reader::tests::saturation::saturated_reads_cancel_and_refill --nocapture
```
