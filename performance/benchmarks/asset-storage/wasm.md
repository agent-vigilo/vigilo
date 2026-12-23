# Wasm resource capacity

[Asset storage benchmarks](README.md)

Use 64 KiB reads for full scans. The evaluator read 64 MiB of case files
and a 16 MiB streamed response twice in 2,648 calls. Halving the read size
exhausted the 4,096-call budget before the second pass finished.

**Check the memory limit before raising file limits.** The default 64 MiB
Wasm setting cannot retain 80 MiB of resources in one invocation. Raising
only `runtime.worker.wasm.max_memory_bytes` to `83886080` admitted both
passes with the default 50 million fuel and five-second deadline. One byte
less failed during binding. This is the minimum for this specific selection.
Decoding or mapping additional content can require more memory.

## Reads and fuel

One pinned case used all 48 grants, 16 per role. Four large files and 44
one-byte files together filled the 64 MiB case limit. The original response
occupied one more handle. Each file had a distinct byte marker. The guest
checked the length and both end markers of every returned range. The host
verified the guest's exact call count, returned bytes, handle count and
completion result before timing and again on every sample.

| Access pattern | Successful reads | MiB returned | Median ms | Fuel per invocation | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| One pass, 64 KiB | 1,324 | 80 | 517 | 663,976 | Complete |
| Two passes, 64 KiB | 2,648 | 160 | 1,030 | 985,578 | Complete |
| Two passes, 32 KiB | 4,096 | 126.625 | 836 | 1,465,148 | Call 4,097 rejected |
| Same 64 KiB range repeatedly | 4,096 | 256 | 1,625 | 1,692,339 | Call 4,097 rejected |

The guest used 128 MiB of configured memory, 250 million fuel and a
15-second deadline for these comparisons. Fuel includes instantiation
and requirement discovery. It counts guest operations and does not measure
host file I/O. The guest checks ranges without decoding media.

## Storage and isolation

The worker reader fetched one index page, four complete objects and 44
ranges from a shared pack through a counting in-memory transport. The
64 MiB of payload bytes were verified before evaluation. The large members
and streamed response used real temporary files. **No additional storage
requests** occurred during evaluation, including after traps and repeated
invocations. These counts exclude run setup and publication.

Eight concurrent stores read 640 MiB in 10,592 successful calls in a median
705 ms. Each guest also attempted one read with another store's handle and
received `invalid-handle`. A separate check rejected a handle from an
earlier invocation. The parallel timer includes thread launch and evaluation
after binding. The single-store timer includes store creation and binding.
Both exclude component compilation and file preparation.

A separate buffered fixture bound 48 assets, the original body and 15
distinct mapped resources. All 64 handles were readable. A sixteenth
mapped resource caused binding to fail. Streamed responses cannot carry
those mappings.

The checks force a guest trap after a read, zero remaining fuel and an
expired Wasmtime epoch. They verify that stores release file grants and
later evaluations succeed. All four response writers can reacquire their
slots after the original input is dropped. Forced expiry verifies interruption
without relying on a race against wall time.

A separate Linux replay sampled the test process every 20 ms. Peak RSS
was 186.5 MiB including the in-memory storage fixture, compiler and host.
Open temporary files reached 80 MiB minus the 44 packed bytes held in
memory. The private temporary directory was empty after exit. These are
process measurements, not a per-evaluator memory requirement.

## Reproduce

Run from the repository root with the `wasm32-wasip2` target installed.
The full test owns the response slots in its process. Run it in isolation.

```bash
set -eo pipefail
mkdir -p target/perf/runs
run=$(mktemp -d target/perf/runs/wasm-resources-XXXXXXXX)
cargo build -p resource-pressure-fixture --locked --release --target wasm32-wasip2
VIGILO_BENCH_WASM_RESOURCES=1 cargo test -p vigilo --locked --lib \
  --features evaluator-abi-fixtures -- --exact \
  evaluator_abi::tests::resource_pressure_in_real_stores --nocapture |
  sed -n 's/^wasm_pressure=//p; s/^wasm_parallel=//p' > "$run/samples.jsonl"
test "$(wc -l < "$run/samples.jsonl")" -eq 7
```

The normal fixture test uses 4 MiB of assets, a 1 MiB response and two
stores. Full measurements use a debug host and release guest on one local
machine. Each median covers three samples. Use the timings for comparisons
within this workload. They do not predict production latency or decoder costs.
