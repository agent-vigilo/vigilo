# Preparing local asset files

[Asset storage benchmarks](README.md) · Recorded 2026-12-15

**Reuse each path's digest within a pass and reopen local files for verification.**
Reopening finished faster in all 16 paired trials. At 4 GiB, a complete second
pass still took about 1.1 seconds with cached files. Avoid a separate verification
scan when the same check can run while transferring the bytes.

## How much does preparation cost?

The client opened one shared file once per pass for 4,096 references. With
4,096 different paths, identical content cost nearly as much to discover as
unique content. Equal digests can save subsequent transfers. The client still
has to read each distinct source to establish that equality.

The table shows the reopen strategy. Times are independent medians of four
release trials. Total is the median of paired phase sums, including hashing.
Peak is the highest observed client RSS. Each path appears once unless noted.

| Fixture | Source paths | Bytes per pass | Prepare ms | Verify ms | Payload hashing ms, both passes | Total ms | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Shared file, 4,096 references | 1 | 4 MiB | 1.45 | 1.01 | 1.27 | 2.45 | 6.46 |
| Identical 64 KiB files | 4,096 | 256 MiB | 86.68 | 84.24 | 77.11 | 171.06 | 6.60 |
| Unique 64 KiB files | 4,096 | 256 MiB | 90.51 | 87.73 | 81.09 | 178.23 | 6.67 |
| Unique 4 MiB files | 64 | 256 MiB | 69.21 | 68.43 | 75.56 | 136.98 | 6.42 |
| Unique 4 MiB files | 1,024 | 4,096 MiB | 1,232.99 | 1,131.69 | 1,250.90 | 2,371.66 | 6.40 |
| Same files after cache hint | 1,024 | 4,096 MiB | 2,761.30 | 1,145.29 | 1,211.07 | 3,905.04 | 6.42 |

## Does a local snapshot help?

| Fixture | Reopen total ms | Stage total ms | Stage wins out of four | Extra scratch writes |
| --- | ---: | ---: | ---: | ---: |
| Shared file | 2.45 | 2.88 | 0 | 4 MiB |
| Identical 64 KiB files | 171.06 | 204.48 | 0 | 256 MiB |
| Unique 64 KiB files | 178.23 | 209.88 | 0 | 256 MiB |
| Unique 4 MiB files | 136.98 | 177.48 | 0 | 256 MiB |

The three 256 MiB fixtures took 18–30% longer with staging. This comparison
uses cached local sources. A remote source or one that cannot be reopened
may justify the extra write. Neither strategy measures network transfer.

## How much reaches storage?

Both 4 GiB trials read 8 GiB of logical data across two passes. With warm
files the median total was 2.37 s (2.22–2.47 s). With a cache eviction hint,
Linux charged exactly 4 GiB of storage reads to preparation and zero to
verification in all four trials. Median total time rose to 3.91 s (3.80–4.02 s). The second pass benefited from the filesystem cache in both
groups. Under memory pressure the same scan could require another storage read.

The maximum observed RSS across all 40 samples was 6.96 MiB. This measures
one serial client. Concurrent transfers and full publication costs require
separate measurements.

## What the client does

The [benchmark](../../../xtask/src/perf/asset_storage.rs) prepares synthetic
binary files with deterministic BLAKE3 XOF output. A separate parent process
computes the expected ordered bindings using one-shot hashes before running
the client. Each isolated client reads one file at a time with a single
256 KiB buffer. It caches digests by path and tracks unique content. Paths
are numeric fixture identifiers. These memory measurements exclude parsing
case documents, real path strings, catalog pages, remote transfers and workers.

Both strategies compute a BLAKE3 digest per distinct path and verify the
length and digest again on the second pass.

- **Reopen** reads the original paths again. The second pass can catch
  source changes between preparation and upload.
- **Stage** copies bytes to one private file during preparation and checks
  that snapshot on the second pass. Later source edits are invisible to
  this check. Staging uses up to 256 MiB of logical scratch space. The 4 GiB
  input exceeds that limit and runs only with source reads.

Scratch writes are buffered. No durability flush is included in the timed
path. Logical byte counts measure application I/O. On Linux the change in
`/proc/self/io` `read_bytes` separately records storage reads charged to
the client. File creation, cache preparation and process launch stay outside
phase times. The hash timer covers payload updates and finalization. Total
time includes file opens, reads, hashing, path lookup, binding construction
and any scratch writes. Peak RSS covers the child process including runtime
overhead. It excludes the parent's fixture allocations and filesystem cache.

## Reproduce

From the repository root, allow at least 4 GiB of free scratch space plus
filesystem overhead. No services or existing dataset are needed.

```bash
cargo build --locked --release -p xtask
target/release/xtask perf asset-storage
```

Each strategy first passes a discarded verification trial. Four subsequent
rounds alternate strategy order. Each child has a 180-second watchdog.
The parent checks the ordered binding digest, distinct content count, file
opens and exact logical I/O totals for every trial. It removes each fixture
directory before starting the next and writes the verified report under
`target/perf/runs`. Only Linux runs the extra 4 GiB cache experiment. It
syncs the generated inputs and requests eviction of those files alone before
the first pass of each such trial.

## Evidence

Base revision `19f8a2389ed32680761623351d0f6bf7a61c5716` plus the benchmark.
The BLAKE3 digest of `asset_storage.rs` followed by `process.rs` under
`xtask/src/perf` is
`d6cb7c98a1a0d604629ccf99237dbfc058754115656107d8d5cf37bef972a633`.
The optimized Linux report `asset-storage.json` has BLAKE3 digest
`f2da9c084e088ed251d28476bd11a1149a2ffe7c01648dd198d605a50163ec5d`.
