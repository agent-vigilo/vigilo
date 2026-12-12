# Independent file segments · 2026-12-12

Giving each file its own segment boundaries makes appends cheap. It can also
split a worker's 100 consecutive cases across several segments. The difference
matters most when workers cannot share recently read segments.

## Writes across 100 publications

Each append adds one case to the end of a selected file. The ten equal files
start exactly full at 100 cases each. Each gains a short tail that grows to
ten cases. Replacing those tails is unusually cheap. The four uneven files
start with 500, 250, 125 and 125 cases, so some tails are already partly full.
Totals exclude the initial publication.

| Append history | Sequential writes | Per-file writes | Sequential bytes | Per-file bytes |
| --- | ---: | ---: | ---: | ---: |
| One file | 100 | 100 | 6,300,050 | 6,300,050 |
| Ten equal files | 550 | 100 | 62,336,840 | 696,800 |
| Four uneven files | 333 | 100 | 35,314,683 | 4,739,800 |

For the ten equal files, reversing file order rewrote zero per-file segments
and all ten sequential segments. Moving the first case to the last file wrote
two versus ten. Inserting halfway through the first file wrote two versus
eleven. Scattered in-place edits wrote one segment per edit under both layouts.

## Cold reads and crossover

Each simulated worker reads 100 consecutive cases in authored order. At the
end of the balanced history each file holds 110 cases. A chunk can touch the
end of one full segment, a short tail and the start of another file. With no
shared buffer, adjacent chunks can each fetch the same segment.

| Final append snapshot | Chunks | Segment reads | Bytes read | Cold p50 / p95 | Warm p50 / p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sequential, ten files | 11 | 11 | 1,369,777 | 5.31 / 5.78 ms | 5.05 / 5.56 ms |
| Per-file, ten files | 11 | 29 | 2,489,526 | 10.86 / 13.12 ms | 10.46 / 11.32 ms |
| Sequential, four files | 11 | 11 | 1,369,777 | 5.19 / 5.95 ms | 4.89 / 5.34 ms |
| Per-file, four files | 11 | 16 | 1,742,944 | 6.97 / 11.07 ms | 5.76 / 11.16 ms |

Cold reads load and verify complete local segments. Warm reads decode the
same buffers again. Timings cover one debug run per layout and 11 chunks per
row, so p95 is the maximum. Median publication time across 100 balanced
appends was 82.03 ms sequential and 80.56 ms per file. Both encoders still
process every case. This sample cannot establish a publication speedup.

For each publication, count one fetch per segment touched by each chunk.
The harness checked these projections against actual local reads at steps
1, 10, 50 and 100. Summing over the history gives the following estimates
for one complete cold scan per publication.

| History | Write bytes saved | Extra read bytes | Extra reads | Writes saved |
| --- | ---: | ---: | ---: | ---: |
| Ten files | 61,640,040 | 111,103,282 | 1,748 | 450 |
| Four files | 30,574,883 | 53,362,268 | 687 | 233 |

For ten files, combined reads and writes rise from 193.2 MB to 242.6 MB
per 100 publications. Dividing write savings by extra scan traffic puts the
byte crossover at 0.55 cold scans per publication for ten files and 0.57 for
four. Counting individual segment operations instead gives 0.26 and 0.34.
These estimates assume uniform scan frequency and no reuse between chunks.
They do not assign monetary costs to reads or writes.

## Decision

Keep independent file segmentation as a candidate. It isolates changes well,
but fixed global chunk boundaries can erase the savings when every publication
runs. Compare the other layouts under the same chunk policy. A separate test
could align chunks to files and measure the cost of more partially filled
chunks. These results exclude index traffic, browsing, SQL, remote object
storage, production workers and larger inputs.

## Reproduce

```bash
cargo perf case-storage --layout per-file --cases 1000 --payload 1024 --publications 100
cargo perf case-storage --layout sequential --cases 1000 --payload 1024 --publications 100
```

- Base revision `9bfef8901a2b89517a8937a3917b2d1639020a90` with the benchmark
  in this change. Benchmark source BLAKE3
  `fa10c0a8611c52b6d48de3f17e5847645d7e0a1a75603e4bd4d037b2a72a57f0`.
- Per-file campaign `case-storage-1797119128056-3`, report BLAKE3
  `7228d9c6cb03cb0401da51b9e6122a7d3fee6d48605ad1fc1aa3fb7b83f5eaca`.
- Sequential campaign `case-storage-1797119221384-2`, report BLAKE3
  `2ed2b27a9096941770e9a09b465fddf20ad4819e7e114d3df57c2b0ac36e43bb`.
- All 632 snapshots per layout passed verification. The control reproduced
  the [original baseline](2026-12-12-sequential-storage.md) segment counts
  and byte totals. The single-file histories matched across layouts.
- Linux x86_64, Intel Core i9-11900H, Rust 1.99.0, Cargo dev profile. Both
  layouts use seed 20261024, 1,024 bytes of padding and 100 cases or 8 MiB
  per segment. Categories rotate evenly. Each history retains the initial
  and latest publications. No compaction runs. The OS page cache stays enabled.
