# Sequential case storage · 2026-12-12

Appending to the end of a category often inserts a case in the middle of
the flattened dataset. Across 100 appends, ten equal categories wrote **9.9
times as many segment bytes** as one file. The difference comes from where
the new records land in the sequence. Simply splitting identical ordered
records into files costs nothing in this control.

## Observations

Each history starts with 1,000 cases in ten segments. Totals exclude the
initial publication. Each append adds one case to the selected category.
Each edit revises one existing case without moving it.

| Source organization | Publications | New segments | New bytes | Publications writing multiple segments |
| --- | ---: | ---: | ---: | ---: |
| Append to one file | 100 | 100 | 6,300,050 | 0 |
| Append across ten equal files | 100 | 550 | 62,336,840 | 90 |
| Append across four uneven files | 100 | 333 | 35,314,683 | 75 |
| Edit scattered cases, each organization | 100 | 100 | 12,451,955 | 0 |

An unchanged publication wrote zero segments. A single insertion halfway
through the one-file dataset wrote six segments (624,004 bytes). A deletion
at the same position wrote five (621,386 bytes). Reversing the ten files
rewrote all ten segments, as did moving the first case to the last file.

At publication 100 the append histories each read 11 segments for 1,100
cases. The balanced history took 4.79 ms median and 6.31 ms p95 per chunk
for local reads with digest verification and decoding. Repeating the decode
from memory took 4.44 ms median and 5.15 ms p95. With just 11 chunks, p95
is the maximum. These debug timings describe a single run and cannot establish
a latency advantage. Segment counts and bytes are deterministic for this seed.

## Reproduce

```bash
cargo perf case-storage --cases 1000 --payload 1024 --publications 100
```

- Base revision `4dab4d716893a30dfdae11d92eaa5d40e722d181` with the benchmark
  in this change. Benchmark source BLAKE3
  `1aa5d770150ca486f541387fa1c02b31c13d20acc2924b54dcc7cb6647465c25`.
- Campaign `case-storage-1797113417799-2`, report BLAKE3
  `01fbf6693c8482854b2f7f1d029ef16018b5c291b685ad24a398b9c997bab698`.
- Linux x86_64, Intel Core i9-11900H, Rust 1.99.0, Cargo dev profile.
  Seed 20261024, 1,024 bytes of padding, 100 cases or 8 MiB per segment.
  Uneven files start with 500, 250, 125 and 125 cases. Category selection
  cycles evenly across files. Edits use a fixed stride of 7,919 modulo 1,000.
- The encoder matched the canonical fixture byte for byte. All 632 snapshots
  passed order, source, hash and membership checks. Each history retained
  the original and latest snapshots and verified the original again before
  cleanup. No compaction ran. The OS page cache remained enabled.

## Decision

Keep sequential segmentation as the control. Compare independent file
boundaries first to isolate how much of the append cost they remove. This
run measures a local reproduction of the segment format. It excludes SQL,
index updates, network traffic, browsing, production workers and larger
fixture sizes. It cannot justify a storage change on its own.
