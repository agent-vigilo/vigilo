# Ordered copy-on-write pages · 2026-12-12

Copy-on-write reduced the bytes written by repeated middle insertions by
50–86% compared with independent file segmentation. With one cold scan per
publication, the reduction in combined traffic fell below 2% in every history.

## Results for 100 middle insertions

Each step inserts one case at the current midpoint of the first file. The first
file starts with 1,000 cases in the single-file history, 100 in the balanced
history and 500 in the uneven history. Compare layouts within each row because
those insertion points differ. Totals exclude the initial publication.

| Initial files | Sequential writes | Per-file writes | Copy-on-write writes |
| --- | ---: | ---: | ---: |
| One | 600 · 68.56 MB | 600 · 68.56 MB | 102 · 9.40 MB |
| Ten equal | 1,100 · 130.81 MB | 200 · 18.74 MB | 102 · 9.46 MB |
| Four uneven | 900 · 105.92 MB | 400 · 43.65 MB | 102 · 9.46 MB |

The next table adds the projected bytes read by one full cold scan after
each publication. Each chunk starts with an empty application buffer.

| Initial files | Sequential total | Per-file total | Copy-on-write total |
| --- | ---: | ---: | ---: |
| One | 199.38 MB | 199.38 MB | 195.66 MB |
| Ten equal | 261.63 MB | 260.30 MB | 260.29 MB |
| Four uneven | 236.74 MB | 228.29 MB | 227.91 MB |

In the balanced history, copy-on-write saved 9,276,630 write bytes against
per-file segmentation but added 9,270,739 read bytes. That leaves a difference
of just 5,891 bytes. It saved 98 writes and added 149 reads. Dividing the
savings by the extra scan traffic puts the crossover at 1.001 scans per
publication for bytes and 0.66 for object operations. This assumes a uniform
scan frequency and counts each read and write once, with no pricing model.

## Decision

Keep copy-on-write as a candidate for datasets edited more often than they
run. For frequent full runs, the extra reads favor simpler layouts. Compare
append-only storage under the same histories before selecting a layout.
Shared caching, storage requests over a network, SQL, browsing, larger
fixtures and production worker behavior remain unmeasured.

## How the benchmark handles an edit

Each file keeps an ordered list of case IDs and page lengths from the last
publication. A page numbers records from zero. When earlier cases shift, a
later page keeps its original bytes and digest. The publication tracks its
new position.

An insertion into a full 100-case page splits it into pages of 50 and 51.
At a boundary the insertion goes into the page on the right. Appends fill
the last page before starting another. Deletions remove empty pages without
merging neighbors. The benchmark accepts one inserted or deleted ID per file
per step. It also handles in-place edits and reordering entire files.

All three layouts encode every case and write only missing objects. This
isolates the effect of page boundaries. Tracking IDs and page lengths in memory
excludes the cost of persisting or reading a publication index.

## Page occupancy and read behavior

Each history split twice, writing two pages on each split and one on every
other step. After 100 insertions the balanced layout's first file occupied
three pages of 50, 99 and 51 cases. Repacking that file at every step left
two full pages. Across the entire balanced dataset, copy-on-write filled
91.7% of the available slots at publication 100.

The worker model requests 100 consecutive cases per chunk. Each cold chunk
loads complete segments independently. A warm replay decodes the same buffers.
The harness verifies the projected traffic against actual local reads at
steps 1, 10, 50 and 100. In the final balanced snapshot, copy-on-write fetched
13 objects for 11 chunks. Median and p95 cold times were 5.86 and 8.76 ms.
Warm times were 5.28 and 8.69 ms. Independent file segmentation fetched 11
objects, with cold times of 5.26 and 5.90 ms and warm times of 5.02 and
5.22 ms. Sequential segmentation fetched 11 objects, with cold times of
5.44 and 5.73 ms and warm times of 4.97 and 5.71 ms. With only 11 chunks,
p95 is the maximum. Median local publication times for the 100 balanced
insertions were 79.91 ms sequential, 80.73 ms per file and 85.39 ms
copy-on-write. One debug run per layout cannot establish a speed advantage.

For the original category-append workload, both per-file approaches wrote
one object per step. Over 100 balanced appends they wrote 695,310 bytes
with copy-on-write and 696,800 bytes with independent file segmentation.
The small difference comes from page-relative positions. Both required 29
reads for the final 11 chunks. Scattered edits wrote one object per step
under both layouts. Reversing file order wrote none.

## Reproduce

```bash
cargo perf case-storage --layout copy-on-write --cases 1000 --payload 1024 --publications 100
cargo perf case-storage --layout per-file --cases 1000 --payload 1024 --publications 100
cargo perf case-storage --layout sequential --cases 1000 --payload 1024 --publications 100
```

- Base revision `96266f9a800e1ec52a830c2dd6afd17344c5a0a5` with the benchmark
  in this change. Benchmark source BLAKE3
  `fcbcd4d419703fc62208d1e166627809fff1c1ac00880931c59cc44017eaffe4`.
- Copy-on-write campaign `case-storage-1797120012185-20`, report BLAKE3
  `9012db1861e10d4135af988fcbc151487dfc38be350b128a8c2ad4ac6c7af6a4`.
- Per-file campaign `case-storage-1797120157232-31`, report BLAKE3
  `9575ab2abb23993864e11d4f12b6b7f3c0ce285bf2af35d1037d713771fac004`.
- Sequential campaign `case-storage-1797120297111-42`, report BLAKE3
  `db0d9acd2b3d0be91ca538a5537e4059a09ea44ab5359c08a60ef158118f317b`.
- All 935 snapshots per layout passed verification. Both controls reproduced
  the segment counts, byte totals and projected reads for all 632 snapshots
  shared with the [previous comparison](2026-12-12-per-file-storage.md).
- Linux x86_64, Intel Core i9-11900H, Rust 1.99.0, Cargo dev profile.
  Seed 20261024, 1,024 bytes of padding, 100 cases or 8 MiB per object.
  Each history retains its initial and latest publications. No compaction
  runs. The OS page cache stays enabled.
