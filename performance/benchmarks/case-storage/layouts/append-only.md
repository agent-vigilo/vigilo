# Append-only case storage

[Case storage benchmarks](../README.md) · Recorded 2026-12-12

Appending a single case wrote just 1,364 bytes. Keeping those small objects
cheap to read proved harder. In ten equal files, scattered edits saved 4.2%
of total traffic against copy-on-write while requiring 3.9 times as many
cold segment reads.

**Decision.** Keep the layout choice open. The eight-object compaction rule
performs poorly on large files because it repeatedly reads the entire file.
For a read-heavy workload, test whether aligning worker chunks with file
boundaries reduces reads before accepting the complexity of a revision log.
For frequent edits with few runs, compare smaller compaction ranges.

## Total traffic across 100 publications

Each history starts with 1,000 cases. Totals in decimal MB include foreground
writes, measured compaction reads and writes, and one projected cold scan
after each publication. They exclude the initial snapshot, verification and
index traffic. Each cold chunk fetches every object it needs once, with no
buffer reuse between chunks.

| Initial files | Change per publication | Sequential | Per-file | Copy-on-write | Append-only |
| --- | --- | ---: | ---: | ---: | ---: |
| One | Append | 137.12 | 137.12 | 136.99 | 147.38 |
| One | Edit | 136.97 | 136.97 | 136.86 | 150.29 |
| One | Middle insert | 199.38 | 199.38 | 195.66 | 217.05 |
| Ten equal | Append | 193.15 | 242.62 | 242.60 | 243.78 |
| Ten equal | Edit | 136.97 | 136.86 | 136.86 | 131.15 |
| Ten equal | Middle insert | 261.63 | 260.30 | 260.29 | 258.73 |
| Four uneven | Append | 166.13 | 188.92 | 188.82 | 188.48 |
| Four uneven | Edit | 136.97 | 161.00 | 160.93 | 161.33 |
| Four uneven | Middle insert | 236.74 | 228.29 | 227.91 | 235.55 |

Ten equal files start with 100 cases each. Four uneven files start with
500, 250, 125 and 125 cases. Appends rotate across files. Middle inserts
always target the midpoint of the first file. Edits use the same seeded
stride across layouts. One isolated deletion wrote a 62-byte tombstone.
Moving one case across files wrote a tombstone and a new record, totaling
1,426 bytes. Reordering files and republishing unchanged cases wrote nothing.

## What compaction costs

Each file receives one immutable object per change in these histories.
After eight new objects in a file, the benchmark reads live records in
authored order, repacks that file and writes only missing digests. It verifies
the replacement and the old log before releasing the old references. The
initial publication stays pinned. The following measurements cover ten
equal files over 100 publications.

| History | Foreground bytes | Compaction read bytes | Compaction write bytes | Compactions | Median build + cleanup | Peak bytes at compaction | Bytes reclaimed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Append | 136,400 | 1,353,260 | 100,580 | 10 | 14.31 ms | 1,355,632 | 109,120 |
| Edit | 136,492 | 1,353,331 | 1,244,211 | 10 | 14.12 ms | 2,514,285 | 109,191 |
| Middle insert | 136,400 | 3,774,428 | 2,269,957 | 12 | 26.08 ms | 1,732,818 | 2,157,046 |

Peak bytes count unique live, pinned and replacement objects at cutover.
Reclaimed bytes sum the sizes of deleted objects across all cutovers.
For comparison, compacting the single-file middle-insert history read
23.18 MB and wrote 8.24 MB across 12 compactions.

## Reads and crossover

In the ten-file edit history, the final compaction at step 91 cut reads
from 29 to 21 objects for ten chunks. Cold p50/p95 per chunk changed from
5.40/6.40 ms to 5.48/6.04 ms. Warm replay changed from 5.07/5.36 ms to
5.06/5.64 ms. The OS page cache remained enabled. Warm replay decodes the
same buffers in batches of up to four. With ten chunks p95 is the maximum.
These local debug timings do not establish a latency advantage.

Across that history, append-only used 2,734,034 bytes for publication and
maintenance versus 12,441,865 for copy-on-write. Each additional full scan
per publication adds 128,414,707 bytes across the history versus 124,418,187.
The byte advantage disappears at about 2.43 scans per publication. Counting
object operations favors copy-on-write even before scanning. Both wrote 100
foreground objects. Append-only added 100 maintenance reads and writes plus
80 deletes. With one cold scan per publication, worker reads totaled 3,930
versus 1,000. These are object counts without a pricing model.

## Evidence and scope

```bash
cargo perf case-storage --layout append-only --cases 1000 --payload 1024 --publications 100
```

- Base revision `ec654041b2a4d82de84dbcfed61f8a001fded3f6` with this benchmark.
  BLAKE3 of `case_storage.rs` followed by `case_storage/append_only.rs`
  `14d2bdb8905fdc4d37fb31871c4b36fa73b017b13494fbef84b1057725bf32f9`.
- Append-only report BLAKE3
  `61c33aa33c155d74760cbca8006040173b9fd1d65e0384c23fa210c2b8dccb39`.
  The other three reports match the digests in the
  [ordered page comparison](copy-on-write.md#reproduce).
- Local disk, Cargo dev profile, seed 20261024, 1,024 bytes of padding,
  100 cases or 8 MiB per object. All 935 snapshots passed log replay.
  The ordered workload steps matched the three controls. Measured reads
  matched projections at steps 1, 10, 50 and 100 and every compaction.
- The benchmark holds case IDs, revision numbers and live references in
  memory. It encodes only changed records. The controls encode every case,
  so their publication times are unsuitable for a direct speed comparison.
  One run per layout leaves timing uncertainty unquantified. Larger fixtures,
  persistent indexes, browsing, SQL, remote storage, production workers and
  other compaction thresholds remain unmeasured.
