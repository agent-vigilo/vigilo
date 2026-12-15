# Case storage

[Performance](../README.md) · Decided 2026-12-13

Use ordered copy-on-write pages within each source file. Keep execution
chunks at 100 consecutive cases, with a shorter final chunk. Page through
case metadata by cursor and fetch bodies on demand.

## Why

People organize cases by topic and insert records in the middle of files.
Each publication must preserve authored order and keep earlier versions
readable. Copy-on-write lets an insertion reuse unchanged pages even when
every later case shifts position.

Across three 100-change histories with 10,000 cases in ten files, average
writes and maintenance totaled **7.51 MB** per history. Independent file
segments needed 27.24 MB, compacted append-only logs needed 21.29 MB and
sequential storage needed 589.94 MB. Append-only retained slightly less
data but required replay and compaction.

## Trade-offs and when to revisit

Sequential storage transferred about 9% fewer bytes with one cold run per
publication. Revisit the layout if repeated scans dominate edits and little
history is retained. The modeled crossover was 0.77 runs per publication
for this mix of appends, edits and middle insertions.

Aligning chunks to pages can save reads, but creates extra tasks to lease
and settle. Revisit alignment if concurrent workers consistently finish
faster with representative evaluation costs and caching.

## Evidence

- [Compare the four layouts and workload assumptions](../benchmarks/case-storage/comparison.md)
- [Check page reuse in the publication pipeline](../benchmarks/case-storage/comparison.md#implementation-check)
- [Browse and reproduce the benchmarks](../benchmarks/case-storage/README.md)
