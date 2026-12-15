# Case publication retention

[Case storage benchmarks](README.md) · Recorded 2026-12-12

**Decision.** Favor ordered copy-on-write pages for frequently executed
datasets. They limit how far a middle insertion propagates and allow
cleanup to reclaim superseded pages as soon as the last reference expires.
Keep append-only logs as a candidate for long histories with few reads.
Their storage advantage depends on how often they compact and how many
old publications remain pinned.

## How much does keeping history cost?

Start with ten equal files and keep the original publication plus all 100
changes. Each row is a separate history. Values are decimal MB of unique
object payloads on disk. The final column compacts an affected file after
eight new objects. The preceding column leaves its log intact.

| Cases | KiB per input | Change | Sequential | Per-file | Copy-on-write | Log | Compacted log |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1 | Append | 63.58 | 1.94 | 1.94 | 1.38 | 1.47 |
| 1,000 | 1 | Edit | 13.70 | 13.69 | 13.69 | 1.38 | 2.61 |
| 1,000 | 1 | Middle insert | 132.06 | 19.98 | 10.64 | 1.38 | 3.63 |
| 1,000 | 1 | Delete | 119.48 | 7.41 | 7.41 | 1.25 | 1.97 |
| 10,000 | 1 | Append | 579.59 | 13.15 | 13.14 | 12.58 | 12.66 |
| 10,000 | 1 | Edit | 24.92 | 24.90 | 24.88 | 12.58 | 19.41 |
| 10,000 | 1 | Middle insert | 1,202.68 | 81.01 | 21.84 | 12.58 | 20.80 |
| 10,000 | 1 | Delete | 1,202.42 | 80.76 | 21.71 | 12.45 | 20.63 |
| 1,000 | 16 | Append | 847.71 | 25.75 | 25.75 | 18.28 | 19.44 |
| 1,000 | 16 | Edit | 182.66 | 182.65 | 182.65 | 18.28 | 34.71 |
| 1,000 | 16 | Middle insert | 1,760.99 | 266.51 | 141.97 | 18.28 | 48.36 |
| 1,000 | 16 | Delete | 1,593.27 | 98.80 | 98.80 | 16.61 | 26.17 |

## How much can cleanup reclaim?

With 10,000 initial cases, 1 KiB of padding and 100 middle inserts,
compacted logs save 1.04 MB over copy-on-write when keeping all 101
publications. Keeping the last ten and two older pins reverses the result.
Each pin protects every object needed to replay its publication, even when
a newer version has repacked the same cases.

| Retained publications | Sequential | Per-file | Copy-on-write | Log | Compacted log |
| --- | ---: | ---: | ---: | ---: | ---: |
| All 101 | 1,202.68 | 81.01 | 21.84 | 12.58 | 20.80 |
| Last ten plus pins | 143.95 | 20.55 | 13.85 | 12.58 | 14.61 |
| Latest plus pins | 36.33 | 13.88 | 12.81 | 12.58 | 13.87 |
| Latest alone | 12.59 | 12.58 | 12.57 | 12.58 | 12.57 |
| Objects for latest alone | 101 | 101 | 102 | 200 | 105 |

The uncompacted log still references all 200 objects. Dropping history
reclaims zero bytes, including in the deletion workload where the latest
log needs its tombstones. Compaction reduces the number of objects needed
for the latest publication. In the middle-insert workload it rewrote
8.24 MB across 12 compactions while historical pins kept older pages alive.

The workload matters. After 100 scattered edits, keeping just the latest
and two pins uses 22.02 MB for copy-on-write versus 19.38 MB for compacted
logs. If storage dominates, measure the actual mix of edits, pinned runs
and [worker reads](execution/concurrency.md) before choosing a layout.

## Reproduction and scope

Run the [local retention commands](reproduction.md#publication-retention).
Seed 20261024 fixes the edit order. Appends rotate across files, scattered
edits change one revision, and each insert or deletion targets the midpoint
of the first file. All layouts use the same cases and 100-record cap.
The two simulated runs hold publications 0 and 50. The last ten cover
91 through 100. Compaction finishes before the new publication is pinned.

The benchmark counts each BLAKE3 digest once per history. It checks object
sizes and digests, removes only unreferenced objects, then replays every
surviving publication in order against its expected cases. The final step
releases the last publication and requires an empty directory. Reports
separate temporary compaction data from published bytes.

All 60 histories passed replay and cleanup checks. These are deterministic counts from one replay per configuration.
Filesystem allocation, indexes, manifests, media assets, replicas and
provider billing are outside this comparison. Local deletion timings
depend on the filesystem and cache state. The experiment measures a
staged reduction in retention after publication 100. It does not estimate
peak storage under continuous cleanup.

## Evidence

Base revision `dd7087d81acdd9e6b005debde062a3cd42d090f9` plus the concurrent worker fixture files and this
benchmark. Release build, benchmark source BLAKE3 over `case_storage.rs`,
`append_only.rs`, `alignment.rs` and `retention.rs` in order
`897674e185b19bb63a32aceb99f9bf13c5db59d10b9ee9c540e839f1fad3b415`.

| Initial cases | Padding | Report BLAKE3 |
| ---: | ---: | --- |
| 1,000 | 1 KiB | `8cadba94f475048b7d8247ea079d344133fb2a03ae2ca3e058cf9f3a5a8b28ee` |
| 10,000 | 1 KiB | `f4bd0a99071c78406e8f784293b5e7e88aa12a4be8a3fb7d7c18dd6e0c741c16` |
| 1,000 | 16 KiB | `b9ad5841fdef2e6c30a35603f923f04546d878473f34d75598cafb1c0bbb7f2f` |
