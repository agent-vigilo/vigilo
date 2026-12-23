# Publishing datasets with assets

[Asset storage benchmarks](README.md)

**Exact repeats avoid all object traffic. A small edit still reads about
the entire dataset.** The 58.6 GiB publication kept CLI memory below
54 MiB. Path count is a separate constraint. A million tiny files took
almost 387 MiB of client memory.

Keep the default path budget for ordinary uploads. For frequent edits,
measure the cost of verifying retained objects before increasing upload
concurrency. A change that skips those reads would need another way to
detect missing or corrupted content.

## Full transfer

One run per scenario with the same 10,000 cases. The original 60,000 MiB
of payload took 12 minutes 29 seconds to publish, about 80 MiB/s.

| Scenario | Seconds | Cases/s | CPU s | RSS MiB | Scratch MiB | SQL | WAL MiB | PUT | GET | MiB written | MiB read |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Fresh | 749.33 | 13.3 | 199.44 | 53.6 | 11.9 | 5,812 | 5.24 | 30,378 | 30,477 | 60,027 | 60,037 |
| Unchanged | 87.62 | 114.1 | 49.80 | 25.8 | 9.9 | 3 | 0 | 0 | 0 | 0 | 0 |
| Edit 1% | 296.83 | 33.7 | 168.49 | 52.7 | 11.9 | 216 | 0.89 | 608 | 30,680 | 623 | 60,050 |

Each 2 MiB file occupied its own object. The first publication used 474
reservation groups for 30,000 payloads and 273 catalog pages. The root
was 7,804 bytes. The largest page grew from 88,660 to 89,842 bytes
after the edit. The CLI created 300 new payload objects and used eight
reservation groups. It verified the other 29,700 objects before adopting
their locations. Exact repeats still read local sources to establish
identity.

## Path capacity

| Paths | Cases | Seconds | Cases/s | CPU s | RSS MiB | Scratch MiB | SQL | WAL MiB | PUT | GET |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 65,536 | 5,462 | 4.69 | 1,164 | 3.58 | 48.0 | 17.3 | 109 | 0.36 | 62 | 116 |
| 1,048,576 | 87,382 | 65.63 | 1,331 | 56.52 | 386.8 | 274.3 | 373 | 5.74 | 885 | 1,758 |

Both publications had a single pack and a 6,972-byte root. Adding one
more real path at each limit failed before registering the upload or
issuing an object GET or PUT.

## Small files and recovery

Each row covers four runs of 10,000 cases. Times, throughput, CPU and WAL
are medians. With four samples, nearest-rank p95 is the slowest observation.
Memory and scratch show the maximum observed across the four. SQL and
request counts were identical across repeats of each scenario.

| Scenario | Median s | p95 s | Cases/s | CPU s | RSS MiB | Scratch MiB | SQL | WAL MiB | PUT | GET |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Fresh | 23.00 | 23.04 | 435 | 3.23 | 42.5 | 39.5 | 269 | 0.77 | 925 | 1,024 |
| Unchanged | 1.25 | 1.67 | 7,977 | 1.24 | 26.2 | 39.4 | 3 | 0 | 0 | 0 |
| Edit 1% | 16.65 | 16.89 | 601 | 3.34 | 40.1 | 39.5 | 188 | 0.72 | 460 | 1,379 |
| Edit 5% | 21.06 | 21.15 | 475 | 3.56 | 39.7 | 39.5 | 224 | 0.74 | 634 | 1,553 |
| Edit 10% | 20.15 | 20.22 | 496 | 3.57 | 40.5 | 39.5 | 224 | 0.72 | 634 | 1,553 |
| Restore | 3.96 | 4.06 | 2,523 | 2.67 | 36.4 | 39.5 | 115 | 0.48 | 5 | 924 |
| Rename | 4.04 | 4.15 | 2,477 | 2.72 | 37.0 | 39.5 | 116 | 0.48 | 6 | 925 |
| Shared paths | 2.22 | 2.35 | 4,497 | 1.15 | 24.6 | 39.4 | 125 | 0.65 | 107 | 206 |
| Duplicate bytes | 3.15 | 3.20 | 3,173 | 2.03 | 35.5 | 39.5 | 125 | 0.64 | 107 | 206 |
| Resume | 20.49 | 20.61 | 488 | 2.90 | 42.7 | 49.4 | 235 | 0.14 | 759 | 924 |

The fresh upload packed 30,000 assets into 547 objects. The catalog
had 273 pages with two branch levels, a 7,804-byte root and a largest
page of 89,061 bytes. Thirteen reservations covered the packs and pages.
Every recovery started with one acknowledged reservation.

Changing 300 files added 169 packs and wrote 21.57 MiB across all
objects. The edits touched many branches and the CLI read 77.72 MiB,
up from 66.05 MiB on a fresh upload. Both larger edits added 256 packs
each. The largest page reached 99,059 bytes while the root stayed the
same size. Restoring the first version and renaming a file both retained
the catalog and wrote zero new asset packs.

Sharing three paths or repeating the same three payloads under 30,000
paths produced a single pack and a 1,771-byte catalog. Separate files
cost another 0.93 seconds and about 11 MiB of peak client memory.

## Selecting one retained asset

The lookup profile first publishes 300,000 distinct 32-byte files in
25,000 cases with `max_paths=300000`. It then publishes just the first
asset in one case under the same dataset identity. Both rows are single
observations of the complete CLI command.

| Selection | Seconds | Cases/s | CPU s | RSS MiB | Scratch MiB | SQL | WAL MiB | PUT | GET |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 594.32 | 42.1 | 33.14 | 132.6 | 78.8 | 2,398 | 3.73 | 12,200 | 12,449 |
| One | 0.347 | 2.9 | 0.03 | 22.8 | 0.01 | 98 | 0.06 | 6 | 11 |

Building the catalog took 7,576 packs and 4,369 pages across 187
reservations. The root was 7,804 bytes and the largest page was 62,052
bytes. The selection retained the root and all previous locations without
an asset reservation. It read 78,632 bytes in total. Eleven GETs are
consistent with three branch pages, one leaf, one pack and verification
of six new publication objects. The gateway counters measure totals.

## Limit checks

The lookup profile also publishes two 8 MiB files in one case at defaults,
then four 16 MiB files with the file and case limits raised to 16 and
64 MiB. A separate case uses 48 references with 16 per role under those
count overrides. All three passed.

The matrix accepts three 1,024-byte files with limits of 1,024 bytes per
file, 3,072 bytes per case and dataset, three paths and three references
per case. Lowering each aggregate limit by one in isolation rejects the
upload. The CLI also rejects a case budget below the configured file
limit, 1,048,577 configured paths and a dataset limit one byte above
1 TiB. Each rejection leaves no upload record and issues zero object GETs
or PUTs.

The largest actual transfer was 58.6 GiB. The 64 GiB default and 1 TiB
maximum dataset sizes remain unmeasured. The million-path workload does
not establish capacity for a million unique payloads or concurrent clients.

## Creation query budgets

Both [creation profiles](workers.md) passed all 60 samples across 15
scenarios with unchanged ceilings. At 50,000 cases the counts were 520/600
for fresh creation, 285/300 for reuse and 283/300 for a finalized reference.
Four concurrent creators used 1,129/1,200. The closest absolute margin
was eight statements at 99 and 101 cases (292/300).

These profiles measure run creation without assets. They do not cover
the cost of publishing files during `run create`.

### Creation with shared files

A separate diagnostic used one local PostgreSQL database and Ceph. Each
row compares the same classification cases, first as text alone and then
with the same two PNGs attached to every case. Counts include publication
when the CLI receives a fresh dataset.

| Cases | Fresh text | Fresh with files | Reused text | Reused with files |
| ---: | ---: | ---: | ---: | ---: |
| 99 | 306 | 327 | 211 | 211 |
| 101 | 297 | 327 | 211 | 211 |
| 1,000 | 297 | 327 | 211 | 211 |

**Fresh creation with files exceeded the 300-statement comparison point
at 99 and 101 cases.** The first text invocation also exceeded it. Each
cell is a single observation, with the first text call on a cold registry
cache. These are diagnostic counts outside the frozen profiles.

At 101 and 1,000 cases the extra 30 statements covered five transaction
pairs, five lease checks, six lease updates, eight object claim and
acknowledgment operations and one catalog revision pin. Sharing the same
files kept the number of objects fixed. Unique files and larger catalogs
can add work. Reuse avoided this publication cost.

To repeat the comparison on an isolated stack, enable `pg_stat_statements`
with top-level and utility tracking. Install the signed sentiment evaluator
and leave the worker and coordinator stopped. Use the HTTP echo profile
and explicit dataset and case UUIDs. Add 1,024 bytes of padding to each
positive case input. For the second dataset use a new dataset UUID and
attach the image example’s source as context and clockwise image as expected.
Run `run create --dataset-file` twice for each dataset. Reset the counters
before each command, sum calls for the target database excluding queries
that mention `pg_stat_statements`, then verify that the planned shard counts
sum to the input count. Discard the isolated stack after the comparison.

## Method

Each profile starts isolated performance services, runs setup, calibrates
Ceph counters and discards a six-file warmup. The local gateway uses HTTP
on loopback with the fixture's `classical12` minimum. Timings cover the
optimized CLI from launch to exit, including source validation, hashing,
verification reads and database work. File generation, the independent
audit and cleanup run outside the timer. Files can be in the OS cache.

- **Matrix** repeats four independent sequences of 10,000 cases with
  three 1 KiB files per case, one each for input, context and expected.
  Each sequence edits 1%, 5% and 10% of the paths in turn, evenly spaced
  across the dataset. It restores the original bytes under a new upload
  ID and then renames one source. Separate datasets exercise shared paths,
  identical bytes under different paths and recovery.
- **Resume** stops the real CLI after an acknowledged asset batch, waits
  for the process to exit and expires only that upload's lease in the
  disposable database. Timing starts at `dataset resume`. It excludes
  earlier work and the lease wait.
- **Transfer** uses 30,000 distinct 2 MiB files on disk. The first upload,
  exact repeat and 300 changed files share a dataset. Each runs once.
- **Paths** uses real one-byte files with up to twelve references per case
  and twelve repeating payloads. Only the larger sample overrides
  `runtime.assets.max_paths`. This isolates path tracking from catalog
  growth. Each runs once.

The audit checks every published case, binding and manifest pin. It walks
the complete catalog, checks retained locations against the prior tree,
matches owned objects to acknowledged reservations and verifies every new
pack and member range against the generated BLAKE3 digests. A mismatch
invalidates the campaign.

Gateway counts include case data, manifests, catalog pages and asset
objects. SQL counts and WAL come from PostgreSQL statement statistics
for the publication database. A separate database observes the counters.
The CLI's peak RSS excludes the harness and services. Scratch is the
largest observed total file length in the CLI temporary directory,
sampled every 10 ms. Short-lived files can escape sampling.

## Reproduce

Use Linux with Docker and Compose. Choose unused output directories.
Allow space for over a million files and for both the 58.6 GiB source
and the isolated 96 GiB sparse Ceph volume. Run profiles sequentially.

```bash
set -e
cargo build --release --locked -p xtask
build=target/perf/builds/asset-scale
target/release/xtask perf build --output "$build"
for profile in matrix paths transfer lookup; do
  target/release/xtask perf asset-scale --profile "$profile" --bin "$build/release/vigilo"
done
for profile in creation-query-v1 creation-query-matrix-v1; do
  dir=target/perf/runs/asset-scale-$profile
  target/release/xtask perf run --profile "$profile" \
    --workload run.create-ingestion.v1 --bin "$build/release/vigilo" \
    --build-manifest "$build/build-manifest.json" --output "$dir"
  target/release/xtask perf check-queries --run-dir "$dir"
done
```

## Evidence

All profiles used one optimized Vigilo snapshot at revision
`bda815b7c99ad79733258277ed02c90d750bf855` with local benchmark changes.
The lookup extension added a depth check and lexical name ordering for
cases with more than ten files per role. The first three profiles used
at most four per role. Raw results stay under `target/perf/runs`.

| Artifact | BLAKE3 |
| --- | --- |
| Vigilo binary | `fc6f0669218b60716e9b216ba5af85247a086cb7678c19783e7cf62235d44d16` |
| Matrix, transfer and paths benchmark sources | `6fa6363098f2266909ef1075ef13460c503694fcdda98474d69adf026c8ee573` |
| Lookup benchmark sources | `467b753dbae80bb10b7a0822ceacbac75670f8b99216612d388a4abae3a9d189` |
| Matrix JSON | `2384af1e2783ecbf75415bd853d8b319e584fd77dd233e145e5ce234b58e4ab8` |
| Transfer JSON | `234260a275013be183558d74a8890da04bbd6ab0f31c4fed1ef24d6a641a7a38` |
| Paths JSON | `1f62adad5c3f4b00fbc215043187c35b33f0e31ae50a0a9037ffd532e38aab7c` |
| Lookup JSON | `994cb78106726240462aa8b2e35e3ca8234a4181fb8d70e9b27c394898e85f44` |
| Creation samples | `6ea1a651d54961331618419f065d09125b647fa8fec842418c8c71d877737564` |
| Creation matrix samples | `c77cceea874e429081291c65f32ea4ece02ee08c5b87726d3d55a39e315e1aea` |
