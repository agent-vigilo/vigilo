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

**Version pinning affects the scale comparison.** The four historical
upload profiles predate immutable storage version pins introduced in
`890f358`. The
[catalog writer](../../../vigilo/src/dataset_ingestion/assets/catalog.rs)
now flushes pending children before encoding each changed page so its
references include their storage versions. See [creation with version
pins](#creation-with-version-pins) for the effect of page count on SQL.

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

**Grouping the final chunk index with the configuration restores the
eight-statement margin at 99 and 101 cases.** Each size used 307 statements
in all four samples on both `bced0a6` and `9dd2ef2`. The regression predates
asset catalog sibling batching. With the two run-plan files grouped, all
eight samples used 292 statements. Each run still registered and acknowledged
five plan objects.

The index and configuration are independent. When both fit, they share one
reservation and one acknowledgement. Each index level still waits for its
children. The manifest is encoded separately with the verified storage
versions. Group limits and SQL ceilings are unchanged.

Both frozen query checks passed. All 60 samples across 15 scenarios matched
the earlier passing SQL counts. Each row below covers four samples per
scenario. Identical results share a row.

| Cases and scenario | Before grouping | Grouped | Ceiling |
|---|---:|---:|---:|
| 99 and 101 fresh | 307 | 292 | 300 |
| 3,100 and 3,300 fresh | 310 | 295 | 350 |
| 6,300 fresh | 313 | 298 | 400 |
| 6,500 fresh | 333 | 318 | 400 |
| 25,500 fresh | 384 | 369 | 500 |
| 25,700 fresh | 459 | 444 | 500 |
| 50,000 fresh | 535 | 520 | 600 |
| 50,000 reuse | 300 | 285 | 300 |
| 50,000 finalized reference | 298 | 283 | 300 |
| 50,000 with one or eight gates | 565 | 550 | 700 |
| 50,000 with two placements | 574 | 559 | 750 |
| 50,000 finalized reference, four creators | 1,189–1,191 | 1,129 | 1,200 |

Compared by scenario, block and position, all 60 pairs had identical
storage operation and byte counts and equal row changes on `run_plan_objects`.
Each single creator saved four transaction statements, seven reads and
four writes.

Wall time was higher in 13 of 15 scenarios. At 50,000 cases the median
for fresh creation rose from 9.765 to 12.584 seconds, reuse from 3.512
to 4.643 seconds and finalized references from 2.704 to 3.294 seconds.
These were separate campaigns with four observations per scenario.
The interleaved comparison below checks the three 50,000-case scenarios.

These [creation profiles](workers.md) use isolated fixtures without assets.
The separate diagnostics below include different setup costs and cannot
determine whether the frozen budgets pass.

### Interleaved creation timing

The same frozen binaries ran on one laptop using `perf compare` with
`creation-query-v1`. Each scenario ran one ABBA and one BAAB block, with
A before run-plan grouping and B after. All 24 samples passed validation.
Storage counters matched within each scenario and B used 15 fewer statements
on every run. Times are raw medians of four observations per binary.

| 50,000 cases | A wall | B wall | Median change | A CLI CPU | B CLI CPU |
|---|---:|---:|---:|---:|---:|
| Fresh | 9.819 s | 9.834 s | +0.15% | 5.405 s | 5.405 s |
| Reuse | 3.634 s | 3.565 s | −1.90% | 2.317 s | 2.274 s |
| Finalized reference | 2.818 s | 2.889 s | +2.49% | 1.487 s | 1.522 s |

The laptop stayed on AC power in the performance profile. One-second
samples of CPU package temperature ranged from 57 to 94 °C. The package
thermal throttling timer advanced by 1.295 seconds over 492 seconds of
monitoring, including service activity. Earlier runs lack matching telemetry.

The large slowdown did not recur. The first fresh A run took 13.751 seconds
and the other three took 9.742–9.841 seconds. This affects the harness's
paired estimate (−7.70% for fresh creation). With only one pair of opposite
block orders, the comparison cannot establish a small latency effect.

### Run-plan checkpoint cost

The earlier passing creation run used a local build based on `bda815b` with
uncommitted changes. A separate diagnostic compared that retained binary
with the `9dd2ef2` binary on disposable PostgreSQL and Ceph stacks. Each
stack used its matching matrix fixtures. Each fresh creation was followed
by immediate reuse of the same dataset. All 12 plans reached ready with
the expected case count. The table shows one observation per cell.

| Cases | Earlier fresh | Pinned fresh | Earlier reuse | Pinned reuse |
|---|---:|---:|---:|---:|
| 99 | 291 | 306 | 196 | 211 |
| 101 | 282 | 297 | 196 | 211 |
| 50,000 with one gate | 540 | 555 | 314 | 329 |

For each creation, reset `pg_stat_statements` and count top-level calls
in the application database. Capture each insert and update group on
`run_plan_objects` with statement-level transition tables. Compare the
deltas within this diagnostic because the frozen profiles use different
setup and isolation.

All six comparisons added 15 statements. The same objects were registered
and acknowledged. The only grouping change was that configuration and
manifest moved from one group to two. Since `890f358`, the manifest
includes the verified storage version of the configuration.

| Additional operations | Reserve | Acknowledge |
|---|---:|---:|
| Begin and commit | 2 | 2 |
| Set scope, lock run and renew lease | 3 | 3 |
| Read owner and limits, register objects and check replay | 3 | 0 |
| Lock objects and record verified references | 0 | 2 |
| **Total statements** | **8** | **7** |

The two transactions bracket storage I/O. Statement counts include
commands submitted together, so they cannot establish network round trips
or elapsed time.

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

The saved statement counts match the operator path in the
[upload ledger](../../../vigilo/src/db/workflows/dataset_upload.rs).
The 99-case text trace includes nine extra statements across two
transactions, including evaluator lookup and artifact activation.

| Fresh publication step | Statements | Count in the shared-file trace |
| --- | ---: | ---: |
| Lock, renew and pin the catalog base, including BEGIN and COMMIT | 5 | 1 |
| Renew on first storage access | 1 | 1 |
| Reserve a batch, including lock, renewal, insert, slot read and transaction boundaries | 6 | 2 |
| Acknowledge a batch, including lock, renewal, object read, update and transaction boundaries | 6 | 2 |

In this trace a fresh catalog with no conflicts used six statements plus
twelve per new batch, excluding later timed renewals and caller-specific
scope setup. [Returning inserted reservations](#returning-inserted-reservations)
reduces that to eleven per new batch. [Reusing the catalog renewal](#reusing-the-catalog-renewal)
reduces the fixed cost to five when the first transfer starts within the
renewal interval. One pack and one leaf require separate batches. These are
top-level SQL calls. The counts exclude nested trigger statements and
do not measure network latency.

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

### Creation with version pins

**Before sibling batching, the first catalog split added 192 statements.**
[Batching](#bounded-sibling-batching) reduces that increase to 12. With two distinct 1 KiB
files per case, going from 512 to 513 cases takes the catalog from one
leaf to 16 leaves and a root. That adds 16 reservation batches and 32
transactions. The text and shared-file controls have unchanged median counts.

At 10,000 cases, 30,000 distinct files produce 544 packs and 273 pages.
The baseline writer reserved 274 batches. The observed difference from text is
exactly 6 + 12 × 274 = 3,294 statements. The earlier [small-file
profile](#small-files-and-recovery) used a different fixture, an upload-only
command and the earlier writer. Its 13 reservations describe that run only.

Medians cover three rounds on one local stack, 120 commands after warmup.
Four commands in round three each issued two extra `set_config` calls.
These were text reuse at 99, fresh distinct at 101, fresh shared at 1,000
and larger distinct file reuse at 101. All observations are included.
Each fresh command uses a new dataset. Each reuse command
submits the same file again. The last two columns describe the distinct
fresh variant. The reuse column applies to all variants in the row.

| Cases | File bytes | Fresh text SQL | Fresh shared SQL | Fresh distinct SQL | Reuse SQL | Distinct batches | Distinct packs / pages |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 99 | 1,024 | 297 | 327 | 327 | 211 | 2 | 4 / 1 |
| 101 | 1,024 | 297 | 327 | 327 | 211 | 2 | 4 / 1 |
| 512 | 1,024 | 297 | 327 | 327 | 211 | 2 | 16 / 1 |
| 513 | 1,024 | 297 | 327 | 519 | 211 | 18 | 24 / 17 |
| 1,000 | 1,024 | 297 | 327 | 519 | 211 | 18 | 38 / 17 |
| 10,000 | 1,024 | 326 | 356 | 3,620 | 224 | 274 | 544 / 273 |
| 101 | 262,145 | — | 327 | 363 | 211 | 5 | 202 / 1 |

The 202 larger files each require their own object. Four batches hold the
objects and one holds the root. The 1,026 small files require fewer objects
but more batches because they span 16 leaves.

Selected medians for complete run creation follow. Database time sums
server statement execution and excludes network waits. WAL is attributed
to tracked statements. PUT and GET include plan and case objects.

| Cases | Files | Mode | Seconds | DB ms | BEGIN | WAL KiB | RSS MiB | PUT | GET |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 512 | distinct 1 KiB | fresh | 1.22 | 78 | 41 | 221 | 30.5 | 34 | 52 |
| 513 | distinct 1 KiB | fresh | 1.77 | 122 | 73 | 360 | 27.8 | 58 | 76 |
| 1,000 | distinct 1 KiB | fresh | 2.44 | 127 | 73 | 435 | 28.2 | 76 | 102 |
| 101 | shared 262,145 B | fresh | 0.90 | 79 | 41 | 135 | 27.2 | 16 | 26 |
| 101 | distinct 262,145 B | fresh | 4.82 | 106 | 47 | 590 | 29.4 | 216 | 226 |
| 10,000 | none | fresh | 4.39 | 242 | 38 | 1,500 | 28.4 | 111 | 317 |
| 10,000 | shared 1 KiB | fresh | 5.37 | 249 | 43 | 1,499 | 29.5 | 113 | 319 |
| 10,000 | distinct 1 KiB | fresh | 23.01 | 926 | 587 | 4,611 | 39.8 | 928 | 1,134 |
| 10,000 | none | reuse | 1.26 | 187 | 24 | 580 | 27.8 | 6 | 113 |
| 10,000 | shared 1 KiB | reuse | 1.82 | 186 | 24 | 582 | 28.2 | 6 | 113 |
| 10,000 | distinct 1 KiB | reuse | 2.09 | 175 | 24 | 577 | 38.5 | 6 | 113 |

#### Bounded sibling batching

**At 30,000 distinct files, batching removes 2,880 statements and 480
transactions per fresh run.** The writer reserves packs across sibling
leaves, verifies their versions, then reserves the encoded leaves together.
A parent waits for the verified versions of its children. Each branch
groups at most 2,048 entries. The queue retains the same 64-object and
16 MiB body limits.

The optimized CLI at `9dd2ef2` repeated the same three rounds on a fresh
stack. These are median counts for fresh runs with distinct files.

| Cases | File bytes | Batches before → after | BEGIN before → after | SQL before → after |
| ---: | ---: | ---: | ---: | ---: |
| 99, 101 or 512 | 1,024 | 2 → 2 | 41 → 41 | 327 → 327 |
| 513 | 1,024 | 18 → 3 | 73 → 43 | 519 → 339 |
| 1,000 | 1,024 | 18 → 3 | 73 → 43 | 519 → 339 |
| 10,000 | 1,024 | 274 → 34 | 587 → 107 | 3,620 → 740 |
| 101 | 262,145 | 5 → 5 | 47 → 47 | 363 → 363 |

For the largest fixture each of 16 top-level prefixes owns 32–36 packs
and 16 leaves. Two batches per prefix, one for the 16 branch pages and
one for the root account for all 34 reservations. Asset-specific SQL
fell from 3,294 to 414 statements. All 120 matched samples preserved
pack digests, pack and page counts, gateway PUT and GET counts and byte
totals. Text, shared and exact reuse median SQL counts were unchanged.

At 30,000 files median statement WAL fell from 4,611 to 3,372 KiB.
Median peak RSS rose from 39.8 to 45.7 MiB. The new run took 16.30 s
compared with 23.01 s in the earlier campaign. The text control also
fell from 4.39 to 3.12 s, so the separate campaigns cannot isolate how
much wall time batching saves.

#### Alternating the two binaries

A separate stack ran four blocks with both optimized binaries in each
block. Run the baseline first in blocks one and four, and the candidate
first in blocks two and three. Warm up with a baseline text pair at 99
cases. Within each block compare 513 distinct-file cases, 10,000 shared
cases and 10,000 distinct-file cases, in that order. Keep case IDs and
file bytes identical within each pair and assign fresh dataset IDs to
avoid cross-run reuse. Follow each fresh command with exact reuse.

The times below are medians for each binary. The last column is the median
of the four within-pair percentage changes, calculated before rounding.
Negative values mean less time. Each pair passed the same inventory checks
and matched gateway object counts and bytes.

| Cases | Files | Mode | Baseline s | Batched s | Paired change |
| ---: | --- | --- | ---: | ---: | ---: |
| 513 | Distinct | Fresh | 1.742 | 1.429 | −12.7% |
| 513 | Distinct | Reuse | 0.453 | 0.420 | −0.5% |
| 10,000 | Shared | Fresh | 5.395 | 5.455 | +4.4% |
| 10,000 | Shared | Reuse | 1.813 | 1.804 | −1.3% |
| 10,000 | Distinct | Fresh | 23.345 | 22.342 | −8.3% |
| 10,000 | Distinct | Reuse | 2.023 | 2.079 | +2.8% |

Both fresh distinct workloads improved in all four pairs. The largest
case took 2.6–15.0% less time. Median database execution fell from 906
to 427 ms and peak RSS rose from 40.2 to 45.6 MiB. The shared control
was slower in three of four fresh pairs, with identical SQL and object
counts. Reuse results also varied. Four pairs cannot establish a general
latency guarantee. The ordered sample summary including warmup has BLAKE3
`10225adb321b52fc17d2bfa4c8c2a4790a7a4d18afd3401cc293cbd37eccc31e`.

#### Recovery at the first split

On disposable PostgreSQL and Ceph, a trigger rejected the first pack
acknowledgment, then the first leaf acknowledgment on resume. Neither
attempt exposed a catalog. A second resume under the same upload ID
completed with 24 packs, 16 leaves and one root in three groups. All
41 distinct keys had governance version IDs, the pack digests matched
the generated bytes and the final root matched its reservation. A fresh
run reused that publication and planned all 513 cases.

The PostgreSQL fixture also covers a caller-scoped split with an existing
1,024-entry leaf, selection of only one new member, expansion beyond the
sibling metadata bound and reselection of all 2,304 files.

#### Reproduce the diagnostic

Use the optimized CLI at `bced0a6` (BLAKE3
`48861c11659d2fe5086ca0fe21d53652f1d9d73202e17f59c30f902f693764de`).
Repeat with the optimized CLI at `9dd2ef2` (BLAKE3
`c6160eeaf4733ff54edef75f7806c3e580ffd3931e38cc213810118985db7358`).
Start an isolated single-database development stack with PostgreSQL 16,
Ceph and top-level statement and utility tracking. Run setup without
official installation and publish a locally signed
`vigilo/sentiment-basic-en:0.2.0`. Leave workers and coordinator stopped.
Run a 99-case text pair first to warm the registry. Use three rounds
with new dataset IDs. Within each round run 10,000 cases first, then
99, 101, 512, 513 and 1,000, then the larger files at 101 cases.

- Use versioned JSONL with explicit dataset and case UUIDs. Use the same
  case IDs across the text, shared and distinct variants in each round.
  Set dataset version `1.0.0`, task type `classification`, input
  `{"user_message":"This is good.","padding":"…"}` with 1,024 ASCII
  `x` characters in the padding and expected label `positive`.
- Attach context `source` and expected `reference` in that order. Add
  context `data` last for 10,000 cases. Declare `application/octet-stream`.
  Name each path `f` followed by the zero-based file number in decimal.
  Encode that number as eight little-endian bytes and zero-fill the rest.
  Restart numbering for each shared case or increment across all distinct
  cases. Text omits assets. The larger files are 262,145 bytes each.
- Run `vigilo run create --profile-file example/http/profile.yaml --dataset-file /fixtures/dataset.jsonl`
  twice in the setup container environment. Reset statement statistics
  before each invocation. Sum calls, WAL bytes and execution time for the
  database excluding the statistics queries. Count explicit BEGIN calls.
  Take differences of gateway object counters. Time the CLI inside the
  container, sampling process high-water RSS about every 10 ms. Short
  commands include up to a polling interval of extra time.
- Outside timing, require a ready plan, exact total planned cases and
  the same publication on reuse. Independently sort file digests, split
  by hexadecimal prefix above 1,024 entries and compute expected pack
  digests from the source bytes. Check the exact pack digest multiset,
  page count, unique page digests, root membership, upload key ownership,
  contiguous batch ordinals, acknowledgments and governance version IDs.
  Discard the stack and its volumes. The diagnostic checks the ledger.
  It does not independently download the object bodies or execute cases.

The ordered baseline sample summary (BLAKE3
`1587270601d3c5b302b945728ce5edb063f96a3f0bc40993ea05a4af9eb7280a`)
and the sibling batching summary (BLAKE3
`6285b19bd56ab9985765de1cd93c3e566bffbef6514f79f75213d3ae85e0d252`)
include the warmup pair. This operator CLI diagnostic runs outside the
frozen query profiles. It covers single-client creation and exact reuse.
It does not measure scoped callers, interrupted resume or contention.

### Returning inserted reservations

**Every fresh run saved one SQL statement per new reservation.** The upload
ledger uses `INSERT ... ON CONFLICT DO NOTHING RETURNING *` for asset batches,
metadata and probes. Only a conflict requires a separate read by key or
logical slot. Both paths check the stored plan before committing. Segment
claims, lease checks after lock acquisition and acknowledgments are unchanged.

The baseline includes sibling batching and [grouped run-plan roots](#creation-query-budgets).
The candidate adds direct reservation returns. Both binaries used the same
dependency tree, migrations and evaluator fixture. Repeat the
[alternating comparison](#alternating-the-two-binaries) with the following
five fixtures in table order, using 1 KiB files. The laptop stayed on AC
power in the performance profile. The 324 one-second observations of CPU
package temperature ranged from 56 to 85 °C.

| Cases and files | Fresh SQL before → after | Asset batches | Fresh median seconds before → after | Median paired change | Reuse SQL both |
|---|---:|---:|---:|---:|---:|
| 99 text | 282 → 278 | 0 | 0.570 → 0.593 | +3.2% | 196 |
| 99 with 2 shared | 312 → 306 | 2 | 0.656 → 0.635 | −2.5% | 196 |
| 513 with 1,026 distinct | 324 → 317 | 3 | 1.274 → 1.240 | −2.5% | 196 |
| 10,000 with 3 shared | 341 → 335 | 2 | 4.357 → 4.349 | −1.1% | 209 |
| 10,000 with 30,000 distinct | 725 → 687 | 34 | 16.810 → 16.810 | +1.5% | 209 |

Four saved reads per fresh run came from ordinary upload reservations.
The remaining savings were proportional to asset batches. Asset-specific
overhead for two shared files fell from 30 to 28 statements. At 30,000
files it fell from 414 to 380. These totals include the initial standalone
renewal. The 306-statement shared result is a diagnostic outside the
asset-free 300-statement gate.

All 80 measured commands passed the ledger and inventory checks. Each
pair matched on transaction count, lease updates, gateway operations and
bytes. Exact reuse issued no reservations. At 30,000 files the four fresh
wall-time changes ranged from −4.6% to +6.7%. The median of paired changes
can differ from the change between medians. Median SQL execution was
340.3 versus 337.8 ms and peak RSS was 45.5 versus 44.4 MiB. The timing
samples show no consistent speedup.

The [interrupted publication check](#recovery-at-the-first-split) also
passed with direct returns. Both injected failures left the catalog empty
for the upload. Resume recovered all 41 pinned objects under the original
upload ID, then a run reused the publication and planned all 513 cases.

The same two binaries also passed all 24 samples of `perf compare` with
`creation-query-v1`, one ABBA and one BAAB block per scenario. Storage
counters matched within each scenario. These are raw medians from four
observations per binary on AC power in the performance profile.

| 50,000 cases without assets | SQL before → after | Median seconds before → after |
|---|---:|---:|
| Fresh | 520 → 514–516 | 10.256 → 9.572 |
| Reuse | 285 → 285 | 3.984 → 4.111 |
| Finalized reference | 283 → 283 | 2.994 → 2.880 |

Three fresh candidate runs used 514 statements. The fourth had two
additional reads that the retained top queries do not identify. The
first baseline run took 13.069 seconds. Timing is informative and this
comparison does not run the separate single-binary query gates.

| Artifact | BLAKE3 |
|---|---|
| Baseline executable | `2bbdcc964d53821e819a3978e3860564eadb7eb5a83b04df683f0cfd546d48d6` |
| Candidate executable | `23cd6f5da423df4b8f3cd4070295bd26437485d99e98fe9b98e27eb6c3b46e21` |
| Ordered sample summary including warmup | `fc14085125b5e559dc8f0f1fae48e29d52a69bbbd2e4e910a01c2effa18c84fd` |
| 50,000-case comparison samples | `885608f18ec6ed37c588220936a46dba5487bec4ff23d74b563132fca61f7a63` |

### Reusing the catalog renewal

**All 16 fresh asset publication pairs saved one lease update each.**
Pinning the catalog revision renews the upload lease under lock. The
uploader starts the 60-second interval before requesting the pin. Waiting
for the connection, lock or commit counts toward that interval. A transfer
due for renewal must still obtain it before accessing storage.

The [direct reservation return](#returning-inserted-reservations) candidate
served as the baseline. Repeat its five fixtures and four alternating
blocks with the same inventory checks. The laptop stayed on AC power in
the performance profile. CPU package temperature ranged from 56 to 87 °C.

| Cases and files | Fresh SQL before → after | Fresh lease updates before → after | Fresh median seconds before → after | Median paired change |
|---|---:|---:|---:|---:|
| 99 text | 278 → 278 | 13 → 13 | 0.599 → 0.593 | −2.2% |
| 99 with 2 shared | 306 → 305 | 19 → 18 | 0.648 → 0.652 | +0.2% |
| 513 with 1,026 distinct | 317 → 316 | 21 → 20 | 1.291 → 1.260 | −2.1% |
| 10,000 with 3 shared | 335 → 334 | 21 → 20 | 4.341 → 4.440 | +2.9% |
| 10,000 with 30,000 distinct | 687 → 686 | 85 → 84 | 17.500 → 17.534 | −0.3% |

All 80 measured commands passed. After normalizing UUIDs, the only SQL
count change was the single renewal. The four fresh text pairs and all
20 exact reuse pairs had identical statement counts by query. Transaction
counts, gateway operations, bytes and pack and page counts matched across
all pairs. Reuse took 0.4–6.0% longer by median paired change across the
five fixtures. Four pairs per scenario show no consistent latency benefit
or reduction in total WAL.

The shared-file diagnostic adds 27 statements over text, including five
for the catalog pin and eleven per asset batch. Its 305 statements are
outside the frozen asset-free gate. The [interrupted publication check](#recovery-at-the-first-split)
again recovered all 41 version-pinned objects after both injected failures
and reused the catalog for 513 cases.

The candidate executable has BLAKE3
`7b934c311501fa62f4c53adaa337320d9bb079f33d81a579525db2be526e5171`.
The ordered sample summary including warmup has BLAKE3
`b2abb7d19a9178be9f4111e30737346095f43a0140031e1925c530bcad839200`.

### Isolated creation with assets

The [creation profile](../../profiles/creation-assets-v1.toml) runs the
`run.create-ingestion.v1` driver with no preconditioning. Each sample starts
a new CLI process, clones a prepared PostgreSQL database and uses a fresh
RabbitMQ vhost and namespace. Fresh publications have unique dataset IDs.
Exact reuse starts from a clone containing one completed publication and
its seed run. Cold here refers to the application and fixture state.
Service processes and host caches persist across samples.

Each layout uses matching case IDs and 1,024-byte payloads. Files contain
a little-endian 64-bit index followed by zeros to 1,024 bytes. Each case
has a context and an expected file, plus a second context file at 10,000
cases. Shared cases reference the same files throughout. Text controls
omit the declarations. Fixture preparation precedes counter reset. After
counters freeze, the driver checks the stored cases, bindings, catalog tree,
pack contents, ownership and run plan.

| Cases | Files | Packs | Pages | Batches | Fresh text SQL | Fresh asset SQL | Extra |
|---:|---|---:|---:|---:|---:|---:|---:|
| 99 | 2 shared | 1 | 1 | 2 | 288 | 315 | 27 |
| 101 | 2 shared | 1 | 1 | 2 | 288 | 315 | 27 |
| 512 | 1,024 distinct | 16 | 1 | 2 | 288 | 315 | 27 |
| 513 | 1,026 distinct | 24 | 17 | 3 | 288 | 326 | 38 |
| 10,000 | 3 shared | 1 | 1 | 2 | 317 | 344 | 27 |
| 10,000 | 30,000 distinct | 544 | 273 | 34 | 317 | 696 | 379 |

All 72 measured samples passed. Each of the 18 scenarios produced the
same SQL and inventory counts in all four samples. Fresh overhead matched
five statements for the catalog pin plus eleven per asset batch. Crossing
the first split added one batch. At 10,000 cases, the two asset layouts
differed by 32 batches and 352 statements.

Exact reuse matched text at 197 statements for 99 cases with shared files
and 513 cases with distinct files. At 10,000 cases all three layouts used
210 statements. Reuse retained one dataset version and one catalog with
zero writes to `dataset_upload_objects`. Batch counts on reuse describe
the retained publication. Run creation still writes a new plan.

Reproduce in a clean checkout with unused output directories.

```bash
cargo build --release --locked -p xtask
build=target/perf/builds/creation-assets
target/release/xtask perf build --output "$build"
target/release/xtask perf run --profile creation-assets-v1 \
  --workload run.create-ingestion.v1 --bin "$build/release/vigilo" \
  --build-manifest "$build/build-manifest.json" \
  --output target/perf/runs/creation-assets
target/release/xtask perf check-queries --run-dir target/perf/runs/creation-assets
```

The measured executable from `fb0327d` matches the
[catalog renewal candidate](#reusing-the-catalog-renewal).
BLAKE3 digests identify the local campaign inputs and output.

| Artifact | BLAKE3 |
|---|---|
| Release xtask | `e29ca640d11f206271ac2f38cf939fb6d62cfd7f93ff969174835cd9c797f605` |
| Profile | `c2ee77552037925d398637434d49c9c1098e8bcb477310fe597e5150139ea6ad` |
| samples.jsonl | `1aecf9f57f13feab121cec221173f5995294ca041406198634a339649e4753e9` |

#### Frozen asset statement checks

A second campaign used the same executable and profile with the
[statement budgets](../../guides/results.md#creation-statement-budgets)
frozen before measurement. All 72 samples passed. The table shows maxima
over four repetitions per scenario. The extra SQL column uses each
sample's own text control in the same block and pair.

| Cases and files | SQL max / ceiling | Extra SQL max / allowance | Published batches |
|---|---:|---:|---:|
| 99 shared | 317 / 330 | 29 / 30 | 2 |
| 101 shared | 315 / 330 | 27 / 30 | 2 |
| 512 distinct | 315 / 330 | 27 / 30 | 2 |
| 513 distinct | 326 / 341 | 38 / 41 | 3 |
| 10,000 shared | 344 / 430 | 27 / 30 | 2 |
| 10,000 distinct | 696 / 782 | 379 / 382 | 34 |
| 99 shared reuse | 197 / 210 | 0 / 0 | 2 |
| 513 distinct reuse | 197 / 210 | 0 / 0 | 3 |
| 10,000 shared reuse | 210 / 250 | 0 / 0 | 2 |
| 10,000 distinct reuse | 210 / 250 | 0 / 0 | 34 |

At 99 cases, two fresh shared samples used 317 statements and two used
315. One text reuse sample used 199 and three used 197. Both variations
were two extra reads. The retained top queries do not identify them.
All other totals matched the first campaign.

Checks on disposable copies reversed the sample order and changed one
repetition per check. SQL changes updated the read category and total
together except in the reconciliation test. All three inclusive boundaries
passed. Eight regressions returned exit 1, including a 700-statement run
with 30,000 files that exceeded its matched allowance by one, a single
extra reuse statement and incorrect batch inventories. Four invalid inputs
returned exit 2 for missing inventory, nonzero text inventory, a mismatched
pair and inconsistent SQL counters.

The frozen registry has BLAKE3
`2920ef542b594a0b253c4c44a444aece7db258ff0c6458d119a1c88a9527595e`.
The second campaign's `samples.jsonl` has BLAKE3
`4137ff559eec3865af13bc21863f8ea970ceb2f35bf4da22f02dd386ac92a6bb`.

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
  disposable database. Timing starts at `dataset UPLOAD_ID resume`. It excludes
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

The four historical upload profiles used one optimized Vigilo snapshot at revision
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

### Frozen query recheck

The pre-batching matrix used a clean rebuild of `bced0a6` with BLAKE3
`b63c46418fda7ac89b208d7b3616e500b86eeb1f229be2e3eec3bb0cdae4d116`.
Both asset catalog batching profiles used the same `9dd2ef2` binary as
the diagnostic. The run-plan grouping profiles used `9dd2ef2` with local
changes and executable BLAKE3
`2bbdcc964d53821e819a3978e3860564eadb7eb5a83b04df683f0cfd546d48d6`.

| Sample file | BLAKE3 |
| --- | --- |
| Baseline matrix | `7ad083feae55050f8d3c6b3ea4cb517dd085b38b89f1d883980d7754cf792316` |
| Batched matrix | `1ad7fbd5919969d99dccaa1979dcc5df5abccaf8bb32ff5c514b9c4276486079` |
| Batched 50,000-case profile | `516d3e5e31becf4aa9a607ff018cd87204db46eec99b0567174af184f01dba8b` |
| Grouped run-plan matrix | `0eadae475eccb683bc227cc10f6def0f7bb1cc9a91150d91075f247ca9099d9f` |
| Grouped run-plan 50,000-case profile | `af058761ec333a2a62985e377cbdd909aff7330dac430f406ec7cc1d669017da` |
| Interleaved 50,000-case comparison | `66d20f7e5b7814b51906d176b1344a53817311ddc41d391aa23e9be4a8cc6c2a` |
