# Exact registry keys and long cursor positions

[Unique publication lookup baseline](evaluator-unique.md)

## Local comparison

PostgreSQL 16.16 Alpine on loopback, source revision `cac16ce3`. This exploratory
comparison uses the same 65,536 synthetic and qualified rows, prepared libpq
calls, roles and oracle as the unique publication experiment. It adds a
database-generated exact reference to the disposable release table.

```sql
ALTER TABLE evaluator_package_releases
  ADD COLUMN ref text COLLATE "C" GENERATED ALWAYS AS
    (namespace || '/' || name || ':' || version) STORED;
ALTER TABLE evaluator_package_releases
  ADD CONSTRAINT exact_ref EXCLUDE USING hash (ref WITH =);
```

For reproduction, extend the unique benchmark fixture with the column before
loading rows and build the constraint after loading. Add a third method to
each candidate pair. Supply full bare references as a fifth text array in
place of the binary key array, using nulls for pinned positions. Keep the
namespace predicate and replace the bare digest comparison with `m.ref=r.key`.
Keep the lateral limit, exact name and version checks, publication ID branch,
evaluator join, ordinal and batched HTTP policy query. Run the same preflight
under each role. The additional method ran in a local copy of the harness.
The unmodified baseline command does not include it.

Interleaved samples per cell numbered 100 after five warmups. Both roles
recorded 4,725 pairs of metadata and policy calls each including warmups.
The table shows median / nearest-rank p95 milliseconds for the two reads
combined. Timings exclude parameter construction and digest computation.

| Role and shape | Binary BLAKE3 key | Generated exact reference |
| --- | ---: | ---: |
| Reader, 4 mixed | 0.277 / 0.362 | 0.270 / 0.362 |
| Reader, 256 bare | 3.779 / 4.705 | 3.552 / 4.633 |
| Reader, 256 mixed | 3.938 / 4.697 | 3.860 / 4.923 |
| Limited, 4 mixed | 0.375 / 0.524 | 0.362 / 0.567 |
| Limited, 256 bare | 3.919 / 5.207 | 3.698 / 5.135 |
| Limited, 256 mixed | 4.011 / 4.835 | 3.962 / 4.927 |
| Limited, 256 scattered | 5.011 / 5.960 | 4.796 / 5.728 |

The native index occupied 2,113,536 bytes and the binary reference index
3,899,392 bytes. These sizes exclude heap and TOAST data, including the
stored generated text. Median differences were small and some tails were
higher for exact references. The native hash is internal to PostgreSQL.
Equality checks use full text. No hash value leaves the database or supplies
publication identity.

Separate scratch relations accepted mixed ASCII references of exactly
4,096 bytes with a long name or long version. Direct assignment to a generated
reference failed. Duplicate references and duplicate owner/name/version
claims conflicted, while a second owner could claim the same name/version.
The owner constraint used a single expression concatenating canonical UUID
text, slash, name, colon and version under C collation. Targeted
`ON CONFLICT ON CONSTRAINT ... DO NOTHING` worked. In a two-connection
reference race, a waiting insert lost after commit and succeeded after
rollback. A plain 256-row join chose a sequential scan on the simplified
fixture. The correlated bounded lookup used 256 index probes.

## Ordered page probe

An independent scratch table contained 16,464 identities including 8,192
names sharing a 2,048-byte prefix, long versions, case differences and
punctuation. A restricted role could see 13,657 non-removed rows. For each
page, compare up to 21 identities against full C-collated name ascending,
version descending order, advancing by at most 20. All 683 pages matched.

The sort representation concatenated the name, `!`, the version translated
through the reverse of the ASCII-sorted SemVer character alphabet, and `~`.
The low and high terminators preserve opposite prefix ordering. Short keys
used a single namespace/key B-tree. Longer keys split at byte 2,048. A
private directory associated each namespace and leading segment with a
numeric ID. The probe used preassigned IDs and separate indexes for visible
leading segments and for suffixes within each ID. A recursive query sought
successive visible segments, allowing one extra for a partially consumed
cursor group. A bounded lateral suffix query and short-key branch fed the
final ordered merge. A deep cursor in the shared-prefix group used 11 buffer
hits and returned 21 candidates. Hidden rows, sparse search predicates and
large descriptors can add work. The prototype tested identity order only.
It excluded concurrent directory allocation, payload byte charging and
production search filters.

## Authorization probe

Two connections alternated admission and revocation with an observer
checking actual lock waits through `pg_blocking_pids`. A row policy read a
mutable grant. A materialized CTE acquired a shared grant lock while a writer
held an uncommitted revocation. Even after waiting for the writer to commit,
the outer statement returned the old visible row. A subsequent read at read
committed denied access. A volatile invoker trigger that acquired the lock
and then performed a separate policy query denied the same race. With
admission first, revocation waited until admission committed. A hidden
release remained inaccessible. These tests used a synthetic grant and
request table. They do not qualify arbitrary deployment policies, production
run acceptance or the full publication workflow.

## Migrated catalog checks

The [unique release runner](evaluator-unique.md#reproduction) uses the
production page statement and descriptor projection after its timed checks.
A local PostgreSQL 16.16 verification run used five rounds, 65,536 initial
releases and another 2,112 catalog entries split between a 2,048-row group
and 64 single-row groups. This was a plan and correctness check. No latency
comparison was made.

Both reader roles returned the same name, version and UUID sequence as an
independent full-value sort at six positions each. All twelve plans loaded
21 descriptors by UUID for 20 rows plus lookahead. Short pages used 70–75
shared buffer hits, including at position 32,000. Long pages used 197–204
hits and at most 22 group seeks. These counts describe unfiltered pages
on this fixture. Sparse visibility and search predicates can increase work.

The first batched metadata plan inlined reference concatenation into the
restricted role's row-security filter and ran 256 sequential catalog scans
in a single statement. Materializing only the requested keys before the
lateral lookup gave 256 exact index probes under each role. The runner
rejects repeated sequential catalog scans on that batch.

## First acceptance and committed replay

A local PostgreSQL 16 Alpine probe compared migration 0066 with 0067.
It used two databases cloned from the same 4,096-release fixture in one
loopback container. The fixture used synthetic publication metadata, a single
publisher key and operator access. The tests for restricted roles and
concurrent revocation run separately. Rust compilation overlapped the probe.

Each database prepared the run acceptance statement from
`vigilo/src/db/workflows/run_plan/queries.rs`. For each plan size and
operation, the client shuffled the order of the two databases in each pair,
discarded ten warmups and collected 100 pairs. The client measured one
prepared update through libpq, excluding transaction setup, verification
and rollback. Each attempt had to approve exactly the requested manifest
and enable execution. The client checked that rollback preserved the original
approval state. For replay, the client first committed the approval in a
separate transaction. The numbers below are median / p95 in milliseconds.

| Evaluators | Operation | 0066 | 0067 |
| ---: | --- | ---: | ---: |
| 1 | First acceptance | 1.011 / 1.403 | 1.234 / 1.832 |
| 4 | First acceptance | 0.884 / 1.395 | 1.201 / 1.959 |
| 256 | First acceptance | 3.982 / 5.653 | 7.275 / 8.314 |
| 1 | Replay | 0.313 / 0.395 | 0.317 / 0.493 |
| 4 | Replay | 0.309 / 0.489 | 0.333 / 0.565 |
| 256 | Replay | 1.656 / 2.052 | 1.679 / 2.495 |

The added checks run inside PostgreSQL on first acceptance. Both paths
kept a single client submission. The largest measured first-use median
increase was 3.293 ms at 256 evaluators. These measurements exclude
commit durability, policy-specific lock waits, storage and execution.
