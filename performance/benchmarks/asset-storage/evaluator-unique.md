# Resolving unique evaluator publications

[Asset storage](README.md) · [Exact keys and cursor probes](evaluator-registry-keys.md) · [Earlier installation models](evaluator-resolution.md)

## Scope

This local PostgreSQL experiment compares warm reads against a migrated registry
with a unique publication ID per release. Four IDs and component digests come
from a [qualified signed fixture](evaluator-identity.md#reproduction). The rest
of the 65,536 rows are synthetic. Each release has an evaluator, publisher version
and distinct HTTP rule. Synthetic grants and descriptors exercise the storage
schema without performing real publication or signature verification.

The benchmark compares three paths.

- **Baseline** uses the bare metadata query from the checked-out source.
  The reported run used a tuple join. It returns no
  publication ID and has no release visibility check.
- **Tuple** resolves bare selectors through the release tuple index and pins
  through the unique publication ID index.
- **Bounded** replaces the bare release lookup with namespace and a 32-byte
  BLAKE3 digest of exact ASCII `name:version` bytes. The colon is excluded by
  both component grammars. The digest is an experimental index key only.

Both candidates use mutually exclusive SQL branches, verify name and version,
join the release to the evaluator by local UUID and exact stored identity, and
return the input ordinal and original reference. The authored namespace has
no authority over a pinned match. Authorization applies independently to both
tables. A second call loads the existing HTTP policy batch once per distinct
set of UUIDs. The oracle checks every returned field, binding association and
policy, including reuse across different spellings of one publication.

## Reproduction

Set `QUALIFIED` to the successful local qualification directory with
`inputs.json` and `cleanup.ok`. Use Linux, a cached Rust toolchain and crates,
Python 3, libpq, psql, local Docker and a cached postgres:16-alpine image.

```bash
cargo build --offline --locked -p vigilo --bin vigilo
bash scripts/testing/evaluator-resolution.sh target/debug/vigilo "$QUALIFIED" 100 unique
```

Require a successful exit and `cleanup.ok` in the printed directory. The runner
uses loopback, a disposable container and tmpfs. Inspect `report`, `image`,
`inputs.json`, `samples.json`, `plans.json`, both role call logs, `sizes.json`,
`index-plans.json`, `index-samples.json`, `selectors.json` and `catalog-pages.json`. The inline hex control is separate
from the timed comparison. The earlier three-argument experiment requires its
historical schema and fixture.

The runner recreates the two short tuple indexes for comparison on the
disposable fixture. The migrated catalog uses an exact reference probe for
the bare metadata query. Reruns therefore measure a different baseline.
After collecting samples and sizes, the runner adds 2,112 long catalog keys
and checks the production page query against a full ASCII sort. These
additional checks have no effect on the timed fixture.

## Scoped selector verification

The runner also prepares the metadata query from `select_releases` and
compares every returned ordinal, publication ID and catalog field with the
fixture. It checks the selected UUID set against the policy batch and
requires hidden catalog entries and hidden releases to disappear for both
lookup forms. Application-level validation of name, version and authority
runs in the Rust tests.

On the 65,536-release fixture, all 28 role and request combinations passed.
The 256-selector mixed plan used 128 reference probes, 128 publication
ID probes and 256 catalog probes for each role. No captured selector plan
used a sequential scan of either registry table. This check measures query
shape and correctness only.

## Method

Time prepared libpq requests through receipt of all rows, excluding key
construction, parameter preparation, Python decoding and validation. Add the
metadata and policy times per sample. Run five warmups per cell and interleave
methods in seeded random order within each shape and role. Both readers are
non-owners subject to row security. The limited reader has independent
exclusions on each table and a mutable block list. A third role tests 256
hidden pins. Controls run before timing and each sample must match its oracle.
All values are local observations, excluding full run creation, execution,
storage access and cold caches.

## Results

Linux laptop, PostgreSQL 16.16 Alpine, database collation `en_US.utf8`, sources
at `c7d05510` plus the benchmark scripts. The main run used 100 samples per
cell, 6,200 resolution samples and 2,000 owner or listing samples. All 113
captured plans reported zero shared block reads. Each timed role recorded
3,255 metadata calls and 3,255 policy calls including warmups.

The tables show median / nearest-rank p95 in milliseconds. A single selector
is either bare or pinned. Mixed batches alternate the two forms.

| Role | Batch | Baseline | Tuple | Bounded |
| --- | --- | ---: | ---: | ---: |
| Reader | 1 bare | 0.175 / 0.296 | 0.237 / 0.349 | 0.242 / 0.428 |
| Reader | 1 pinned | — | 0.261 / 0.366 | 0.257 / 0.386 |
| Reader | 4 bare | 0.217 / 0.359 | 0.294 / 0.457 | 0.309 / 0.473 |
| Reader | 4 pinned | — | 0.269 / 0.392 | 0.284 / 0.413 |
| Reader | 4 mixed | — | 0.298 / 0.541 | 0.302 / 0.505 |
| Reader | 256 bare | 7.115 / 8.417 | 4.054 / 5.479 | 4.296 / 5.284 |
| Reader | 256 pinned | — | 4.300 / 5.369 | 4.571 / 5.468 |
| Reader | 256 mixed | — | 4.374 / 5.721 | 4.361 / 5.306 |
| Reader | 256 scattered | — | 5.624 / 7.468 | 5.497 / 7.065 |
| Reader | 256 overlap | — | 4.223 / 5.284 | 4.309 / 5.258 |
| Reader | 256 converge | — | 2.420 / 3.186 | 2.470 / 3.204 |
| Limited | 1 bare | 0.236 / 0.363 | 0.291 / 0.377 | 0.295 / 0.432 |
| Limited | 1 pinned | — | 0.273 / 0.528 | 0.277 / 0.527 |
| Limited | 4 bare | 0.307 / 0.389 | 0.366 / 0.525 | 0.379 / 0.495 |
| Limited | 4 pinned | — | 0.345 / 0.416 | 0.358 / 0.446 |
| Limited | 4 mixed | — | 0.346 / 0.430 | 0.360 / 0.424 |
| Limited | 256 bare | 7.677 / 8.996 | 3.879 / 5.396 | 4.200 / 5.504 |
| Limited | 256 pinned | — | 4.369 / 5.549 | 4.287 / 5.783 |
| Limited | 256 mixed | — | 4.485 / 6.152 | 4.505 / 6.167 |
| Limited | 256 scattered | — | 5.109 / 5.993 | 5.204 / 6.488 |
| Limited | 256 overlap | — | 4.071 / 5.107 | 4.058 / 4.935 |
| Limited | 256 converge | — | 2.594 / 3.491 | 2.598 / 3.338 |

Scattered requests sample distinct versions across two large namespaces.
Overlap uses one authored name and version with 256 unique pins across
different original namespaces. Converge uses distinct hints for one ID and
a bare selector for that release. All 256 bindings reuse one policy row.

The baseline plan for 256 adjacent versions probed the namespace/name index
and filtered version afterward. Its longer time is specific to this data
distribution and plan choice. Both candidates use the same unique pin index.
Small differences on all-pinned batches include sampling and planning variation.

## Authorization and lookup plans

- Missing IDs, wrong names or versions, invisible releases and invisible
  evaluators returned no match. A changed handle returned the original reference
  for an authorized pin. The disabled row retained its state. These metadata
  checks leave lifecycle enforcement and warning delivery to the caller.
- For 256 hidden IDs the plan made 256 unique publication probes, zero bare
  probes and zero evaluator probes. The index bounds candidate count per ID.
  The cost of an arbitrary authorization policy can still vary.
- Under the limited role, decoding hex in the release predicate left only
  namespace in the index condition. The scattered mixed plan touched 2,035,485
  shared buffers, counting repeat hits. Passing a typed `bytea[]` moved
  both columns into the condition and reduced this to 1,793 hits. The typed
  plan made 128 unique ID probes, 128 bounded reference probes and 256
  evaluator primary-key probes. The hex control runs outside timed samples.
- A second connection revoked evaluator visibility after metadata lookup and
  before policy lookup. The UUID policy query still returned the rule under
  both isolation levels. A fresh metadata statement saw the denial at read
  committed. Repeatable read kept the earlier view until commit. Both denied
  access in a new transaction. Policy retrieval cannot establish continuing
  authorization. A publication or mutation must check current authority at
  its commit boundary. This test models visibility via a block list and
  does not exercise the application commit path.

## Index sizing and pagination

The raw and bounded reference and owner indexes were bulk-built on 65,536
rows. Listing comparisons use matching narrow projections. Values exclude
heap growth, WAL and write costs.

| Index | Raw MiB | Bounded MiB |
| --- | ---: | ---: |
| Namespace and package version | 3.42 | 3.72 |
| Owner and package version | 3.98 | 4.87 |
| Ordered listing | 3.42 | 3.42 |

The existing unique publication ID index occupied 7.80 MiB. One owner lookup
took 0.075 / 0.123 ms using raw text and 0.077 / 0.166 ms using the bounded
key with exact verification. The owner probe used a separate projection.

At the 4,096-byte reference limit, repeated letters compressed successfully.
Seeded mixed ASCII in either the name or version failed with SQLSTATE 54000
on raw reference, owner and listing keys. The namespace/name index also failed
for long names. Bounded indexes accepted all three inputs. Injecting the same
digest for different text failed unique insertion with 23505. Lookup rejected
a mismatched digest hit. These controls do not prove that every writer derives
the right digest. Preserving database uniqueness requires a trusted derivation
path for every insert, including publisher version binding.

The page oracle uses full name ascending and version text descending. The
prefix index stores namespace, the first 96 name characters and the first 64
version characters descending for short names. Longer names use an empty
version key so their suffixes decide order first. The simple prefix query
filters the exact cursor. The split query seeks separately within the current
prefix and beyond it, then merges at most 64 rows from each branch in full
text order. All queries return at most 64 identities. Only the independent
oracle uses offsets to pick and verify cursors.

| Cursor | Raw | Prefix | Split |
| --- | ---: | ---: | ---: |
| Varied names, first cursor | 0.227 / 0.430 | 0.285 / 0.559 | 0.257 / 0.444 |
| Varied names, 24,000 rows in | 0.189 / 0.514 | 0.262 / 0.741 | 0.239 / 0.517 |
| Same name, first cursor | 0.185 / 0.314 | 0.254 / 0.400 | 0.247 / 0.436 |
| Same name, 24,000 rows in | 6.586 / 7.296 | 6.691 / 7.820 | 0.717 / 1.019 |
| 2,048 prefix ties, first cursor | — | 3.591 / 4.439 | 3.552 / 4.327 |

The deep same-name plan used 19 shared buffer hits for the split query
versus 4,420 for raw. Exact ordering also passed at middle and final cursors
in the tie group. A large group sharing both prefixes still requires work
proportional to that group. Prefix order depends on collation. This is a
candidate for further qualification with explicit ordering, realistic listing
payloads and caller visibility. The measurements do not establish a worst-case
work bound or cross-platform ordering guarantee.
