# Evaluator dependency resolution

[Asset storage benchmarks](README.md) · [Signed evaluator fixture](evaluator-identity.md)

For the registry-wide unique ID model, see [unique publication lookups](evaluator-unique.md).

## Question

Can a batch of up to 256 selectors resolve to authorized local releases and
HTTP policies in two database calls, including when references and pins are
shared? This experiment measures PostgreSQL reads against three layouts.

- **Tuple** runs the current metadata SQL by namespace, name and version.
  It has no publication ID check and serves as a timing baseline only.
- **Direct** joins a narrow release projection by publication ID and exact
  namespace, name and version. The projection preserves the unique local
  reference and has a separate index for bare lookups.
- **Mapping** joins an installation table by expected namespace, name, version
  and publication ID, with the local evaluator UUID included in the index.
  The leading columns also serve bare lookups. The expected namespace can
  differ from the local installation namespace. Both joins check the underlying
  evaluator name and version and return the current state and runtime metadata.

The projections model already authenticated installations. Their setup cost,
signature verification, write constraints, proof retention, revocation races
and actual installation authorization are outside the experiment. The mapping
table has 260 extra entries for overlapping names, a rename and a visibility
conflict. Neither candidate changes the application schema.

## Method

Use the four pinned identities and component digests from a qualified local
signed fixture. Fill a migrated registry to 65,536 rows with deterministic
synthetic data. Each UUID gets a distinct HTTP rule. Compare adjacent versions,
scattered keys, multiple namespaces sharing one pin and a single execution
reference with different pins. Mixed batches alternate pinned and bare rows
in the same request. Two mutually exclusive SQL branches select by whether
the pin parameter is null. A missing requested pin cannot enter the bare branch.

Two non-owner roles exercise row security. One sees all releases. The other
cannot see two specific namespaces. Before sampling, verify exact metadata
and policies for every timed shape, hidden releases, an invisible installation
behind a visible mapping, invalid pins, disabled state, missing mappings,
a rename, two aliases for one UUID and conflicting visible candidates.
Return at most two visible matches per selector for ambiguity detection.
Only one match can satisfy a selector. A limit on returned rows does not bound
the number of hidden rows PostgreSQL might need to examine.

Time prepared libpq calls over loopback from submission through receipt of
all rows, adding the metadata and policy times for each sample. Exclude
parameter preparation, Python decoding, validation and setup. Compare every
sample with the expected row set and policy contents outside the timer.
Use the repository's current HTTP policy query with deduplicated UUIDs.
Count calls with pg_stat_statements, excluding preflight and query plan
collection. Run five warmups per cell then interleave layouts in seeded random
order. Each role runs separately on one persistent connection.

## Local results

Linux laptop, PostgreSQL 16.16 in a cached Alpine image on tmpfs, source
revision `6af2c3d`. The main run has 100 samples per cell, 8,200 total.
Values are median / nearest-rank p95 in milliseconds for both reads combined.
The first three rows use adjacent distinct versions. Mixed rows use the
two-branch query. Dashes indicate an unsupported comparison.

| Role | Batch | Tuple | Direct | Mapping |
| --- | --- | ---: | ---: | ---: |
| Reader | 1 | 0.148 / 0.194 | 0.198 / 0.252 | 0.193 / 0.294 |
| Reader | 4 | 0.170 / 0.249 | 0.220 / 0.394 | 0.215 / 0.435 |
| Reader | 256 | 2.325 / 3.247 | 2.930 / 3.685 | 2.877 / 3.798 |
| Reader | 256 scattered | 2.692 / 3.547 | 3.547 / 4.527 | 3.321 / 5.022 |
| Reader | 256 shared pin | 2.164 / 2.914 | 2.925 / 3.432 | 2.614 / 3.233 |
| Reader | 256 mixed | — | 2.886 / 3.395 | 2.782 / 3.696 |
| Reader | 256 pins under one ref | — | — | 3.031 / 3.398 |
| Limited | 1 | 0.132 / 0.309 | 0.169 / 0.284 | 0.165 / 0.235 |
| Limited | 4 | 0.146 / 0.180 | 0.189 / 0.234 | 0.189 / 0.218 |
| Limited | 256 | 2.319 / 3.155 | 3.047 / 3.926 | 2.859 / 3.718 |
| Limited | 256 scattered | 2.717 / 3.470 | 3.522 / 4.821 | 3.351 / 4.200 |
| Limited | 256 shared pin | 2.300 / 3.124 | 2.887 / 3.756 | 2.772 / 3.537 |
| Limited | 256 mixed | — | 3.267 / 4.158 | 3.156 / 3.921 |
| Limited | 256 pins under one ref | — | — | 3.307 / 4.127 |

For bare authoring, the mapping path returned the pin in 0.180, 0.205 and
2.645 ms at the median for the reader at 1, 4 and 256 distinct selectors.
The limited role measured 0.167, 0.182 and 2.779 ms. A separate 60-round
run before adding mixed cases measured 2.461 / 3.009 / 2.952 ms at the
median for tuple / direct / mapping at 256 distinct selectors for the reader.
Both runs passed exact checks and teardown. Small timing differences between
the two candidates varied with workload and tails.

Each role recorded 4,305 metadata and 4,305 policy calls including warmups.
All 88 captured plans used indexed relation access and recorded zero shared
block reads. At 256 adjacent versions the tuple plan probed the existing
unique reference index 256 times, with 1,024 shared block hits. Both pinned
candidates performed 256 index-only probes plus 256 evaluator primary-key
lookups, with 1,537 hits. These are internal PostgreSQL operations inside
one metadata statement. The mapping projection including indexes occupied
26.0 MiB and the direct projection 25.5 MiB. These are separate experimental
tables and do not estimate the incremental size of a production migration.

## Interpretation

The reference-first mapping index handled bare, pinned and mixed requests
without extra round trips. Its median cost over the current lookup was about
0.05 ms at four selectors and 0.55 ms at 256 for the reader. The direct
projection cannot express a renamed installation or multiple pins under
the same reference. A mapping must be admitted against authenticated release
evidence and local permissions before it can serve as a trusted lookup.
A pin by itself grants no access.

These are warm database read measurements on one machine. They exclude
cold caches, concurrent writers, signature checks, full run creation and
worker execution. Test long keys, heavily filtered aliases and actual
authorization policies separately before extrapolating. Existing run
creation statement budgets are unchanged.

## Reproduction

From the repository root, use the [signed fixture procedure](evaluator-identity.md#reproduction)
to obtain a successful qualification directory containing `inputs.json` and
`cleanup.ok`. Set `QUALIFIED` to that directory. Use the baseline revision's
lookup functions and migrations with the benchmark scripts. The runner reads
the baseline SQL directly from the Rust source. Linux requires Python 3,
libpq, psql, Docker with the cached postgres:16-alpine image and a local CLI.

```bash
bash scripts/testing/evaluator-resolution.sh target/debug/vigilo "$QUALIFIED" 100
```

The runner prints a directory under `target/perf/runs`. Require exit zero and
`cleanup.ok`. Inspect `report`, `plans.json`, both role call logs, the image
ID and `samples.json`. Each sample contains role, shape, count, method,
metadata microseconds and policy microseconds. The script only starts a
disposable loopback PostgreSQL instance. No external registry is contacted.
