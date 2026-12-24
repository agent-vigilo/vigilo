# Read benchmark results

[Performance](../README.md)

## Run artifacts

Run output is written only below `target/perf/runs`. Each directory contains:

- `campaign.json` and `environment.json` for execution identity and host provenance
- `provenance/` with the validated registry, exact resolved profile, optional
  budget policy, and build-manifest metadata frozen before measurement
- `readiness.jsonl`, `samples.jsonl`, and `blocks.jsonl` for raw evidence
- `comparisons.jsonl` and per-workload comparison JSON for A/B results
- `report.json` as the report contract
- `summary.md` as the concise human-readable result
- `component-models.json` after `cargo perf model`
- `diagnostics.md` after `cargo perf diagnose`
- `projections.json` and `projection.md` after `cargo perf project`
- `reliability/*.json` and `reliability.md` for soak or recovery evidence
- `rabbitmq-tls.json` for fresh handshake samples with `--rabbitmq-tls`

Use `cargo perf report --run-dir <run-directory>` to regenerate the terminal and
Markdown views from `report.json` and, when present, `projections.json` and
reliability evidence.

Exit `0` means all required correctness checks passed. Exit `1` means a
candidate crash, timeout, output overflow, or exact-oracle failure. Exit `2`
means the campaign was invalid, unsupported, inconclusive, or incomplete.
Timing remains informative in profiles without a reviewed budget; reviewed
numerical regression budgets apply only through a published gating profile. An
initial over-budget confidence interval exits `2`; repeat it with
`--confirmation-of <prior-run-directory>`. The confirmation must match the
frozen registry, resolved profile, budget policy, build digests, and canonical
environment and uses an independent schedule seed. A second over-budget
interval exits `1`.

## Creation Statement Budgets

Run creation measurements with `creation-query-v1`, `creation-query-matrix-v1`
or `creation-assets-v1`. Check each campaign's frozen statement budgets.

```bash
cargo perf check-queries --run-dir target/perf/runs/<campaign>
```

The checker reads the campaign's frozen registry `statement_budgets` and requires
every selected tuple and repetition to have passed its correctness oracle. Every
sample must fit its absolute ceiling. Exit `0` means the statement budgets pass,
`1` means at least one budget fails, and `2` means evidence is invalid or incomplete.
The separate report records source digests and the exact budget registry without
modifying the campaign. A normal `cargo perf run` pass establishes correctness;
it does not establish statement-budget acceptance.

For `creation-assets-v1`, every asset sample must also fit a limit on
additional statements over its text control. Match the same case count,
payload size, creation mode, block and pair. The execution position can
differ because the schedule balances each tuple independently.

* Fresh publication allows `8 + 11 × expected batches` extra statements.
  The eight cover five for the catalog pin and three of headroom.
* Exact reuse allows zero extra statements. Fewer statements pass.
* Both modes require the exact published batch count in the frozen
  registry. On reuse this counts the original publication. A larger
  observed inventory cannot increase the allowance.

The report shows the maximum excess over matched text and the range of
observed batch counts. Missing controls or incomplete inventory counters
invalidate the check. See the [isolated measurements](../benchmarks/asset-storage/scale.md#isolated-creation-with-assets).

The 50,000-case / 1 KiB-padding ceilings are 600 statements for fresh creation
and 300 for reused-source or finalized-reference creation. These are acceptance
targets, not measured capacity promises. They count transaction commands and
both database planes, and exclude execution/settlement and blob requests. Other
tuples have explicit ceilings in the registry. None of these counts estimates
fleet concurrency by itself. `--retrospective` explicitly applies current registry
budgets to historical total-only samples; that report cannot establish separate
control/execution attribution.

`sample.external.sql_databases` contains complete syntactic statement categories
per distinct database: `read`, `dml`, `mixed` (`WITH`), `transaction`, and `other`.
Unknown syntax stays in `other`; CTEs may mutate data and stay in `mixed`.
SELECT functions may also write, so these categories do not replace physical
`table_writes`. Category totals reconcile exactly with `sql_calls` and are
independent of the truncated top-query diagnostics. Database roles are `control`,
`execution`, or `shared`; shared placement counts cannot be assigned to one plane.
Repeated database URLs are counted once. Database names, not connection URLs,
appear in these observations.

The collector requires top-level statement and utility-command tracking. Counter
resets or statement-entry eviction invalidate the measurement. Its historical
SQL-call filter and one post-process WAL-position read remain unchanged; setup
validation runs before reset and exact idle-counter tests guard collector overhead.

The matrix keeps default 100-case files and execution chunks. It tests both sides
of a file boundary, 32/64-file checkpoint group sizes, and a 256-chunk plan-page
boundary; it also exercises one/eight gates, a control-only database with two
execution placements, and four simultaneous creators of distinct runs from one
finalized dataset. Tuple suffixes record gates, execution placements and creator
count; zero placements denotes the combined default database. Each creator must
produce a distinct run with exact stored cases, scheduling coverage and frozen
gate denominators. The concurrent tuple counts all four creations together.
Its wall time covers the group and CPU is summed; peak RSS is the largest child
peak, not total concurrent resident memory. Setup and independent verification
remain outside measurement, and every child is bounded and reaped.
