# Vigilo performance

Run this from the repository root to check the harness without starting services.

```bash
cargo perf check
```

To measure Vigilo, [build a snapshot and run your first benchmark](guides/getting-started.md).
The `cargo perf` alias is local to this workspace. Raw runs stay under
`target/perf/runs`.

## Storage decisions and benchmarks

| Design choice | Why we chose it | Measurements and reproduction |
| --- | --- | --- |
| Ordered copy-on-write pages per case file | [Case storage](decisions/case-storage.md) | [Layouts, execution and browsing](benchmarks/case-storage/README.md) |
| Immutable response objects with small responses packed together | [Response storage](decisions/response-storage.md) | [Writes, range reads and replay](benchmarks/response-storage/README.md) |

The [asset storage benchmarks](benchmarks/asset-storage/README.md) cover client preparation,
catalogs, packing, publication history, recovery and worker retrieval.

## Guides

- [Choose a workload and configure a profile](guides/harness.md)
- [Read run artifacts and statement budgets](guides/results.md)
- [Calibrate baselines, verify regressions and project capacity](guides/analysis.md)
- [Run reliability tests and manage service isolation](guides/operations.md)
- [Check the file formats](schemas/README.md)
