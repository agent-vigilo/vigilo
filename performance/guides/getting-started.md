# Run your first benchmark

[Performance](../README.md)

## 1. Validate The Harness

Validate the harness, package boundary, profiles, scheduler, and process cleanup:

```bash
cargo perf check
```

## 2. Create A Test Subject

`cargo perf build` does not run a performance test. It compiles one Vigilo
revision outside the measured interval and saves everything needed to test that
exact revision together:

```bash
cargo perf build --output target/perf/builds/current
```

Here, `current` is only a local name for the snapshot. The command creates:

| Path | Purpose |
| --- | --- |
| `target/perf/builds/current/release/vigilo` | Release executable that is measured; it ends in `.exe` on Windows. |
| `target/perf/builds/current/build-manifest.json` | Binary digest, source revision, toolchain, dependencies, capabilities, and setup-asset digests. |
| `target/perf/builds/current/setup-assets/` | Frozen migrations, evaluator contract, evaluator source, and evaluator Wasm used by service workloads. |

The default `--source .` means the current checkout. For A/B testing,
`--source` can instead name a separate baseline worktree. `--output` must be a
unique directory below this workspace's `target/perf/builds`; it is not the
test-results directory. Use `--force` only when deliberately replacing a local
snapshot.

A clean production release can take several minutes because Vigilo enables LTO
and one codegen unit. Build once per revision and reuse the snapshot. `run` and
`compare` verify its manifest and never invoke Cargo inside a measured campaign.

## 3. Run The First Test

On Linux and macOS, run:

```bash
cargo perf run \
  --profile developer-v1 \
  --workload startup.cli-help.v1 \
  --bin target/perf/builds/current/release/vigilo \
  --build-manifest target/perf/builds/current/build-manifest.json \
  --output target/perf/runs/first-startup
```

On Windows, use the same command with
`target/perf/builds/current/release/vigilo.exe`. The `--bin` and
`--build-manifest` paths must come from the same snapshot directory.

This startup test is service-free. A pass means the executable identity,
capability, process, output, and exact help oracle all passed. Its timing is
informative rather than a performance-regression verdict.

## 4. Compare Two Revisions

Compare two immutable snapshots on the same host:

```bash
cargo perf compare \
  --profile developer-v1 \
  --workload startup.cli-help.v1 \
  --baseline-bin <baseline-vigilo-binary> \
  --baseline-build-manifest <baseline-build-manifest.json> \
  --candidate-bin <candidate-vigilo-binary> \
  --candidate-build-manifest <candidate-build-manifest.json>
```

Each comparison uses two counterbalanced blocks: one `ABBA` and one `BAAB`, for
eight measured executions. Readiness and the one-per-binary startup
preconditioning runs are recorded separately and excluded from measurements.
The schedule seed and logical block index make position order reproducible.

Select any workload present in the chosen profile. Docker is provisioned
lazily, so startup-only campaigns do not start services.

## Recommended First Run

Start with a correctness smoke rather than the full reference or soak profile:

1. Run `cargo perf check`. Resolve missing tools or invalid contracts before
   measuring anything.
2. Build one immutable snapshot as shown above. Reuse that snapshot for every
   command in this first run.
3. Run `developer-v1` with `startup.cli-help.v1`. This proves manifest,
   subprocess, output-bound, and reporting behavior without Docker.
4. With Docker Engine and Compose available, run the small production-path
   profile:

   ```bash
   cargo perf run --profile pr-v1 \
     --bin <vigilo-binary> \
     --build-manifest target/perf/builds/current/build-manifest.json \
     --output target/perf/runs/first-production-path
   ```

5. Read `summary.md` and inspect any failed workload's raw sample and exact
   oracle before looking at timing. Regenerate the view with:

   ```bash
   cargo perf report --run-dir target/perf/runs/first-production-path
   ```

An exit `0` from `pr-v1` establishes that the selected release commands and
service paths completed exact work under the harness. Its timing is
informative; it does not establish that performance is unchanged. Do not begin
with `reference-v1`, capacity, recovery, or soak unless the small production-
path run is already reliable.

Fit the registered component models after a complete component reference run:

```bash
cargo perf model --run-dir target/perf/runs/<component-run>
```

The command writes `component-models.json` and rejects missing repetitions,
exact-count drift, negative coefficients, or residuals above the registered
tolerance. Render the post-timing database evidence separately:

```bash
cargo perf diagnose --run-dir target/perf/runs/<component-run>
```

`diagnostics.md` is investigative output and never changes a correctness,
comparison, budget, or model verdict.
