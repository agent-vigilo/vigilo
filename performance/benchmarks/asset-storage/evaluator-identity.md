# Signed evaluator publication and execution

[Asset storage benchmarks](README.md)

## Workload

Four Linux CLI processes start together. A repeated wave uses version 0.2.0
four times. A distinct wave uses versions 0.2.0 through 0.2.3 of the same
sentiment evaluator. Each archive contains real Wasm. The four archives span
66,564–66,568 bytes. All use one disposable ML-DSA-87 signing key. The target
is a second PostgreSQL registry on the same local Ceph gateway.

- Publish races four clients in a fresh registry. Retry submits identical
  signed packages after success. Import uses the same publication command and
  signed files in the second registry, followed by an exact retry there.
  Each shape uses a fresh pair of databases initialized outside the measured
  waves and dropped afterward. Runtime uses a separate stable installation.
  Storage and OS caches can be warm.
  The historical phase names `import` and `warm` refer to second-registry
  publication and its retry.
- Offline import measures a separate command. Before timing, export one
  pinned version per directory, verify each inventory receipt and compare
  each signed archive byte for byte. Four clients then import with the
  expected digest into one fresh destination with trust already configured.
  Require one install and three reuses for repeated input, four installs
  for distinct input and four reuses on retry. Discovery, file transport
  to the client and key registration are outside these measurements.
- Plan creates four runs with unique IDs against a reused eight-case dataset.
  Timed profiles use four bare `<namespace>/<name>:<version>` references.
  They measure resolution and persistence of the resulting publication IDs.
  Explicitly pinned creation requires a separate timing comparison.
  Plan retry repeats each request with the same ID and inputs. The first
  staging of each Wasm digest happens in preflight.
- Execute runs four one-shot workers after coordinator dispatch. Each wave
  requires 32 local HTTP responses and 128 successful Wasm results. Worker
  startup, loading, scoring and persistence are included. Dispatch and run
  finalization are outside the timer.

Before sampling, both shapes must pass and a mismatched signature must fail.
The harness verifies stored signatures with OpenSSL, signed references,
archive and Wasm hashes, stable release IDs on replay
and independent UUIDs across registries. Outside the timer it derives
[publication IDs](../../../vigilo/fixtures/examples/evaluator-publication-id/README.md)
from the typed manifests in the frozen archives. Each must match local CLI
verification, the stored release and the owner version binding. The owner binding must point to the
only release for that ID in its registry. Verified publication and import
retries must make zero object requests. Each ready plan
must match its registry IDs and hashes before and after replay. Each completed
execution must have exactly one positive, passing result with score 1 for
every expected binding, evaluator ID, version and reference. The same checks
apply to every measured wave. On the current build, compare publication IDs
in plans, execution manifests and results with the independent archive IDs.
Before timing, `evaluator <selector> show` must accept a valid pin and reject
an unknown ID and a mismatched version even when the bare reference resolves.
These probes cover lookup. Separate [distributed selector tests](../../../vigilo/tests/multi_database_e2e/selectors.rs)
exercise validation and creation. Any measured failure invalidates the campaign.

## Reproduction

Use Linux with local Docker Compose, cached E2E images, the development
Ceph image, PostgreSQL client tools, Python 3.11+ with pidfd support, OpenSSL with
ML-DSA-87, b3sum and a cached Rust toolchain with wasm32-wasip2. From the root
run the following once to freeze the inputs. Retain the printed directory.
The temporary private key is deleted on exit.

```bash
cargo build --offline --locked --release -p vigilo --bin vigilo
bash scripts/testing/evaluator-identity-fixture.sh target/release/vigilo
```

Reuse that exact directory for both builds. Set FIXTURE to its path and
VIGILO_TEST_CEPH_IMAGE to the cached local image ID.

For a correctness-only pass, run the following command. It runs both preflight
shapes and authorizes all 52 fixture aliases in each disposable registry.
It rejects duplicate content under another grant after revocation, verifies
that a fresh version still succeeds under that grant, then contains the
key in the source registry. The same fresh reference must fail there and
succeed in the target. Exact historical replay must preserve the original
releases. Require a successful exit and `cleanup.ok` in the printed directory.
This mode writes no timing samples.

```bash
VIGILO_TEST_CEPH_IMAGE="$VIGILO_TEST_CEPH_IMAGE" \
  bash scripts/testing/evaluator-identity.sh target/release/vigilo "$FIXTURE" 0 qualify
```

For measurements, set RUN and MEMORY_RUN to the two directories
printed by the runner, in order. The report requires successful teardown of the unique
Compose project, including its containers, volumes and networks.

```bash
VIGILO_TEST_CEPH_IMAGE="$VIGILO_TEST_CEPH_IMAGE" \
  bash scripts/testing/evaluator-identity.sh target/release/vigilo "$FIXTURE" 25
VIGILO_TEST_CEPH_IMAGE="$VIGILO_TEST_CEPH_IMAGE" \
  bash scripts/testing/evaluator-identity.sh target/release/vigilo "$FIXTURE" 4 memory
python3 scripts/testing/evaluator_identity_report.py "$RUN"
python3 scripts/testing/evaluator_identity_report.py "$MEMORY_RUN"
```

For offline import, run both passes separately and use the same report
command on each printed directory.

```bash
VIGILO_TEST_CEPH_IMAGE="$VIGILO_TEST_CEPH_IMAGE" \
  bash scripts/testing/evaluator-identity.sh target/release/vigilo "$FIXTURE" 25 offline
VIGILO_TEST_CEPH_IMAGE="$VIGILO_TEST_CEPH_IMAGE" \
  bash scripts/testing/evaluator-identity.sh target/release/vigilo "$FIXTURE" 4 offline-memory
```

Retain inputs.json, images, cases.json, profiles when present, preflight.jsonl, samples.jsonl and
cleanup.ok under target/perf/runs. Compare the fixture manifest and service
image IDs before comparing builds. Loopback ports and local UUIDs vary.

### Evidence checks

The reporter requires a matching cleanup marker, an explicit measurement
mode and 1–25 measured blocks. Use `timing`, `memory`, `offline` or
`offline-memory`. Qualification produces no measured report. The reporter
accepts the standalone `fresh-registries` workload and the matched
`fresh-template-clones` workload described below.

Each phase and shape must occur exactly once in preflight block zero and
once in each measured block. Preflight never contributes to statistics.
The reporter checks four positive client durations bounded by wave time,
RSS appropriate to the mode, SQL counters without statement eviction,
object requests against response counts, zero publication and import retry
traffic, and zero worker queries matching the release and key filter.
Only preflight planning can record staged Wasm writes. The current runner
checks the exact cold staging counts during execution. The report checks
recorded counters and inventory. Signature verification, attribution and
live teardown checks run during the campaign.

Counters are unsigned 64-bit integers. File limits are 256 bytes for
`cleanup.ok`, 64 KiB for `inputs.json` and 8 KiB per JSON Lines record
including its newline. Invalid evidence fails before any summary is emitted.
Run the service-free regression tests from the repository root.

```bash
python3 -m unittest discover -s scripts/testing -p 'test_evaluator_identity_report.py'
```

## Local baseline

The historical measurements below used fresh namespaces on the same
registries. The current workload creates fresh registries for each shape
because identical content cannot be published under multiple namespaces.
Compare timings only within the same workload. The two original runs
lack separate preflight records and workload metadata. Their summaries
reproduce with the archived reporter. The current reporter requires both
records and metadata.

Linux on an Intel Core i9-11900H with 62.5 GiB RAM. Release binary built
offline at `6d7013f`. Two Tokio worker threads per process. Cached PostgreSQL,
RabbitMQ and Ceph images, with a loopback forwarding server for object counts.
All 25 measured pairs passed. Order alternated after one excluded pair.
Each row represents 100 CLI invocations. Throughput divides invocations by
the sum of four-client wave durations. Latency includes process startup and
uses nearest ranks. With 100 observations p99 is the second slowest invocation.
These timings describe one laptop.

SQL counts are pg_stat_statements calls per wave excluding instrumentation.
Object requests and combined request and response body bytes are per wave,
excluding agent traffic and headers. Counts include conditional requests.
Variable counts show the mean and range. Peak RSS is the largest single CLI
process in a separate four-pair run with the same fixtures and services.
Linux wait4 inherited a 72,740 KiB high-water mark from the timing runner
reading the binary. Those readings were discarded. The memory run hashes
the binary in a subprocess and forks each CLI from a small single-threaded
interpreter. It requires more than 12 MiB of peak RSS and excludes all
timings from that pass.

| Operation | Versions | CLI/s | p50 ms | p95 ms | p99 ms | MiB | SQL | Requests | Bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| publish | repeated | 12.05 | 311.33 | 387.86 | 485.17 | 57.32 | 33 | 42 | 1885295 |
| publish | distinct | 11.98 | 323.23 | 381.05 | 384.45 | 56.1 | 36 | 48 | 1889786 |
| retry | repeated | 25.98 | 140.88 | 169.61 | 235.4 | 53.71 | 8 | 0 | 0 |
| retry | distinct | 25.79 | 143.24 | 180.8 | 186.59 | 53.98 | 8 | 0 | 0 |
| import | repeated | 11.87 | 323.44 | 377.61 | 408.49 | 56.39 | 33 | 42 | 1885295 |
| import | distinct | 11.89 | 327.98 | 362.88 | 415.87 | 56.83 | 36 | 48 | 1889786 |
| warm | repeated | 25.5 | 143.38 | 180.12 | 202.8 | 53.28 | 8 | 0 | 0 |
| warm | distinct | 26.05 | 142.86 | 164.38 | 194.27 | 54.79 | 8 | 0 | 0 |
| plan | repeated | 7.03 | 549.2 | 628.8 | 635.25 | 24.97 | 784 | 88 | 156620 |
| plan | distinct | 7.0 | 559.43 | 613.38 | 635.47 | 25.37 | 784 | 88 | 197804 |
| plan-retry | repeated | 73.34 | 48.44 | 80.24 | 87.75 | 23.46 | 68 | 12 | 33376 |
| plan-retry | distinct | 79.82 | 48.18 | 55.63 | 64.5 | 23.68 | 68 | 12 | 47104 |
| execute | repeated | 2.35 | 1584.12 | 2056.98 | 2533.71 | 61.95 | 392.36 (392–397) | 40 | 744560 |
| execute | distinct | 2.01 | 1905.49 | 2269.6 | 2463.06 | 79.82 | 392.4 (392–395) | 52 | 2728588 |

### Interpretation

- Fresh concurrent publication used 20 PUTs in both shapes. Four submissions
  of the same release converged to one identity but still transferred nearly
  as many bytes as four distinct releases. All successful publication and
  import retries used eight SQL calls and zero object requests per wave.
- Plan SQL and request counts stayed flat. Workers made 36 versus 48 GETs
  plus four PUTs. The extra 12 reads are consistent with three more artifacts
  per worker. No worker SQL matched the release or publisher key filters.
  The benchmark does not count cryptographic operations or vary case count.
- Execution throughput was about 14% lower with distinct versions. Those
  versions also have distinct Wasm bytes. This comparison cannot isolate the
  cost of an identity lookup. Preserve these two workloads separately.

### Cold staging finding

In preflight, concurrent first-time plans sharing a digest returned
`staged evaluator ownership changed` in both shapes. Replaying the identical
run IDs and inputs recovered ready plans and all expected results. This also
occurred in pilot runs. The baseline allowed one such replay during
preflight and timed only already staged artifacts. The [single-writer
check](#single-writer-staging) requires first-attempt success.

### BLAKE3-256 records

| Input or output | Digest |
| --- | --- |
| Release executable | `90abc83f8ee341124d1770912d1f3102959071a8bf1817906686301ae00e43ea` |
| Frozen BLAKE3SUMS | `aa3ef7355368b2460a44a96dff9006d8398d83f2adaf097a97f64b7d87e78d1c` |
| Service image list | `715df9c1d324bb686c2b168612a38c682f74f2a04dda0063b3709f95bce8f5a8` |
| Timing samples | `4682d49da259378bc1fef2f065d733334dde1bddbc2adc9bf84c87c5f9a5c725` |
| Memory samples | `fe7c08dbd0ee774d426b01e7ab91dc50283a8d0ae7bb7cc61ecff07bb0439897` |

## Single-writer staging

The local release build reserves a cold Wasm generation for one run at a
time. All four creators must finish on their first attempt. The benchmark
checks the number of Wasm PUTs before admitting timing samples. It rejects
any further Wasm uploads during measured planning and replay.

| Four concurrent creators | Shared version | Four versions, one already staged |
| --- | ---: | ---: |
| New digests | 1 | 3 |
| Wasm PUTs | 1 | 3 |
| Ready plans without retry | 4 | 4 |
| Cumulative stored Wasm versions | 1 | 4 |

The timing pass used normal scheduling. A separate local diagnostic in the
memory pass held the first Wasm PUT at the loopback proxy until PostgreSQL
had seen all four reservations. It compared the object version listing
against every ready generation in the database before execution. The old
binary failed the shared-version check with an ownership conflict. The new
binary produced one matching version per digest. Forcing overlap changes
the waiting time, so the diagnostic contributes no latency samples.

The original cold-start counts describe retries after partial success.
There is no comparable successful cold latency baseline. With staged inputs,
both builds used 784 SQL calls and 88 object requests per four new plans.
Replay used 68 SQL calls and 12 requests. These figures include other run
preparation work. Waiting on a cold writer adds bounded metadata checks
that depend on how long that writer takes.

For the matched timing pass, 25 alternating pairs produced 6,400 verified
results. The same four signed packages, service images, cases and profiles
were used, allowing for the loopback port. Timing and peak memory follow
the definitions above. The builds ran in separate sessions. Warm planning
throughput changed from 7.03 to 7.08 and 7.00 to 7.10 runs/s for repeated
and distinct versions respectively. Corresponding p95 latency increased
from 628.80 to 650.26 ms and 613.38 to 643.78 ms. These measurements do
not establish a causal latency change.

| Operation | Versions | CLI/s | p50 ms | p95 ms | p99 ms | MiB | SQL | Requests | Bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| publish | repeated | 12.38 | 310.48 | 351.3 | 417.51 | 56.25 | 33 | 42 | 1885295 |
| publish | distinct | 11.84 | 319.74 | 394.8 | 521.68 | 55.76 | 36 | 48 | 1889786 |
| retry | repeated | 25.59 | 143.31 | 173.1 | 194.69 | 52.53 | 8 | 0 | 0 |
| retry | distinct | 25.62 | 140.88 | 188.12 | 220.11 | 52.72 | 8 | 0 | 0 |
| import | repeated | 12.3 | 312.81 | 367.87 | 395.52 | 56.44 | 33 | 42 | 1885295 |
| import | distinct | 11.57 | 327.16 | 428.37 | 442.78 | 57.14 | 36 | 48 | 1889786 |
| warm | repeated | 26.15 | 141.8 | 170.03 | 193.09 | 52.82 | 8 | 0 | 0 |
| warm | distinct | 26.22 | 142.16 | 163.25 | 169.34 | 53.36 | 8 | 0 | 0 |
| plan | repeated | 7.08 | 548.89 | 650.26 | 696.01 | 25.01 | 784 | 88 | 156620 |
| plan | distinct | 7.1 | 545.82 | 643.78 | 663.92 | 24.93 | 784 | 88 | 197804 |
| plan-retry | repeated | 76.27 | 48.04 | 70.22 | 80.42 | 23.27 | 68 | 12 | 33376 |
| plan-retry | distinct | 81.43 | 46.97 | 52.29 | 54.49 | 23.3 | 68 | 12 | 47104 |
| execute | repeated | 2.37 | 1615.69 | 2096.7 | 2241.71 | 60.32 | 392.08 (392–394) | 40 | 744560 |
| execute | distinct | 2.03 | 1933.1 | 2123.35 | 2193.89 | 78.02 | 392.12 (392–395) | 52 | 2728588 |

| BLAKE3-256 record | Digest |
| --- | --- |
| Release executable | `f386f0b5d934c559faac43425988100ef550f4156d6c6277b532f4c7f850bdc3` |
| Timing samples | `88e014008409e572fde4d4ddcf26c4f7e25555ca2460b44c2b86896079d30498` |
| Memory samples | `50517f59f5e539d80d5d4979863dc0cba513ed6cc28a39a431995c6502a4837a` |

## Local ownership qualification

A Linux debug build at `8c3e94b` passed the correctness-only run with the
baseline fixture manifest. Each registry had one independent owner for the
fixture key and 52 authorized aliases. Repeated submissions converged on
one local release per reference. The portable pins matched across registries
and the local release UUIDs differed. All 256 Wasm results matched the
expected evaluator, binding and score.

| Four-client retry wave | SQL calls | Object requests |
| --- | ---: | ---: |
| Repeated publication | 8 | 0 |
| Distinct publications | 8 | 0 |
| Repeated import | 8 | 0 |
| Distinct imports | 8 | 0 |

A fresh alias publication succeeded after revocation of the original grant.
After source containment, a new alias publication failed in the source and
succeeded in the target. Historical source replay preserved all four original
releases without storage traffic. Teardown verified that no project containers,
volumes or networks remained. These are preflight observations only.

## Unique publication ID qualification

The Linux x86_64 debug build passed both preflight shapes with the
`fresh-registries` workload and the frozen fixture manifest
`aa3ef7355368b2460a44a96dff9006d8398d83f2adaf097a97f64b7d87e78d1c`.
A revoked grant left the original ID reserved. Another authorized grant
could publish a new version. Containment blocked the next fresh version
only in the affected registry. The independent registry accepted it.
All 256 Wasm results matched and project teardown passed.

| Four-client wave | Repeated SQL calls | Distinct SQL calls |
| --- | ---: | ---: |
| Publish | 33 | 36 |
| Retry | 8 | 8 |
| Import | 15 | 36 |
| Import retry | 8 | 8 |

Both retry paths made zero object requests. Fresh counts depend on how many
clients begin writing before a winner is visible. A separate preflight with
sequential database setup observed 21 calls for repeated import. These
correctness runs establish neither a timing comparison nor a query budget.

## Matched local comparison

The Linux laptop ran the archived release binary from `6d7013f` and a release
build from `cba0b0a2`. Both used the original four signed archives, key,
dataset, profiles (except the loopback URL) and service image IDs. Rerun the
older binary on fresh databases for a direct comparison. The historical
namespace measurements above use a different workload.

Each binary had an isolated local Compose project. To reduce setup time,
a local driver cloned an empty migrated database per shape from a separate
template on each PostgreSQL server. The two servers had different registry
UUIDs. Each clone reused its own server's UUID and started with zero releases.
The standalone commands above run setup per database. The driver used the
original verification contract on the older binary and checked the new
identity fields on the current build. Runtime installations stayed warm.
The builds took turns without overlap, reversing build and shape order
after each block. One preflight block per build preceded 25 measured blocks.
Peak RSS came from four additional blocks per build.

Each row contains 100 invocations per build. Values run from baseline to
current. Positive wave changes mean longer elapsed time. Intervals are the
2.5th and 97.5th percentiles of 10,000 paired bootstrap resamples of whole
blocks (seed 63079), using the ratio of mean wave durations. The last column
is a sensitivity check on blocks 15–25, where both builds averaged below
50% host CPU busy time in five-second samples. A brief CPU sampling gap
during the earlier busy period affected no benchmark records. All 25 pairs
remain in the primary comparison.

| Operation | Versions | CLI/s | p50 ms | p95 ms | p99 ms | Wave change | 95% interval | Lower load |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| publish | repeated | 6.41 → 6.81 | 526.18 → 509.58 | 1228.99 → 1137.76 | 1363.33 → 1222.44 | -5.95% | -19.64% to +8.74% | -6.83% |
| publish | distinct | 6.48 → 5.88 | 480.34 → 477.49 | 1210.89 → 1382.3 | 1661.21 → 1597.96 | +10.36% | -10.11% to +36.43% | -20.52% |
| retry | repeated | 17.5 → 17.24 | 152.14 → 156.78 | 582.96 → 587.16 | 736.68 → 613.73 | +1.5% | -17.21% to +19.05% | -1.53% |
| retry | distinct | 17.67 → 17.11 | 160.71 → 162.98 | 545.29 → 685.58 | 745.28 → 759.96 | +3.24% | -22.73% to +36.15% | -1.36% |
| second publish | repeated | 8.95 → 8.65 | 337.26 → 360.71 | 1043.17 → 1030.8 | 1232.9 → 1135.24 | +3.48% | -12.95% to +17.3% | +4.09% |
| second publish | distinct | 8.89 → 7.92 | 357.89 → 338.82 | 962.56 → 1223.13 | 1339.24 → 1816.53 | +12.22% | -13.99% to +41.6% | +1.23% |
| second retry | repeated | 18.48 → 17.9 | 150.2 → 157.62 | 495.93 → 512.7 | 580.38 → 565.82 | +3.21% | -13.54% to +17.94% | +4.36% |
| second retry | distinct | 18.57 → 17.48 | 150.61 → 153.78 | 481.63 → 645.63 | 824.61 → 751.99 | +6.22% | -24.46% to +46.74% | +0.91% |
| plan | repeated | 5.57 → 5.81 | 577.82 → 557.15 | 1344.4 → 1395.52 | 1729.73 → 1476.66 | -4.23% | -18.07% to +7.64% | -1.56% |
| plan | distinct | 6.03 → 5.2 | 562.27 → 564.26 | 1215.06 → 1526.04 | 1379.85 → 1618.76 | +15.98% | -1.53% to +39.29% | -0.14% |
| plan retry | repeated | 49.2 → 54.46 | 55.35 → 51.12 | 175.24 → 185.52 | 277.8 → 194.23 | -9.65% | -31.25% to +10.71% | -14.79% |
| plan retry | distinct | 53.57 → 48.79 | 50.35 → 53.33 | 197.33 → 203.29 | 276.23 → 215.52 | +9.79% | -18.7% to +54.51% | +8.28% |
| execute | repeated | 1.74 → 1.79 | 1785.54 → 1793.26 | 4440.23 → 4115.62 | 6136.83 → 4482.18 | -3.12% | -17.87% to +10.49% | +0.92% |
| execute | distinct | 1.45 → 1.41 | 2110.83 → 2253.06 | 6727.64 → 6354.63 | 7254.49 → 6809.93 | +2.57% | -11.27% to +15.94% | -3.75% |

Host load approached saturation in several early blocks. All 14 intervals
include both zero and the [5% calibration target](../../budgets/review-targets-v1.toml).
Distinct planning had the largest increase in mean duration. Its p50 moved
by 1.99 ms. The lower-load subset is exploratory. Build and shape order
changed together. Distinct second publication took 14.60% less time with
the baseline first and 46.52% more with the current build first. Repeat
on an idle host with independently balanced build and shape order before
attributing differences to the implementation.

No published timing gate or [creation statement budget](../../guides/results.md#creation-statement-budgets)
matches this four-client, eight-case workload. The four-creator reference
ceiling in the [workload registry](../../registry/workloads-v1.toml) covers
50,000 cases. This comparison establishes no pass or failure for those gates.

### Resource costs

Counts and body bytes cover one four-client wave. A single value means
both builds matched. Ranges follow means. Peak memory is per process.

| Operation | Versions | Peak MiB | SQL | Requests | Bytes |
| --- | --- | ---: | ---: | ---: | ---: |
| publish | repeated | 59.25 → 56.66 | 33 → 34 | 42 | 1885287 → 1886727 |
| publish | distinct | 58.29 → 57.27 | 36 → 40 | 48 | 1889778 → 1891218 |
| retry | repeated | 55.98 → 54.89 | 8 | 0 | 0 |
| retry | distinct | 55.86 → 54.16 | 8 | 0 | 0 |
| second publish | repeated | 58.55 → 57.02 | 33 → 34 | 42 | 1885287 → 1886727 |
| second publish | distinct | 58.51 → 56.25 | 36 → 40 | 48 | 1889778 → 1891218 |
| second retry | repeated | 55.04 → 54.25 | 8 | 0 | 0 |
| second retry | distinct | 55.21 → 54.14 | 8 | 0 | 0 |
| plan | repeated | 27.14 → 25.13 | 785.04 (784–792) → 784.72 (784–792) | 88 | 156620 → 158804 |
| plan | distinct | 26.88 → 25.18 | 784.4 (784–792) → 784.88 (784–790) | 88 | 197804 → 203120 |
| plan retry | repeated | 25.59 → 23.45 | 68 | 12 | 33376 → 34104 |
| plan retry | distinct | 25.61 → 23.61 | 68 | 12 | 47104 → 48876 |
| execute | repeated | 63.39 → 62.84 | 392.4 (391–397) → 392.24 (391–395) | 40 | 744560 → 745288 |
| execute | distinct | 83.41 → 77.78 | 392.4 (392–395) → 392.8 (392–398) | 52 | 2728588 → 2730360 |

The first measured block's statement trace attributes one extra SQL call
per installed version to the deferred `vigilo_check_release_reference`
trigger. It checks the evaluator UUID and reference together inside the
database. The client sends no additional query. Replays made eight SQL
calls and zero object requests in both registries. Setup queries for each
connection account for variation in the sampled planning and execution
traces.

The worker SQL counter matched zero statements containing
`evaluator_package_releases`, `evaluator_publisher_keys` or
`vigilo_lock_evaluator_publisher_key`. Its scope excludes HTTP policy reads.
The first measured block on both builds showed four batched
`evaluator_http_policies` queries per execution wave for either shape.
These measurements cannot rule out other registry access or quantify
signature checks.

Object request counts held steady. Publication transferred 1,440 additional
body bytes per wave. Frozen bindings and publication IDs add 182 bytes per
repeated plan and 443 per distinct plan. The four plans cross the object
boundary three times during creation and once during retry or execution.
The additional traffic during execution was 728 and 1,772 bytes per wave.

The baseline encountered a cold staging ownership conflict in preflight
and replayed the same run IDs. The current build staged one Wasm object
in the repeated wave and three more in the distinct wave without a retry.
Neither build wrote staged Wasm during measurement. All 6,400 measured
results per build passed the corresponding attribution and score checks.

### Offline import

The older binary lacks this command. These are standalone measurements
with 25 timing blocks and four separate memory blocks on the current build.

| Operation | Versions | CLI/s | p50 ms | p95 ms | p99 ms | MiB | SQL | Requests | Bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| offline | repeated | 8.18 | 435.17 | 619.24 | 668.47 | 65.95 | 46 | 42 | 1886727 |
| offline | distinct | 8.15 | 459.52 | 571.12 | 648.54 | 65.83 | 52 | 48 | 1891218 |
| offline retry | repeated | 14.44 | 267.87 | 287.86 | 296.49 | 63.56 | 24 | 0 | 0 |
| offline retry | distinct | 14.12 | 271.06 | 298.58 | 320.79 | 64.68 | 24 | 0 | 0 |

Each offline retry verified the receipt and preserved the installed release.
Every measured campaign passed database cleanup and removal checks for
project containers, networks and volumes. The original timing supervisor exited while the
two runners continued. Both completed all blocks and database checks.
A replacement supervisor verified the sample counts, removed both projects
and checked their resource labels before generating reports.

The current release executable had BLAKE3-256 digest
`35b9c1b7c414921432053891e8ebf5c72eaf55e5f52542d5912b3af4da546f68`.
The sample digests below identify the locally archived JSON Lines files.

| Pass | Build | BLAKE3-256 |
| --- | --- | --- |
| timing | baseline | `1f6e6464147f97d77ddf1ac73b2115694eed75fcc7f61528b8c41ec59f3ca248` |
| timing | current | `98c2846125a84a04f99bf9c8c28c90ae3eb61dc670691282236c03e98a471afc` |
| memory | baseline | `e97d148f1597df86def418f38dd34377a0d7c8f3279f9cdca7ccca66e218470c` |
| memory | current | `cf18231539d1e078dcca9e669e8f282d5aa8164318babe3d982fc90736056180` |
| offline | current | `6ce9713d5fd17cd76a9f9267b27cbef1f300c585f8d029feba13afe14b069d41` |
| offline-memory | current | `2caac170fd2cc6936670592d31352b919844fa6c81595d6292155faf69a7964f` |
