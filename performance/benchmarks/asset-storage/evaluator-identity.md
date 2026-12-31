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

## Balanced local timing comparison

Two separate comparisons used the same archived Linux executables,
signed packages, service images, empty database templates and dataset
as the matched comparison. All 1,344 measured waves passed the campaign
checks, including 24,576 successful evaluator results. The reporter
reproduced all eight summaries. Database and project cleanup checks passed.
An initial attempt to require 15 quiet seconds with the services already
running timed out before preflight. Both projects were removed. No samples
from that attempt entered either comparison.

The build comparison used bare references on `6d7013f` and `cba0b0a2`.
The selector comparison used bare references and explicit
publication IDs on `cba0b0a2`. Each side had an isolated Compose project.
The four runs alternated comparisons, starting with the build comparison.
Each run started fresh, verified both shapes in preflight and excluded
preflight from timing.

For each run, start with the four combinations of which side goes first
and which shape goes first. Enumerate the control before the variant and
repeated before distinct within each side. Use a Python `random.Random`
instance seeded with 50170 through 50173 in run order. Shuffle a fresh
copy of the four combinations three times in succession to schedule
12 pairs. Both sides use the same shape order within a pair. Each complete
comparison therefore has 24 pairs, six per combination and 96 client
observations per row on each side.

Before starting services, require 15 consecutive one-second samples below
20% host CPU busy time. Require three such samples immediately before
each pair. Keep services running between pairs. Container health checks
can cause brief spikes even when no clients are active. Busy time is
one minus the idle fraction of the first eight aggregate Linux
`/proc/stat` counters. The laptop remained available for other work.
The checks establish low load at entry. Other activity could still affect
measurements. The active column summarizes block averages, including
benchmark activity.

| Comparison | Pre-start mean | Before pairs mean / max | Active block mean / max |
| --- | ---: | ---: | ---: |
| Build | 10.6% | 10.5% / 19.9% | 39.7% / 51.3% |
| Selector | 6.2% | 7.1% / 18.1% | 36.0% / 50.1% |

Positive changes mean longer four-client wave times. Intervals use
10,000 paired bootstrap resamples of the ratio of mean durations,
resampling six whole pairs with replacement within each order combination
(seed 63079, 2.5th and 97.5th percentiles). The last column shows the
two 12-pair estimates separately. Intervals describe individual rows,
with no adjustment for multiple comparisons. The published workload
gates do not apply to these comparisons.

### Bare references across builds

The baseline appears first and the current build second.

| Operation | Versions | CLI/s | p50 ms | p95 ms | p99 ms | Wave change | 95% interval | First / second run |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| publish | repeated | 8.99 → 8.14 | 401.48 → 480.54 | 661.81 → 634.85 | 694.1 → 689.79 | +10.54% | -1.32% to +22.84% | +11.11% / +9.86% |
| publish | distinct | 9.71 → 9.6 | 399.34 → 409.14 | 611.89 → 491.01 | 626.61 → 519.8 | +1.19% | -7.73% to +10.53% | -1.03% / +3.67% |
| retry | repeated | 27.1 → 26.31 | 135.84 → 143.72 | 176.82 → 174.98 | 251.29 → 182.81 | +3.01% | -3.26% to +8.69% | +1.06% / +5.31% |
| retry | distinct | 27.39 → 26.85 | 138.03 → 141.15 | 168.2 → 164.72 | 183.13 → 189.47 | +2.01% | -1.68% to +5.82% | -0.06% / +4.36% |
| second publish | repeated | 13.34 → 12.82 | 292.06 → 295.32 | 324.21 → 369.67 | 471.45 → 415.28 | +4.04% | -2.28% to +9.79% | -0.14% / +8.80% |
| second publish | distinct | 12.23 → 12.52 | 313.85 → 315.16 | 383.68 → 361.84 | 462.99 → 443.97 | -2.33% | -6.75% to +2.33% | -6.39% / +2.17% |
| second retry | repeated | 27.25 → 26.37 | 139.1 → 140.33 | 163.4 → 178.2 | 185.4 → 192.16 | +3.36% | -1.46% to +8.74% | +7.19% / -0.86% |
| second retry | distinct | 27.76 → 27.37 | 138.03 → 140.03 | 158.35 → 166.21 | 179.81 → 179.03 | +1.44% | -2.08% to +5.05% | +0.52% / +2.46% |
| plan | repeated | 7.53 → 7.13 | 523.66 → 538.91 | 600.2 → 691.92 | 615.64 → 731.94 | +5.56% | +1.80% to +9.53% | +6.77% / +4.28% |
| plan | distinct | 7.37 → 7.42 | 535.32 → 537.27 | 594.79 → 594.49 | 622.7 → 601.12 | -0.76% | -2.98% to +1.37% | -0.57% / -0.96% |
| plan retry | repeated | 82.51 → 81.06 | 46.11 → 47.24 | 60.58 → 64.4 | 86.98 → 73.42 | +1.79% | -5.69% to +9.38% | +1.74% / +1.84% |
| plan retry | distinct | 82.42 → 82.48 | 47.08 → 46.73 | 58.93 → 56.04 | 63.08 → 65.27 | -0.07% | -4.89% to +4.84% | -4.66% / +5.42% |
| execute | repeated | 2.58 → 2.52 | 1559.25 → 1587.95 | 1725.78 → 1875.49 | 1939.94 → 1918.91 | +2.29% | -1.63% to +6.20% | +3.08% / +1.40% |
| execute | distinct | 2.06 → 2.09 | 1883.08 → 1893.23 | 2248.27 → 2278.14 | 2320.59 → 2400.3 | -1.64% | -5.91% to +2.75% | +0.10% / -3.56% |

The earlier 15.98% increase for distinct planning did not recur. Repeated
planning took 531.38 ms on the baseline and 560.94 ms on the current build
per wave on average. It was slower in 18 of 24 pairs and in the aggregate
for all six groups of four independently balanced pairs. The 5.56% increase
deserves a focused check. The interval includes the 5% calibration target.
Both builds issued 784 SQL calls and 88 object requests per repeated
planning wave. Counts alone cannot establish where the additional time went.

Repeated publication also took longer on average, with an interval spanning
zero. The first measured statement traces still show one deferred reference
check per new release. The older build encountered cold staging conflicts
in both shapes during both preflights. The current build staged each
digest once in every preflight. No measured wave staged Wasm.

### Explicit publication IDs on the same build

Bare references appear first and pinned references second. Append
`@v1:<64 lowercase hexadecimal digits>` to each of the four references
using the independently verified ID for that version. The repeated
profile uses the same pin four times. The distinct profile uses four
different pins. The runner checks the original signed references and
publication IDs in the resulting dependencies, execution manifests
and persisted scores. The signed publication commands run before
planning and receive no selector. They provide a control for timing variability.

| Operation | Versions | CLI/s | p50 ms | p95 ms | p99 ms | Wave change | 95% interval | First / second run |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| plan | repeated | 7.75 → 7.83 | 491.06 → 491.38 | 588.56 → 563.63 | 608.64 → 583.52 | -1.06% | -2.57% to +0.54% | -0.90% / -1.23% |
| plan | distinct | 7.65 → 7.67 | 511.8 → 494.15 | 574.47 → 580.39 | 607.72 → 618.41 | -0.32% | -2.45% to +1.87% | +0.82% / -1.60% |
| plan retry | repeated | 89.8 → 87.34 | 40.75 → 41.16 | 54.02 → 59.13 | 57.99 → 62.55 | +2.82% | -1.63% to +7.34% | +7.33% / -2.56% |
| plan retry | distinct | 89.29 → 86.03 | 41.87 → 44.98 | 50.73 → 61.97 | 72.76 → 83.44 | +3.79% | -5.65% to +13.26% | +9.65% / -2.70% |
| execute | repeated | 2.7 → 2.71 | 1360.86 → 1376.86 | 1996.37 → 1727.03 | 2254.11 → 1762.76 | -0.56% | -5.15% to +3.34% | -2.99% / +2.47% |
| execute | distinct | 2.22 → 2.25 | 1680.81 → 1629.38 | 2150.29 → 2170.32 | 2585.84 → 2322.48 | -1.35% | -5.37% to +2.90% | -3.30% / +1.02% |

All six selector intervals include zero. In both shapes, planning and
execution estimates are within 1.4% of the bare-reference measurements.
Replay estimates changed direction between runs. Each pin adds 68 bytes,
including the separator, so each four-binding profile adds 272 bytes.
Across four clients, object traffic grew by 3,264 body bytes during
planning and 1,088 during replay or execution. Object request counts
were unchanged. First-block traces showed four batched release lookups
during planning and four batched HTTP policy reads during execution
on each side of the selector comparison for each shape.

Identical fresh publication commands on the same binary took 9.58% less
time for repeated versions and 9.76% less for distinct versions on the
project assigned to pinned profiles. The corresponding intervals were
−18.19% to −0.49% and −18.76% to −0.31%. The selector cannot explain the
difference in these commands. Alternating the order balanced when each
project ran, but each side stayed on its own project for an entire run.
A follow-up can swap builds between projects and time planning separately
from publication to distinguish implementation costs from local service
variation. These results do not justify changing the identity checks.

### Resource checks

Counts are per four-client wave. Variable counts show the mean and range.
The timing runs exclude RSS probes.

| Comparison | Operation | Versions | SQL | Requests | Body bytes |
| --- | --- | --- | ---: | ---: | ---: |
| Build | publish | repeated | 33 → 34 | 42 | 1885287 → 1886727 |
| Build | publish | distinct | 36 → 40 | 48 | 1889778 → 1891218 |
| Build | retry | repeated | 8 | 0 | 0 |
| Build | retry | distinct | 8 | 0 | 0 |
| Build | plan | repeated | 784 | 88 | 156620 → 158804 |
| Build | plan | distinct | 784 | 88 | 197804 → 203120 |
| Build | plan retry | repeated | 68 | 12 | 33376 → 34104 |
| Build | plan retry | distinct | 68 | 12 | 47104 → 48876 |
| Build | execute | repeated | 392 | 40 | 744560 → 745288 |
| Build | execute | distinct | 392 | 52 | 2728588 → 2730360 |
| Selector | plan | repeated | 784 | 88 | 158804 → 162068 |
| Selector | plan | distinct | 784.08 (784–786) → 784.17 (784–786) | 88 | 203120 → 206384 |
| Selector | plan retry | repeated | 68 | 12 | 34104 → 35192 |
| Selector | plan retry | distinct | 68 | 12 | 48876 → 49964 |
| Selector | execute | repeated | 392.12 (392–395) → 392.21 (392–395) | 40 | 745288 → 746376 |
| Selector | execute | distinct | 392.25 (392–395) → 392.29 (392–395) | 52 | 2730360 → 2731448 |

### Balanced sample digests

| Comparison | Run | Side | Samples BLAKE3-256 |
| --- | ---: | --- | --- |
| Build | 1 | Baseline | `739b7db157d551490788ca70dccb5c30b9aa3942e20d12d538ea5c8f969bf640` |
| Build | 1 | Current | `9aecd344d256a71dd1b340afa0afcc976e00e7642ff7a4a800ccb6839bf2e39b` |
| Build | 2 | Baseline | `07c871fa530d4e793b4968ad66a83d6d01e5fa5cb8b14f9b328a792025ac0dd5` |
| Build | 2 | Current | `bdc7b1a15f442e1acac420924d7dddeea3043187ec341c3f80d3a1ee9bf006fa` |
| Selector | 1 | Bare | `242d97b623d6799f0b45f17580d703a9f7cca88f25e185f45eb6c6df64b03edd` |
| Selector | 1 | Pinned | `e8fab159f7f1922ecd98c018a031d394472b08fd4c676d606055f73745c01e2f` |
| Selector | 2 | Bare | `3ca9854ac83216928471ce2369b3e21d333aa61be1f27a34217865115483ed33` |
| Selector | 2 | Pinned | `430b4687f00adbfb64e451428102d915b96a0b8a2b377b2f3d0dbb5d8cfe9d1e` |

## Repeated publication and planning crossover

The crossover checks how project assignment affects repeated publication
and planning times.
Four local CLI processes concurrently publish the same signed 0.2.0
archive into an empty registry. In a separate pass, four processes create
runs using the same bare reference four times per profile, against an
eight-case dataset and a warm installation. Each publication pass verifies
the exact stored release and its replay. Each planning pass verifies the
plan, replay, execution and score attribution with the corresponding
build's contract. The measurements exclude setup, cold staging, correctness
queries and teardown.

### Project assignments

Two persistent local Compose projects each hosted the archived release
builds from `6d7013f` and `cba0b0a2` in turn. Each build used its own
migrated database template, runtime database and run IDs within the project.
Each project kept the same PostgreSQL servers, broker, object store and
health checks throughout the experiment. Each build used its own local
HTTP forwarding process. Both builds used the same frozen packages,
service images, dataset and profile apart from the loopback endpoint.

Each of 16 rounds includes all four assignments. A is the baseline on
project 1, B the current build on project 2, C the baseline on project 2
and D the current build on project 1. Within each group of four rounds,
shuffle the orders ABCD, BADC, CDAB and DCBA independently for the startup,
publication and planning passes, in that sequence, using a single Python
`random.Random(50176)` generator. Start with the startup control, then
alternate whether publication or planning goes next. Each assignment
appears in each position four times. Waves never overlap. The idle
checks from the balanced comparison apply before services and before
each four-assignment pass. A separate pilot and each build's preflight
are excluded.

The change compares the mean of both projects on the current build with
the corresponding baseline mean. The 95% intervals use 10,000 paired
bootstrap resamples of whole rounds, sampling four rounds with replacement
within each assignment order (seed 50177). Times are in milliseconds.
Each build contributes 32 waves and 128 client observations per operation.
Intervals describe individual comparisons on the local host.

| Operation | Mean wave | Change | 95% interval | Client p50 | Client p95 | Client p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| startup | 4.28 → 4.52 | +5.50% | +2.76% to +8.10% | 3.39 → 3.59 | 4.34 → 4.31 | 4.63 → 4.61 |
| publish | 413.46 → 428.25 | +3.58% | -6.61% to +14.38% | 384.53 → 432.43 | 598.11 → 568.15 | 603.52 → 572.08 |
| plan | 553.59 → 567.12 | +2.45% | +0.50% to +4.42% | 539.30 → 548.75 | 586.27 → 615.65 | 625.89 → 645.21 |
| retry | 149.34 → 150.45 | +0.74% | -2.63% to +3.68% | 139.65 → 140.33 | 159.16 → 164.65 | 171.05 → 171.91 |
| plan-retry | 50.09 → 53.03 | +5.88% | +0.56% to +12.31% | 46.76 → 47.56 | 63.83 → 75.82 | 67.07 → 91.71 |
| execute | 1638.25 → 1673.46 | +2.15% | -2.30% to +6.71% | 1567.75 → 1596.23 | 1899.91 → 1904.38 | 2300.56 → 2014.42 |

### Effect of switching projects

The first two comparisons hold the project fixed. The last two put the
builds on different projects and then reverse the assignments. Positive
changes indicate longer waves for the current build.

| Operation | Project 1 | Project 2 | Baseline 1, current 2 | Baseline 2, current 1 |
| --- | ---: | ---: | ---: | ---: |
| publish | +10.29% | -2.60% | +5.89% | +1.44% |
| plan | +2.28% | +2.61% | +2.82% | +2.07% |

### Timing by component

The startup control launches four concurrent `vigilo -q --version`
commands. It includes process exit and checks for zero measured application
SQL and storage requests. First authorization measures elapsed time from
wave start to the earliest matching PostgreSQL connection authorization
log entry, at millisecond resolution. That includes initial CLI work and
connection setup. CLI CPU is the sum of user and system CPU across the
four children from Linux `wait4`.

PostgreSQL 16 recorded planning and execution with
`pg_stat_statements.track_planning` and I/O timing enabled. SQL times
sum statements marked top level across sessions. They can include waits
and overlapping work, including deferred checks recorded during commit.
Storage coverage is the union of the intervals from the forwarder's
upstream connection attempt through receipt of the full object response.
Overlapping requests count once. Time outside those intervals includes
client work, database activity, scheduling and other waits. SQL, CPU and
storage times overlap and cannot be added to obtain elapsed time.

| Mean ms per wave | Publish baseline → current | Plan baseline → current |
| --- | ---: | ---: |
| Elapsed | 413.46 → 428.25 | 553.59 → 567.12 |
| CLI CPU | 1664.70 → 1665.01 | 163.29 → 166.75 |
| First DB authorization | 7.46 → 7.48 | 7.40 → 7.49 |
| PostgreSQL planning | 20.91 → 24.71 | 119.26 → 125.69 |
| PostgreSQL execution | 36.24 → 47.19 | 214.00 → 237.73 |
| First storage request | 142.77 → 143.77 | 70.58 → 73.63 |
| Storage coverage | 220.69 → 235.41 | 231.44 → 239.00 |
| Outside storage intervals | 192.77 → 192.84 | 322.14 → 328.12 |
| Last storage response to exit | 5.74 → 6.62 | 37.85 → 36.86 |

### Findings

**Planning.** The current build took 13.54 ms longer per four-client
wave on average. The increase appeared on both projects and in 13 of 16
paired rounds. The mean increase of 2.45% is smaller than the earlier
5.56% estimate. The crossover uses a separate publication pass and
additional PostgreSQL instrumentation, so the two estimates describe
different experiments. Neither is a published performance gate.

Both builds used 784 or 786 SQL calls and 88 object requests. Storage
coverage increased by 7.56 ms on average, with a median paired difference
of 1.72 ms. Time outside storage intervals increased by 5.98 ms. The
startup control increased by 0.24 ms and the first database authorization
arrived 0.09 ms later on average. These measurements give little evidence
of a substantial startup delay.

Cumulative SQL time increased by 30.17 ms across the four processes,
with increases in 15 rounds. The largest change was execution of the
[plan acceptance update](../../../vigilo/src/db/workflows/run_plan/queries.rs).
The same four calls took 9.66 ms on the baseline and 31.71 ms on the
current build in aggregate. Planning the four evaluator resolution
queries took 6.52 ms and 12.09 ms respectively. Execution of the four
staging inserts stayed close to 55 ms in both builds.

**Publication.** The estimated increase of 14.79 ms changed direction
between projects and the interval includes zero. Mean storage coverage
increased by 14.72 ms, while the time outside storage intervals changed
by 0.06 ms. The four processes consumed almost identical total CPU time.
Each build made 42 storage requests. These timings show where the elapsed
difference occurred. They cannot distinguish storage service time from
concurrent client and database work.

The current build used 34 SQL calls versus 33. The one extra deferred
reference check averaged 0.076 ms of recorded SQL planning and execution
per wave. The larger increases in cumulative SQL time came from the seven
release lookups (+6.14 ms), four release inserts (+4.56 ms) and four
publisher-key lock calls (+3.55 ms). The measurements give no performance
reason to remove the reference check.

**Replay.** Publication replay made eight SQL calls and zero object
requests. Plan replay used 68 SQL calls and 12 reads on both builds.
Plan replay averaged 2.95 ms longer, with a median paired difference
of 0.84 ms. Cumulative SQL and storage coverage each increased by about
0.25 ms. The experiment does not isolate the remaining replay difference.

### First acceptance diagnostic

A separate four-round crossover enabled PostgreSQL
`track_functions=pl`. It used the same four assignments, with fresh
projects and one occurrence of each order. Differences between function
statistics before and after each wave cover eight waves per build for
each operation. These diagnostic times are excluded from the primary
timing comparison.

| Mean per four-client planning wave | Baseline | Current |
| --- | ---: | ---: |
| Acceptance update execution | 9.02 ms | 30.54 ms |
| Evaluator authorization calls | 0 | 8 |
| Inclusive evaluator authorization time | 0 ms | 23.20 ms |
| Inclusive compromise check time | 6.65 ms | 5.45 ms |

The [first acceptance triggers](../../../vigilo/migrations/0067_fence_evaluator_acceptance.sql)
check caller visibility and evaluator identity before and after the
privileged locks. Each newly accepted run invoked the authorization
function twice. Neither authorization nor compromise checks ran again
on accepted plan replay. The current compromise check includes its
signer lock helper. Function times are included in the enclosing
statement and add across concurrent sessions. They identify the main
source of the extra database work during acceptance, without assigning
the entire elapsed planning difference to authorization.

### Verification and limitations

The primary comparison verified 384 measured waves and 8,192 evaluator
results. The separate function diagnostic verified 96 waves and 2,048
results. All current-build cold preflights staged a single Wasm digest.
No measured wave restaged Wasm. The primary run averaged 10.0% host CPU
busy time before service startup and 12.4% immediately before passes,
with all admission samples below 20%. The host was monitored and shared.
The startup control cannot isolate command-specific initialization.
PostgreSQL statistics do not capture all network or connection costs.
Storage intervals include the local forwarding and gateway path.

Database cleanup, removal of project containers, volumes and networks,
and sample verification passed. The pilot and diagnostic runs contributed
no samples to the table below.

### Crossover sample digests

| Project | Build | Samples BLAKE3-256 |
| --- | --- | --- |
| 1 | Baseline | `f37de98514f069383b1a034a74829aade0e8ea308c6cfccd305e3bd4190b55dd` |
| 2 | Current | `da9ffebc8132d84404bb753ecb9e093295dabda3790a0aec50bbd71732776de8` |
| 2 | Baseline | `4515c20fc42e0989157dc83fa61ea541d052a0f8d69ba297cad7aaacd1b800f2` |
| 1 | Current | `345748627e8b1f2e4d03b7a08cfca18df009d2128615ab2db925c0806d9faa6e` |
