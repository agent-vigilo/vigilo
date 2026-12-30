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
  This measures the available transfer path. It excludes offline import,
  hosted discovery, transport of the archive to the client and key registration.
- Plan creates four runs with unique IDs against a reused eight-case dataset.
  Each profile binds four evaluators, using the original executable namespace.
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
apply to every measured wave. Any measured failure invalidates the campaign.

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

Retain inputs.json, images, cases.json, both profiles, samples.jsonl and
cleanup.ok under target/perf/runs. Compare the fixture manifest and service
image IDs before comparing builds. Loopback ports and local UUIDs vary.

## Local baseline

The historical measurements below used fresh namespaces on the same
registries. The current workload creates fresh registries for each shape
because identical content cannot be published under multiple namespaces.
Compare timings only within the same workload.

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
