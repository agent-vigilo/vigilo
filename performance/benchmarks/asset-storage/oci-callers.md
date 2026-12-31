# Pinned evaluator directory reads

[Asset storage benchmarks](README.md) · [Signed release records](oci-records.md)

A cached history page saves two logical reads and seven HTTP exchanges on
this loopback registry. Both paths authenticate the pinned snapshot and the
original record. The warm path checks the cached page against its signed
length and BLAKE3 and validates the rows again.

## Workloads

- Cold and warm lookups select the same exact native version. Cold means
  no cached metadata. The process, transport client and OS caches can be warm.
- A search through five pages of 200 names finds its only match at the end.
  The first call stops after 800 names with an empty result and a next page.
  A separate call resumes at that page with the same pin and query.
- Latest compatible scans 799 newer rows with an unsupported ABI before
  reaching the original native release. Only the selected proof is fetched.
- Bulk preflight shares one snapshot across 16 active names. It authenticates
  14 synthetic native claims signed with an ephemeral key and the two frozen
  native and historical proofs. Archive sizes are planned claims. This test
  does not download or install packages or companions.

Filler names and incompatible rows model directory metadata only. The
fixture signs the roots locally, publishes the selected objects to a
disposable Distribution registry and checks retention after garbage
collection. The same objects populate a pinned filesystem mirror.

## Measurements

Medians cover nine observations per path in the unoptimized Cargo test
profile on one local Linux host. Each observation includes admission,
pinned reads, validation and selection. Compare the request counts first.
The latency includes the Python authentication and redirect servers.

| Caller | Logical reads | Mirror bytes | Mirror ms | HTTP exchanges | Online bytes | Loopback ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Cold exact | 8 | 17,015 | 1.02 | 29 | 17,432 | 14.28 |
| Warm exact | 6 | 15,664 | 0.99 | 22 | 16,030 | 11.26 |
| Sparse search | 11 | 219,991 | 8.81 | 39 | 220,378 | 25.88 |
| Search continuation | 5 | 60,758 | 2.80 | 18 | 60,992 | 10.98 |
| Latest compatible | 14 | 687,351 | 20.24 | 50 | 687,921 | 43.09 |
| Bulk preflight | 83 | 162,748 | 12.79 | 299 | 166,675 | 156.69 |

Bulk used fewer bytes than the long history but nearly six times as many
HTTP exchanges. Its 83 logical reads comprised three snapshot reads,
32 history reads and 48 original proof reads. A byte cap alone would
miss this cost.

A logical read retrieves a manifest or blob. The mirror charges 71 extra
bytes per locator. The online fixture challenges every GET and redirects
every blob once. A manifest takes three exchanges and a blob four. Incoming
body bytes include a 61-byte token response for each logical read. Counts
exclude headers, TLS, fixture setup and the gateway's internal traffic.

## Preflight budgets

The [qualification limits](../../../vigilo/src/core_evaluators/directory/budget.rs)
apply to one pinned operation. Page allowances include cache hits. Each
page has at most 200 rows and 4 MiB. Logical reads include three snapshot
reads, two per uncached page and three per selected original proof. The
byte and elapsed limits are independent stops, so a caller can exhaust a
budget before reaching the maximum page count.

| Operation | Pages | Proofs | Logical reads | HTTP exchanges | Body MiB | Seconds |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Search | 4 | 0 | 11 | 165 | 24 | 30 |
| Exact | 2 | 1 | 10 | 150 | 20 | 30 |
| Latest compatible | 5 | 1 | 16 | 240 | 36 | 30 |
| Bulk | 32 | 16 | 115 | 1,725 | 128 | 120 |

Exact and latest reserve room for one spilled name page in addition to
one or four history pages. Each name gets at most four history pages for
latest selection. Bulk allows two pages per name on average and reserves
at most 512 MiB of planned archives across the entire selection. Single
releases remain subject to the package size limit. Search can continue
after a scan limit. A partial selection cannot authorize a bulk plan.

Exchange ceilings allow three attempts of up to five exchanges per logical
read. Retry bytes and backoff consume the same operation budgets. These
limits bound work for the local rehearsal. The elapsed allowances leave
room for retries and are policy choices, not hosted latency estimates.
Checkpoint traversal and current restriction checks are separate from
these pinned reads.

## Reproduction

Use the [OCI read tier prerequisites](../../../CONTRIBUTING.md#local-evaluator-distribution-rehearsal) and run
from the repository root with the registry image already cached.

```bash
cargo test --offline -p vigilo --locked --features evaluator-oci-services --test evaluator_oci_services -- --nocapture
```

Before timing, both readers must match expected identities, versions,
publication IDs, archive totals, scan lengths, continuation positions
and request counts. The fixture reconciles body bytes after accounting for
locators and tokens. Both readers must reject a fifth history page, a
missing compatible release, an original proof mismatch, an incomplete bulk
selection and a seventeenth name. Every timed result must match the
corresponding untimed observation.
