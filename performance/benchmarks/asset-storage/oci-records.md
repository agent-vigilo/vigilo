# Signed evaluator records on a loopback OCI registry

[Asset storage benchmarks](README.md) · [Metadata layouts](oci-layouts.md) · [Payload transport](oci.md)

An exact version lookup from the frozen two-name directory used eight GETs.
Three read the directory, two located and read the history page, and three
read the original proof. Fetching the scorer added two GETs. A cached
history page address saved one GET. Rechecking cached proof bytes used
no registry requests. A separate signature on each release lets an old
release retain its original signer when the directory key rotates.

## Exact release selection

Each cell shows **requests / body bytes / median milliseconds** across
16 observations. Read rows count incoming bytes and write rows count
outgoing bytes. Directory and proof rows are isolated reads from known
manifest digests. Cold lookup includes both reads and history resolution.
The archive row measures the additional payload manifest and archive.
Timings are separate observations and should not be added.

| Operation | Native record with cases | Original catalog entry |
| --- | ---: | ---: |
| Directory only | 3 / 7,484 / 1.26 | 3 / 7,484 / 1.09 |
| Original proof only | 3 / 8,180 / 1.28 | 3 / 7,359 / 1.15 |
| Cold lookup | 8 / 16,944 / 3.18 | 8 / 16,219 / 3.54 |
| Known page address | 7 / 16,579 / 2.82 | 7 / 15,853 / 2.97 |
| Fetch scorer | 2 / 1,263 / 0.77 | 2 / 837 / 0.69 |
| Cached replay | 0 / 0 / 0.35 | 0 / 0 / 0.29 |
| Old pin after update | 8 / 16,944 / 3.27 | 8 / 16,219 / 3.09 |
| Publish payload | 14 / 1,790 / 8.78 | 8 / 839 / 4.58 |
| Publish proof | 9 / 8,180 / 5.85 | 9 / 7,359 / 4.67 |
| Publish history and root | 15 / 8,764 / 8.79 | 15 / 8,860 / 8.22 |
| Retry publication | 4 / 0 / 1.80 | 4 / 0 / 1.70 |

The [frozen corpus](../../../vigilo/fixtures/examples/evaluator-distribution/)
contains different packages. The historical sample has a one-entry catalog
and no cases. Its proof size cannot predict the cost of a large historical
catalog. Publication rows measure the transport of prepared bytes with
the other name's history already present in the directory repository.
The native payload includes two descriptor pages. Scorer retrieval reads
neither page. The benchmark checks the inventory, volume and index
commitments locally. It does not publish or download the underlying suite.

## Insertion and old pins

The target remains the same signed release. Other entries model metadata
size and ordering. The write column covers the changed metadata pages
and new signed root only. Lookup includes the target proof. Each old pin
is read after publication of the successor.

| Operation | Write | New lookup | Old lookup | Retry |
| --- | ---: | ---: | ---: | ---: |
| 100 → 101 names | 15 / 35,387 / 9.04 | 10 / 44,847 / 5.27 | 8 / 43,934 / 4.27 | 2 / 0 / 0.97 |
| 1,000 → 1,001 names | 21 / 77,945 / 13.19 | 10 / 59,390 / 6.05 | 10 / 86,478 / 6.42 | 3 / 0 / 1.63 |
| 10,000 → 10,001 versions | 15 / 16,061 / 10.06 | 8 / 190,496 / 6.22 | 8 / 190,269 / 5.68 | 2 / 0 / 1.00 |

- Growing from 100 to 101 names moved the target outside the first 50
  inline names. One new page held the remaining 51 names.
- Growing from 1,000 to 1,001 names split a full 200-name page into
  pages of 100 and 101. Four later pages stayed byte-identical.
- Growing from 10,000 to 10,001 versions added one leading page.
  All 50 sealed history pages stayed byte-identical. Resolving the oldest
  version fetched one history page. The 200 version rows account for
  most of the lookup bytes.

These results support stable page boundaries and direct range selection.
A signed BLAKE3 page pin alone cannot address an OCI SHA-256 blob. The
experiment resolves a deterministic tag derived from BLAKE3 to a single
layer, then checks its SHA-256, length and signed BLAKE3 commitment.
Treat this locator as untrusted. Caching its descriptor preserves the
signed wire format. The known-locator measurement supplies the descriptor
up front and excludes cache management. It does not measure a redesigned
signed directory. Retain the page manifest even with a cached address.

## Method and limits

Two fresh local registries each ran a discarded qualification round
followed by eight recorded rounds. Each round used fresh repository
prefixes. Native and historical trial order alternated. The order of
cold and known-locator reads reversed independently every two rounds.
The scaling case order alternated forward and backward. Serial reads used
an existing HTTP client. Cold means an empty application cache. Registry
and OS caches stayed warm. All counts exclude headers, TLS and registry
internal traffic. This measures local request costs, with no hosted latency
or throughput guarantee.

The oracle checks both OCI and Vigilo commitments against the frozen
bytes, verifies detached ML-DSA-87 signatures with distinct directory
and original public keys, and checks the snapshot selector. Replay verifies
both signatures from cached bytes. Each scaled root uses a disposable
signer. The harness compares every metadata row before and after insertion
and again through the retained old pin. It verifies the unchanged suffix
before writing only the changed prefix. Exact retries issue only HEADs.
Signing, building the fixtures and exhaustive oracle scans are outside
the timed operations. Scaled neighbours use placeholder release references.
Only the selected proof is materialized in the scaling runs. No database,
installation, concurrent promotion, garbage collection, trust revocation,
checkpoint persistence or worker execution is measured.

## Reproduction

Use the [local prerequisites](oci.md#reproduce) and the cached Distribution
image with pulls disabled. The harness binds the registry to loopback,
disables redirects and proxies, checks ownership by unique label, removes
its container and volumes, confirms absence and closes the scratch directory
before writing the JSON report under `target/perf/runs`.

```sh
cargo build --release --locked --offline -p xtask
target/release/xtask perf evaluator-oci --records
target/release/xtask perf evaluator-oci --records
target/release/xtask perf evaluator-oci --layouts
```

Base revision `5a16a13a` with harness changes. Each record report has
16 exact-release and 24 scaling observations. All non-timing fields matched
between runs. All 84 metadata layout observations matched the archived
layout control after removing timings, including eight oversize cases.

| Artifact | BLAKE3 |
| --- | --- |
| Record harness sources | `e7825e83c226262ac425762f018d8f37ab942e557e3e8b32881a4dacbc38edf5` |
| Frozen vectors.json | `21ec3fd9ab735692bb10dcf9649107ab1128b6112d56446c8a913bbe049b12b3` |
| Records A | `7ebe0fc2c902c145a8da3aa761943a304692d9ee0c008446967a497e735ab7ff` |
| Records B | `975bc8fa561c74b762b2d4fae423de2a2e5977a425a037dbf7bc723dd61912e3` |
| Layout control | `b43a054c84b940e44611e73139c50b5a81c565992c0a1584edf0672c82b6f363` |
