# Choosing a tar volume size for evaluator cases

[Asset storage benchmarks](README.md) · [OCI delivery](oci.md)

**64 MiB is the balanced choice for published suites.** On the shared
suite it cut a fresh download from 89 to 19 requests compared with 8 MiB.
Moving to 256 MiB saved ten more requests but more than doubled the upload
for a four-file edit. For a client with verified cached files and range
support, all three targets retrieved exactly 12 MiB in four requests.

Use smaller archives when repeated publication dominates and the suite fits
the layer budget. For example, 72 GiB at 8 MiB per full archive would need
9,216 archives before group boundaries. At 64 MiB the estimate is 1,152.
An author testing a local code change gains nothing from distributing the
suite on every edit.

## Publication and download costs

| Media | Target MiB | Fresh GETs, one / all | Manifest bytes | Update MiB | Update requests | Whole edit MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Shared | 8 | 35 / 89 | 14,204 | 36.13 | 113 | 36.01 |
| Shared | 64 | 7 / 19 | 3,509 | 264.15 | 43 | 264.05 |
| Shared | 256 | 3 / 9 | 1,974 | 600.20 | 33 | 600.10 |
| Disjoint | 8 | 35 / 140 | 22,008 | 36.17 | 164 | 36.01 |
| Disjoint | 64 | 6 / 24 | 4,279 | 264.17 | 48 | 264.05 |
| Disjoint | 256 | 3 / 12 | 2,435 | 1,020.29 | 36 | 1,020.17 |

Fresh GETs count payloads after discovery and inventory retrieval. Manifest
bytes cover the evaluator's OCI manifest. Update costs include the changed
evaluator, inventory and signed directory, including HEAD, POST and PUT
requests. Whole edit measures downloading changed archives to a verified
cache. Each edit touched four separate archives. Clustered edits within
one archive can have a different cost. All byte and request counts agreed
between the two rounds.

| Media | Target MiB | Initial publication ms | Update ms | Fresh suite ms | Cached whole edit ms | Cached range edit ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Shared | 8 | 1,253 | 66 | 1,102 | 300 | 260 |
| Shared | 64 | 1,168 | 325 | 1,152 | 618 | 264 |
| Shared | 256 | 1,167 | 766 | 1,176 | 1,206 | 269 |
| Disjoint | 8 | 1,843 | 78 | 1,710 | 466 | 430 |
| Disjoint | 64 | 1,630 | 330 | 1,831 | 805 | 429 |
| Disjoint | 256 | 1,749 | 1,199 | 1,947 | 1,864 | 422 |

Times are two-run means on loopback. Initial publication includes all
100 scorers and excludes packaging. Reads include staging and verification.
Small archives gave the fastest local edits. Hosted latency, quotas and
transfer speeds can change the ranking. This fixture measures distribution
only. It does not time compilation, local source tests or dataset ingestion.

## What changes between trials

Only the target size of the media archives changes. Each trial publishes
100 synthetic scorers to a fresh loopback Distribution registry. One scorer
includes four collections of 100 cases. Each case references a deterministic
3 MiB asset. In the disjoint suite all 400 assets differ. In the shared
suite the last 50 assets of each collection are identical across collections,
leaving 250 distinct assets. The update changes the first private asset in
each collection. The other 99 scorers keep their original manifest digests.

Each collection has a separate gzip tar of JSONL. Plain tar groups media
by the exact set of collections that need them. The inventory records
authenticated member offsets. Closing at a whole asset boundary gives
3 assets at the 8 MiB target and 22 at 64 MiB. The strict 256 MiB ceiling
allows 85 assets, including headers, padding and both terminal blocks.
A shared group has only 50 assets, so its largest archive holds 150 MiB
of media.

The benchmark runs three small warm-ups followed by two measured rounds
in opposite orders. It checks exact membership and recovered digests,
reopens cached data, interrupts and resumes transfers, verifies the old
signed directory after publication and rejects conflicting tags. Both
rounds must agree on inventory identities and changed layer bytes.
The fixture uses a disposable key and verifies the registry is removed
after every trial.

## Reproduce

Follow the [local registry prerequisites](oci.md#reproduce). Allow 12 GiB
of free scratch disk and room for the registry's 4 GiB temporary filesystem.
The registry image must already be cached.

```sh
cargo build --locked --release -p xtask
target/release/xtask perf evaluator-oci --tar-volumes
```

The command writes `evaluator-oci.json` under `target/perf/runs`. Each
sample includes the target, actual largest archive, manifest and inventory
sizes, per-operation requests, transfer bytes and elapsed time.

| Artifact | BLAKE3 |
| --- | --- |
| Benchmark sources | `2b7795a55481e10097357521ee23c28637f7a1cbf681c843a3e381af4a2621bc` |
| OCI report | `68cedc9230656ad4e8cddca9f31dda90a95334678e7a6c9334d215034480cdd1` |
