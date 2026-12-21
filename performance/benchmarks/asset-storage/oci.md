# Distributing evaluators through a local OCI registry

[Asset storage benchmarks](README.md) · [Archive selection and reuse](selection.md)

**A signed directory can expose 100 evaluators in three requests.** Fetching
one scorer took two more requests and transferred no case data. Updating
one evaluator published its new manifest and a new directory snapshot.
The other 99 manifest digests stayed unchanged.

The clearest tradeoff is layer size. With shared assets, smaller raw layers
cut the publisher's upload from 100.18 to 30.18 MiB for four edits. A fresh
client then needed 20 requests to retrieve the suite instead of five. A
client with verified local copies downloaded just 2 MiB of changed data in
either layout when the registry honored ranges.

## Finding and retrieving scorers

Each synthetic evaluator has its own repository and version. The benchmark
starts with the digest of a directory manifest. Its two layers contain
the ordered directory and a detached signature. A disposable ML-DSA-87
key signs the directory using the fixture publication statement. Entries
bind versioned evaluator names to OCI manifest digests and BLAKE3 digests
of scorer and optional inventory bytes.

| Operation | Requests | Response body | Mean local time |
| --- | ---: | ---: | ---: |
| Resolve and verify all 100 directory entries | 3 GET | 34,796 bytes | 1.4 ms |
| Retrieve the scorer that has optional cases | 2 GET | 65–69 KiB | 1.0 ms |
| Retrieve all 100 scorers | 200 GET | 6.29–6.30 MiB | 71.5 ms |
| Reconcile all unchanged evaluator tags | 100 HEAD | 0 bytes | 40.7 ms |

Scorer rows exclude discovery. The client fetches a manifest and a 64 KiB
synthetic payload per scorer. It verifies the bytes without compiling or
installing Wasm. A complete reconciliation issued no writes but still
checked every tag. Keep this full audit separate from normal discovery
and targeted publication. The experiment does not resolve a moving
directory tag, enumerate every historical version or test concurrent writers.

## Publishing a single change

One evaluator carries four collections of 100 cases. Each case references
a 512 KiB asset. The disjoint fixture has 400 unique assets. In the
shared fixture, the last 50 assets in each collection are common to all
four, leaving 250 unique assets. Version 1.0.1 edits the first private
asset of each collection and keeps the scorer unchanged.

- **Tar** groups members by the exact set of collections using them and
  records offsets in plain tar.
- **Raw** uses the same groups and concatenates the member bytes.
- **Small raw** splits each group after 16 members. This gives layers up
  to 8 MiB in this fixture. A JSONL page occupies one slot, so the four
  modified layers each hold one page and 15 assets.

| Assets | Layout | Initial upload MiB / requests | Update MiB / requests | Reused MiB | Update time |
| --- | --- | ---: | ---: | ---: | ---: |
| Disjoint | Tar | 206.69 / 826 | 200.40 / 28 | 0.06 | 339 ms |
| Disjoint | Raw | 206.49 / 826 | 200.20 / 28 | 0.06 | 329 ms |
| Disjoint | Small raw | 206.50 / 898 | 30.20 / 52 | 170.06 | 78 ms |
| Shared | Tar | 131.60 / 829 | 100.28 / 29 | 25.09 | 175 ms |
| Shared | Raw | 131.47 / 829 | 100.18 / 29 | 25.06 | 175 ms |
| Shared | Small raw | 131.47 / 874 | 30.18 / 44 | 95.06 | 77 ms |

Initial publication includes all 100 scorers, one suite and the signed
directory. Updates include just the changed package and directory. Counts
include HEAD, POST and PUT. Upload bytes include manifests, configuration,
inventory, signature and payloads. Reuse counts the bytes skipped when a
blob already exists in the target repository. It excludes the 99 untouched
packages. The benchmark uses SHA-256 for OCI descriptors and BLAKE3 for
Vigilo content. Packaging and subsequent download checks are timed separately.

## Selecting and reusing cases

The client retrieves the inventory once after choosing cases. The following
measurements exclude metadata and count only suite data. Each cell reports
MiB and GET requests. The edit uses the original verified cache.

| Assets | Layout | One collection, whole | All four, whole | Edit, whole | Edit, ranges |
| --- | --- | ---: | ---: | ---: | ---: |
| Disjoint | Tar | 50.07 / 1 | 200.28 / 4 | 200.28 / 4 | 2 / 4 |
| Disjoint | Raw | 50.02 / 1 | 200.08 / 4 | 200.08 / 4 | 2 / 4 |
| Disjoint | Small raw | 50.02 / 7 | 200.08 / 28 | 30.08 / 4 | 2 / 4 |
| Shared | Tar | 50.07 / 2 | 125.21 / 5 | 100.18 / 4 | 2 / 4 |
| Shared | Raw | 50.02 / 2 | 125.08 / 5 | 100.08 / 4 | 2 / 4 |
| Shared | Small raw | 50.02 / 8 | 125.08 / 20 | 30.08 / 4 | 2 / 4 |

For the shared fixture, the raw layout restored all four collections
with whole reads in 212 ms and small raw took 235 ms. With ranges, the
cached edit took 56 and 55 ms respectively, including local verification.
The small layout helps when whole layers must cross the network. Measure
the extra request latency on a hosted registry before choosing a default.
Keep both paths bounded and reject incorrect range responses.

The client process peaked at 16.2 MiB RSS across the campaign. The largest
single temporary response was 50.07 MiB with tar, 50.02 MiB with raw and
8 MiB with small raw. This excludes the retained cache, publisher files
and registry memory. Full cache replay verified every selected digest
with zero payload GETs. A cancellation during the second GET discarded
its partial file. Resume skipped the completed first layer and retrieved
every remaining layer exactly once. The original directory and scorer
were still readable by digest after the update. The serialized publisher
rejected a conflicting write to the original version.

## Scope and evidence

The same fixture generator, inventory encoder, cache and independent
case and asset checks drive the [archive benchmark](selection.md). Both
original and edited inventory BLAKE3 digests matched that run for tar
and raw in both fixtures. This establishes identical payload commitments
across transports. The signing envelope and origin differ. The archive
measurements used Ceph, while this registry used memory-backed storage.
Their elapsed times cannot establish which hosted service would be faster.

Each layout first passes a smaller end-to-end check with shared 4 KiB
assets. Two measured rounds reverse the ordering and use fresh repository
prefixes. Times are arithmetic means. Counts cover application requests
and body bytes, excluding headers, service startup and cleanup. The local
registry uses anonymous loopback HTTP. No hosted registry, production
credentials, real evaluator release or native dataset import participates.
Public visibility, redirects, TLS negotiation, authentication, quotas,
historical identity policy and hosted range behavior require separate tests.

## Reproduce

Use Linux with the local Docker Unix socket, free space for the fixture
files and memory for the registry's 4 GiB bounded tmpfs. The harness runs
the pinned Distribution image on a random loopback port. It removes the
labelled container and its temporary storage and checks for survivors
before writing a report. The downloaded image stays in Docker's cache.

```sh
docker pull registry@sha256:5899cc96578f6bebce9d7cf8a910ced5f15b42ca5914544d2552ba8e89cfb92a
cargo build --locked --release -p xtask
target/release/xtask perf evaluator-oci
```

The command prints the BLAKE3 digest and location of `evaluator-oci.json`
under `target/perf/runs`. Base revision `84b2d86ca587d207705a057d7b5d193240033b9a`
with the benchmark changes.

| Artifact | BLAKE3 |
| --- | --- |
| Benchmark sources | `50cc61674e77a753bdc34f60b287b8ff9e23640f74c32f237c15bb25782b11e6` |
| OCI report | `4c957e2d1937a21d0e5cf7d92e8b47fa94cf2716c106af682115dea024b08ef3` |
