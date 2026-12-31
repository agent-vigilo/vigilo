# Asset storage benchmarks

[Performance](../../README.md)

## Client preparation

[Compare hashing, source reads and staging](client-preparation.md) across repeated
references, duplicate files and unique payloads up to 4 GiB. These measurements
isolate the local cost of preparing and checking asset bytes before publication.

## Catalog costs

[Compare PostgreSQL and paged Ceph catalogs](catalog.md) for fresh publications,
unchanged assets, edits and small selections from retained history. The report
covers SQL statements, row changes, locks, WAL, gateway traffic and latency.

## Asset payloads

[Compare individual objects and immutable packs](packing.md) on local Ceph.
The results cover verified writes, single and random lookups, complete scans,
and retained bytes after eight edits.

## Publication history

[Follow assets through 20 publications](publication.md) from the first upload
through scattered edits and restoration. Compare upload costs, catalog lookups
and the cost of reading a complete version after repeated edits.

## Concurrent publication and recovery

[Compare sequential and competing writers](contention.md) and see what
happens when an upload stops, a lease expires or cleanup has to restart.

## Worker retrieval

[Compare whole packs and ranges](workers.md) for dense, edited and sparse
reads. See peak memory, request counts and the CLI creation query budgets.

[Measure worker saturation](saturation.md) with slow reads, a full spool
and concurrent text traffic. Check what happens to queued calls and partial
responses when the worker loses its claim.

[Check Wasm resource capacity](wasm.md) for an 80 MiB selection. Compare
full scans, fragmented and repeated reads, and eight parallel evaluators.

[Size image and video evaluations](media.md) using streamed replies. See
how file format, pixel count and image content affect memory and fuel.

[Compare text and media on one worker](capacity.md) with four concurrent
media cases, a text-only baseline and constrained staging.

## Agent delivery and response retention

[Compare raw and multipart requests](delivery.md) with one or two copies of
an asset. See how buffered and streamed capture affect writes and the cost
of reading one response.

## CLI publication

[Measure dataset uploads](scale.md) with 30,000 distinct 2 MiB files,
over a million paths, repeated edits and interrupted uploads. Compare
the cost of exact reuse with publishing a changed dataset.

## Retention extensions

[Measure Ceph Object Lock extensions](retention.md) on 30,000 pinned
versions with one, four and eight requests in flight. Compare the cost of
updating retention with the additional cost of verifying every deadline.

## Evaluator case distribution

[Compare compressed archives, plain tar and indexed volumes](distribution.md)
through packaging, verified Ceph transfers and complete dataset imports.
See how volume size affects first-page latency and staging space.

[Compare selective downloads and reuse](selection.md) for shared media,
sparse edits, interrupted transfers and offline recovery. See which
costs remain when the dataset verifies retained assets.

[Measure local OCI distribution](oci.md) for 100 independent evaluators.
Compare layer reuse on publication with request counts on a fresh download.
[Compare signed metadata layouts](oci-layouts.md) for directory browsing,
version history, volume descriptors and interrupted reads.
[Measure signed release records](oci-records.md) for exact lookup, cached
verification, directory insertions and retained historical pins.
[Measure pinned directory reads](oci-callers.md) for sparse search, latest
compatible selection and bulk preflight across a mirror and loopback registry.

[Compare 8, 64 and 256 MiB tar targets](tar-volumes.md) for cold reads,
selective downloads and repeated publication after a small edit.

[Measure signed evaluator publication and execution](evaluator-identity.md)
with repeated and distinct versions across two local registries.

[Compare unique publication lookups](evaluator-unique.md) for bare, pinned and
mixed batches, authorization and index width. See the [earlier installation
models](evaluator-resolution.md) for the historical comparison.
