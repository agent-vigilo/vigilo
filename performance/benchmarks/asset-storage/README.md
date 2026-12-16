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
