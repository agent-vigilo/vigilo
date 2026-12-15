# Response storage

[Performance](../README.md) · Decided 2026-12-13

Store retained response bodies in immutable objects. Pack small responses
together only when they share a tenant, run, shard, storage binding and
access policy. Give each response above the packing limit its own object.
Keep the lookup index, offsets, lengths and BLAKE3 digests in PostgreSQL.

## Why

Packing keeps bodies out of the database while limiting object requests.
Writing 100 responses of 1 KiB on local Ceph took **11.79 ms** in one pack,
24.56 ms in packs of ten and 173.53 ms in separate objects.

Keeping small bodies in PostgreSQL was fastest at 2.55 ms. The cost was
database size. With 100 responses of 64 KiB, the hybrid layout used
6,768 KiB in PostgreSQL. Object storage used 64 KiB in PostgreSQL and
6,400 KiB in Ceph.

## Trade-offs and when to revisit

A pack moves and archives as a unit. Authorize each response before
combining reads. For sparse lookups, a byte range can retrieve a single
response and its digest lets the reader verify it independently. For a
full scan, stream each pack once.

Revisit pack sizes and read thresholds when gateway latency, response
sizes or the balance of lookups and scans changes. Local TCP settings
had a large effect on small reads.

## Evidence

- [Compare write latency and database size](../benchmarks/response-storage/storage-layouts.md)
- [Compare single lookups, random reads and scans](../benchmarks/response-storage/range-retrieval.md)
- [Check concurrent capture and archive replay](../benchmarks/response-storage/concurrent-capture.md)
- [Reproduce the benchmarks](../benchmarks/response-storage/README.md#reproduce-the-benchmarks)
