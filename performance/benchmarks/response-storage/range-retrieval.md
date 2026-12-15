# Reading immutable response packs

[Response storage benchmarks](README.md) · Recorded 2026-12-13

**Fetch each pack once for a full scan.** Whole objects won all 80 scan
pairs and 65 of 80 random selections. For one 64 KiB response inside a
4 MiB pack, a range cut the transfer by 98.4% and reduced median latency
from 11.35 to 3.62 ms. Ranges won all eight pairs for that lookup.

The [storage comparison](storage-layouts.md) measures write
cost and database space. This experiment keeps the stored objects fixed
and changes how the reader accesses them.

## Read policy

- Authorize each response before grouping requests by object. Use byte
  ranges for sparse reads when they reduce cost. For a full scan, stream
  each pack once.
  For sparse lookups, compare the cost of transferring unused bytes with
  the cost of extra requests. The next useful comparison is merging nearby
  ranges within a pack.
- Keep a digest per response. It allows verification of one slice without
  fetching the other members. Keep a pack digest for whole reads and moves.
- Avoid a universal size cutoff. The local gateway's TCP configuration
  strongly affected small reads. Repeat on the target storage path before
  tuning a threshold.

## Small response latency

The [Ceph Beast frontend](https://docs.ceph.com/en/tentacle/radosgw/frontends/)
enables Nagle's algorithm by default. In a disposable copy of the local
stack, changing only the gateway line to
`rgw frontends = beast port=3900 tcp_nodelay=1` removed the long wait.
The table compares median milliseconds for 1 KiB members in a 100 KiB pack.

| Selection | Default ranges | Tuned ranges | Tuned whole pack |
| --- | ---: | ---: | ---: |
| One response | 43.95 | 2.28 | 2.12 |
| Ten random responses | 130.12 | 5.02 | 2.52 |
| Full scan | 1,075.69 | 29.24 | 2.55 |

The same optimized binary ran both campaigns. All 256 pairs matched
after removing elapsed times, including IDs, request counts and bytes.
Whole packs still won all 80 scans and 67 of 80 random selections with
Nagle disabled. The tuned report BLAKE3 is
`89e268f46ce60411697f2c7e91e68ebc621beae6b35f7fccc8ee3a21271b529b`.
The detailed tables below use a separate rerun with the setting enabled
in the [shared configuration](../../../infra/dev/ceph/ceph.conf).

### Why small reads stalled

The gateway waited for acknowledgement of the HTTP headers before
sending a short body. The receiver delayed that acknowledgement. A
separate HTTP/1.1 probe reused one connection per condition, read a
presigned 1 KiB slice at offset 37 KiB and verified its exact bounds and
contents. The first block per condition used two warm-ups and eight
measured reads. These medians separate time to headers from the remaining
body wait in milliseconds.

| Connection | Gateway | Receiver | Headers | Body wait |
| --- | --- | --- | ---: | ---: |
| Published port | Default | Default | 2.685 | 40.827 |
| Published port | Default | Quick ACK | 2.360 | 40.432 |
| Published port | TCP_NODELAY | Default | 1.201 | 0.019 |
| Direct | Default | Default | 2.587 | 40.103 |
| Direct | Default | Quick ACK | 1.090 | 0.049 |
| Direct | Default | Default again | 2.499 | 40.458 |

The probe requested TCP_QUICKACK after reading each set of headers.
Only the direct connection responded to that client change. Its TCP
maximum segment size was 1,448 bytes. A 1,400-byte body stalled while
a 1,448-byte body arrived promptly. A whole 1 KiB object also stalled.
This explains the observed latency without a special case for ranges
or a fixed 1 KiB threshold. Recheck small-object writes with the tuned
gateway because each write includes a verification GET.

## Local results

Each row gives medians over eight paired rounds. Range wins count pairs
where exact ranges completed faster. Pack limit is the maximum number of
responses per object, subject to the 4 MiB cap. KiB counts payload only.
Mixed batches contain 98 small responses and two standalone large objects.

### One response

| Body | Pack limit | Whole ms | Range ms | GETs whole / range | KiB whole / range | Range wins |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | 10 | 2.56 | 2.60 | 1 / 1 | 10 / 1 | 4/8 |
| 1 KiB | 100 | 2.60 | 2.73 | 1 / 1 | 100 / 1 | 3/8 |
| 4 KiB | 10 | 1.99 | 2.45 | 1 / 1 | 40 / 4 | 1/8 |
| 4 KiB | 100 | 2.57 | 2.15 | 1 / 1 | 400 / 4 | 7/8 |
| 16 KiB | 10 | 3.53 | 3.42 | 1 / 1 | 160 / 16 | 4/8 |
| 16 KiB | 100 | 5.59 | 3.60 | 1 / 1 | 1,600 / 16 | 8/8 |
| 64 KiB | 10 | 3.61 | 3.69 | 1 / 1 | 640 / 64 | 4/8 |
| 64 KiB | 100 | 11.35 | 3.62 | 1 / 1 | 4,096 / 64 | 8/8 |
| Mixed | 10 | 5.09 | 4.67 | 1 / 1 | 10 / 1 | 5/8 |
| Mixed | 100 | 4.56 | 4.57 | 1 / 1 | 49 / 1 | 4/8 |

### Ten random responses

| Body | Pack limit | Whole ms | Range ms | GETs whole / range | KiB whole / range | Range wins |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | 10 | 5.18 | 7.49 | 6 / 10 | 60 / 10 | 0/8 |
| 1 KiB | 100 | 3.35 | 7.66 | 1 / 10 | 100 / 10 | 0/8 |
| 4 KiB | 10 | 3.78 | 5.11 | 6 / 10 | 240 / 40 | 0/8 |
| 4 KiB | 100 | 3.03 | 5.16 | 1 / 10 | 400 / 40 | 0/8 |
| 16 KiB | 10 | 7.56 | 9.16 | 6 / 10 | 960 / 160 | 1/8 |
| 16 KiB | 100 | 5.62 | 9.15 | 1 / 10 | 1,600 / 160 | 0/8 |
| 64 KiB | 10 | 9.42 | 7.45 | 6 / 10 | 3,840 / 640 | 6/8 |
| 64 KiB | 100 | 10.67 | 8.10 | 2 / 10 | 6,400 / 640 | 7/8 |
| Mixed | 10 | 5.85 | 16.34 | 6 / 10 | 60 / 10 | 1/8 |
| Mixed | 100 | 4.30 | 10.97 | 2 / 10 | 98 / 10 | 0/8 |

### Nine random small responses and one large response

| Body | Pack limit | Whole ms | Range ms | GETs whole / range | KiB whole / range | Range wins |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Mixed | 10 | 30.75 | 30.03 | 7 / 10 | 6,719.5 / 6,665 | 5/8 |
| Mixed | 100 | 25.47 | 34.89 | 3 / 10 | 6,754 / 6,665 | 3/8 |

### Full scan of 100 responses

| Body | Pack limit | Whole ms | Range ms | GETs whole / range | KiB whole / range | Range wins |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | 10 | 6.68 | 53.15 | 10 / 100 | 100 / 100 | 0/8 |
| 1 KiB | 100 | 3.92 | 56.27 | 1 / 100 | 100 / 100 | 0/8 |
| 4 KiB | 10 | 5.20 | 33.04 | 10 / 100 | 400 / 400 | 0/8 |
| 4 KiB | 100 | 3.37 | 33.19 | 1 / 100 | 400 / 400 | 0/8 |
| 16 KiB | 10 | 11.02 | 65.70 | 10 / 100 | 1,600 / 1,600 | 0/8 |
| 16 KiB | 100 | 7.71 | 75.78 | 1 / 100 | 1,600 / 1,600 | 0/8 |
| 64 KiB | 10 | 13.60 | 52.90 | 10 / 100 | 6,400 / 6,400 | 0/8 |
| 64 KiB | 100 | 14.29 | 59.07 | 2 / 100 | 6,400 / 6,400 | 0/8 |
| Mixed | 10 | 39.29 | 128.89 | 12 / 100 | 13,410 / 13,410 | 0/8 |
| Mixed | 100 | 33.82 | 113.57 | 4 / 100 | 13,410 / 13,410 | 0/8 |

## Ownership and migration

A pack is one access and migration unit. A byte range reduces the transfer
size. Anyone authorized to read the entire object can still fetch its other
members. Keep each pack within one tenant, run, run shard, storage binding
and access policy. Never grant a caller broader object access than the
responses they may read. Resolve authorized response IDs to locations
inside the service.

The [benchmark](../../../xtask/src/perf/response_storage/ranges.rs) uses a
tenant/run/shard prefix and a composite PostgreSQL key. It rejects a wrong
tenant, run or shard before fetching response bytes. Its single gateway
credential can access all fixture objects. The experiment leaves provider
policy enforcement untested.

Current [attempts](../../../vigilo/migrations/0020_create_execution_attempts.sql)
bind tenant and run through a foreign key. The
[shard movement workflow](../../../vigilo/src/db/workflows/shard_admin.rs)
copies SQL rows, including attempts, between placements. If responses move
to object storage, a database move alone would carry references. Moving
the objects to a new storage binding would require an inventory by owner,
a verified copy and a coordinated switch of the binding and references.
Keep shared dataset and evaluator objects in their own inventories with
their existing publication and run pins.

[Run resource resolution](../../../vigilo/src/context/resources.rs) checks
the requested identity and storage binding. Hosts supply access policy and
credentials. [Dataset objects](../../../vigilo/src/db/workflows/dataset_upload.rs)
and [evaluator artifacts](../../../vigilo/src/evaluator_artifacts.rs) carry
tenant identity in their keys. [Run plans](../../../vigilo/src/run_planning/files.rs)
use a run ID beneath the configured prefix. A tenant prefix search alone
cannot enumerate all objects across these layouts.

## Reproduction

Run [the optimized command](README.md#response-storage) with Docker
and Compose. It provisions isolated PostgreSQL and Ceph services. For each
workload, both layouts pack the same 100 deterministic bodies into objects
of up to 4 MiB and either 10 or 100 members. A larger response occupies its
own object. The mixed workload has 98 bodies of 1 KiB, a 5 MiB body at
position 50 and an 8 MiB body at position 100.

Each pair reads the same IDs from the same immutable objects. The first
round checks correctness before eight measured rounds. The order of both
layouts and read methods alternates. A single SQL query returns ordered
locations for each selection. Up to four transfers run concurrently.

- The individual lookup selects the 38th response, inside a pack.
- Each randomized lookup selects ten distinct IDs without replacement.
  A fixed seed plus the round number reproduces the selection. None of
  these draws included either large body. A separate selection alternates
  the 5 and 8 MiB bodies alongside nine random small responses.
- The analytical scan reads all 100 bodies in order and verifies every
  response. It measures access to content, excluding parsing and aggregation.

The whole-object path fetches each touched pack once per selection and
checks its BLAKE3 digest. The range path requests one exact slice per
response, checking Content-Range and Content-Length. Both verify each
response against its digest and original bytes. Timings include the SQL
lookup, scheduling, download and verification. There is no application
cache between selections. Service and OS caches can stay warm. Signed
requests use the local performance client. Retry recovery, archival
restore and production worker execution are outside the measurement.

## Evidence

All optimized runs reconciled gateway operations and bytes before
removing their fixtures. Two calibration reads returned 8 and 131,073
bytes while the gateway counted 7 and 131,072. Reconciliation applied
the observed one-byte gap per GET. Totals include installation checks
and warm-ups. The shared configuration rerun matches the expanded
run on every field except elapsed times. Both include overlapping IDs
under different owners and the forced large response selection.

| Run | Timed pairs | PUTs | GETs | Report BLAKE3 |
| --- | ---: | ---: | ---: | --- |
| Initial | 240 | 61 | 11,048 | `34bb53036d0cd69a637f97f718de99a6cdfe2555b1885ad80f78751735a5b51e` |
| Expanded | 256 | 81 | 11,342 | `e449c0e123f0c6ea3de387ed11a5b7c21c3ed0d39f25b3d636dde85a9b6c5d53` |
| TCP_NODELAY rerun | 256 | 81 | 11,342 | `48c4ec65166d94548daeb7a54c1147410471e5ade290e493741978c7f66508e2` |

Base revision `b0e8720851bdeb3c091e8d81a85990aaa5ca412d` plus the benchmark.
The expanded source BLAKE3 is
`05eeab76d54934c6119bafc7c93e6fcc0b828d00d208141535b8200e9b2c86b8`
over `response_storage.rs`, `response_storage/ranges.rs`, `storage.rs`,
`case_storage/ceph.rs` and `service.rs` under `xtask/src/perf`, in that order.
