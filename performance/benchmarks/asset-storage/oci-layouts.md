# Sizing signed OCI directory and companion pages

[Asset storage benchmarks](README.md) · [OCI payload baseline](oci.md)

For small directories a signed flat list was inexpensive to read and
publish. At 1,000 names, putting the first 50 in the root and up to 200 in
each remaining page kept the first read at three GETs and reduced bytes
by 93% compared with the same rows stored inline. Full scans then needed
eight GETs. At 8,192 volumes a flat descriptor list exceeded the 1 MiB
root budget. Grouping 256 descriptors per page balanced selective transfers
and full scans in this experiment.

## Current directory

The read columns give application GETs, body bytes and median milliseconds.
Updates show total requests and uploaded bytes for one changed name.
The original baseline carries fewer fields per entry. Compare the richer
layouts against each other to isolate paging costs.

| Names | Layout | First 50 | Complete scan | Update |
| ---: | --- | ---: | ---: | ---: |
| 100 | Inline | 3 / 42,209 / 1.48 | 3 / 42,209 / 1.51 | 9 / 42,209 |
| 100 | Pages of 50 | 4 / 24,270 / 2.44 | 5 / 42,721 / 2.69 | 15 / 24,720 |
| 1,000 | Inline | 3 / 374,312 / 4.39 | 3 / 374,312 / 4.34 | 9 / 374,312 |
| 1,000 | Pages of 50 | 4 / 28,916 / 2.08 | 23 / 379,485 / 10.10 | 15 / 29,366 |
| 1,000 | Pages of 200 | 4 / 80,398 / 2.74 | 8 / 375,602 / 5.92 | 15 / 80,848 |
| 1,000 | 50 inline, then 200 | 3 / 25,048 / 1.88 | 8 / 375,603 / 6.33 | 15 / 80,849 |

The hybrid's last page contained 150 entries. Its update saved 78% of the
flat upload bytes but took 8.93 ms versus 6.51 ms locally. Its refresh
read 80,399 bytes in four GETs. An edit to a full external page would
also carry the 50 inline entries in the replacement root. No unchanged
page needed a HEAD. This measures one replacement at a stable position.
An insertion that shifts every subsequent page could erase that advantage.
Use stable page boundaries and split locally when adding names.

## Version history

| Versions for one name | Layout | First 50 | Complete scan | Update |
| ---: | --- | ---: | ---: | ---: |
| 100 | Inline | 3 / 42,512 / 1.63 | 3 / 42,512 / 1.57 | 9 / 42,512 |
| 100 | Pages of 50 | 4 / 24,423 / 1.61 | 5 / 43,024 / 2.09 | 15 / 24,872 |
| 1,000 | Inline | 3 / 377,315 / 4.30 | 3 / 377,315 / 4.71 | 9 / 377,315 |
| 1,000 | Pages of 50 | 4 / 29,069 / 2.04 | 23 / 382,488 / 10.09 | 15 / 29,518 |
| 1,000 | Pages of 200 | 4 / 81,001 / 2.58 | 8 / 378,605 / 7.00 | 15 / 81,450 |
| 10,000 | Pages of 200 | 4 / 92,658 / 3.25 | 53 / 3,737,200 / 48.95 | 15 / 92,799 |

The 10,000-version flat root was 3,718,977 bytes. Keep history independently
addressable per name. Pages of 200 reduced scan requests relative to pages
of 50 while keeping single-page transfers below 100 KiB here. These are
standalone history reads from a known pin. Locating that pin in the current
directory costs additional work. Whole-history scans belong outside
routine discovery. A new version should extend the newest page while
preserving sealed older pages.

## Companion descriptor groups

Group width counts descriptors. The underlying volume size and portable
asset layout stay fixed. The first read selects one descriptor.

| Volumes | Width | First read | Complete scan | Update |
| ---: | ---: | ---: | ---: | ---: |
| 2,048 | Inline | 3 / 534,635 / 4.60 | 3 / 534,635 / 5.29 | 9 / 534,635 |
| 2,048 | 64 | 4 / 30,017 / 1.92 | 35 / 542,932 / 12.98 | 15 / 30,605 |
| 2,048 | 256 | 4 / 73,315 / 2.37 | 11 / 536,706 / 6.95 | 15 / 74,131 |
| 2,048 | 1,024 | 4 / 269,934 / 3.40 | 5 / 535,151 / 4.70 | 15 / 271,495 |
| 8,192 | 64 | 4 / 54,882 / 3.19 | 131 / 2,159,189 / 47.34 | 15 / 55,470 |
| 8,192 | 256 | 4 / 79,531 / 3.75 | 35 / 2,134,242 / 26.23 | 15 / 80,347 |
| 8,192 | 1,024 | 4 / 271,495 / 4.08 | 11 / 2,128,014 / 14.94 | 15 / 273,056 |

The 8,192-volume flat root was 2,120,698 bytes. At width 256 its replacement
was 8,361 bytes with 32 external pages up to 66,305 bytes each. Width 1,024
was fastest for exhaustive access. Width 256 cut selective bytes by 71%
relative to 1,024 and avoided 96 full-scan requests relative to 64.

## Recovery and checks

Of 84 recorded samples, eight were oversize root checks and 76 exercised
the registry. All 76 verified exact ordered contents, a change to one row,
a read of the old snapshot after publication, zero writes on exact retry
and zero GETs on full cache replay. All 56 multi-page samples cancelled
a second page transfer and resumed from the first verified page. At 8,192
volumes and width 256, resume needed 31 GETs and 2,054,711 bytes. Refresh
needed four GETs and 79,897 bytes. Process peak RSS was 100.1 MiB for the
entire metadata campaign including fixture and comparison buffers.

## Baseline repeat

The existing 12-trial payload campaign ran again on the same machine
separately from compilation and the metadata campaign. Discovery of all
100 names took three GETs, 34,796 bytes and a median 1.53 ms. One scorer
needed two additional GETs, 66,755–70,423 bytes and a median 0.99 ms
without companion traffic. Checking all 100 tags took 100 HEAD requests
and a median 42.27 ms. Keep that audit out of the targeted update path.

The shared raw fixture reproduced the original 100.18 MiB update versus
30.18 MiB for small raw layers. Cold reads used five and 20 GETs respectively.
With verified cached data, both fetched four ranges totaling 2 MiB.
Metadata page width is independent of payload packing. These measurements
do not include a separate signed per-version record fetch, installation,
database work or hosted network costs.

## Method and limits

The [original campaign](oci.md) measures a signed 100-name directory,
synthetic scorers and actual case payload transfers. The new campaign
isolates metadata layout. Both use the same Distribution image, loopback
HTTP client, disposable ML-DSA-87 signer, OCI SHA-256 checks and BLAKE3
commitments. The client begins at an immutable manifest pin. Body counts
exclude HTTP headers. A cold read uses an empty application cache on a
reused client. Registry storage is memory-backed.

Each candidate uses a manifest, a signed JSON root and a detached signature.
A separate tagged manifest retains each external page. Its blob descriptor,
starting offset and BLAKE3 digest are in the signed root. The client can
read the blob directly. Names and versions carry synthetic manifest and
record pins, status, ABI, size and short task and collection summaries.
Volume rows describe synthetic 64 MiB objects. Only the metadata is uploaded.
The fixtures do not prove object availability or the retention of payloads
referenced only inside JSON.

The first read returns 50 names or versions, or one volume descriptor.
A full scan checks all ordered rows and represents the work of an exhaustive
search. It omits filtering, cursor encoding and ranking. The fixture retains
the expected rows, serialized pages, a verified cache and decoded results
to check equality. Peak process RSS includes this oracle. Production readers
must process bounded pages and stop at the result or scan budget.

The publisher changes the last row, advancing one name's version, yanking
one historical version or changing a volume commitment in a new snapshot.
It knows the previous snapshot and compares page commitments locally.
Update counts include manifest and blob HEAD, POST and PUT requests.
Timing excludes fixture generation, serialization of page bodies and signing.
Refresh fetches the new root and verifies the complete result with the old
page cache. Replay starts with a verified root and cached pages.

Each layout first runs a discarded qualification round before four recorded
rounds in alternating order with fresh repository prefixes. Reported times
are medians of those four observations. The report analysis checked that counts agreed across rounds.
Oversized flat roots are serialized for size only and excluded from
registry operations. Discovery, targeted writes and replay are serial.
No latency extrapolation to hosted services is warranted.

## Reproduction

Use the cached image and Linux Docker prerequisites from the
[OCI benchmark](oci.md#reproduce). Both commands use a disposable
loopback registry with pulls disabled and verify cleanup before emitting
reports under `target/perf/runs`.

```sh
cargo build --release --locked --offline -p xtask
target/release/xtask perf evaluator-oci
target/release/xtask perf evaluator-oci --layouts
```

Base revision `6d7013f` with benchmark changes. An earlier control run
overlapped compilation and was used only to cross-check identities and I/O.

| Artifact | BLAKE3 |
| --- | --- |
| Baseline sources | `d5a06b11bb78f8680d7ac1e989130867690de1f10632c9c19992c8b0fb86f119` |
| Baseline report | `14476413fd7eeef58f07f9e94415b5533466c755fe044fe5416d7e7c914dc2fd` |
| Layout sources | `f7ff25cc18f288f4253e5c860930310000d4804ca4f50648f95b2bb8f5b2ae61` |
| Layout report | `57ad23e285c074ee3ab224ebbd10237500a7a037ab14e1673db9356cd4cc6996` |
