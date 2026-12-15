# Client publication cost

[Case storage benchmarks](README.md) · Recorded 2026-12-12

**Decision.** Keep ordered copy-on-write and append-only in the workload
comparison. Append-only used less client CPU for incremental publication
in this fixture. Copy-on-write limited how many bytes changed on disk,
but its encoder still processed every case. Treat segment encoding and
index construction as separate costs when choosing the storage layout.

## Where the time goes

Inserting one case in the middle of the first file produced two new
copy-on-write pages at every tested size. At 50,000 cases with 1 KiB
padding, those pages took 125,769 bytes. Sequential storage wrote
59,240,477 bytes. Despite that difference, the median publication took
894 ms with copy-on-write versus 946 ms with sequential storage. All
layouts scanned ten files and loaded a complete index.

The table shows a single middle insertion per trial. Times are milliseconds.
Each column is an independent median of four trials except peak resident
memory, which is the maximum in MiB. Total time sums the four wall times
within each trial before taking the median. CPU covers only the client.

| Initial cases | KiB | Layout | Scan | Segments | Build rows | Load SQL | Total | CPU | Peak MiB |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1 | sequential | 1.8 | 5.6 | 0.2 | 16.8 | 24.5 | 7.7 | 8.30 |
| 1,000 | 1 | per-file | 1.9 | 4.6 | 0.2 | 17.5 | 24.3 | 7.3 | 8.36 |
| 1,000 | 1 | copy-on-write | 2.0 | 4.4 | 0.2 | 17.4 | 24.0 | 7.2 | 8.33 |
| 1,000 | 1 | append-only | 2.0 | 0.1 | 0.2 | 18.0 | 20.4 | 3.0 | 8.35 |
| 10,000 | 1 | sequential | 16.3 | 51.0 | 2.6 | 133.9 | 201.9 | 73.2 | 9.28 |
| 10,000 | 1 | per-file | 15.0 | 43.7 | 1.9 | 125.0 | 184.0 | 62.4 | 9.24 |
| 10,000 | 1 | copy-on-write | 16.7 | 46.8 | 2.1 | 134.7 | 204.6 | 69.3 | 9.27 |
| 10,000 | 1 | append-only | 16.0 | 0.5 | 2.3 | 123.1 | 141.6 | 21.9 | 9.70 |
| 50,000 | 1 | sequential | 75.6 | 251.2 | 10.4 | 610.0 | 946.2 | 352.1 | 13.81 |
| 50,000 | 1 | per-file | 81.7 | 212.2 | 11.5 | 738.5 | 1043.3 | 321.6 | 13.68 |
| 50,000 | 1 | copy-on-write | 72.3 | 191.4 | 11.0 | 616.6 | 893.6 | 291.0 | 14.21 |
| 50,000 | 1 | append-only | 81.0 | 2.6 | 11.7 | 623.5 | 722.2 | 112.4 | 15.71 |
| 1,000 | 16 | sequential | 9.8 | 26.6 | 0.2 | 20.4 | 60.4 | 36.4 | 9.84 |
| 1,000 | 16 | per-file | 8.6 | 25.7 | 0.2 | 17.3 | 51.6 | 35.0 | 9.89 |
| 1,000 | 16 | copy-on-write | 8.9 | 25.3 | 0.2 | 17.8 | 54.3 | 35.3 | 9.91 |
| 1,000 | 16 | append-only | 9.8 | 0.2 | 0.2 | 16.8 | 26.7 | 10.7 | 9.70 |
| 10,000 | 16 | sequential | 95.9 | 310.0 | 2.6 | 162.6 | 588.1 | 406.9 | 10.29 |
| 10,000 | 16 | per-file | 99.6 | 264.5 | 2.1 | 124.2 | 495.2 | 366.2 | 10.26 |
| 10,000 | 16 | copy-on-write | 93.5 | 287.6 | 1.9 | 136.2 | 529.0 | 382.6 | 10.29 |
| 10,000 | 16 | append-only | 87.6 | 0.5 | 1.7 | 119.1 | 212.8 | 93.4 | 10.51 |

At 50,000 cases the browsing table occupied 7.14 MiB and its indexes
12.51 MiB after the insert. With 10,000 cases they occupied 1.45 and
2.46 MiB respectively at both payload sizes. These are relation sizes
after loading one publication. They exclude storage for case bodies.

Append-only finished sooner than copy-on-write in all 20 paired
middle-insert comparisons. The gap varied substantially. At 50,000
cases with 1 KiB padding the savings ranged from 42 to 326 ms.
Loading the full browsing index took about 620 ms for either layout.

Bigger inputs shift the cost toward encoding. With 10,000 cases and
16 KiB padding, copy-on-write spent 288 ms on segments and 136 ms loading
SQL. Append-only spent 0.5 ms on segments. Its median total fell
to 213 ms versus 529 ms for copy-on-write. The paired differences
(append-only minus copy-on-write) were -329, -309, -258 and -322 ms.

## Does the kind of change matter?

Median total milliseconds for two larger fixtures follow. Each incremental
trial starts from the same original publication. An append adds one record
to one file. An edit changes one record's revision. Republishing identical
sources writes zero segment objects on every layout and still loads a
complete browsing index.

| Cases | KiB | Change | Sequential | Per-file | Copy-on-write | Append-only |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 50,000 | 1 | Fresh | 1113.1 | 1247.9 | 1046.6 | 972.1 |
| 50,000 | 1 | Unchanged | 969.2 | 896.5 | 998.1 | 786.7 |
| 50,000 | 1 | Append | 1001.7 | 1159.2 | 989.0 | 731.9 |
| 50,000 | 1 | Middle insert | 946.2 | 1043.3 | 893.6 | 722.2 |
| 50,000 | 1 | Edit | 903.9 | 1069.9 | 1056.9 | 722.3 |
| 10,000 | 16 | Fresh | 551.2 | 579.6 | 516.3 | 539.7 |
| 10,000 | 16 | Unchanged | 535.4 | 560.1 | 530.1 | 237.3 |
| 10,000 | 16 | Append | 576.3 | 503.8 | 479.1 | 237.8 |
| 10,000 | 16 | Middle insert | 588.1 | 495.2 | 529.0 | 212.8 |
| 10,000 | 16 | Edit | 450.3 | 457.6 | 453.0 | 202.1 |

For a single edit at 10,000 cases and 16 KiB padding, median client CPU
was 337 ms for copy-on-write and 89 ms for append-only. The fixture
compares compact identities and revisions in memory before encoding new
log records. The other layouts re-encode pages to discover reusable
digests. The measurements cannot establish how much a copy-on-write
encoder that reuses unchanged pages before serialization would cost.

A fresh publication showed no consistent winner. Incremental savings
also need to cover [compaction and retained history](retention.md)
and [worker reads](execution/concurrency.md). The comparison measures
one change at a time, so no log reaches its compaction threshold here.

## Measurement boundaries

Use the [reproduction commands](reproduction.md#case-publication-resources)
with PostgreSQL 16 on loopback and local digest storage. Seed 20261024
determines file selection and case revisions. Each layout gets one
verification run per fixture and change, then four measured rounds
with rotating layout order. Each trial starts in a fresh client process.
The parent truncates the table between trials and drops it at the end.

- Scan reads newly written JSONL files one bounded line at a time. It
  parses JSON, checks the full fixture record and rejects duplicate IDs.
  The encoder uses compact IDs and revisions plus known synthetic padding.
  This includes fixture matching and benefits from warm filesystem caches.
- Segment work includes layout decisions, serialization, BLAKE3 hashing,
  local existence checks and writes of missing objects.
- Building rows maps the ordered cases to segment digests and slots.
  Loading SQL includes batches of up to 256 rows, maintaining four indexes,
  commit and ANALYZE on an initially empty table.
- Timers exclude source generation, original publication setup, process
  startup, connections, table creation, verification and cleanup. Peak
  resident memory uses Linux VmHWM through the load, including preparation
  and expected case metadata. The largest peak across all samples was
  15.71 MiB. SQL server memory and CPU are outside the client measurement.

This is a candidate layout benchmark. It excludes production ingestion,
remote object transfers, incremental SQL indexing and concurrent writers.
Each accepted trial verifies every stored case and reads back every SQL
row in ordinal order. All 400 measured trials and 100 verification trials
passed. Each campaign left its isolated database free of fixture tables.

## Evidence

Base revision `a0e2b525c2bfe96da95b031c695f382ade9646eb` plus this benchmark.
Release build. Source BLAKE3 over `case_storage.rs`, `append_only.rs`,
`browsing.rs`, `publication.rs` and `process.rs` in order is
`689bf3c17c346ccfb242da0d9c3b9157a17c615f33a8e5c9ec8281e14523df07`.

| Initial cases | Padding | Report BLAKE3 |
| ---: | ---: | --- |
| 1,000 | 1 KiB | `431503d46048df9fe3d15f70fed8c1b9af98879088e3ec1495ea85238dcd553c` |
| 10,000 | 1 KiB | `06d58cd41633cc3719b5eb55f8d513dec1379bb49fa7257525b6f2ba770ead59` |
| 50,000 | 1 KiB | `c0b559c69f32966004fd2502990a52c9dd35a37e7f1002e52ceebcfbe37543ed` |
| 1,000 | 16 KiB | `94d8a4a5fcd8770ea0a0d795018e2f779cc4574133b0d4d83a997b4e906b48ea` |
| 10,000 | 16 KiB | `5ac445430fcf1ad89dcd2e1e65507cf944059ddfec0c50aebb030ab3845f9930` |
