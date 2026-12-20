# Distributing evaluator case collections

[Asset storage benchmarks](README.md)

**For full imports, compression choice mattered more than indexing.** At
256 MiB per volume, plain tar took 30.0 seconds and indexed files took
29.5 seconds for a 1,088 MiB media fixture. The faster layout changed
between rounds. Gzip tar took 36.5 seconds and used twice the client CPU.
For repetitive text, gzip cut the distribution from 68 MiB to 0.72 MiB.

Keep independent tar volumes as the baseline for evaluating selective
retrieval and reuse. Test compression on text separately from opaque
payloads. Whole imports alone give little reason to build a custom index.
These measurements do not establish a default size or a hard limit.

## Complete imports

Times in seconds include packaging, signing, upload, verification, fresh
descriptor retrieval, discovery, restoration and dataset publication.
Distribution size includes the descriptor, member inventory and volumes.
Restore includes fetching and staging the collection. CLI measures only
the subsequent dataset publication. CPU includes both client processes.

| Fixture | Layout | Size (MiB) | Package | Restore | CLI | Total | CPU |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Text | Gzip tar | 0.72 | 0.05 | 0.05 | 4.12 | 4.28 | 2.13 |
| Text | Plain tar | 68.21 | 0.08 | 0.10 | 4.01 | 4.77 | 2.25 |
| Text | Indexed | 68.16 | 0.07 | 0.11 | 4.00 | 4.73 | 2.28 |
| Text | Indexed, gzip pages | 0.71 | 0.05 | 0.04 | 4.16 | 4.31 | 2.22 |
| Tiny files | Gzip tar | 16.66 | 0.19 | 0.18 | 4.59 | 5.15 | 1.02 |
| Tiny files | Plain tar | 19.28 | 0.04 | 0.12 | 4.69 | 5.05 | 0.82 |
| Tiny files | Indexed | 17.34 | 0.04 | 0.16 | 4.50 | 4.90 | 0.82 |
| Media | Gzip tar | 1,089.11 | 7.90 | 4.36 | 16.89 | 36.53 | 17.66 |
| Media | Plain tar | 1,088.44 | 1.78 | 2.40 | 18.49 | 29.99 | 8.44 |
| Media | Indexed | 1,088.18 | 1.38 | 2.31 | 18.33 | 29.53 | 8.26 |

Text and tiny files used 64 MiB targets. Media rows above use 256 MiB.
The media transfers alone took 6.66–6.86 seconds to upload and 0.61–0.66
seconds to verify. In the first round plain tar finished in 28.55 seconds
and indexed files in 28.98. In the second round they finished in 31.43
and 30.08. Changes in dataset import time can obscure a small format benefit.

## Volume size and first page

Each media collection has the same records and assets. The first page is
available after the first complete volume passes verification. It is too
early to dispatch a case at this point. A media asset may be in a later
volume and dataset publication is still pending.

| Target (MiB) | Volumes | Distribution PUT / GET | Plain tar first page (ms) | Indexed first page (ms) | Gzip tar total (s) | Plain tar total (s) | Indexed total (s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 18 | 20 / 40 | 46 | 56 | 37.03 | 29.45 | 28.81 |
| 256 | 5 | 7 / 14 | 213 | 251 | 36.53 | 29.99 | 29.53 |
| 1,024 | 2 | 4 / 8 | 989 | 1,131 | 38.14 | 30.31 | 29.49 |

Distribution requests count successful application calls. The smaller
volume got the first page to the client much sooner. It also needed five
times as many requests as the largest. The logical restore scratch bound
rose from about 1,152 MiB to 2,111 MiB. That bound includes a full restored
copy, the largest staged volume and metadata, excluding filesystem overhead.
The publisher separately needs room for its source and packaged output.

## Dataset publication and memory

Within each fixture, every layout and round used identical SQL and object
request counts during the real CLI upload. These are separate from the
distribution requests above. No registry SQL or renewal job ran.

| Fixture | SQL | PUT | GET | Peak CLI RSS (MiB) | Sampled CLI scratch peak (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Text | 137 | 89 | 170 | 32.7 | 71.3 |
| Tiny files | 313 | 134 | 174 | 30.8 | 2.2 |
| Media | 217 | 556 | 561 | 43.3 | 2.3 |

The harness process high-water mark was 52.2 MiB across the campaign.
This cumulative figure includes framework overhead and cannot distinguish
individual layouts. CLI peaks are maxima across fresh child processes.
The largest restore still needed a full collection on disk.

Across 32 measured trials, the median signature took 0.21 ms. Fetching and
verifying the 153–162 byte descriptor took 1.37 ms at the median and local
discovery took 4.4 microseconds. These numbers exclude Wasm, documentation,
catalog discovery and production registry authorization.

## What the benchmark measures

This is a distribution experiment in `xtask`. Each trial packages one complete
collection, writes it to disposable Ceph storage, reads it back, then imports
the recovered files with the production `vigilo dataset upload` command.
The registry, GitHub release workflow and evaluator installer are outside
the experiment. No worker executes a case.

| Fixture | Cases | Payload |
| --- | ---: | --- |
| Text | 8,192 | A repeated prompt of about 8 KiB and one shared 1 KiB asset |
| Tiny files | 4,096 | One distinct 4 KiB asset per case |
| Media-sized files | 544 | One distinct 2 MiB asset per case, 1,088 MiB total |

Each fixture uses fixed case IDs and deterministic bytes. The last two use
pseudorandom data to model files that compress poorly. Real images and video
may compress differently. Text deliberately favors compression.

All layouts group up to 100 JSONL rows per page. They preserve the exact
case lines, omitting the destination dataset header. The harness supplies
a fresh dataset ID on every import to avoid a catalog reuse hit. Asset
paths follow the case pages. A volume closes before a member would exceed
the uncompressed payload target. Framing can increase the wire size.

- Gzip tar compresses a complete USTAR volume at the fast setting.
- Plain tar carries the same members without compression.
- Indexed volumes concatenate members and add byte offsets and lengths to
  the inventory. The text experiment also compresses each JSONL page
  independently while leaving the asset unchanged.

Each part and member has a BLAKE3 digest. An ephemeral ML-DSA-87 key signs
the usual publication statement over a small benchmark descriptor that
pins the inventory. The descriptor stands in for the signed evaluator
archive. The signature and public key remain in memory. A separate GET
and signature check model the incremental cost of a fresh install.
Discovery parses this local descriptor. Neither step reads case payloads.

Ceph receives one conditional PUT per part plus the inventory and descriptor.
Each write has seven days of governance protection. The harness checks
every pinned version, retention deadline, size and full digest by GET.
A second set of GETs retrieves the descriptor, inventory and parts. Reads
are sequential, with one downloaded part staged at a time. The first page
timer starts before fetching the inventory and stops after verifying the
first volume, validating the first page and parsing its first case. The
importer still needs the rest of the collection and all referenced assets.

The harness runs an unreported full round trip for each layout before
measurement. Two measured rounds reverse order. All reported comparisons
use arithmetic means. These pairs reveal large differences but cannot
establish reliable rankings for close results. Filesystem caches stay warm.
Client CPU excludes database and storage service CPU. Timings exclude fixture
generation, independent audits, service startup and teardown.

An independent check compares the complete reconstructed JSONL and every
asset digest with the generated originals. After upload, the harness checks
the committed manifest, every case and binding, all asset pack locations,
contents and reservation coverage. Repeated layouts must reproduce the same
inventory digest. Any discrepancy or cleanup failure prevents a report.

## Reproduce

Use Linux with Docker Compose and space for the isolated 96 GiB sparse Ceph
volume and local staging files. The harness tears down its own volume
including protected versions. It accepts no external storage endpoint.

```bash
cargo build --locked --release -p vigilo --bin vigilo
cargo build --locked --release -p xtask
target/release/xtask perf asset-scale --profile distribution --bin target/release/vigilo
```

The command prints the BLAKE3 digest and location of
`evaluator-distribution.json` under `target/perf/runs`.

## Evidence

Base revision `744cfa8661d5fd1af3f11e51eaec6028966d80e3` with the benchmark
changes. The results above use the full matrix including the plain tar control.

| Artifact | BLAKE3 |
| --- | --- |
| Vigilo binary | `06cc36649d032470238c887294cfae1d823c4868d5479797f6e0aadf3b386d84` |
| Benchmark sources | `3d69eb03c252b32e875978ff9d4b8a5bfc3c08ec891c51320cf378009572a353` |
| Distribution JSON | `6512b53ab1bfcf942a5eff3dbbad7d5ad451a814167bdd566f6380504b228d1f` |
