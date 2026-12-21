# Evaluator case companion v1 conformance vectors

These files specify portable release bytes. The sample exercises packaging
and signature verification only. Its eight-byte Wasm component header
has no evaluator exports. Run the service-free examples from the workspace.

```sh
cargo test --locked -p vigilo --lib evaluator_package::companion_vectors
```

## Reproduce the example

1. Use the exact bytes of `left.jsonl` and `right.jsonl` as logical files
   `cases/left.jsonl` and `cases/right.jsonl`. Preserve the first file's CRLF
   and the second file's LF. Both refer to `assets/shared.bin`, four bytes
   in hex order `00 01 ff 0a`.
2. Build a gzip tar per collection and one plain tar for the shared asset.
   Each contains one member named `m00000000` starting at offset 512. Each
   expanded tar occupies 2,048 bytes. Compare the resulting lengths and
   BLAKE3 digests with the first page of [inventory.jsonl](inventory.jsonl).
3. Rebuild the four pages and the root. Compare all 1,811 bytes, including
   the 630-byte root. Verify the root and inventory against the exact
   [packaged manifest](Vigilo.toml).
4. Archive that manifest and an `evaluator.wasm` containing
   `00 61 73 6d 0d 00 01 00`, in that order. Use the evaluator archive
   writer's USTAR headers (regular type byte NUL) and gzip settings.
   The archive is 537 bytes. Compare the resulting publisher statement
   with [publication.txt](publication.txt), including its final LF.

The reproducible endpoint is the statement. The test generates a fresh
ML-DSA-87 key in memory, signs the statement with empty context and checks
verification. Neither a private key nor a fixed signature is distributed.

## Trust and selection

An exact release binds all collections. A publisher signature covers the
existing three LF-terminated lines in the vector, with the exact evaluator
ID and lowercase BLAKE3-256 of the **compressed evaluator archive**. Official
catalog verification binds the same archive bytes to the release. A matching
registry tag, transport checksum or package fingerprint alone grants no trust.

The archive's `Vigilo.toml` carries an optional `[cases]` section. Omit the
entire section for an evaluator without cases. Include its typed fields
in the existing canonical TOML package fingerprint. Serialize the typed
manifest with compact `toml::to_string` and use BLAKE3 derive-key context
`vigilo evaluator package fingerprint v1`. The fingerprint excludes archive
framing. The publication statement covers it. Keep the inventory and
volumes outside the archive and its documentation file map. A scorer-only
reader needs only the archive. A change anywhere in the suite requires a
new release, even with identical Wasm.

- `inventory_bytes` and `inventory_blake3` cover the entire inventory.
  `root_bytes` and `root_blake3` cover its first line including LF so a
  reader can authenticate the directory before requesting pages.
- `task_types` is the unique task dictionary in ascending UTF-8 byte order.
  `[[cases.collections]]` preserves declaration order. Each entry contains
  `name`, optional `description`, `file_count`, `case_count` and `tasks`
  (sorted unique zero-based dictionary indices). Recompute all summaries
  from the admitted sources. Reject unused entries and disagreement.
- No release key, URL, filesystem root, storage version, dataset ID or
  generated case ID is injected into the portable sources. Signatures,
  credentials, retention receipts and native dataset indexes stay external.

## Inventory encoding

Use UTF-8 JSON lines with one LF each, no BOM, whitespace outside strings,
duplicate keys, unknown fields, nulls or floats. Use compact serde_json
escaping and recursively sorted object keys. Arrays preserve order. All
numeric fields are nonnegative decimal integers with checked u64 arithmetic.
Lengths and counts are positive. All digests are 64 lowercase hex digits of
BLAKE3-256 over the exact referenced bytes. Never reserialize a case to hash it.

The root object contains `format = vigilo/evaluator-cases/v1`,
`target_bytes`, `volume_bytes`, `page_bytes` and `pages`. The three byte
settings record the packing recipe. They cannot raise a reader's limits.
Require a positive target at most the volume cap and a positive page size
at most the inventory cap. Reject rows that cannot fit a page.
Each page descriptor has `table`, `first`, `count`, `bytes` and `blake3`.
Page offsets are the root length plus the sum of preceding page lengths.
Verify each page's complete bytes including LF before interpreting it.
A full read must also match the inventory commitment and end exactly at EOF.

Each page is a nonempty array of whole rows from one table. Fill greedily
until the next row would exceed the page budget including brackets,
separators and LF. Omit empty tables. Table ordinals restart at zero.
Require contiguous pages, without gaps, repeats or overlap. Use these
tables in order. Every row also contains `bytes` and `blake3`.

| Table | Additional fields | Commitment |
| --- | --- | --- |
| volumes | kind, owners, expanded | Entire wire object, including framing. Kind is jsonl or media. Owners are sorted unique collection indices. Expanded counts every tar byte. |
| files | collection, path, first, count | Original complete JSONL file in collection and declaration order. |
| fragments | file, first, count, volume, offset | Consecutive complete records from one file, in file order. |
| assets | path, media_type, volume, offset | One logical path per row, sorted by path bytes. Keep media types exactly as declared. |

File and fragment `first` values are zero-based **suite** record ordinals.
The end is exclusive at first plus count. Fragment spans partition their
file exactly. File spans partition the suite. Reassemble each file in order
and verify its complete digest, length and record count. Validate UTF-8,
one strict case object per line and final LF. Reject blank lines, headers,
duplicate keys at any depth and duplicate resolved case IDs. Derive role
and name bindings from the verified cases. Match every declaration to one
asset row and reject extra rows or conflicting declarations.

Volume indices follow the table order. Member offsets address the first
payload byte in the **expanded** tar. Only media offsets are wire offsets.
The inventory contains no alternate download locations. A portable file
set uses `inventory.jsonl` and `volumes/<blake3>.tar.gz` for text or
`volumes/<blake3>.tar` for media. Only the lowercase wire digest can fill
the placeholder. Repeated identical blobs need one copy. Resolve objects by
verified digest and length within the pinned release. An OCI descriptor's
SHA-256 covers the wire blob independently of these BLAKE3 commitments.

## Deterministic packing

1. Resolve declared regular files under the manifest directory. Require
   relative UTF-8 slash paths of at most 240 bytes. Reject absolute paths,
   drive prefixes, URL syntax, backslashes, controls, globs, empty components,
   dot components, trailing dots or spaces, symlinks and aliases. Reject
   duplicate case files, inconsistent types for one path and collisions with documentation or reserved
   package files. Compare paths byte for byte within the release.
2. Emit text volumes first, collection by collection. A volume has exactly
   one owner. Form one member per contiguous fragment of a source file.
   Append records in order, preserving all original bytes. A file boundary
   starts a new member. A collection boundary starts a new volume.
3. For media, visit collections, files and records in order, then roles
   input, context, expected and names in UTF-8 byte order. Deduplicate
   verified identical content within the release by length and digest.
   Keep every logical path and its declaration. The owners of a physical
   member are the union of its consumers. Group members by **equal** owner
   lists. Emit groups in lexicographic order of numeric lists and members
   in first-encounter order within each group. Never split an asset.
4. Close a volume at the first complete record or asset reaching the target
   expanded size. Include header, padding and terminal blocks. Close before
   the next unit would exceed the strict cap. For text reserve gzip overhead
   by requiring `expanded + ceil(expanded / 16) + 65536 <= volume_bytes`
   during packing. Check the actual encoded length independently. Reject
   a unit that cannot fit an empty volume. Never emit empty volumes.
5. Number physical members from zero **within each volume**. Use `m` plus
   eight zero-padded decimal digits. Build each 512-byte header from
   `tar::Header::new_ustar()` with mode 0644, mtime zero, regular type
   ASCII 0, the short name, exact size and recalculated checksum. Leave
   unused fields zero. Pad bodies with zeros to a multiple of 512 and
   end with exactly two zero blocks. Reject links, extension records,
   alternate names, noncanonical headers, nonzero padding and trailing bytes.
6. Media is plain tar. Text uses one gzip stream, level 6, mtime zero,
   OS 255, no filename, comment, extra fields or intermediate flush.
   Use the workspace's locked flate2 Rust encoder with consecutive 64 KiB
   input blocks and one final short block if needed. Check conformance on
   dependency changes. Reject concatenation and expansion beyond the
   declared size or configured cap.

Validate the complete layout before publication. Require every physical
member exactly once, except that multiple logical media paths may point to
the same exact payload. Recompute owner lists. Reject gaps, overlaps, aliases
to partial bytes, overflowing arithmetic, out-of-bounds ordinals and extra
or missing objects. Check offsets against actual header positions. Never
extract to an archive-provided path. On selected reads verify the pinned
object and exact returned range, then each member's length and digest.
A partial read proves only those members. Reject an ignored or truncated
range. Recheck cached content before reuse.

## Bounds

Binary units apply. All limits apply together, before allocation or
transfer. Reject incompatible settings. Charge logical paths and bytes
before deduplication. Apply source limits to the complete release and again
across the selected inputs at dataset publication.

| Scope | Default | Maximum |
| --- | ---: | ---: |
| Manifest / cases section within it | 1 MiB / 256 KiB | Same |
| Collections / distinct task types | 64 / 64 | Same |
| Collection name / description / task type bytes | 64 / 512 / 256 | Same |
| Files / JSONL bytes / separate validation spool | 4,096 / 8 GiB / 8 GiB | Same |
| Assets per role / case | 4 / 12 | 16 / 48 |
| Asset / total per case | 8 MiB / 16 MiB | 16 MiB / 64 MiB |
| Asset paths / bytes | 65,536 / 64 GiB | 1,048,576 / 1 TiB |
| Media owner groups / total volumes | 128 / 2,048 | 512 / 8,192 |
| Expanded target / strict wire and expanded caps each | 64 MiB / 256 MiB | 256 MiB / 1 GiB |
| Root / pages / levels including root | 1 MiB / 4,096 / 2 | Same |
| Inventory including root / individual page | 128 MiB / 1 MiB | 1 GiB / 8 MiB |
| Combined wire volumes plus inventory | 80 GiB | 1,040 GiB |

Collection names match `[a-z][a-z0-9_-]{0,63}` and are unique. Descriptions
are optional and nonblank when present. Task types are nonblank. Count
the cases section from its opening bracket through the last byte of the
manifest. Keep it last. Use positive signed 32-bit case totals within the
source and validation budgets. Keep the evaluator archive, Wasm and README
budgets independent. No case data belongs in the documentation file map.
