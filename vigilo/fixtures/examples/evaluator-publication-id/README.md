# Evaluator publication ID v1 conformance vectors

[Machine-readable vectors](vectors.json) · [Companion example](../evaluator-companions/README.md)

The publication ID identifies a verified package. The same logical package
has the same ID across namespaces, signers and tar or gzip layouts. The
ID confers no authority. Verify the signature over the exact archive
commitment and signed reference separately. Recompression requires a new
signature.

## Encoding

Hash the following frame once with BLAKE3 derive-key mode and the exact ASCII
context `vigilo evaluator package fingerprint v1` without a terminator.
Render the 32 output bytes as 64 lowercase hex digits prefixed with `v1:`.
The context is a constant. There is no second package digest in the frame.

Use the validated, typed TOML manifest. All integers are big-endian.
A string is a u32 byte length followed by exact UTF-8, without normalization.
A digest is 32 raw bytes decoded from 64 lowercase hex digits. An optional
value starts with byte 00 for absence or 01 followed by the value for presence.
Lists start with a u32 count followed by elements in declared order.
Maps start with a u32 count followed by string keys and their values in
unsigned UTF-8 key order. Missing tags, metadata and files are empty.
Concatenate these fields without padding or separators.

| Order | Fields |
| --- | --- |
| 1 | Byte 01, format string |
| 2 | Name string, exact version string including build, optional description string, list of tag strings, map of metadata values |
| 3 | Artifact path string, verified Wasm digest |
| 4 | WIT package, world, interface and version strings, contract digest |
| 5 | Map of file paths to verified digests |
| 6 | Optional cases summary containing u64 inventory bytes, inventory digest, u64 root bytes, root digest, list of task type strings, list of collections |

Each collection contains a name string, optional description string, u32
file count, u32 case count and list of u32 task indexes.

Each metadata value begins with a one-byte hexadecimal tag.

| Tag | Payload |
| --- | --- |
| 01 | String |
| 02 | Boolean byte 00 or 01 |
| 03 | Two's complement i64 |
| 04 | IEEE 754 binary64 preserving signed zero, with every NaN encoded as 7ff8000000000000 |
| 05 | List of tagged values |
| 06 | Map of tagged values |
| 07 | Local date as u16 year, month byte, day byte |
| 08 | Local time as hour, minute and second bytes, then u32 nanoseconds |
| 09 | Local date and time payloads without inner tags |
| 0a | Local date and time payloads followed by signed i16 offset minutes, with Z encoded as zero |

## Checking implementations

For each valid row, parse `manifest` as TOML. Use the top-level `wasm_hex`
unless the row overrides it. Files contain exact UTF-8 text. The companion
row uses the linked example. Check both the complete `encoded_hex` frame
and the resulting `publication_id`. JSON formatting is irrelevant.

Four pairs intentionally have identical IDs. They cover implicit defaults,
map order, NaN sign and equivalent UTC offsets. The boundary names and
versions would collide under naive concatenation. The longest name forms
a 4096-byte reference with a one-byte namespace.

Apply each rejection independently. For proof inputs use the bare reference
`fixture/sample:1.0.0` and two 32-byte zero digests as syntactic controls.
For ID checks use the minimal package. The last override is a well-formed ID
for the companion package and must fail equality with the minimal package.

## Registry conformance

The [registry service tests](../../../tests/evaluator_registry_services/identity.rs)
use the 27 standalone manifests with a compiled evaluator component.
They replace the Wasm digest in both the manifest and the frozen frame.
Hashing that adjusted frame gives an independent expected ID for the
actual component bytes. The artifact variation adds an empty custom section.
The tests compare the library and CLI with direct publication, presigned
upload, persisted releases and authenticated retries. Equivalent frames
under another namespace must conflict.

The [companion publication test](../../../src/evaluators/postgres_tests.rs)
uses a runnable evaluator and generated collections to check that the
package ID survives an interrupted publication and retrieval. The linked
companion example above fixes the exact companion encoding separately.
