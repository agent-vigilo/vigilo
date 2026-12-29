# Evaluator publication ID v1 conformance vectors

[Machine-readable vectors](vectors.json) · [Archive fixture](../evaluator-companions/README.md)

A publication ID identifies the original signing key, package name, package
version and exact compressed archive. It accompanies the fully qualified
evaluator reference. It carries no authorization or lifecycle state.

## Encoding

Use the following fields in order, without padding, separators or a final
newline. All lengths count bytes. Encode each length as an unsigned 16-bit
big-endian integer. Hash the binary fields directly.

| Field | Encoding |
| --- | --- |
| Format | One byte `01` in hex |
| Original signing key | 32 raw bytes, BLAKE3-256 of the original ML-DSA-87 public key's canonical SubjectPublicKeyInfo DER |
| Name | Two-byte length followed by the exact package name in ASCII |
| Version | Two-byte length followed by the exact semantic version in ASCII |
| Archive | 32 raw bytes, BLAKE3-256 of the complete compressed archive |

Apply **BLAKE3 derive-key mode** to this byte sequence with the exact
UTF-8 context `vigilo evaluator publication id` and 32 output bytes.
The context excludes the backticks and any terminator. The canonical text
is `v1:` followed by 64 lowercase hexadecimal digits. The prefix specifies
the encoding version. It is outside the hashed bytes. Unknown versions,
malformed pins and mismatches fail closed.

For the first example, the two length fields are `0006` and `0005`.
The 80-byte encoding produces
`v1:07226bcee4a55e2e080011ca96484ca918cc24cd595fb9e239a415884699ed06`.

## Input validation

- Preserve the exact signed reference `<namespace>/<name>:<version>` up to
  4,096 bytes. A namespace has 1–128 ASCII letters, digits, dots, hyphens
  or underscores. A package name has one or more ASCII letters, digits,
  hyphens or underscores. The namespace stays in the signed evidence.
- Apply the package's SemVer grammar. Major, minor and patch are unsigned
  64-bit integers. Preserve the original spelling, including case, prerelease
  identifiers and build metadata. Do not trim, normalize, discard build
  metadata or convert through a floating-point representation. Official
  releases additionally require stable three-part versions.
- The encoded length is 69 plus the combined name and version lengths,
  at most 4,162 bytes for a valid reference. Reject ambiguous boundaries,
  malformed lengths, missing bytes or trailing data. The JSON digest fields
  each contain 64 lowercase hex digits. Decode each once before framing.
- Obtain the name and version from the verified package and require agreement
  with the original signed reference. Recompute the key fingerprint and
  archive digest locally. Recompute the ID on import and compare it with
  the expected pin. A name lookup cannot repair a mismatch.

## Proofs and continuity

For publisher signatures, verify the existing signed publication statement
with its original reference. For official releases, verify the original
detached JWS and locate the unique matching signed entry. In each case use
the public key that verified the original publication. Check trust, publisher
ownership, authorization, archive bytes and manifest separately. Offline
derivation alone establishes no right to install or execute a publication.

A namespace alias, local database UUID, repeated signature or newly signed
directory leaves the original ID unchanged. Each alias still needs its own
authorization. Rotation preserves the original publication and evidence.
New versions signed by a replacement key use that key. A different signer
claiming an existing release cannot supersede the original proof by deriving
a new ID. The logical package fingerprint and Wasm digest remain separate.

## Running the vectors

```sh
cargo test --locked --offline -p vigilo --test evaluator_publication_id
```

The JSON file is a container. Its formatting and line endings have no
effect. For each `valid` row, compare both `encoded_hex` and `publication_id`.
The two key fingerprints are synthetic byte patterns. These encoding cases
do not represent authorized releases. The Rust test also generates two
disposable keys and verifies real signatures locally.

`archive_hex` contains the compressed [companion example](../evaluator-companions/README.md).
The archive digest matches its [original statement](../evaluator-companions/publication.txt).
For `changed-gzip-mtime`, replace byte 4 (zero-based) with `01`. Both
archives expand to the same tar bytes. The pair `boundary-a` and
`boundary-b` would collide under simple concatenation. The 256-byte name
exercises the high length byte.

Apply each `reject_overrides` edit independently to the first valid row.
Reject malformed input fields before hashing. For an edited publication
ID, require exact equality with the canonical ID recomputed from the other
inputs. One edit deliberately supplies a well-formed pin for a different
signer.
