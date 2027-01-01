# Official evaluator signer public keys

`vigilo-evaluators-signer.pem` contains the trusted ML-DSA-87 public keys for
official evaluator setup manifests. Export each key as a PEM `PUBLIC KEY`
block. Include both trusted public keys during a signing-key rotation.

The build embeds this file in Vigilo. Builds without the file can use
`vigilo setup --skip-evaluators` for database-only setup.

The official discovery and installation commands also require
`vigilo-directory-signer.pem` for signed directory snapshots. The publisher
set in `vigilo-evaluators-signer.pem` verifies original version records and
catalogs. Provision each set independently before building. Each accepts
one through eight ML-DSA-87 public keys in at most 32 KiB. Missing trust
disables these commands. A mirror cannot supply either trust set.
