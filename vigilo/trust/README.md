# Official evaluator signer public keys

`vigilo-evaluators-signer.pem` contains the trusted ML-DSA-87 public keys for
official evaluator setup manifests. Export each key as a PEM `PUBLIC KEY`
block. Include both trusted public keys during a signing-key rotation.

The build embeds this file in Vigilo. Builds without the file can use
`vigilo setup --skip-evaluators` for database-only setup.
