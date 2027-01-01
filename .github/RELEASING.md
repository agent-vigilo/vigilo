# Releasing Vigilo

**Build** runs on pull requests to `main`. Publishing a GitHub release tagged
`vX.Y.Z` runs **Publish Vigilo Crate**. It checks the tag against
`vigilo/Cargo.toml` and reuses a successful **Build** only if it tested the exact
tagged commit. If verification is missing, the release runs **Build** before
publishing any artifacts. The workflow builds the packaged CLI, applies its embedded
migrations twice to a clean PostgreSQL database with registry access disabled,
and checks invalid placement and an empty evaluator registry before publishing
the crate. Evaluator releases have a separate signing and publication process.

Configure the GitHub environment `crates-io` with the required reviewers and
release-tag deployment restrictions for your repository. Add the secret
`CARGO_REGISTRY_TOKEN` with a crates.io token authorized to publish `vigilo`.
The token is exposed only to the publish step. Referencing an environment in the
workflow does not configure its protection rules.

Release procedure:

1. Commit the release changes, including the crate version and lockfile. Run
   `bash scripts/testing/distributed-e2e.sh --coverage all` on that commit
   before pushing it.
2. Wait for the pull request's **Build** to pass, then merge it.
3. Tag the landed commit as `vX.Y.Z` and publish its GitHub release.
4. Approve the `crates-io` environment deployment when required, then check the
   publish job's result.

Rerunning the job skips a version already present on crates.io. Registry errors
fail the job instead of being treated as an absent version. To verify locally
without uploading, run `cargo publish -p vigilo --dry-run --locked`.

To repeat the database check locally, make sure Docker has the
`postgres:16-alpine` image and run
`bash scripts/testing/packaged-setup.sh PATH_TO_PACKAGED_VIGILO`.

## Prepare official evaluators independently

Use separate build and signing environments. The following steps produce
local files only. Do not give the builder signing keys or registry access.

1. In the reviewed source checkout, run the evaluator's library tests, build
   its locked release component for `wasm32-wasip2` and package that exact
   version. For example, run the following from the repository root.

   ```bash
   cargo test --locked -p sentiment-basic-en --lib
   cargo build --locked -p sentiment-basic-en --target wasm32-wasip2 --release
   vigilo evaluator package evaluators/sentiment-basic-en --release --output scorer.tar.gz
   ```

   Transfer the archive as `PREPARED/<archive_blake3>.tar.gz` and any
   original sidecar directory as `PREPARED/<archive_blake3>.tar.gz.cases`.
   Keep the sidecar contents unchanged. Supply every retained version,
   including withdrawn releases.

2. Review the inventory independently of the build output. Use a JSON object
   keyed by exact `vigilo/name:version`. Each value contains `source_commit`
   (40 lowercase hex digits), `archive_blake3`, `publication_id` and `state`
   (`active`, `deprecated`, `yanked`, `disabled` or `removed`). Check each
   revision, README, sample input, license, version and disposition. For every
   historical catalog version also include its reviewed `original` proof
   descriptor with `signer_id`, `body`, `signature` and `manifest`. Store the
   original body and detached signature under their respective bare BLAKE3
   digests in `EVIDENCE`. A complete reviewed historical seed is required.

3. In the trusted signing checkout, build the verifier before mounting keys.
   Use Python 3.11+, `b3sum` and OpenSSL with ML-DSA-87 support. Run
   `python3 -B scripts/releases/qualify_evaluator_candidates.py -v` with
   disposable keys before using the protected workspace.

   ```bash
   cargo build --locked -p vigilo --features release-verifier --example release_verifier --target-dir target
   ```

   Supply independent publisher and directory PEM files. Keep the persistent
   workspace private and preserve it across retries. Only one process should
   own the new output path. Use a trusted parent outside the input directories.

   ```bash
   common=(--review "$REVIEW" --prepared "$PREPARED" --evidence "$EVIDENCE"
           --workspace "$WORKSPACE" --publisher-trust "$PUBLISHER_TRUST"
           --directory-trust "$DIRECTORY_TRUST")
   python3 -B scripts/releases/stage_evaluators.py "${common[@]}" \
     --publisher-key "$PUBLISHER_KEY" --directory-key "$DIRECTORY_KEY" \
     --output "$OUTPUT"
   ```

   Add `--include-cases` for a separate case source. The scorer mirror always
   excludes case payloads. The command prints the local checkpoint pin.
   Once the local checkpoint exists, export it again without signing keys
   using `--snapshot "$PIN"` in place of both key arguments and a new output
   directory. A failed export can leave the verified local checkpoint intact.

4. In a clean verification environment, use a CLI built with the independently
   provisioned trust sets. Check the scorer selection against the approved
   inventory and test installation, replay and the README examples in an
   isolated registry. Check bundled cases with `official_case_directory`
   pointing to the separate `cases` directory.

   ```bash
   (cd "$OUTPUT" && b3sum --check BLAKE3SUMS)
   vigilo evaluator official install --all --dry-run \
     --from-dir "$OUTPUT/mirror" --snapshot "$(cat "$OUTPUT/snapshot")"
   ```

   `BLAKE3SUMS` covers the license and snapshot file. The signed proofs bind
   the mirror content. Open `site/index.html` to check the searchable directory
   and version links. Keep the signed mirror, optional cases and static site
   together by pin. Never distribute the signing workspace or key files.
