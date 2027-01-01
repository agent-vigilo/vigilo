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
