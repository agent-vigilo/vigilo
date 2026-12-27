# Evaluator Crate Guidance

These rules add to the root guidance for crates under `evaluators/`.

## Licensing

- Public evaluators and templates here use Apache-2.0, governed by `LICENSE` in
  this directory. Keep crate-local license copies and metadata consistent with it.
- Evaluator collection releases carry this Apache license, not the engine license.

## Crate Contract

- One crate implements one evaluator component through one primary `evaluate`
  entrypoint. Keep evaluator logic self-contained.
- Include `Vigilo.toml` and `example-input.json` in the crate root.
- Use **Deterministic (Code Scorer)** for repeatable code-based measurement and
  **Model-as-a-Judge** for model-based assessment. Both use the same evaluator ABI;
  the harness obtains target evidence and host policy owns normalization/gates.
- Make Code Scorer results repeatable for identical declared inputs/dependencies.
  For Model-as-a-Judge and other intentionally nondeterministic behavior, document
  its sources and control external dependencies in tests.
- Implement the current contract from `vigilo/wit/evaluator/v1.0.0/evaluator.wit`.
  Evaluator crates select an ABI but never contain host adapters or compatibility
  dispatch; those remain under `vigilo/src/evaluator_abi/`.
- Read canonical evaluator `input` fields and return canonical `output`. Do not
  introduce alternate envelope or entrypoint names.
- Return one primary raw `binary`, `numeric`, or `ordinal` measurement, or an
  abstention, plus zero or more diagnostics. Dimension, normalization, threshold,
  weight, ordinal utility, and blocking policy belong outside evaluator code.

## Verification

- Run `vigilo evaluator dev DIRECTORY` on trusted source with a lockfile,
  cached dependencies and the `wasm32-wasip2` target. Check the raw outcome.
  Use `--input` or `--input-file` to override `example-input.json`.
- For bundled cases, use `--collection NAME --list-cases` to obtain resolved
  IDs. Keep local fixture rows and observed responses under `DIRECTORY/dev/`.
  Run `--collection NAME` to check assertions. Never reference local fixtures
  from README links, collection sources or published assets.
- Verify the published artifact separately with
  `vigilo evaluator EVALUATOR_ID test --input-file DIRECTORY/example-input.json`.
- Bump the evaluator version before publishing a changed contract shape.

## References

- Example and template: `evaluators/sentiment-basic-en/README.md`
- Creation guide: `web/docs/guides/creating-evaluators.mdx`
- Normalization policy: `web/docs/configuration/measurement-normalization.mdx`
