# Evaluators

Core Generative AI evaluators.

Guide: [Creating Evaluators](https://agentvigilo.com/docs/guides/creating-evaluators)

Scoped guidance: `evaluators/AGENTS.md`

Each evaluator is sourced as an independent Rust library crate.
**Deterministic (Code Scorer)** and **Model-as-a-Judge** describe evaluator types;
both implement the same `input`/`output` ABI. The harness obtains target evidence,
and host policy normalizes measurements and applies gates. The bundled sentiment
evaluator is a Code Scorer. See the
[canonical vocabulary](https://agentvigilo.com/docs/glossary#harnesses-and-evaluators).

## Official evaluators

| Evaluator | Measurement | Optional cases |
| --- | --- | --- |
| [Image Exact](image-exact/README.md) | Binary equality of decoded pixels | Rotation, reflection, cropping and identity |
| [Sentiment Basic EN](sentiment-basic-en/README.md) | English sentiment label | None |

## Build Instructions

Build evaluators for the WASI Preview 2 target (`wasm32-wasip2`).

### Prerequisite

```bash
rustup target add wasm32-wasip2
```

### Test local source

From a checkout with a lockfile, cache dependencies once and run a sample.

```bash
cargo fetch --locked --manifest-path evaluators/image-exact/Cargo.toml --target wasm32-wasip2
vigilo evaluator dev evaluators/image-exact
vigilo evaluator dev evaluators/sentiment-basic-en
```

The CLI builds offline and runs `example-input.json` without a deployment.
Check `data.output.outcome` for the raw measurement or abstention. A valid
`false` measurement exits successfully. Only build trusted source because
Cargo build scripts and procedural macros run with host permissions.

To inspect case IDs without a build, run
`vigilo evaluator dev evaluators/image-exact --all-collections --list-cases`.
See [local collection tests](../web/docs/guides/creating-evaluators.mdx#test-local-collections)
for the fixture format, response paths and assertion rules.

### Build (Dev)

```bash
cargo build --manifest-path "evaluators/<evaluator-name>/Cargo.toml" --target wasm32-wasip2
```

Output:

- `target/wasm32-wasip2/debug/<crate_name>.wasm`

### Build (Release)

```bash
cargo build --manifest-path "evaluators/<evaluator-name>/Cargo.toml" --target wasm32-wasip2 --release
```

Output:

- `target/wasm32-wasip2/release/<crate_name>.wasm`

### Build Any Evaluator

Replace `<evaluator-name>` with the evaluator crate directory/name. Artifact
filenames use underscores in place of hyphens, for example
`sentiment_basic_en.wasm`.

Example:

```bash
cargo build --manifest-path "evaluators/sentiment-basic-en/Cargo.toml" --target wasm32-wasip2 --release
```

## License

Public evaluator implementations and templates in this directory are licensed
under [Apache 2.0](https://github.com/agent-vigilo/vigilo/blob/main/evaluators/LICENSE).
The Vigilo engine has a separate FSL-1.1-ALv2 license.
