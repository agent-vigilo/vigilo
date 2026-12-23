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
