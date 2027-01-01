# Sentiment Basic EN Evaluator

Basic English-only lexicon sentiment evaluator for Agent Vigilo.

Use this crate as a single-evaluator template. See
[Creating Evaluators](https://agentvigilo.com/docs/guides/creating-evaluators).

This evaluator is a **Deterministic (Code Scorer)**: identical declared evidence
and configuration produce the same lexicon measurement. The harness obtains target
evidence; this evaluator measures it. Host policy owns normalization and gates.
See the [component vocabulary](https://agentvigilo.com/docs/glossary#harnesses-and-evaluators).

## Input

The evaluator consumes explicitly mapped `text/plain` message parts in
`input.response-evidence.items`, preserving message and part order. Parts are
separated by newlines before lexicon scoring. Other media and tool events are not
scored. Missing, empty, or whitespace-only mapped text is an evaluation error;
the case prompt and `actual.text` are never substitutes.

Set `harness.response.source` to select the answer, for example `text` for
`{"text":"Great service"}` or `choices[0].message.content` for a chat response.
See [Response Mapping](https://agentvigilo.com/docs/configuration/run-profile#explicit-response-contracts).

## Limitations

- This evaluator is intentionally basic and intended for example/template use.
- Language handling is advisory and tuned for English terms only.
- It uses a small fixed lexicon and does not perform advanced linguistic analysis.

## Evidence Requirements

The `requirements` export requires mapped items and `text/plain` content.
Inline text and explicitly mapped body ranges or decoded resources are supported.
Resource reads use the host's invocation-scoped handles in chunks of at most 64 KiB.
Combined text is limited to 4 MiB and must be UTF-8. JSON-looking text is scored as
literal text; it is never parsed for another answer field.

## Output

The evaluator returns a structured `output` object:

- `output.evaluator`: identity metadata (`namespace`, `name`, `version`)
- `output.outcome`: one raw ordinal sentiment measurement
- `output.diagnostics`: supporting observations (this evaluator emits one)
- `output.metadata_json`: JSON string with approach, language scope, and maturity hints

The output includes:

- `measurement`: ordinal sentiment label (`positive`, `neutral`, or `negative`)
- diagnostic `severity`: `medium` for negative, otherwise `none`
- diagnostic `category`: `sentiment_classification`
- `evidence_json`: JSON string with `label`, `score`, matches, and evaluated text
- `tags`: includes `basic` and `english-only` to make scope explicit

The scorer splits on non-alphanumeric characters and lowercases ASCII
letters. Each positive lexicon match adds one and each negative match
subtracts one, counting repeats. The sign of the sum selects the label.
Ties and text with no matches are neutral. Negation has no special handling.
A negative label is a valid measurement. Unusable evidence is an error.

The 4 MiB text ceiling is fixed. The worker settings
`runtime.worker.wasm.max_memory_bytes`, `fuel_per_evaluation` and `timeout_ms`
can stop evaluation earlier. Tokenization and diagnostics also consume memory.

The run profile maps those labels to scores and owns the pass threshold,
dimension, weight, requiredness, and blocking behavior.

## Build

```bash
cargo build --manifest-path evaluators/sentiment-basic-en/Cargo.toml --target wasm32-wasip2 --release
```

## Package And Publish

```bash
vigilo evaluator package evaluators/sentiment-basic-en --release \
  --output sentiment-basic-en-0.2.0.tar.gz
```

Packaging uses the source manifest and prebuilt Wasm without a database.
To publish the archive, set `DATABASE_URL` and sign it for
`vigilo/sentiment-basic-en:0.2.0` with a registered publisher key. See
[Sign and Publish an Archive](https://agentvigilo.com/docs/guides/publishing#sign-and-publish-an-archive).

## Test

From the repository root, install the signed version and try both examples.

```bash
vigilo evaluator official vigilo/sentiment-basic-en:0.2.0 install
vigilo evaluator 'vigilo/sentiment-basic-en:0.2.0' test --input-file evaluators/sentiment-basic-en/example-input.json
vigilo evaluator 'vigilo/sentiment-basic-en:0.2.0' test --input-file evaluators/sentiment-basic-en/example-negative.json
```

The first test returns `positive` with a lexicon score of 2 for “Great”
and “fast”. The second returns `negative` with a score of −2 for “Terrible”
and “slow”. A profile requiring positive sentiment passes only the first.

This evaluator has no optional case collections and requests no case assets. The example file includes a `response` fixture with a UTF-8 `body`, optional
`content_type`, and explicit `configuration`. The test command applies that mapping
and installs fresh host resources, without calling an agent. It does not accept
live resource handles from JSON.

## License

Public evaluator implementations and templates in this directory are licensed
under [Apache 2.0](https://github.com/agent-vigilo/vigilo/blob/main/evaluators/LICENSE).
The Vigilo engine has a separate FSL-1.1-ALv2 license.
