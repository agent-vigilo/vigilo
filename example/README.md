# Evaluation examples

Try the [image editor](image-edit/README.md) for a model-free test of an exact image transformation and its release gate.

## Sentiment evaluation

The [quickstart](https://agentvigilo.com/docs/guides/getting-started) runs this example from the repository root. It starts the Compose services, installs the signed sentiment evaluator with `vigilo evaluator official vigilo/sentiment-basic-en:0.2.0 install`, and walks through validation, execution, and reading the gate result.

| File | What it supplies |
| --- | --- |
| [http/profile.yaml](http/profile.yaml) | A model-free Direct Probe using the [echo endpoint](http/echo.py) and [Compose overlay](../infra/dev/docker-compose.echo.yml). |
| [profile.yaml](profile.yaml) | The llama.cpp target, response mapping, versioned evaluator, and release gate. |
| [dataset.yaml](dataset.yaml) | Two classification cases with the `sentiment_classification` case group. |
| `models/qwen2.5-0.5b-instruct-q4_k_m.gguf` | The model file you supply at this path relative to the repository root. |

With the llama.cpp profile, the Direct Probe worker sends each case to `http://agent:8080/v1/chat/completions` on the Compose network. The agent rewrites the message. The profile maps `choices[0].message.content` to the text that the official `vigilo/sentiment-basic-en:0.2.0` evaluator scores.

The evaluator returns an ordinal label. The profile maps positive to 1, neutral to 0.5, and negative to 0. Each execution needs a score of at least 0.85. The `quality_release` gate also requires complete coverage, no errors or abstentions, and a mean quality score of at least 0.85. See the [normalization reference](../web/docs/configuration/measurement-normalization.mdx) for other measurement types.
