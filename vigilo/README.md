# Vigilo

**Evaluation infrastructure for AI agents.**

> **Warning: pre-v1 release — API subject to change**
>
> Expect instability and breaking changes between pre-v1 releases. Public APIs,
> CLI commands, configuration formats, and storage schemas can change. Only
> the latest beta release receives fixes. Pin the version you deploy and review
> release notes before updating.

Test your agents against your own cases and criteria. Inspect failures, compare
results, and use pass/fail gates to decide what ships.

[Get started](https://agentvigilo.com/docs/guides/getting-started) ·
[Documentation](https://agentvigilo.com/docs/) ·
[GitHub](https://github.com/agent-vigilo/vigilo)

## What You Get

- **Release gates:** define evaluation criteria and use the results in your CI or
  deployment workflow.
- **Durable runs:** distribute work across workers, retry failures, and retain
  results for inspection and export.
- **Versioned evaluators:** use core evaluators or publish your own sandboxed
  WebAssembly components. Runs retain their exact evaluator versions.
- **Self-hosted infrastructure:** run evaluations on your own infrastructure with
  PostgreSQL, RabbitMQ, and S3-compatible object storage.

## Install

```bash
cargo install vigilo --locked
vigilo --help
```

This crate installs the `vigilo` command, including coordinator and worker modes.
It also exposes typed operations for Rust hosts.

## Run Your First Evaluation

Follow the [getting-started guide](https://agentvigilo.com/docs/guides/getting-started)
to start the local services, configure an agent endpoint, and run the example.
Bring your test cases, choose your evaluators, and define the criteria for passing.

`vigilo setup` applies pending migrations and validates database placement.
Install a signed evaluator separately with the registry configured, for example
`vigilo evaluator official vigilo/sentiment-basic-en:0.2.0 install`.
See [official releases](https://agentvigilo.com/docs/guides/publishing#discover-and-install-official-releases)
for trust requirements, dry runs and pinned offline installation.

## Rust Integration

`vigilo::operations::Client` provides typed standalone run operations, status and
results summaries using shared lazy database pools. `HostedRuntime` creates caller,
coordinator and worker handles with explicit host resource and database bindings.
The caller owns its runtime and presentation. See
[release compatibility](https://docs.rs/vigilo/latest/vigilo/operations/#release-compatibility)
and the [library boundary and example](https://agentvigilo.com/docs/architecture/structure/components/vigilo/).

## Explore

- [Harnesses and evaluators](https://agentvigilo.com/docs/glossary#harnesses-and-evaluators)
- [CLI reference](https://agentvigilo.com/docs/guides/cli-reference)
- [Create evaluators](https://agentvigilo.com/docs/guides/creating-evaluators)
- [Publish evaluators](https://agentvigilo.com/docs/guides/publishing)
- [Security and post-quantum deployment](https://agentvigilo.com/docs/architecture/security)
- [Architecture](https://agentvigilo.com/docs/architecture/structure/)
- [Report an issue](https://github.com/agent-vigilo/vigilo/issues)

## License

Source-available under [FSL-1.1-ALv2](https://github.com/agent-vigilo/vigilo/blob/main/LICENSE).
Internal use and self-hosting are permitted; competing commercial offerings are
restricted by the license. Each version becomes available under Apache 2.0 two
years after it is first made available.

Evaluator interface definitions under `wit/` are separately licensed under
[Apache 2.0](https://github.com/agent-vigilo/vigilo/blob/main/vigilo/wit/LICENSE),
as are the repository's public evaluators and templates.
