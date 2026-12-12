[![Build](https://github.com/agent-vigilo/vigilo/actions/workflows/build.yaml/badge.svg?event=pull_request)](https://github.com/agent-vigilo/vigilo/actions/workflows/build.yaml)
[![Coverage Status](https://codecov.io/gh/agent-vigilo/vigilo/graph/badge.svg?token=CL93O7DW9C)](https://codecov.io/gh/agent-vigilo/vigilo)
[![Crates.io](https://img.shields.io/crates/v/vigilo.svg)](https://crates.io/crates/vigilo)
[![Documentation](https://img.shields.io/badge/docs-agentvigilo.com-blue.svg)](https://agentvigilo.com/docs/guides/getting-started)
[![FSL-1.1-ALv2 licensed](https://img.shields.io/badge/license-FSL--1.1--ALv2-blue.svg)](LICENSE)

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="web/static/img/logo-dark.svg" />
    <img src="web/static/img/logo.svg" alt="Agent Vigilo logo" width="160" height="95" />
  </picture>
</p>

# Agent Vigilo

**Distributed evaluation and release gates for AI agents.**

Run the cases you care about before shipping a new prompt, model, or tool.
Vigilo tests them against your agent, records what happened, and gives your
release pipeline a pass or fail based on the criteria you set.

For a support agent, you might check that it escalates the right requests and
returns the fields your app expects. Run those checks locally while developing
an evaluator, then run them across workers on your own infrastructure.

## Start Here

- **[Docker Compose quickstart](https://agentvigilo.com/docs/guides/getting-started#docker-compose-quickstart)** gets you to your first evaluator result in about five minutes with cached images and a cached build.
- **[Use your own services](https://agentvigilo.com/docs/guides/getting-started#use-your-own-services)** by installing the CLI and pointing `System.toml` at your service bindings.

## Why It Matters

- **Gate deployments.** Set thresholds for the behavior that matters to your
  release. The scorecard shows which rules passed or failed.
- **Run evaluations across workers.** Runs use immutable datasets and plans.
  PostgreSQL tracks progress while RabbitMQ distributes work.
- **Publish versioned evaluators.** Package your own checks as WASI Preview 2
  WebAssembly components against a versioned WIT contract.
- **Isolate evaluator code.** The Wasmtime sandbox and host limits bound
  instructions, memory, execution time, logging, and concurrency.
- **Protect evaluation traffic.** Use post-quantum TLS on supported standalone
  connections. [Verified connections](web/docs/architecture/security.mdx#verified-connections).
- **Recover event delivery.** A durable outbox tracks pending events. Publisher
  confirms and idempotent processing support safe retries.

## Harnesses And Evaluators

Use a **Direct Probe (Direct Execution of Target Agent)** to call an agent and
capture its response. Use a **Delegated Trial (Harness-Orchestrated Session)**
when a separate harness drives the interaction and returns evidence. Both
support inline or polling completion through the CLI and callback completion
through the library.

A **Deterministic (Code Scorer)** evaluator applies repeatable checks. A
**Model-as-a-Judge** evaluator uses a model to assess the evidence. The run profile
determines how those measurements count toward a release decision. [Harness and evaluator glossary](https://agentvigilo.com/docs/glossary#harnesses-and-evaluators).

## How Results Are Calculated

An evaluator returns a measurement or an abstention and can attach diagnostics.
The profile controls how measurements are normalized and weighted, which checks
are required, and which failures can block a pass. If a required measurement is
unavailable or invalid, the execution records an error and withholds its score.

An execution passes when its required measurements are complete, its aggregate
meets `min_execution_score`, and it satisfies the configured blocking policy.
Run gates can enforce dimension or evaluator thresholds across the full run or
for selected case groups and tags. The coordinator builds the scorecard from
bounded shard summaries.

A run settles once all chunks are accounted for, including when retained
results are partial. The gate fails when a required coverage or scoring rule
fails. Admission conflicts can stop a run before dispatch.

See [Measurement Normalization](web/docs/configuration/measurement-normalization.mdx)
for copyable binary, numeric, curve, threshold, and ordinal policy examples.

## Explore the Docs

- [CLI reference](https://agentvigilo.com/docs/guides/cli-reference): canonical commands for evaluators, runs, databases, and rebalancing.
- [Architecture overview](https://agentvigilo.com/docs/architecture/structure/): containers, components, flows, and state diagrams.
- [Scale-out and shard migration](https://agentvigilo.com/docs/architecture/scaling): 128 logical run shards and expansion guidance.
- [Worker runtime](https://agentvigilo.com/docs/architecture/structure/components/worker/): chunk claiming, evaluator execution, and result persistence.
- [Runtime settings](https://agentvigilo.com/docs/configuration/runtime-settings): service connections, TLS policy, and worker limits.
- [Outbox lifecycle](https://agentvigilo.com/docs/architecture/state/outbox-lifecycle/): durable event publication and retry behavior.
- [Create an evaluator](https://agentvigilo.com/docs/guides/creating-evaluators) and [publish it](https://agentvigilo.com/docs/guides/publishing) to measure your own criteria.
- [Evaluator compatibility](https://agentvigilo.com/docs/guides/evaluator-compatibility): versioned WIT ABIs, host adapters, and immutable run pinning.

## Core Stack

| Technology | Role in Vigilo |
| --- | --- |
| Rust and Tokio | The CLI, coordinator, and workers use Rust, with Tokio for asynchronous I/O. |
| PostgreSQL and SQLx | PostgreSQL stores run state, work leases, and results. SQLx handles queries and migrations. |
| RabbitMQ | Delivers queued evaluation work to workers. |
| S3-compatible object storage | Stores datasets, run plans, and evaluator artifacts. |
| Wasmtime, WASI Preview 2, and WIT | Wasmtime runs WASI Preview 2 evaluator components in a sandbox. WIT defines their interface. |

## Project Status

Agent Vigilo is in beta. We're working toward a v1 that teams can rely on to
evaluate their agents and decide what ships.

- **Repeatable evaluations.** Reuse the same cases, evaluator versions, and
  scoring rules after a prompt or model change.
- **Release decisions backed by evidence.** Make failed cases easy to investigate
  and verify that gates follow the configured policy through worker restarts,
  retries, and partial results.
- **A clear path to self-hosting.** Go from the Docker Compose example to running
  Vigilo on your own services with documented setup and verification steps.

See the [beta release policy](https://agentvigilo.com/docs/releases#beta-maintenance)
for current maintenance and versioning guidance.

## License

Agent Vigilo is source-available under the [Functional Source License, Version 1.1,
ALv2 Future License (FSL-1.1-ALv2)](LICENSE). Internal use and self-hosting are
permitted; competing commercial offerings are restricted by the license. Each
version becomes available under Apache 2.0 two years after it is first made available.

Public evaluators and templates under [`evaluators/`](evaluators/LICENSE), and
interface definitions under [`vigilo/wit/`](vigilo/wit/LICENSE), are licensed under
Apache 2.0. They can be used, modified, and redistributed commercially under those
terms. Independently authored evaluators choose their own licenses.

The root `LICENSE` governs the remaining repository-owned content. Crate-local
license copies and evaluator collection licenses are checked against their
respective authoritative license files in CI. Third-party components retain their
own licenses.

[Development checks](CONTRIBUTING.md#development-checks) · [Crate releases](.github/RELEASING.md)
