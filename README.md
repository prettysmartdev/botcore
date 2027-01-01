<p align="center">
  <img src="docs/assets/brand/botcore-banner.svg" width="640" alt="botcore: durable persistent agent framework">
</p>

<p align="center">
  <a href="https://github.com/prettysmartdev/botcore/actions/workflows/ci.yml"><img src="https://github.com/prettysmartdev/botcore/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/prettysmartdev/botcore/releases"><img src="https://img.shields.io/badge/release-v0-orange" alt="Release: v0"></a>
  <img src="https://img.shields.io/badge/status-alpha-yellow" alt="Status: alpha">
</p>

# botcore - durable persistent agent framework

This project provides a framework for building your own durable persistent agent system. **It handles all input and output for a multi-tenant fleet of agent harnesses while guaranteeing durability and scalability**. Specifically, botcore solves:

1) **Durability**: using a Postgres or SQLite database as the source of truth, botcore maintains a durable record of every turn, tool call, and question/answer that an agent runs to allow recovering and continuing any session that dies for any reason.

2) **Scalability**: the botcore server is a stateless, horizontally-scalable service that can manage many thousands of agent sessions concurrently across many co-located tenants while handling a very large number of writers and readers asynchronously.

3) **Multiplayer at scale**: a very large number of users or services can be writing and reading from botcore threads without your app needing to manage access control, queueing, fairness, delivery guarantees, subthreading, crash recovery, etc.

botcore is a **stateless Go service** in front of Postgres or SQLite. It queues turns, manages the mapping of threads to pools of stateful harness processes, stores every input and output event, and streams agent output to subscribed readers. Agent harnesses run in pools, controlled by botcore 'runners'. Runners are provided for common protocols like OpenResponses and ACP, or can be custom made via the botcore SDK.

> **Status:** early alpha. See [what works](docs/status.md#what-works) and [what isn't there yet](docs/status.md#what-isnt-there-yet).

## What your team can build

- **Agents that work for hours or days.** A crash, a deploy or a lost host doesn't end the session. Another runner takes the thread over, and with a replayable runtime it reuses every step that finished.
- **Agents that wait for people.** An agent can ask for an approval and stop. With a runtime that can park, it holds no process while it waits, and continues when the answer arrives.
- **Conversations with many participants.** Several people and services can write to one thread and follow it live. A reader that loses its connection picks up where it left off.
- **Agents that delegate.** A thread can spawn subthreads and collect their results. You can follow or cancel the whole tree at once.
- **One platform for different agents.** Custom agents, model endpoints and ACP agents share the same queue, history and access rules, in Go or TypeScript.

## Problems you don't have to solve

| Problem | How botcore handles it |
|---|---|
| A process dies in the middle of a turn | Its lease runs out, 30 seconds later by default, and another runner takes over. The old one can no longer write to the thread. |
| A retry could charge a customer twice | Mark the step `once`. botcore never repeats it on a guess, and tells the agent if the outcome is unknown. |
| One busy tenant holds up the rest | Runners take work from tenant to tenant, and each tenant has a limit on unfinished turns. |
| Customers must not see each other's threads | Every thread belongs to a tenant. Tokens and grants limit who can read, write or approve. |
| Load outgrows one server | Add botcore instances in front of Postgres, and add runners separately. Your database sets the ceiling. |
| Your app and the agent queue disagree | A Go app that shares botcore's database can submit a turn in its own transaction. Either both commit or neither does. |

Recovery depends on the runtime. An ACP agent can't replay a turn, so a crash loses the turn it was working on, and the thread continues with the next one. [Agent runtimes](aspec/genai/agents.md) lists what each runtime guarantees.

## Fits what you already run

Keep your agent code, your models and your sandboxes. Runners dial in to botcore, so they need no inbound port. Start with SQLite on a laptop, and use Postgres when you need more than one instance. On Kubernetes, a Helm chart and an operator handle upgrades and scale runners by what is queued.

## Get started

Nothing is released yet, so for now you build from a clone. The quickstarts say how.

| I want to | Read |
|---|---|
| Get a first reply from an agent | Quickstart for [Go](docs/quickstart-go.md) or [TypeScript](docs/quickstart-typescript.md) |
| Talk to Claude Code, Codex or aw through botcore | [Local agents](examples/local/): `botcore dev --run examples/local` in a clone |
| Install botcore or run it as a service | [Install and run](docs/install.md) |
| Connect my own agent | [Write a runner](docs/runners.md) |
| Connect an app or a web front end | [Connect your app](docs/apps.md) |
| Run it in production | [Kubernetes](docs/kubernetes.md), [operations](aspec/devops/operations.md), [traces and metrics](docs/telemetry.md) |
| Understand the design | [Foundation and vocabulary](aspec/foundation.md), [architecture](aspec/architecture/design.md), [security](aspec/architecture/security.md) |
| Work on botcore itself | [Local development](aspec/devops/localdev.md) |

## License

[Apache 2.0](LICENSE)
