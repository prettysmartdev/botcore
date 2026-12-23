# botcore

A persistent runtime for agents. botcore is a stateless Go service in front of Postgres or SQLite. It queues turns, decides which process owns a thread, stores every output event and streams it to any number of readers. Agent code runs in your own processes, called runners, through one SDK.

> **Status:** nothing is implemented yet. [`aspec/`](aspec/) describes the finished system, and the [issues](https://github.com/prettysmartdev/botcore/issues) track the first minimal version.

## How it works

- **Thread:** one conversation with one agent. It runs one turn at a time.
- **Turn:** one unit of work sent to a thread, queued in the database until a runner finishes it.
- **Runner:** your process. It dials in to botcore, so it needs no inbound port, and holds a lease on each thread it runs.
- **Step:** one model or tool call inside a turn. Its result, events and refs commit together, and a rerun reuses finished steps.
- **Ref:** an opaque pointer a runtime saves so it can restore an agent. What it points to is not botcore's concern.

The database is the source of truth. The message bus, warm agent instances and connected readers are caches, and all of them can be rebuilt from it.

## Three corners you can swap

| Corner | Options |
|---|---|
| Storage | Postgres or SQLite, with a built-in turn queue behind a queue interface |
| Agent runtime | Custom, Agent Client Protocol (ACP), Open Responses, Google AX |
| I/O | Client and front-end SDK, a choice of message bus, bridges to pg-boss, DBOS and River |

## One SDK

The SDK has the same three parts in Go, TypeScript and Rust:

| Part | Does |
|---|---|
| Runtime | Runs agents |
| Client | Submits turns and reads output, for one thread, a tree of threads or a whole tenant tier |
| BFF | Helps a front-end backend turn its login into a grant and send events to browsers |

## What survives a crash

| What dies | What is lost |
|---|---|
| The bus, a botcore instance or a reader | Nothing |
| A runner with a replayable runtime | Up to a second of text. The current model call runs again. |
| A runner with an ACP agent | Up to a second of text, and the turn. The next turn works. |

A step marked `once`, such as a payment, is never repeated on a guess. If its outcome is unknown, the agent is told so.

## Read the spec

- [Foundation](aspec/foundation.md): purpose, languages and personas
- [Architecture](aspec/architecture/design.md), [APIs](aspec/architecture/apis.md) and [security](aspec/architecture/security.md)
- [Agent runtimes](aspec/genai/agents.md)
- [Operations](aspec/devops/operations.md) and [local development](aspec/devops/localdev.md)

## License

[Apache 2.0](LICENSE)
