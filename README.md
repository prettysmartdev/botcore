# botcore

A persistent runtime for agents. botcore is a stateless Go service in front of Postgres or SQLite. It queues turns, decides which process owns a thread, stores every output event and streams it to any number of readers. Agent code runs in your own processes, called runners, through one SDK.

> **Status:** an experiment. What works: durable turns on Postgres with the built-in queue, the Go SDK with custom, Open Responses and ACP runtimes, bots, refs, pause and restore, and the same three kinds of runtime in TypeScript. [`aspec/`](aspec/) describes the finished system, and the [issues](https://github.com/prettysmartdev/botcore/issues) track the rest of the first minimal version. SQLite, subscriptions, the bus and the TypeScript client are not there yet.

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

## Try it

It needs Go and Node 22, and a Postgres to point at.

```sh
make build
export BOTCORE_DATABASE_URL=postgres://localhost/botcore BOTCORE_TOKEN=dev
bin/botcore migrate
bin/botcore serve
```

[`example/`](example/) has a custom agent whose turn makes a model call, asks for an approval, makes a payment and spawns two children, and a test that kills its runners and botcore at random. It also runs the Open Responses runtime against a scripted endpoint, killed at every step, and the ACP runtime against a small test agent. [`conformance/`](conformance) drives each SDK as a separate process, kills it at every step boundary and compares what was stored. `make test-all` runs everything against Postgres 16.

To connect what you already have, see [`sdk/openresponses`](sdk/openresponses) for a model endpoint and [`sdk/acp`](sdk/acp) for an ACP agent. [`sdk/runtime/runtimetest`](sdk/runtime/runtimetest) tests a runtime of your own without a botcore.

In TypeScript, a runner is `run({ url, token, runtimes })` from [`@botcore/sdk/runtime`](ts/src/runtime), `/openresponses` and `/acp` have the runtimes for a model endpoint and for an ACP agent, and `/runtimetest` tests a runtime. The package is in [`ts/`](ts) and not on npm yet.

## Read the spec

- [Foundation](aspec/foundation.md): purpose, languages and personas
- [Architecture](aspec/architecture/design.md), [APIs](aspec/architecture/apis.md) and [security](aspec/architecture/security.md)
- [Agent runtimes](aspec/genai/agents.md)
- [Operations](aspec/devops/operations.md) and [local development](aspec/devops/localdev.md)

## License

[Apache 2.0](LICENSE)
