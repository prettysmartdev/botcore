# Project Foundation

Name: botcore
Type: agent runtime (a service, plus an SDK)
Purpose: run persistent agents whose threads survive crashes, restarts and moves between hosts, with one database as the only source of truth.

botcore queues turns, decides which process owns a thread, stores every output event and streams it to any number of readers. It does not contain agents, call models or manage sandboxes. Those belong to the runners that connect to it.

The spec describes the finished system. What isn't built yet is marked "(planned)", with its issue where there is one, such as "(planned, #N)".

What sets it apart:
- Custom, ACP, Open Responses and Google AX (planned) agents behind one contract, each with stated guarantees.
- Subscriptions that follow a whole tenant tier or a tree of threads as one resumable stream.
- Opaque refs that commit with the event log, so any sandbox or snapshot system can plug in.
- Runners in different languages on the same botcore, kept equal by a shared conformance suite.

# Priorities

In this order:

1. **Correctness:** ordering, tenancy and the like.
2. **Durability:** never lose data, and keep working when a service fails.
3. **Scalability:** the system can grow to a reasonable size and take a massive number of concurrent threads with many writers and readers.
4. **Performance:** raw throughput and speed of processing.

The order is strict. In any trade-off of design or implementation, the item that is higher in the list wins.

# Vocabulary

| Term | Meaning |
|---|---|
| Thread | One conversation with one agent, identified by a UUID. Runs one turn at a time. |
| Turn | One unit of work sent to a thread. A row in the queue until a runner finishes it. |
| Step | One model or tool call in a turn, with a stable key and a declared effect. |
| Event | One entry in a thread's append-only log, numbered without gaps. |
| Runner | A user's process that runs agent code through the SDK. |
| Runtime | The code in a runner that knows how to run one kind of agent. |
| Instance | The live agent for one thread inside a runner. Warm between turns, or closed and rebuilt. |
| Lease, epoch | A runner's ownership of a thread, and the number that rises with each new owner. |
| Ref | An opaque key and value on a thread, written by the runtime to restore an instance. |
| Bot | A small versioned row: name, runtime and default refs. |
| Scope | A thread's ordered path of tenancy tiers. The first tier is the tenant. |
| Grant | A scope to stay within, plus the verbs `read`, `write` and `decide`. |
| Signal | A message to a thread's owner: cancel, steer, an answer, or a child finishing. |
| Bus | A channel between instances for wake-ups and early text. It holds nothing that must be kept. A wake-up is only a hint, and early text is only a preview of what the log will have. |

# Technical Foundation

## Languages and Frameworks

### Server
Language: Go
Frameworks: Connect (Protobuf), pgx for Postgres, modernc.org/sqlite for SQLite, Bubble Tea for the view in the terminal, an embedded NATS server for the bus between instances, OpenTelemetry for traces and metrics, and the Prometheus client for `/metrics`
Guidance:
- The server is its own Go module, so SDK users don't inherit its database drivers. It requires the SDK for `botcore tui` alone.
- It keeps no state of its own between calls. Any instance can answer any call.
- A Go program can embed it as a library. The runtime then talks to it in memory with the same messages, which gives a single binary with SQLite.

### SDK
Languages: Go, TypeScript, Rust (planned)
Frameworks: Connect in each language
Guidance:
- One SDK with three parts: runtime, client and BFF. Each part is a separate package.
- The implementations share no code. They share the Protobuf schema and the conformance suite.
- The ready-made runtimes use only the public runtime interface, so a custom runtime can do anything they can.
- Third-party protocol libraries, such as an ACP SDK, stay behind the package that uses them.

# Repository layout

| Path | Holds |
|---|---|
| `proto/` | The Protobuf schema, the one contract between server and SDKs, and the Go module generated from it |
| `server/` | Go module: the service, stores, queue drivers, buses, `installation`, `botcoretest` and `cmd/botcore` |
| `sdk/` | Go module: `core`, `runtime`, `runtime/runtimetest`, `acp`, `openresponses`, `client`, `bff` |
| `ts/` | npm package `@botcore/sdk`: `/runtime`, `/runtimetest`, `/testing`, `/acp`, `/openresponses`, `/client`, `/bff`, `/browser` |
| `rust/` | The Rust SDK (planned) |
| `bridges/` | One Go module each for `pgboss`, `dbos` and `river` (planned) |
| `ax/` | The Google AX runtime and its in-sandbox server (planned) |
| `awman/` | Go module: `botcore-awman`, the runner beside an awman daemon (in progress, #27) |
| `conformance/` | The suite that drives each SDK as a separate process, on Postgres and on SQLite |
| `e2e/` | Go module: the suites that run botcore, and the agent hosts, in a cluster of Kubernetes, with their load generators and test runners |
| `example/` | A custom agent, a program that embeds botcore, and the failure tests |
| `examples/local/` | Go module: Claude Code, Codex and aw as real agents on your machine, started with `botcore dev --run examples/local` |
| `npm/cli/` | npm package `@botcore/cli`, which fetches and starts the binary |
| `deploy/observability/` | A Grafana dashboard and Prometheus alerts for the server's metrics |
| `deploy/chart/botcore/` | The Helm chart |
| `deploy/chart/botcore-agent-hosts/` | The Helm chart for agent hosts (experimental, not released) |
| `deploy/agent-hosts/trial/` | The trial of awman's microVMs in a pod, with its results |
| `operator/` | Go module: the operator for Kubernetes and its resources |
| `docs/` | The quickstarts and guides, for people outside this repository |
| `tools/release/` | What packs and checks a release |
| `tools/localrun/` | The test from an empty directory to a first reply |
| `tools/layers/` | The check of the import rules |
| `tools/outside/` | The check that the Go modules work without the rest of the repository |
| `tools/observability/` | The check of the dashboard and the alerts. It isn't in `go.work`, because it needs much of Prometheus |
| `tools/chart/` | The check of the Helm chart. It isn't in `go.work`, because it needs all of Helm |
| `go.work` | Joins the Go modules for work in the repository |

# Best Practices
- If it isn't in the database, it is a cache. Every feature must work after all caches are thrown away.
- Commit first, announce second. A reader never sees an event that isn't stored, except early text, which is labelled as such.
- Every write by a runner checks epoch and owner in the same transaction.
- Organize code in small, simple, modular components.
- Each component has unit tests for its inputs and outputs.
- Components used together have integration tests against real databases, not mocks.
- Every storage behaviour is covered by one suite that runs on Postgres and SQLite.
- Every SDK behaviour is covered by the conformance suite, so languages can't drift.

# Personas

### Persona 1:
Name: Agent developer
Purpose: builds agents and runs them in runners
Use-cases:
- Wrap an existing ACP agent or an Open Responses endpoint, or write a custom runtime
- Save refs that restore a sandbox, snapshot or bundle
- Spawn child threads and join their results
RBAC:
- allowed: run the runtimes and tenants named in the runner token, read the threads it holds, including refs, and the events of their parents and children, and spawn children on the runtimes that the token names or lists for that
- disallowed: any other thread, and direct database access

### Persona 2:
Name: Application developer
Purpose: connects apps and front ends to agents
Use-cases:
- Submit turns from any service, inside the app's own transaction where the database is shared
- Follow a thread, a tree or a tier, and resume from a cursor
- Turn the app's login into a grant and stream events to a browser
- Connect an app that already uses pg-boss, DBOS or River (planned)
RBAC:
- allowed: what the service token and grant permit
- disallowed: reading refs, or widening a grant

### Persona 3:
Name: Operator
Purpose: runs botcore and its database
Use-cases:
- Deploy, upgrade, migrate and back up
- Issue tokens and set limits
- Watch the queue, takeovers, unknown outcomes, the connections to the database and the health of each instance
RBAC:
- allowed: administration, including reading refs
- disallowed: nothing within the deployment

### Persona 4:
Name: End user
Purpose: talks to agents through an app
Use-cases:
- Send input, watch the reply, steer or cancel it
- Approve or refuse an action the agent asks about
RBAC:
- allowed: the verbs in the grant that the app's backend builds
- disallowed: talking to botcore directly
