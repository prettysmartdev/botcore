# botcore grand architecture

## Purpose
botcore is a small core that makes other people's agents durable. The core stays small and trustworthy; everything around it is an agent, a driver or an app that can be replaced without touching it. This document defines how the codebase is structured so that it stays that way: what lives in the server, what lives in the SDK, how each is layered, and which rules every change follows.

[`design.md`](design.md) says what the system does and guarantees. This document says where the code for it lives and what that code may depend on. Vocabulary is in [`foundation.md`](../foundation.md).

## Concept
botcore has two sides that meet only at the Protobuf schema.

- **The server** (`server/`) owns the truth. It stores turns, steps, events and refs, decides which runner owns a thread, checks every call and streams the log to readers. It is layered so that transport, behaviour, mechanics and storage never mix.
- **The SDK** (`sdk/`, `ts/`, and `rust/`, which is planned) runs next to the user's code. It runs agents under a lease the server gave it, submits input, reads events and serves front ends. It knows nothing about the server beyond the schema.

```
┌────────────────────────── server · server/ ──────────────────────────┐
│ L4  entry      cmd/botcore, server   main(), and the embedded library│
│     instance   instance              start and stop of one botcore   │
│ L3  frontend   rpc, cli, submit      Connect, terminal, app's own tx │
│     client     tui, send             on the SDK's client             │
│ L2  command    command               operations, access, errors      │
│ L1  engine     engine                turns, queue, trees, feeds,     │
│                                      bus, outbox                     │
│ L0  data       data                  values, stores, schema, config  │
└───────────┬──────────────────────────────────────────────┬───────────┘
            │ Protobuf · proto/                            │ Go · server/driver
┌───────────┴────────── SDK ───────────────┐   ┌───────────┴───────────┐
│ S3  adapters   acp, openresponses, bff   │   │ bridges/ (planned)    │
│ S2  parts      runtime, client           │   │ pgboss, dbos, river   │
│ S1  wire       calls, retries, lease     │   └───────────────────────┘
│ S0  core       ids, events, errors       │
└───────────┬──────────────────────────────┘
            │ public runtime interface
     custom runtimes, ax/ (planned)
```

## Tenets
Every change upholds these.

1. **Small core.** If a runner or an app can do it, botcore doesn't. The server contains no agent loop, model call, prompt, tool, sandbox control or login, and it never reads the value of a ref. It provides only what a runner cannot provide for itself: durable turns, ownership, the journal, the log, access checks and delivery to readers. Where a small core and a guarantee conflict, the guarantee wins: a check a runner could skip is not a check, so the server makes every one.
2. **The schema is the only contract.** The server never imports the SDK and the SDK never imports the server. The only packages in `server/` that use the SDK are `tui` and `send`, which are no part of the server but clients of it that come with the binary. Embedding does not change that: the embedding program imports both and joins them in memory with the same messages. A behaviour the schema doesn't express does not exist for a runner or a client.
3. **Layers depend downward.** A layer exposes its API only to the layers above it. When a lower layer needs something from a higher one (a place to send work, a reader to feed), it takes an interface that it defines and the higher layer implements. `make layers` enforces the tables in this document, and Go's `internal/` keeps other modules out of the server's layers.
4. **Frontends translate; they never decide.** A frontend turns a request, a command line or a Go call into a command, and turns the result into a response. Validation, defaults, access, limits and error text live in Layer 2 and below, so the same input gets the same answer through every frontend.
5. **The database is the truth.** Anything held anywhere else is a cache, and the feature must work after it is thrown away. Commit first, announce second. The only thing a reader sees before it is stored is early text, and it is labelled as such.
6. **One owner, checked in every write.** Every write to a running thread checks epoch and owner in its own transaction. This is a property of the types, not of the caller's care: the one way to append an event, commit a step, save a ref or end a turn is a fenced transaction, and there is no other method that does it.
7. **State the guarantee, don't fake it.** Runtimes declare capabilities, steps declare effects, and an outcome nobody knows is reported as unknown. No layer retries, trims, reorders or fills in something silently to make a result look better than it is.
8. **Deny by default.** A call may do what its token and its grant both allow, and nothing else. Layer 2 checks this in one place, for every way in. A grant is only ever narrowed. A refusal is an error, never a shorter answer. See [`security.md`](security.md).
9. **One behaviour, one suite.** Where one interface has several implementations, one suite runs against all of them: the store suite for Postgres and SQLite, the queue suite for every driver, the bridge suite for every bridge, and the conformance suite for every SDK. A behaviour that isn't in the suite isn't promised.
10. **Typed objects over loose functions.** Build a value with everything it needs (`NewThing(…) (*Thing, error)`), then run it (`thing.Run(ctx, …)`). Checks happen in the constructor; side effects happen in `Run`. Dependencies are passed in: no package-level state, no registration in `init`, and no reading of the environment below the entry point. Whoever starts a goroutine also stops it, through the context it was given.
11. **Errors are designed.** Every failure a caller can see is a typed error with a code from [`apis.md`](apis.md), a clear message and, where there is one, a fix. The code is the same in every SDK. Code reachable from a request, a runner or a driver never panics. If a mistake makes it do so all the same, only one call, look, thread or job is lost and not the server: the mistake is logged with its stack, and everything that it held is given back. The caller gets an internal error, and beside the calls the next look tries again.
12. **Fast to change, fast to release.** Blocking tests are quick and deterministic; load tests and long randomised runs go on a schedule. A release goes from decision to published, verified artifacts in under an hour.
13. **Ask, don't guess.** When it is unclear where something belongs or a work item leaves a real choice open, ask the developer and record the answer here.

## The execution model
Each part of the model has one place that decides it. The behaviour itself is specified in [`design.md`](design.md) and [`genai/agents.md`](../genai/agents.md).

- **Ownership.** The store decides who owns a thread: a claim is one statement that raises the epoch and sets owner and lease. That offers the turn to a runner, and the runner's accept starts it. Lease times come from the database's clock, never from an instance's or a runner's. The queue says where to look and the bus says when; neither can give a thread to anyone.
- **The log.** Only the lease holder appends. A submit, cancel or answer writes to `turns` or `signals`. When botcore itself must end a turn that no runner holds, such as one past its attempt limit or a parked one that is cancelled, the engine claims the thread first and writes as its owner, through the same fenced transaction.
- **The journal.** The server decides what a step does on a rerun: `BeginStep` returns the stored result, permission to run, or "outcome unknown", from the step's row and its declared effect. The SDK does as it is told. `Ask`, `Spawn`, `Join` and `Steer` are steps too, so replay has one mechanism and not five.
- **Capabilities.** A runtime declares Replay, Steer and Park. The engine chooses the fallback where one is false. Neither the engine nor the SDK's runtime part ever branches on a runtime's name or kind.
- **Refs.** The store commits refs with a step's events or after a pause, under the lease. The server checks a ref's size and who writes it, and nothing about its content.
- **Trees.** A child is an ordinary thread. The limits, what the end of a turn does to its children, and what a parent hears of a child that ended or was deleted are rules in one package, `data/tree`. They are pure: they get what was read and say what to do. The engine and both stores ask them, a store in the transaction that has the threads locked. A transaction that touches several threads takes them from the store in one call, which locks all of them or none.
- **Feeds.** A subscription is a selector and a cursor. The store reads the log in feed order; the engine sends early text from where the reader's text ends, and the reader merges the two by offset. A reader never receives an event straight from a runner or from the bus: a wake-up on the bus is only a reason to look in the database. Early text comes from the call of a runner, at the same instance or at another one that sends it over the bus, after a check of its lease. What that check saw of the store goes with each piece, and the feed decides by it whether the piece is still good.
- **Bridges.** A bridge carries an app's jobs, so it is part of the I/O corner and not a queue driver. A job that arrives becomes the same submit command as any other input, under a grant the bridge was configured with. A job that leaves is written to `outbox` with the commit that causes it, and is sent to the app's queue after that, with the same ID each time.
- **Versions.** The server accepts the current protocol version, and from version 3 on also the previous one (planned). The difference between them will be handled where messages are decoded and nowhere deeper. The runtime version is stored with the turn, and the claim honours it.

## Server layers

| Layer | Packages in `server/` | May import |
|---|---|---|
| Contract | `driver`, `token` | nothing of botcore's |
| Installation key | `installation` | `internal/data/instkey` |
| L0 data | `internal/data/…` | `driver` |
| L0 telemetry | `internal/telemetry` | nothing of botcore's |
| L2 telemetry cost | `internal/telemetry/cost`, which has only tests | nothing. Its tests also L0, L1, L2 |
| L1 engine | `internal/engine/…` | `driver`, L0, `internal/telemetry` |
| L2 command | `internal/command` | `driver`, `token`, L0, L1, `internal/telemetry` |
| L3 frontend | `internal/rpc`, `internal/cli`, `submit` | `driver`, L2, `internal/data/model`; `rpc` and `cli` also `internal/data/config` and `internal/telemetry`, `rpc` also `proto/`, and `cli` also `token` and `internal/data/instkey` |
| L3 view | `internal/tui`, `internal/send` | `core` and `client` of the SDK |
| L4 instance | `internal/instance` | `driver`, L2, `internal/rpc`, `internal/data/model`, `internal/data/config` |
| L4 entry | `cmd/botcore`, the module's root package | `driver`, L2, `internal/instance`, `internal/data/config`; `cmd/botcore` also `internal/cli`, `internal/tui` and `internal/send`, and the root package also `installation` and `internal/data/instkey` |
| Test helper | `internal/await` | nothing of botcore's |
| Test helper for others | `botcoretest` | the module's root package, `installation` |
| Suites for drivers | `driver/queuetest`, `driver/bridgetest` | `driver`, `dbtest`, `await`, L0, L1; `bridgetest` also L2 |

`internal/await` is how tests wait: for a condition or a value from a channel, with one deadline that is far longer than anything takes. The tests of every layer and the suites use it, and no other code.

`internal/data/model` holds plain values, and `internal/data/config` the settings. They are the only parts of Layer 0 that the layers above 2 may use. No frontend imports another.

An import is not the only way to a lower layer: a type alias, a field or a result hands its types on. So what Layer 2 exports names only `driver`, `model`, `config` and its own types. If a frontend has to implement something for a lower layer, Layer 2 declares an interface with the same methods. The one exception is `NewApp`, which connects the parts on a store that is open already, for the bridge suite and for tests. The entry points don't import `model`, so Layer 2 has the names of the few values that an embedding program needs: the grant, the verbs and what is wrong when botcore can't start.

### The driver contract (`server/driver`)
The Go interfaces a package outside the server can implement: `Queue`, `Wake`, `Next` and `QueueInfo`; `Bridge`, `OnJob`, `Job` and `BridgeInfo`; and `Tx`, the store's transaction with the `pgx.Tx` or `*sql.Tx` underneath. It holds no behaviour. A change here is a breaking change for every driver, so it is treated like a change to the schema.

Two suites say what a driver has to do: `queuetest` for a `Queue` and `bridgetest` for a `Bridge`. They are public packages beside the contract, so that a driver's own module can run them, and they need nothing from it but the driver and, for a bridge, the app's side of its queue. Inside they stand on the server's own layers and a real database, and no internal type is in their signatures. `driver` itself knows nothing of them. Each has a stand-in: a queue driver that repeats, delays and loses wakes, and a bridge to a plain table.

### The form of tokens (`server/token`)
Makes tokens in the form that botcore takes, and hashes them as botcore does. A program outside that hands out tokens uses it, and the command layer does too, so that there is one place that knows the form.

### The installation key (`server/installation`)
The public type `Key`, for programs that embed botcore or work beside it: `NewKey` and `ParseKey`. An embedding program passes a key in `server.Options`, and the operator checks with it what is in the Secret. It adds nothing to `internal/data/instkey`.

### Layer 0: data (`server/internal/data`)
Values, storage and configuration. No network besides the database, no goroutines of its own. A decision that needs what a transaction has read under a lock is made in that transaction, by pure rules in this layer and by the operations in `store/internal/ops`. All other policy belongs to the layers above.

- `model`: ids, `Scope`, `Selector`, `Grant`, `Cursor`, `Lease`, `Effect`, `Capabilities`, events, signals and refs, what runners and the engine give each other, such as an offer or the outcome of a step, and the errors that layer 2 tells apart, with their parsing, limits and pure rules, such as narrowing a grant or whether a scope lies under another. The checks of input that more than one layer makes are here once. An operation asks them first, and the stores ask the same ones, because they are used without it too.
- `store`: the `Store` interface and everything that is one transaction: claim, renew, submit, signal, park, read a page, read a feed, sweep, delete.
- Announcing: after each commit, and never in the transaction, the store says what the transaction did that others have to hear of: threads that became ready, events, deletes, running turns that were cancelled, queues that got jobs, and submits that were decided. The engine gives it the one function that hears this, and that is the only place that announces: it calls `Wake` on the `driver.Queue` for each thread that became ready, tells the runners that are connected here of cancels, nudges the engine's own loops, and publishes on the bus. So a write is announced whoever made it. Announcing never fails the call that wrote, and takes 5 seconds at most, whether that call goes on or is cut off. A transaction that rolls back announces nothing.
- Two things don't come from a commit of botcore's. An app commits a submit in its own transaction, so nothing is announced then: the operation tells the inbox to look more often for a while, and the wake comes when the engine moves the submit to the queue. And a runner's free slot is announced by the engine's operation with which the runner gives a thread up. It can't follow from the commit, because the engine gives threads up too, those that no runner here can run, and would find them again at once.
- Nesting: code that runs inside a store transaction uses only that transaction. SQLite has one writer, so a second transaction inside the first would wait for itself.
- `store.Fenced`: the transaction for a lease. It locks the thread, checks epoch and owner, and hands out event numbers in one statement. It is the only type with methods that append events, commit steps, save refs, spawn children, write the outbox or end a turn. On Postgres its transaction begins with the append lock, and the database refuses events from any other. No row back is `lease lost`, and the whole transaction rolls back.
- `store/postgres` and `store/sqlite`: the two implementations. Every difference between the databases is here, and so is the SQL that only one of them reads. No other package asks which one is in use.
- `store/internal/ops`: what a transaction does, once for both implementations, with the SQL that both databases read the same way. A store begins the transaction, locks the threads and calls an operation. Where the databases need other words, the store gives them; no operation asks which database it is on. What differs in kind is in each store on its own: the feed and the append to it, how threads are locked and claimed, leases, the jobs and deletions that are taken from their tables, and tokens.
- `store/storetest`: the store suite, migrations included. It runs on an empty database that an implementation's test opens.
- `pace`: the waiting that loops do: a nudge that says "look now", a pause that a context ends, waits that grow while something fails, a limited number of places, the loop made of these, and the tasks that go on for an owner beside the calls to it. It knows no database, and logs nothing but a mistake in what it runs. Whoever starts a goroutine that reads or writes the database waits for it before the database closes. If no call waits for its end, it is such a task, and closing the owner ends it and waits.
- `tree`: the rules for threads in trees, as pure functions. It imports only `model`.
- `tenants`: the gauge that keeps a tenant near its limit on unfinished turns without a lock. It is a cache in memory, and counts through a function that the store gives it.
- `names`: the identifiers of tenants and runtimes, for the metrics and the spans. The database makes and keeps them, and this is the cache of an instance. It reads them through the store, for all who wait at once.
- `database`: turns the database URL into an open store, and migrates what the URL names. It also submits in a transaction of a program that has no store, on either database. It is the one place that picks the implementation.
- `dbtest`: a real database for one test, for the tests of every layer: Postgres if `BOTCORE_TEST_DATABASE_URL` is set, else a SQLite file.
- `schema`: botcore's own tables, their numbered migrations and the schema version. It never touches an app's tables. Each database has its own migrations. A version number means the same on all of them, so a change adds a migration with the same number for each. The first is version 200 and makes all tables. Lower numbers are layouts from before the first release: both databases refuse them, because there is no upgrade from them. The classes of botcore's advisory locks are defined here too.
- `config`: every setting, defined once with its name, environment variable, flag, default and whether it is secret, the one function that resolves them, and the check for variables that are no setting, which works from the same list. It takes the environment as a value. `ResolveDev` is the same for `botcore dev`, with other defaults for a few settings. `config/tuning.go` lists the values that are no settings, such as batch sizes and first retries. The parts of botcore have no defaults of their own: whoever builds one passes all values, and a missing one is an error.
- `instkey`: the installation key: its form as text, the settings that it comes from, and every key that is made from it, the check value and the certificates of the bus included. No other code sees its bytes. It imports nothing of botcore's.
- `devdir`: the directory of `botcore dev`: its lock, which the system frees with the process, the files next to the database, and the installation key of that project.

### Telemetry (`server/internal/telemetry`)
The one place that names what botcore measures: every metric with its labels, and every span with its attributes.

- `Metrics` has one method for each thing that happens, and `Tracer` starts and ends spans. The command layer makes both from the providers that it is given, and passes them down. A nil one is off, and its methods do nothing and allocate nothing.
- It uses only the API of OpenTelemetry. The SDK, the exporters and Prometheus are in `cmd/botcore`, so a program that embeds botcore gets none of them and passes its own providers.
- It also turns the context of a trace into the text that is stored with a turn, and back, so that whoever works on a turn next goes on in its trace.
- The stores record nothing. What they know goes up in their results, and the engine records it after the commit. Telemetry never fails, blocks or reorders a write.
- The labels and the attributes for tenants and runtimes have identifiers, and so has the attribute for runners. It gets them from what it is given: `names.IDs`, which reads the identifiers of tenants and runtimes from the database, so all instances have the same ones. The identifier of a runner is a hash of its id, `model.RunnerID`. Nothing else makes such a label or attribute. The command layer also puts the identifiers of the tenant and the runtime into each turn that goes to a runner, for the telemetry of the SDK.
- What only the database knows, such as how many turns have not ended, one goroutine of the engine asks for every 15 seconds. A scrape reads the last answer and never waits for the database.
- Its package comment says how to add a metric and a span.

### Layer 1: engine (`server/internal/engine`)
Mechanics, with no knowledge of who is calling or over what. It trusts that Layer 2 has checked access, and nothing else.

- `turn`: the life of a turn from claim to end: offer it, start it when a runner accepts, begin and commit a step, renew, park and wake, count attempts, take over, and apply the fallback for a missing capability.
- `dispatch`: the runners connected to this instance, with their runtimes, versions, capabilities and free slots. It matches ready threads to them, prefers the runner that already holds the thread, and sends offers, cancels and deletions through `RunnerConn`, an interface the frontend implements. Its list of runners is a cache.
- `queue`: the built-in `driver.Queue`, and the sweep that finds ready threads whatever the driver did. With another driver, it hands that one the wakes and goes on sweeping.
- `inbox`: moves what was submitted from the inbox to the queue, and lets calls wait until their submits are decided.
- `feed`: subscriptions. One shared poll for all of an instance's readers, wake-ups from the bus, catch-up with a limit that is shared fairly between tenants, and the early text that isn't stored yet, whichever instance got it. It drops a piece that comes too late, and tells the bus what its readers need the text of. It writes to `EventSink`, an interface the frontend implements, and drops early text for a slow one instead of waiting.
- `bus`: the `Bus` interface with `memory`, `poll` and `notify`, and the bus over a `Carrier`. It carries kinds of things that happened, and limits how often others can wake an instance. A failing bus is logged and makes things slower. It never fails a call.
- `bus.Carrier`: the interface for whatever moves messages between instances outside of the database. It gets messages and labels, and knows nothing of what they mean. What a message holds, whether it is sealed, the labels, who listens to what, and what happens to a message that arrives are in `bus`, once for every carrier. Only a bus over a carrier brings early text to other instances. Redis can be another carrier later (#45).
- `bus/natsbus`: the carrier over a NATS server in each instance. It starts the server, finds the other instances in the table `instances`, connects to them over mutual TLS and says whether it hears them all. It gets its certificate from the engine, which has it from `instkey`. It is the only package that imports NATS.
- `outbox`: delivers the jobs that were stored with a commit, and retries until each is accepted, with the same ID each time. An instance takes a job for a minute before it sends it, so any number of them can share the work. Each queue is delivered on its own, so one that hangs holds up no other.
- Presence: writes down which runners are connected here, for the list of runners. Nothing in the engine reads that.
- `Engine`: owns all of the above and their goroutines. `NewEngine` checks and connects; `Run(ctx)` works until the context ends and then stops everything in order.

### Layer 2: command (`server/internal/command`)
What botcore does, independent of how it was asked.

- One method per operation in [`apis.md`](apis.md) and [`uxui/cli.md`](../uxui/cli.md) (`Submit`, `Answer`, `Subscribe`, `Work`, `CommitStep`, `Migrate`, `CreateToken` and so on), which takes its input and the caller's `Identity`.
- `Access`: turns a token and a grant into an `Identity` and checks an operation against it: the verb, the scope, the selector, and for a runner its runtimes and tenants. Every operation takes an `Identity`, and only `Access` makes one. Go doesn't stop an operation from ignoring it, so a test does: it finds the operations by reflection, calls each for a caller without any rights, and fails for one that has no test with a grant or a token that is not enough. Another test calls every procedure of the schema without a token. The CLI and an embedding program get an identity without a token, because they already hold the database; client calls are still checked against their grant.
- `Error`: the error taxonomy. Each has a code, a message and a fix. The mapping from lower-layer errors is an exhaustive `switch`; what it doesn't know becomes an internal error, which is logged in full and shown without detail.
- Limits on what a call may carry: the table is in `config`, and the error text here. The RPC frontend checks messages against it.
- Limits: a thread's unfinished input and a tenant's unfinished turns. The store asks them before it takes a submit. The tenant's is a gauge from `data/tenants`.
- `Catalogue`: the single source of CLI commands, their flags (from `config`) and their help. The CLI projects from it.
- `Bridges`: connects each configured `driver.Bridge` to the submit operation on the way in, and to the engine's outbox on the way out. Every job leaves through the outbox.

### Layer 3: frontends
Presentation and input only. Each holds no business strings, defaults or validation.

- **RPC** (`server/internal/rpc`): the Connect handlers for `RuntimeService` and the client service. HTTP callback and stdio transports for runners, which carry the same messages, belong here too (planned). It is the only server package that imports the generated code. It reads the token and grant from the headers, reads and decodes a message within the limits, runs the operation and encodes the result. It implements `RunnerConn` and `EventSink`.
- **CLI** (`server/internal/cli`): builds `serve`, `dev`, `dev send`, `tui`, `new`, `init`, `doctor`, `version`, `migrate`, `key`, `token`, `tenants`, `runtimes` and `generation raise` from the catalogue. `serve` and `dev` run the same instance; `dev` prepares its configuration with `command.Dev`. The log of `dev` is written for a person here. Results go to stdout, logs and errors to stderr.
- **The view in a terminal** (`server/internal/tui`): what `botcore dev` and `botcore tui` show. It is a client: it talks to botcore over the network with a URL and a token, through the client part of the Go SDK, and imports nothing else of botcore's. So it can't show or do anything that another client can't, and shows a botcore elsewhere as it does one in its own process. Only the log of `botcore dev` reaches it another way, as lines that `cli` writes to it. `cmd/botcore` gives it to `cli` as a value. The library for terminals stays in this package.
- **One message at a command line** (`server/internal/send`): what `botcore dev send` does. It is a client by the same rules as the view, and `cmd/botcore` gives it to `cli` in the same way. It knows the question of the ACP runtime by its JSON alone.
- **Submit in a transaction** (`server/submit`): the public Go package with which an app that shares the store's database submits a turn in its own transaction, and reads what became of it. It has the same grant, key, limits and errors as the submit operation, and puts the input into the inbox on the caller's `driver.Tx`. It needs no running instance in the app's process: any instance moves the inbox to the queue.

### Layer 4: entry points
The two entry points do assembly and nothing else. What they start is the same.

- **Instance** (`server/internal/instance`): the life of one botcore, for both entry points. `Open` opens the database, connects the parts, builds the RPC frontend and, for the binary, takes the port. `Run(ctx)` works until the context ends, the port fails or the engine does, and then stops everything in one order: the engine is told to stop, new calls are refused, the streams end, the other calls finish or are cut off, the engine and the bridges are waited for, and the database closes. So the database outlives everything that uses it, on every path. Only a call that ignores that it was cut off isn't waited for longer than 3 seconds. [`operations.md`](../devops/operations.md) has the times. No entry point may import the RPC frontend, so there is no second way.
  It also answers `/livez` and `/readyz`, and for the binary `/metrics`, before the RPC frontend sees a request.
- **`server/cmd/botcore`**: `main()` captures arguments, environment and signals, sets up logging and OpenTelemetry export, and runs the CLI. It gives the CLI a way to open an instance that listens, for `serve` and `dev`, one to call a botcore, for `doctor`, and the view, for `dev` and `tui`.
- **`server`**, the module's root package: the same assembly for a program that embeds botcore. It takes the configuration, a queue driver and the bridges as options (`Options` and `Bridge`) and returns the `http.Handler` and the `Run(ctx)` of an instance. `Migrate` is a call of its own, as it is a command of its own in the binary. The program hands the handler to the SDK as an in-memory transport, which opens no port and needs no token. The SDK asks the handler for that with its method `InMemory`, so the handler has to be passed as it is, without a wrapper. Below the transport, an embedded instance and a served one are the same code. The runner has to stop before `Run` does, because it stores refs and gives its threads up when it stops.

Bridges and queue drivers are passed in as values here. A bridge depends on the server's contract and never the reverse, so the `botcore` binary contains none of them: a deployment with bridges is a small Go program that passes them to the `server` package.

## SDK layers
The SDK has the same layers in every language. The implementations share no code. They share the schema, these rules and the conformance suite. Embedding is for Go programs, so only the Go SDK has an in-memory transport. One more thing differs: the selector of a subscription, the error for a botcore that can't be reached, and the checks whether an error is that or worth a retry are in core in TypeScript, and in wire in Go. Go's `core` is a public package, so there they would be API. The Go client has its own `Selector`, `IsUnreachable` and `IsRetryable` around them.

| Layer | Go, in `sdk/` | TypeScript, in `@botcore/sdk` | May import |
|---|---|---|---|
| S0 core | `core` | internal, types re-exported by each part | nothing of botcore's |
| S1 wire | `internal/wire` | internal | S0, generated code |
| S2 parts | `runtime`, `client` | `/runtime`, `/client` | S0, S1, never each other |
| S3 adapters | `acp`, `openresponses`, `bff` | `/acp`, `/openresponses`, `/bff` | S0 and the public API of one part |
| Test helper | | `/testing` | nothing of botcore's |
| Browser | | `/browser` | S0 |

The Rust crate (planned) has the same parts as modules, under the same rules.

A layer doesn't show what a layer above it may not import, or an internal type gets into the public API without anyone deciding so. Go keeps others from importing `internal/wire`, and not from getting its types by an alias or a field.

- In Go, no exported declaration names a type or a value of wire, but in wire itself. The runtime's `Pure`, `Idempotent` and `Once` take only their values from there. Wire doesn't show the generated code.
- In TypeScript nothing but these rules keeps an internal module internal, so a layer passes on no names of another. The exceptions are the parts, `bff`, `/browser` and `/runtimetest`, which pass on those of core that are in their API. `bff` passes on those of the client too, and `/runtimetest` those of the runtime. The generated code is made of types of its library, and the names of OpenTelemetry's providers, which a program puts in the configuration of a part, go through `internal/wire`.

The layers do this:

- **Core**: ids, scopes, messages, events, cursors and the typed errors. It owns its types; no generated type appears in a public signature.
- **Wire**: the one place that talks to botcore: connecting, retrying, renewing the lease, attaching it to every write, and turning error codes into typed errors. It retries only what the schema makes safe to repeat. It also names what the SDK measures, in one file with every span, attribute and metric, and puts the trace into the headers of each call. It uses only the API of OpenTelemetry, never its SDK. Only that file calls a provider or a context manager of the program's, which can fail, and a check in each language keeps it so. In Go it also holds the in-memory transport: the `Handler` field in the configuration of the runtime and the client takes any `http.Handler`, and calls it with ordinary HTTP over a `net.Pipe`. If the handler has a method `InMemory() http.Handler`, it calls what that returns.
- **Runtime**: the `Runtime`, `Session` and `Turn` contract in [`genai/agents.md`](../genai/agents.md), warm instances, pause on idle and on shutdown, the self-stop when a lease can't be renewed, and holding on to a finished turn until its end is stored. It never decides whether a step may run again; `BeginStep` does.
- **Client**: create, submit, answer, cancel, delete, read a page, list threads, runners and a thread's turns, subscribe, and put and get bots. A client can be narrowed to a grant, and shares its connections with those made from it. A subscription resumes by itself.
- **Adapters**: `acp` and `openresponses` use only what a custom runtime can use. If one of them needs more, the public interface changes for everyone. `bff` uses only the client, and wire's file for telemetry to put the trace of a request into the active context. A third-party protocol library is imported by its adapter and nowhere else.
- **Browser**: event types and the SSE reader. The rules by which early and stored text come together are in core, so the client and the browser have the same ones. It has no service token and no way to take one. Every other package throws on import in a browser build: its `browser` export is a stand-in that throws, and its first import is a check that throws where a bundler ignores that export.

A change to the SDK is finished when it exists in every language and the conformance suite covers it.

## Beside the two sides
- `proto/`: the schema, and the Go code generated from it as a module of its own, so the server and the Go SDK can share it without depending on each other. TypeScript generates into its own package, and so will Rust (planned).
- `bridges/<name>` (planned): one Go module each for `pgboss`, `dbos` and `river`. Each imports `server/driver` and its queue's library, and nothing else of botcore's but `server/driver/bridgetest`, the bridge suite they all run, in its tests. It reads the app's schema version at start, refuses one it doesn't know, and never migrates.
- `awman/` (in progress, #27): the runner that drives the awman daemon on its machine, for coding agents in sandboxes. It imports the public API of `sdk/runtime`, as any user's runtime would, and stays outside the sandbox. All of it is internal to its binary, `botcore-awman`.
- `ax/` (planned): the Google AX runtime and the server that runs in its sandbox. The runtime imports the public API of `sdk/runtime`, as any user's runtime would. The protocol between the two halves is private to `ax/`.
- `npm/cli/`: the npm package `@botcore/cli`, a launcher for the binary. It knows the names and the checksums of a release's archives and nothing about what the binary does, so a new command needs no change there.
- `operator/`: the operator for Kubernetes, a Go module and a binary of its own. It runs botcore's image, reads what `botcore migrate` and `botcore token` answer in their Jobs, and reads the metrics of a running botcore. It has no token of its own and never calls the API. So it imports `server/token`, to make tokens, `server/installation`, to work out what the metrics call the runtimes of a pool, and nothing else of botcore's. Inside, `api` has the resources, `render` makes the objects from them without a cluster, `scaling` and `instances` decide and count, and `controller` is the only part that writes to a cluster. The Helm chart in `deploy/chart` renders the same objects, and a test in `render` compares the two.
- `example/`: an agent and its programs, one of which embeds botcore. It imports the public packages of the SDK, the module root of `server/`, `server/installation` and `server/driver`, as a user's program would, and nothing else. Its tests also run the suites for drivers and use `botcoretest`, as another module would.
- `examples/`: programs to start from, such as `examples/local`. They import `sdk/core`, `sdk/runtime`, `sdk/client` and `sdk/acp`, as a user's program would, and their tests `sdk/runtime/runtimetest`. None embeds botcore.
- `conformance/`: drives each SDK as a separate process against a real botcore, kills it at chosen points and compares what was stored. It imports neither side: it starts them as programs, so it cannot depend on how either is built. It uses the generated code to call the client API, and reads the journal, the refs and the outbox, which that API doesn't show, from the database, Postgres or SQLite. Runners reach botcore through a proxy in the suite, so a kill point is the same moment in every language and needs no code in a runner. The client and BFF parts are driven by commands to a second program, and what it says is compared with botcore's own API. These programs use only the SDK's public API: `conformance/runners/go` for Go, and `ts/src/conformance` for TypeScript, which the npm package leaves out. [`conformance/README.md`](../../conformance/README.md) has their contracts.
- `e2e/`: the suite for Kubernetes, a Go module that is only tests and the programs that they run in a cluster: runners and a load generator, on `core`, `client` and `runtime` of the SDK. It knows botcore, the operator and the chart only from outside, by their images and through `kubectl` and `helm`, and looks into botcore's tables with `psql`.
- `testkit/`: what tests that run whole processes share, those of `example/` and the conformance suite: it reserves an address, makes a token and an empty database, and starts, stops and kills a botcore or a runner. It is a module because the two are, and one of them may import neither side. It imports nothing of botcore's, only tests import it, and it is never published. `server` and `sdk` don't use it, because their `go.mod` is for others.

## Enforcing the structure
- `make layers` checks the two tables and the rules in the section above from each package's real imports, tests included, and names the import that broke a rule. For Layer 2 and the layers of the Go SDK it also checks what a package shows: it reads the exported declarations, and refuses an alias, a field, a parameter, a result or a value of a layer that it may not show. It reads them as text, so it can't see a value behind an interface or `any`. For the npm package, where a layer is a directory in `ts/src/`, `ts/scripts/layers.mjs` does the same with the imports, and refuses an export of another layer's name that the rules don't allow: as it is, under a new name, in a type or a value made of it, as what a class or an interface extends, or by way of a name that the file doesn't export itself. CI runs both with the linters.
- The check of the npm package reads text too, and works out no types. So it can't see another layer's type in a field, a parameter or a result, or in a member of a class or a namespace, and no value that comes from a call, an operator or an index, or that is set after the declaration. A review has to look for those.
- Each SDK has a `runtimetest` (`/runtimetest` in TypeScript), which runs a runtime against a stand-in for botcore, for people who write one. It uses the public API of `runtime`, and nothing but tests may import it.
- `server/botcoretest` and `@botcore/sdk/testing` give the tests of a user's program a real botcore: the embedded one in Go, and the binary in TypeScript. They use only what such a program can use itself. botcore's own test harnesses don't stand on them.
- Tests follow the same tables. The one exception is a shared suite or helper (`storetest`, `dbtest`, `queuetest`, `bridgetest`, `await`, `testkit`, `botcoretest`), which only tests may import.
- Test runs on one machine don't disturb each other, also if one was interrupted. Each deployment has a token of its own, a server has its address for as long as its test runs or takes a free one and says which, and SIGINT or SIGTERM to a test ends what it has started. One that is killed can't do that: then a runner ends with its stdin, and a botcore or one of the few other programs can stay behind, which no other run notices.
- Tests of a layer use the real layers below it, on SQLite by default. Only what lies outside botcore is replaced: a scripted model endpoint, a small ACP agent, a fake payment service.
- A stand-in driver that repeats, delays or loses wakes runs through the queue suite, and a plain table through the bridge suite. They keep the contract honest while there is one built-in queue and no bridge.
- `proto`, `sdk` and `server` are the Go modules that others use, so their `go.mod` has no `replace` line and names versions of the others that can be fetched: `sdk` one of `proto`, and `server` one of `proto` and of `sdk`. In the repository, `go.work` has them built together as they are, so a change to all three is one commit. The versions in `go.mod` can only follow after that, in a second commit: [`cicd.md`](../devops/cicd.md) has the steps. `make outside` packs the three as a release would, with `go.mod` files that name each other, installs the binary and builds a program from the packed modules alone. `make committed` builds each module with the versions that its `go.mod` names. The other modules stay here and may replace.

## Where things go

| Thing | Place |
|---|---|
| Agent loop, prompt, tool, model provider, sandbox | the user's runner |
| A new kind of agent | an adapter in each SDK, or a module like `ax/`, on the public runtime interface |
| Operation on the API | `proto/`, an operation in `command`, a handler in `rpc`, every SDK, the conformance suite, [`apis.md`](apis.md) |
| Error a caller can see | a code in `proto/`, an `Error` in `command`, every SDK, [`apis.md`](apis.md) |
| Table or column | `schema` with a migration for each database, both stores, the store suite, [`design.md`](design.md) |
| Write by a runner | a method on `store.Fenced` |
| SQL | `store/internal/ops` if both databases read it the same way, else `store/postgres` and `store/sqlite` |
| Setting | `config`, and [`operations.md`](../devops/operations.md) |
| Metric | `telemetry`, recorded in the engine or a layer above it, and the table in [`operations.md`](../devops/operations.md) |
| Span, or something that it says | `telemetry`, started where the work is done. What may be in it is in [`security.md`](security.md). |
| Span, attribute or metric of the SDK | `wire/telemetry` in every SDK, with the same name, the tables in [`operations.md`](../devops/operations.md), the conformance suite |
| Something that the view in the terminal shows | `tui`, from the client API. What that doesn't have goes into the API first. |
| CLI command | `Catalogue` and an operation in `command`; rendering in `cli` |
| Access rule or limit | `command`, with its pure part in `model` |
| Queue driver or bridge to another system | a module that implements `server/driver` |
| Message bus | `engine/bus`. One outside of the database is a `bus.Carrier` in a package of its own below it, like `natsbus` |
| Work or an event that must reach a connected process | an interface in the engine, implemented in `rpc` |
| Browser format | `bff` in each SDK |
| Kubernetes: a field of a resource | `operator/api`, then `make generate`. What it does is in `operator/internal/render`, and in the chart if that has it too |
| Something to install, or a step of a release | `tools/release`, `Dockerfile`, `npm/cli`, [`cicd.md`](../devops/cicd.md) |

## Layout

```
botcore/
├── README.md, LICENSE, Makefile, Dockerfile, go.work
├── aspec/
├── proto/                      # the schema, and the Go module generated from it
├── server/                     # Go module
│   ├── (root package)          # L4: the embedded library
│   ├── cmd/botcore/            # L4: the binary
│   ├── botcoretest/            # a real botcore for the tests of a program
│   ├── installation/           # the installation key, for programs that embed botcore
│   ├── submit/                 # L3: submit in the app's own transaction
│   ├── driver/                 # the contract for queue drivers and bridges
│   │   └── queuetest/  bridgetest/
│   └── internal/
│       ├── instance/           # L4: start and stop, for both
│       ├── rpc/  cli/          # L3
│       ├── tui/  send/         # L3: the view in a terminal and `botcore dev send`, clients
│       ├── command/            # L2
│       ├── telemetry/          # L0: the names of metrics and spans
│       ├── engine/             # L1: turn/ dispatch/ queue/ inbox/ feed/ bus/ outbox/
│       └── data/               # L0: model/ tree/ store/ schema/ database/ config/ instkey/ devdir/ tenants/
├── sdk/                        # Go module
│   ├── core/  internal/wire/
│   ├── runtime/  client/
│   └── acp/  openresponses/  bff/
├── ts/                         # npm package @botcore/sdk
├── npm/cli/                    # npm package @botcore/cli: fetches and starts the binary
├── rust/                       # Rust crate (planned)
├── bridges/                    # Go modules: pgboss/ dbos/ river/ (planned)
├── ax/                         # Go module: the runtime and its in-sandbox server (planned)
├── operator/                   # Go module: the operator for Kubernetes
│   ├── api/  config/           # the resources, their CRDs and what the operator may do
│   ├── cmd/botcore-operator/
│   └── internal/               # controller/ render/ scaling/ instances/ reference/ clustertest/
├── awman/                      # Go module: the runner beside an awman daemon (in progress, #27)
├── conformance/                # drives each SDK as a separate process
├── e2e/                        # Go module: runs everything together in a cluster
├── docs/                       # quickstarts
├── tools/                      # layers/, outside/ and localrun/: checks that CI runs; release/
└── .github/workflows/
```
