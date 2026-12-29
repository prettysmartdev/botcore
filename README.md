# botcore

A persistent runtime for agents. botcore is a stateless Go service in front of Postgres or SQLite. It queues turns, decides which process owns a thread, stores every output event and streams it to any number of readers. Agent code runs in your own processes, called runners, through one SDK.

> **Status:** an experiment. What works: durable turns on Postgres or SQLite with the built-in queue, botcore as a service or embedded in a Go program, submit in an app's own transaction, an outbox for jobs to the app's queues, bots, refs, pause and restore, and runners in Go and TypeScript with custom, Open Responses and ACP runtimes. Apps submit input and follow a thread, a tree or a tenant live with the client in Go and TypeScript, over a message bus in memory, in Postgres or by polling, with access by tokens and grants. OpenTelemetry has traces and metrics of it all, with [a dashboard and alerts](deploy/observability/). The BFF part, in both languages, does the same for browsers, and `@botcore/sdk/browser` reads its events. A conformance suite holds both SDKs to the same behaviour. What isn't there yet: the SDK for Rust, Google AX, the bridges to pg-boss, DBOS and River, AG-UI, selecting threads by label, and input that interrupts a turn. [`aspec/`](aspec/) describes the finished system and marks what is planned, and the [issues](https://github.com/prettysmartdev/botcore/issues) track the rest of the first minimal version.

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
| Agent runtime | Custom, Agent Client Protocol (ACP), Open Responses. Planned: Google AX |
| I/O | Client and front-end SDK, a choice of message bus. Planned: bridges to pg-boss, DBOS and River |

## One SDK

The SDK has the same three parts in Go and TypeScript, and Rust is planned:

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
| A runner with an ACP agent | Up to a second of text, and the turn that it had accepted. The next turn works. |

A step marked `once`, such as a payment, is never repeated on a guess. If its outcome is unknown, the agent is told so.

## Install

**Nothing is released yet.** These work from the first release on. Until then, build from a clone with `make build`; both quickstarts say how to go on from there.

| With | |
|---|---|
| Go | `go install github.com/prettysmartdev/botcore/server/cmd/botcore@latest` |
| npm | `npm install --save-dev @botcore/cli`, then `npx botcore`. The package that is called just `botcore` is not ours. |
| A binary | From the [releases](https://github.com/prettysmartdev/botcore/releases), for Linux, macOS and Windows on amd64 and arm64. `checksums.txt` has the SHA-256 of each archive. |
| A container | `ghcr.io/prettysmartdev/botcore`, for amd64 and arm64 |

The SDKs are `go get github.com/prettysmartdev/botcore/sdk` and `npm install @botcore/sdk`.

From an empty directory to a first reply: the quickstarts for [Go](docs/quickstart-go.md) and for [TypeScript](docs/quickstart-typescript.md). In short, `botcore init` writes a small agent and a client, and `botcore dev` runs botcore for a project, without a database or any set-up.

[Setup](aspec/uxui/setup.md) has the container, and how to run it for more than development.

## Try it from a clone

In a directory of your own, with the `bin/botcore` that `make botcore` builds:

```sh
botcore dev                  # a botcore for this project, with a view of its threads; its data is in .botcore/
botcore init --lang go       # or ts: writes a runner and a client, and says how to start them
botcore doctor               # if something doesn't work
```

`make dev` runs botcore on SQLite and an example agent of this repository in one process, and takes orders for the agent from the terminal. It needs only Go.

To run botcore as a service, with Go and Node 22 to build everything:

```sh
make build
export BOTCORE_DATABASE_URL=sqlite:botcore.db BOTCORE_TOKEN=token-for-trying-it-out
bin/botcore migrate
bin/botcore serve
```

`BOTCORE_TOKEN` is an admin token for trying it out, of at least 16 bytes. `bin/botcore token create` makes tokens that allow less: for a runner, its runtimes and tenants, and for an app, a scope and verbs.

For Postgres, use a URL such as `postgres://localhost/botcore`.

To upgrade, first run `botcore migrate --check` with the new version. If the tables are right for it, replace the instances one after the other, without a downtime. If not, stop all instances, run `botcore migrate` and start the new ones. That is a full downtime: nothing is lost, but nothing is answered or run until they are back. On Kubernetes, the [Helm chart and its operator](docs/kubernetes.md) do these steps. Coding agents in microVMs have [a chart of their own](docs/kubernetes-agent-hosts.md), which is experimental and not released yet. [Operations](aspec/devops/operations.md) has the details.

To watch the main promise hold while processes are killed, run `make chaos-demo` in a clone: [the chaos demo](docs/chaos-demo.md).

### A runner

This is a whole runner, with an agent that repeats what it is told. It is [`example/cmd/minimal`](example/cmd/minimal/main.go):

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/prettysmartdev/botcore/sdk/runtime"
)

func main() {
	echo := runtime.Custom("echo", runtime.Capabilities{Replay: true}, func(ctx context.Context, t runtime.Turn) error {
		_, err := t.Step(ctx, "reply", runtime.Pure, func(ctx context.Context, s *runtime.Step) (any, error) {
			s.Text("You said: " + t.Input()[0].Text) // call your model here, and pass its text on as it comes
			return nil, nil
		})
		return err
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runtime.Run(ctx, runtime.Config{
		URL:      os.Getenv("BOTCORE_URL"),
		Token:    os.Getenv("BOTCORE_TOKEN"),
		Runtimes: []runtime.Runtime{echo},
	}); err != nil {
		log.Fatal(err)
	}
}
```

And in TypeScript, [`ts/src/e2e/minimal.ts`](ts/src/e2e/minimal.ts):

```ts
import { custom, run } from "@botcore/sdk/runtime";

const echo = custom("echo", { replay: true }, async (turn) => {
  await turn.step("reply", "pure", (step) => {
    step.text(`You said: ${turn.input[0]?.text}`); // call your model here, and pass its text on as it comes
  });
});

const stop = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"]) process.once(signal, () => stop.abort());
await run({
  url: process.env.BOTCORE_URL ?? "",
  token: process.env.BOTCORE_TOKEN ?? "",
  runtimes: [echo],
  signal: stop.signal,
});
```

With `bin/botcore serve` from above in one terminal, start one of the two in another:

```sh
export BOTCORE_URL=http://127.0.0.1:8080 BOTCORE_TOKEN=token-for-trying-it-out
(cd example && go run ./cmd/minimal)   # or: node ts/dist/e2e/minimal.js
```

Then create a thread for it, submit a turn and read what it said. An app does that with the client of the SDK, and gives each submit a `key`: a submit can wait some seconds while other writes have the thread, and with the same key it is safe to repeat. Every call also works as plain JSON:

```sh
call() { curl -s -H "Authorization: Bearer $BOTCORE_TOKEN" -H 'Botcore-Protocol-Version: 2' -H 'Content-Type: application/json' "http://127.0.0.1:8080/botcore.v1.ClientService/$1" -d "$2"; }
call CreateThread '{"scope":["demo"],"runtime":"echo"}'                          # {"threadId":"…"}
call Submit '{"threadId":"…","input":[{"role":"user","text":"hello"}]}'
call ListEvents '{"threadId":"…"}'                                             # data is in base64
```

If the runner dies in the middle of a turn, another one takes the turn over once the lease has run out, 30 seconds by default, and every step that finished returns its stored result.

### Embedding, transactions and more

To embed it in a Go program instead, with no port and no token, see the package [`server`](server/server.go) and the program behind `make dev`, [`example/cmd/embedded`](example/cmd/embedded).

A Go program that shares botcore's database can submit a turn in a transaction of its own, with [`server/submit`](server/submit/submit.go): the turn exists exactly if that commits, and the transaction holds up nothing that botcore does on Postgres. The other way, a step or a finished turn can `Send` a job for the app. It is stored in the outbox with the same commit, and sent until the app's queue accepts it. For that queue, an embedded botcore takes a bridge, which implements [`server/driver`](server/driver/driver.go) and passes the suite in [`server/driver/bridgetest`](server/driver/bridgetest).

[`example/`](example/) has a custom agent whose turn makes a model call, asks for an approval, makes a payment and spawns two children, and a test that kills its runners and botcore at random. It also runs the Open Responses runtime against a scripted endpoint, killed at every step, and the ACP runtime against a small test agent. [`conformance/`](conformance) drives each SDK as a separate process, kills it at every step boundary and compares what was stored. `make test` runs all but the crash tests and the conformance suite on SQLite, and `make test-all` runs everything on SQLite and on Postgres 16.

To connect what you already have, see [`sdk/openresponses`](sdk/openresponses) for a model endpoint and [`sdk/acp`](sdk/acp) for an ACP agent. [`sdk/runtime/runtimetest`](sdk/runtime/runtimetest) tests a runtime of your own without a botcore, and [`server/botcoretest`](server/botcoretest) gives the tests of a program a real one.

In TypeScript, a runner is `run({ url, token, runtimes })` from [`@botcore/sdk/runtime`](ts/src/runtime), `/openresponses` and `/acp` have the runtimes for a model endpoint and for an ACP agent, `/runtimetest` tests a runtime, and `/testing` starts a real botcore for a test. An app talks to botcore with `Client` from [`/client`](ts/src/client), and can follow threads live with its `subscribe`. The package is in [`ts/`](ts).

Before the first release, a Go program of your own can take a commit on main: `go get github.com/prettysmartdev/botcore/sdk@main`, and the same for `server`. Right after a change to `proto` or `sdk`, main may not build that way until the next commit there: then take an earlier commit. To use a clone with changes of your own, join your program with the clone's modules in a `go.work` file: `go work init . ../botcore/proto ../botcore/sdk ../botcore/server`.

For a front end, `Bff` from [`/bff`](ts/src/bff) serves the browser from the app's own origin. The app says what the user may do, and botcore enforces it:

```ts
const bff = new Bff({
  client: new Client({ url: "http://localhost:8080", token }),
  path: "/botcore",
  login: async (request) => {
    const user = await sessionOf(request);
    return user && { scope: ["acme", user.team], verbs: ["read", "write"] };
  },
});
http.createServer(nodeHandler(bff)).listen(3000);
```

The BFF asks `login` again every 30 seconds for each open stream, and ends the stream when there is no login any more or it has another grant. To end the streams at logout already, return a `key` next to the grant, for example the id of the session, and call `bff.closeStreams(key)` after ending the session. That reaches the streams of this process.

In Go, [`sdk/bff`](sdk/bff) is the same as an `http.Handler`, with the same requests and the same bytes.

In the browser, [`/browser`](ts/src/browser) reads the events. It reconnects by itself and carries on in the middle of a reply:

```ts
import { Feed } from "@botcore/sdk/browser";

for await (const update of new Feed(`/botcore/events?thread=${thread}`, { start: "beginning" })) {
  if (update.type === "reload") clear();
  else if ("text" in update && update.text) show(update.text.stepKey, update.text.text);
}
```

## Read the spec

- [Foundation](aspec/foundation.md): purpose, languages and personas
- [Architecture](aspec/architecture/design.md), [APIs](aspec/architecture/apis.md) and [security](aspec/architecture/security.md)
- [Agent runtimes](aspec/genai/agents.md)
- [Operations](aspec/devops/operations.md) and [local development](aspec/devops/localdev.md)

## License

[Apache 2.0](LICENSE)
