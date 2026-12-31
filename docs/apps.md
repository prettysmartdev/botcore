# Connect your app

How to embed botcore, submit turns from your own transactions, and bring replies to a browser.

## Embedding and transactions

To embed botcore in a Go program, with no port and no token, see the package [`server`](../server/server.go) and the program behind `make dev`, [`example/cmd/embedded`](../example/cmd/embedded). It needs [the installation key](install.md#the-installation-key) as `Options.InstallationKey`, or in the same variables as `botcore serve` if `Options.Getenv` reads them. The package [`server/installation`](../server/installation/installation.go) reads the key from its text. Keep it outside the database and its backups.

A Go program that shares botcore's database can submit a turn in a transaction of its own, with [`server/submit`](../server/submit/submit.go): the turn exists exactly if that commits, and the transaction holds up nothing that botcore does on Postgres. The other way, a step or a finished turn can `Send` a job for the app. It is stored in the outbox with the same commit, and sent until the app's queue accepts it. For that queue, an embedded botcore takes a bridge, which implements [`server/driver`](../server/driver/driver.go) and passes the suite in [`server/driver/bridgetest`](../server/driver/bridgetest).

[`example/`](../example/) has a custom agent whose turn makes a model call, asks for an approval, makes a payment and spawns two children, and a test that kills its runners and botcore at random. It also runs the Open Responses runtime against a scripted endpoint, killed at every step, and the ACP runtime against a small test agent. [`conformance/`](../conformance) drives each SDK as a separate process, kills it at every step boundary and compares what was stored. `make test` runs all but the crash tests and the conformance suite on SQLite, and `make test-all` runs everything on SQLite and on Postgres 16.

In TypeScript, a runner is `run({ url, token, runtimes })` from [`@botcore/sdk/runtime`](../ts/src/runtime), `/openresponses` and `/acp` have the runtimes for a model endpoint and for an ACP agent, `/runtimetest` tests a runtime, and `/testing` starts a real botcore for a test. An app talks to botcore with `Client` from [`/client`](../ts/src/client), and can follow threads live with its `subscribe`. The package is in [`ts/`](../ts).

Before the first release, a Go program of your own can take a commit on main: `go get github.com/prettysmartdev/botcore/sdk@main`, and the same for `server`. Right after a change to `proto` or `sdk`, main may not build that way until the next commit there: then take an earlier commit. To use a clone with changes of your own, join your program with the clone's modules in a `go.work` file: `go work init . ../botcore/proto ../botcore/sdk ../botcore/server`.

## Front ends

For a front end, `Bff` from [`/bff`](../ts/src/bff) serves the browser from the app's own origin. The app says what the user may do, and botcore enforces it:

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

In Go, [`sdk/bff`](../sdk/bff) is the same as an `http.Handler`, with the same requests and the same bytes.

In the browser, [`/browser`](../ts/src/browser) reads the events. It reconnects by itself and carries on in the middle of a reply:

```ts
import { Feed } from "@botcore/sdk/browser";

for await (const update of new Feed(`/botcore/events?thread=${thread}`, { start: "beginning" })) {
  if (update.type === "reload") clear();
  else if ("text" in update && update.text) show(update.text.stepKey, update.text.text);
}
```
