# Write a runner

A runner is your process, with your agent in it. This page has the smallest one that is of use, in Go and in TypeScript, and the calls that talk to it. To have a project written for you instead, follow the quickstart for [Go](quickstart-go.md) or [TypeScript](quickstart-typescript.md).

This is a whole runner, with an agent that repeats what it is told. It is [`example/cmd/minimal`](../example/cmd/minimal/main.go):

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

And in TypeScript, [`ts/src/e2e/minimal.ts`](../ts/src/e2e/minimal.ts):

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

With `bin/botcore serve` from [Install and run botcore](install.md#try-it-from-a-clone) in one terminal, start one of the two in another:

```sh
export BOTCORE_URL=http://127.0.0.1:8080 BOTCORE_TOKEN=token-for-trying-it-out
(cd example && go run ./cmd/minimal)   # or: node ts/dist/e2e/minimal.js
```

Then create a thread for it, submit a turn and read what it said. An app does that with the client of the SDK, and gives each submit a `key`: a submit can wait some seconds while other writes have the thread, and with the same key it is safe to repeat. Every call also works as plain JSON:

```sh
call() { curl -s -H "Authorization: Bearer $BOTCORE_TOKEN" -H 'Botcore-Protocol-Version: 2' -H 'Content-Type: application/json' "http://127.0.0.1:8080/botcore.v1.ClientService/$1" -d "$2"; }
call CreateThread '{"scope":["demo"],"runtime":"echo"}'                          # {"threadId":"…"}
call Submit '{"threadId":"…","input":[{"role":"user","text":"hello"}]}'
call ListEvents '{"threadId":"…"}'                                             # data is JSON in base64
```

If the runner dies in the middle of a turn, another one takes the turn over once the lease has run out, 30 seconds by default, and every step that finished returns its stored result.

## Ask a person

`Ask` puts a question to whoever follows the thread, and returns the answer. With the capability `Park`, the turn holds no runner while it waits. It runs again from the top when the answer is there, and every step that finished returns its stored result. A step that must not happen twice, such as a payment, is `Once`:

```go
answer, err := t.Ask(ctx, "approve", runtime.Question{Text: "Refund 42?"})
if err != nil {
	return err // also when the turn parks: let that error out
}
var yes bool
if err := answer.Decode(&yes); err != nil {
	return err
}
```

An app sees the question as an event, and answers it with the client: see [what the events say](apps.md#what-the-events-say). [`example/agent`](../example/agent/agent.go) has a whole agent with a model call, an approval, a payment and two children.

## Connect an agent you already have

To connect what you already have, see [`sdk/openresponses`](../sdk/openresponses) for a model endpoint and [`sdk/acp`](../sdk/acp) for an ACP agent. [`sdk/runtime/runtimetest`](../sdk/runtime/runtimetest) tests a runtime of your own without a botcore, and [`server/botcoretest`](../server/botcoretest) gives the tests of a program a real one.
