# Quickstart: Go

From nothing to a first reply from an agent of your own. You need Go 1.27, for botcore itself. The SDK alone needs 1.26.

> Nothing is released yet. The commands that fetch botcore (`go install`, and `go mod tidy` in the starter) work from the first tag on. Until then, see [Before the first release](#before-the-first-release).

## 1. Install botcore

```sh
go install github.com/prettysmartdev/botcore/server/cmd/botcore@latest
```

That puts `botcore` into `$(go env GOPATH)/bin`, which has to be on your `PATH`. [Install and run botcore](install.md) has other ways: a binary, a container and npm.

## 2. Start a project

```sh
mkdir my-agent && cd my-agent
botcore new --lang go
go mod tidy
```

`botcore new` writes a small starter into the directory `starter/`: a runner, which has the agent, and a client, which talks to it. It also writes a `Makefile` that starts the runner. If the project has one already, `botcore new` leaves it as it is and prints the lines to add. In a project that has a `go.mod` already, it leaves the rest as it is.

## 3. Run it

In the directory `my-agent`, this starts botcore and the agent together:

```sh
botcore dev --run .
```

It needs `make`, and Linux or macOS. `--run .` runs `make botcore/run` here, which starts the runner. Without `make`, or on Windows, use [a terminal for each](#a-terminal-for-each).

botcore keeps its data in `.botcore/` in your project, and needs no database and no set-up. It writes its address and its token to `.botcore/dev.env`, where the starter finds them. Then it shows the threads in the terminal, with the log below them: `enter` opens one, `?` shows the keys, and `q` stops botcore and the runner.

In a second terminal, in the same directory, talk to the agent:

```sh
go run ./starter client "Hello"
```

```
You said: Hello
{"status":"done"}
```

`botcore dev send "Hello"` does that without the client of the starter, and prints the command that goes on with the thread. In the view, `N` begins a thread.

### A terminal for each

botcore and the runner can also run in a terminal each, both in the directory `my-agent`. This needs no `make`. The first one runs botcore:

```sh
botcore dev
```

The second one runs the agent:

```sh
go run ./starter runner
```

The client talks to it as above, from a third one.

Stop the runner, send another message, and start the runner again: the message waited for it. If you stop a runner in the middle of a reply, the next one goes on with it at once. If it is killed, the next one waits until botcore is sure that it is gone, for up to 30 seconds.

## 4. Make it yours

The agent is the function `echo` in `starter/runner.go`. It repeats what it is told. Call your model there, and pass its text on with `step.Text`. Each model or tool call is a step of its own, so that a turn which is run again doesn't repeat what is done.

If you have an agent already, the packages [`openresponses`](../sdk/openresponses) and [`acp`](../sdk/acp) run a model endpoint or an ACP agent without code of your own. [`examples/local`](../examples/local/) does that with Claude Code, Codex and aw: in a clone, `botcore dev --run examples/local` starts all three.

## 5. Test it

The package `botcoretest` gives a test a real botcore, in the test's own process and on a database that is gone after it:

```sh
go get github.com/prettysmartdev/botcore/server
```

For the starter, this is `starter/agent_test.go`, and `go test ./starter` runs it:

```go
package main

import (
	"testing"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/runtime"
	"github.com/prettysmartdev/botcore/server"
	"github.com/prettysmartdev/botcore/server/botcoretest"
)

func TestAgent(t *testing.T) {
	bc := botcoretest.Start(t, server.Options{})
	agent := runtime.Custom("echo", runtime.Capabilities{Replay: true}, echo)
	go runtime.Run(t.Context(), runtime.Config{Handler: bc.Handler(), Runtimes: []runtime.Runtime{agent}})

	c := client.New(client.Config{Handler: bc.Handler()})
	thread, err := c.Create(t.Context(), client.NewThread{Scope: []string{"demo"}, Runtime: "echo"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Submit(t.Context(), thread, client.Input{Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	var texts client.Texts
	said := ""
	for update, err := range c.Subscribe(client.Thread(thread), client.Beginning()).Updates(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		if step, ok := texts.Add(update); ok {
			said = step.Text
		}
		if update.Event != nil && update.Event.Type == "turn.ended" {
			break
		}
	}
	if said != "You said: hi " {
		t.Errorf("it said %q", said)
	}
}
```

A runner in a process of its own gets a URL and a token from `bc.Listen()`.

## 6. Watch it

Each turn is one trace of OpenTelemetry, from the submit to the last step. [Traces and metrics](telemetry.md) says how to turn that on.

## If something is wrong

- `botcore doctor` checks the database, the port and the connection, and says what to change.
- `botcore dev --reset` starts again with an empty database.
- `botcore dev --no-tui` prints the log instead of showing the threads.
- `botcore dev --help` has the rest.

## Before the first release

In a clone of this repository, `make botcore` builds `bin/botcore`. Put that directory on your `PATH`. After `botcore new`, have the project use the modules of the clone, and go on with `go mod tidy`:

```sh
go mod edit -replace github.com/prettysmartdev/botcore/proto=/path/to/botcore/proto \
            -replace github.com/prettysmartdev/botcore/sdk=/path/to/botcore/sdk \
            -replace github.com/prettysmartdev/botcore/server=/path/to/botcore/server
```

Without these lines, `go mod tidy` takes the SDK of `main` on GitHub, which can be older or newer than the `botcore` of your clone.
