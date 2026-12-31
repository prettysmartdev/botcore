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
botcore init --lang go
go mod tidy
```

`botcore init` writes a small starter into the directory `starter/`: a runner, which has the agent, and a client, which talks to it. In a project that has a `go.mod` already, it leaves the rest as it is.

## 3. Run it

Use three terminals, all in the directory `my-agent`. The first one runs botcore:

```sh
botcore dev
```

It keeps its data in `.botcore/` in your project, and needs no database and no set-up. It says where it listens and with which token, and writes both to `.botcore/dev.env`, where the starter finds them. Then it shows the threads in the terminal, with the log below them: `enter` opens one, `?` shows the keys, and `q` stops botcore.

The second one runs the agent:

```sh
go run ./starter runner
```

And the third one talks to it:

```sh
go run ./starter client "Hello"
```

```
You said: Hello
{"status":"done"}
```

Stop the runner, send another message, and start the runner again: the message waited for it. If you stop a runner in the middle of a reply, the next one goes on with it at once. If it is killed, the next one waits until botcore is sure that it is gone, for up to 30 seconds.

## 4. Make it yours

The agent is the function `echo` in `starter/runner.go`. It repeats what it is told. Call your model there, and pass its text on with `step.Text`. Each model or tool call is a step of its own, so that a turn which is run again doesn't repeat what is done.

If you have an agent already, the packages [`openresponses`](../sdk/openresponses) and [`acp`](../sdk/acp) run a model endpoint or an ACP agent without code of your own.

## 5. Test it

The package `botcoretest` gives a test a real botcore, in the test's own process and on a database that is gone after it:

```sh
go get github.com/prettysmartdev/botcore/server
```

```go
func TestAgent(t *testing.T) {
	bc := botcoretest.Start(t, server.Options{})
	go runtime.Run(t.Context(), runtime.Config{Handler: bc.Handler(), Runtimes: []runtime.Runtime{myRuntime}})

	c := client.New(client.Config{Handler: bc.Handler()})
	// Create a thread, submit a turn and read its events, as the starter's client does.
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

In a clone of this repository, `make botcore` builds `bin/botcore`. Put that directory on your `PATH`. After `botcore init`, have the project use the modules of the clone, and go on with `go mod tidy`:

```sh
go mod edit -replace github.com/prettysmartdev/botcore/proto=/path/to/botcore/proto \
            -replace github.com/prettysmartdev/botcore/sdk=/path/to/botcore/sdk \
            -replace github.com/prettysmartdev/botcore/server=/path/to/botcore/server
```
