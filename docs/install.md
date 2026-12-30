# Install and run botcore

**Nothing is released yet.** These work from the first release on. Until then, build from a clone with `make build`; both quickstarts say how to go on from there.

| With | |
|---|---|
| Go | `go install github.com/prettysmartdev/botcore/server/cmd/botcore@latest` |
| npm | `npm install --save-dev @botcore/cli`, then `npx botcore`. The package that is called just `botcore` is not ours. |
| A binary | From the [releases](https://github.com/prettysmartdev/botcore/releases), for Linux, macOS and Windows on amd64 and arm64. `checksums.txt` has the SHA-256 of each archive. |
| A container | `ghcr.io/prettysmartdev/botcore`, for amd64 and arm64 |

The SDKs are `go get github.com/prettysmartdev/botcore/sdk` and `npm install @botcore/sdk`.

From an empty directory to a first reply: the quickstarts for [Go](quickstart-go.md) and for [TypeScript](quickstart-typescript.md). In short, `botcore init` writes a small agent and a client, and `botcore dev` runs botcore for a project, without a database or any set-up.

[Setup](../aspec/uxui/setup.md) has the container, and how to run it for more than development.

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

To upgrade, first run `botcore migrate --check` with the new version. If the tables are right for it, replace the instances one after the other, without a downtime. If not, stop all instances, run `botcore migrate` and start the new ones. That is a full downtime: nothing is lost, but nothing is answered or run until they are back. On Kubernetes, the [Helm chart and its operator](kubernetes.md) do these steps. Coding agents in microVMs have [a chart of their own](kubernetes-agent-hosts.md), which is experimental and not released yet. [Operations](../aspec/devops/operations.md) has the details.

To watch the main promise hold while processes are killed, run `make chaos-demo` in a clone: [the chaos demo](chaos-demo.md).

Next: [write a runner](runners.md), then [connect an app or a front end](apps.md).
