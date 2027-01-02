# Install and run botcore

**Nothing is released yet.** These work from the first release on. Until then, build from a clone with `make build`; both quickstarts say how to go on from there.

| With | |
|---|---|
| Go | `go install github.com/prettysmartdev/botcore/server/cmd/botcore@latest` |
| npm | `npm install --save-dev @botcore/cli`, then `npx botcore`. The package that is called just `botcore` is not ours. |
| A binary | From the [releases](https://github.com/prettysmartdev/botcore/releases), for Linux and macOS on amd64 and arm64. `checksums.txt` has the SHA-256 of each archive. |
| A container | `ghcr.io/prettysmartdev/botcore`, for amd64 and arm64 |

botcore runs on Linux and macOS. Windows isn't supported.

The SDKs are `go get github.com/prettysmartdev/botcore/sdk` and `npm install @botcore/sdk`.

From an empty directory to a first reply: the quickstarts for [Go](quickstart-go.md) and for [TypeScript](quickstart-typescript.md). In short, `botcore new` writes a small agent and a client, and `botcore dev --run .` runs botcore and that agent for a project, without a database or any set-up.

[Setup](../aspec/uxui/setup.md) has the container, and how to run it for more than development.

## The installation key

For more than development, botcore needs one key, and doesn't start without it. `botcore init` makes the key, asks you to save it, and helps to put it into a Kubernetes Secret or a file. In a script, `botcore key create --output FILE` makes a file with a new key. `botcore dev` makes a key of its own, and needs neither.

`BOTCORE_INSTALLATION_KEY_FILE` names the file for `botcore serve`. All instances on one database need the same key. In a container, mount the file read-only. The image runs as user 65532, who has to be able to read it. Only you can read the file that botcore makes, so give a copy of it to that user:

```sh
sudo install -o 65532 -m 400 ~/botcore.key /etc/botcore.key
docker run … -v /etc/botcore.key:/etc/botcore/key:ro -e BOTCORE_INSTALLATION_KEY_FILE=/etc/botcore/key
```

The key protects the connections between instances, and the page tokens that botcore gives out. It doesn't encrypt what is stored. Keep it in a password manager or a vault, outside the database and its backups.

If you lose it, no thread, message or token is lost with it, but no instance can start. Stop all instances, make a new key, set it in place of the old one and run `botcore key replace`. Then page tokens that are open stop working.

## Try it from a clone

In a directory of your own, with the `bin/botcore` that `make botcore` builds:

```sh
botcore new --lang go        # or ts: writes a runner and a client, and says how to go on
botcore dev                  # a botcore for this project, with a view of its threads; its data is in .botcore/
botcore dev --run .          # the same, and the project's runner with it; needs make, on Linux or macOS
botcore dev send "Hello"     # sends a message to the agent and prints the reply; from a second terminal
botcore doctor               # if something doesn't work
```

`make dev` runs botcore on SQLite and an example agent of this repository in one process, and takes orders for the agent from the terminal. It needs only Go.

To run botcore as a service, with Go and Node 22 to build everything:

```sh
make build
bin/botcore key create --output ~/botcore.key
export BOTCORE_INSTALLATION_KEY_FILE="$HOME/botcore.key"
export BOTCORE_DATABASE_URL=sqlite:botcore.db BOTCORE_TOKEN=token-for-trying-it-out
bin/botcore migrate
bin/botcore serve
```

The second command makes [the installation key](#the-installation-key). It never writes over a file. `BOTCORE_TOKEN` is an admin token for trying it out, of at least 16 bytes. `bin/botcore token create` makes tokens that allow less: for a runner, its runtimes and tenants, and for an app, a scope and verbs.

For Postgres, version 15 or later, make a database and a role that owns it, and use their URL:

```sh
sudo -u postgres createuser --pwprompt botcore
sudo -u postgres createdb --owner botcore botcore
export BOTCORE_DATABASE_URL='postgres://botcore:PASSWORD@localhost/botcore'
```

To upgrade, first run `botcore migrate --check` with the new version. If the tables are right for it, replace the instances one after the other, without a downtime. If not, stop all instances, run `botcore migrate` and start the new ones. That is a full downtime: nothing is lost, but nothing is answered or run until they are back. On Kubernetes, the [Helm chart and its operator](kubernetes.md) do these steps. Coding agents in microVMs have [a chart of their own](kubernetes-agent-hosts.md), which is experimental and not released yet. [Operations](../aspec/devops/operations.md) has the details.

To watch the main promise hold while processes are killed, run `make chaos-demo` in a clone: [the chaos demo](chaos-demo.md).

Next: [write a runner](runners.md), then [connect an app or a front end](apps.md).
