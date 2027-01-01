# Setup

## User installation

Download:
- Server, all of the same version:
  - `go install github.com/prettysmartdev/botcore/server/cmd/botcore@latest`
  - An archive for Linux, macOS or Windows, on amd64 or arm64, from the GitHub release. `checksums.txt` beside them has the SHA-256 of each. The binaries are not signed, so macOS and Windows can ask before they run one that a browser fetched.
  - `npm install --save-dev @botcore/cli` for a TypeScript project, then `npx botcore`.
  - The container image `ghcr.io/prettysmartdev/botcore`.
- SDK: `go get github.com/prettysmartdev/botcore/sdk`, `npm install @botcore/sdk`, or the Rust crate (planned).
- The first release is not tagged yet, so today all of it comes from a clone: `make build`. The [quickstarts](../../docs) say how a project uses it.

The npm package `@botcore/cli`:
- The name `botcore` on npm belongs to someone else.
- It is a launcher without dependencies. When it is installed it fetches the binary of its own version from the GitHub release, over HTTPS, and checks it against the SHA-256 that is in the package. Nothing else comes from the network, and what doesn't match is never stored or run.
- If install scripts are off or the fetch failed, the first `npx botcore` fetches it. Only a wrong checksum fails an install, because a project has more in it than botcore. A fetch ends after 5 minutes at the latest.
- It passes on arguments, signals and the exit code.
- For a program that starts botcore itself, `node node_modules/@botcore/cli/lib/path.js` prints the path of the binary, and fetches it first if it isn't there.
- `HTTPS_PROXY` is honoured from Node 22.21 and 24.5 on. A mirror can't be set.

Quickstarts, from nothing to a first reply: [Go](../../docs/quickstart-go.md) and [TypeScript](../../docs/quickstart-typescript.md).

In a container:
- The image has the static binary, the certificates of public authorities and nothing else: no shell, no package manager. It runs as user 65532. Its entry point is `botcore`, and its working directory is `/data`.
- `botcore dev`, with the data in a named volume:

  ```sh
  docker run --rm -p 127.0.0.1:8080:8080 -v botcore-dev:/data \
    ghcr.io/prettysmartdev/botcore dev --listen 0.0.0.0 --unsafe-listen --port 8080
  ```

- `--unsafe-listen` is needed there, because a published port arrives at the container's own address and not at its loopback. The token of `botcore dev` is no secret, so what keeps others out is the `127.0.0.1:` in `-p`. Without it, everybody who can reach the machine can do anything with this botcore. Other containers on the same Docker network can reach it in any case. Use the same port on both sides, because the URL that it prints and writes to `.botcore/dev.env` has the inner one.
- A named volume belongs to user 65532 by itself. On Linux it can be the project instead, with `--user "$(id -u):$(id -g)" -v "$PWD:/data"`. Don't do that with Docker Desktop on macOS or Windows: there the directory is shared with a virtual machine, and SQLite's WAL and the lock on `.botcore` need locks and shared memory, which such a share doesn't promise. The database could be damaged, above all if a program outside the container opens it too.
- To serve with a token of your own, the container has to listen on its own address too. It also needs the installation key, in a file that user 65532 can read. The file of `botcore key create` can only be read by you, so make it with `sudo install -o 65532 -m 400 botcore.key /path/to/botcore.key`:

  ```sh
  docker run --rm -v botcore:/data -e BOTCORE_DATABASE_URL=sqlite:botcore.db ghcr.io/prettysmartdev/botcore migrate
  docker run -p 127.0.0.1:8080:8080 -v botcore:/data -e BOTCORE_DATABASE_URL=sqlite:botcore.db \
    -v /path/to/botcore.key:/etc/botcore/key:ro -e BOTCORE_INSTALLATION_KEY_FILE=/etc/botcore/key \
    -e BOTCORE_LISTEN=0.0.0.0:8080 -e BOTCORE_TOKEN ghcr.io/prettysmartdev/botcore serve
  ```

- That is plain HTTP, so with `-p 8080:8080` in its place, tokens and conversations cross the network for everybody on the way to read, and Docker opens the port on all addresses, often past the firewall of the machine. To serve other machines, put a proxy with TLS in front of it.
- `docker stop` waits 10 seconds before it kills, and botcore seldom needs more than 7. With `--stop-timeout 20` it always has enough.

On a developer's machine:
- Run `botcore dev` in the project. It needs no configuration. In a terminal it shows the threads, the runners and the log.
- `botcore tui` shows the same for a botcore that runs elsewhere, such as one in a container or on a server: set `BOTCORE_URL` and `BOTCORE_TOKEN`.
- Run `botcore new` for a runner and a client to start with, and go on as it says.
- `botcore dev --run .` starts botcore and the project's runner together, and stops both. It runs `make botcore/run`, so it needs `make`, on Linux or macOS. Otherwise, start the runner in a terminal of its own.
- `botcore dev send "Hello"` sends a message to an agent and prints the reply.
- If something doesn't work, run `botcore doctor`.
- [`cli.md`](cli.md) has the details of all of them.

Initial configuration of a server:
- Point `BOTCORE_DATABASE_URL` at a Postgres database or a SQLite file.
- Make the installation key with `botcore init`, or with `botcore key create --output FILE` in a script, save a copy of it in a safe place, and set `BOTCORE_INSTALLATION_KEY_FILE` to the file. All instances on the database get the same key.
- Run `botcore migrate`, then `botcore serve`.
- Create a runner token that names its runtimes and tenants, `botcore token create runner --runtime agent --tenant acme`, and give it to the runner together with botcore's URL, as `URL` and `Token` in the configuration of the SDK (`url` and `token` in TypeScript). The SDK reads no environment variables itself. If its agents spawn children on runtimes that other runners run, name those with `--spawn`.
- Create a service token for each app: `botcore token create service --scope acme --verbs read,write,decide`.
- `BOTCORE_TOKEN` for `botcore serve` is an admin token for the first start. A runner and a client can use it too.
- For a single binary, embed the server module in a Go program instead. No tokens or ports are needed:
  - Pass the installation key in `server.Options.InstallationKey`, as a `Key` of the package `server/installation`, or by the same settings. Keep it outside of the database.
  - Call `server.Migrate`, then `server.New`, and keep `Run` going for as long as the program works.
  - If one of the two fails, `errors.Is` tells why: `server.ErrNotMigrated`, `ErrSchemaTooNew`, `ErrOldLayout`, which needs a new database, `ErrUnreachable`, which may pass, `ErrWrongKey`, which needs the key that the database was set up with, or `ErrConfig`, also for a missing key.
  - Set `Handler` in the configuration of the SDK's runtime and client to the server's `Handler()`, in place of a URL and a token.
  - To stop, stop the runner first and botcore after it. If the process is killed instead, its turns go on after the next start, once the old leases have run out (`BOTCORE_LEASE_TTL`, 30 seconds by default) and botcore and the runner have been up for 15 seconds, or for one lease if that is shorter.
  - [`example/cmd/embedded`](../../example/cmd/embedded) is a complete program.

Superuser access:
- `botcore token` works directly on the database, so whoever holds the database credentials can create the first admin token.
- An admin token can read refs and act in every tenant. Runner and service tokens can't.
