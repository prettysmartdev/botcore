# Setup

## User installation

Download:
- Server: the `botcore` binary or container image (planned, #15). Today, `make build` in a clone makes the binary.
- SDK: the Go modules and `@botcore/sdk` from npm (planned, #15), or the Rust crate (planned). Today, use them from a clone, as the README says.

On a developer's machine:
- Run `botcore dev` in the project. It needs no configuration.
- Run `botcore init` for a runner and a client to start with, and start them as it says.
- If something doesn't work, run `botcore doctor`.
- [`cli.md`](cli.md) has the details of all three.

Initial configuration of a server:
- Point `BOTCORE_DATABASE_URL` at a Postgres database or a SQLite file.
- Run `botcore migrate`, then `botcore serve`.
- Create a runner token that names its runtimes and tenants, `botcore token create runner --runtime agent --tenant acme`, and give it to the runner together with botcore's URL, as `URL` and `Token` in the configuration of the SDK (`url` and `token` in TypeScript). The SDK reads no environment variables itself. If its agents spawn children on runtimes that other runners run, name those with `--spawn`.
- Create a service token for each app: `botcore token create service --scope acme --verbs read,write,decide`.
- `BOTCORE_TOKEN` for `botcore serve` is an admin token for the first start. A runner and a client can use it too.
- For a single binary, embed the server module in a Go program instead. No tokens or ports are needed:
  - Call `server.Migrate`, then `server.New`, and keep `Run` going for as long as the program works.
  - If one of the two fails, `errors.Is` tells why: `server.ErrNotMigrated`, `ErrSchemaTooNew`, `ErrOldLayout`, which needs a new database, `ErrUnreachable`, which may pass, or `ErrConfig`.
  - Set `Handler` in the configuration of the SDK's runtime and client to the server's `Handler()`, in place of a URL and a token.
  - To stop, stop the runner first and botcore after it. If the process is killed instead, its turns go on after the next start, once the old leases have run out (`BOTCORE_LEASE_TTL`, 30 seconds by default) and botcore and the runner have been up for 15 seconds, or for one lease if that is shorter.
  - [`example/cmd/embedded`](../../example/cmd/embedded) is a complete program.

Superuser access:
- `botcore token` works directly on the database, so whoever holds the database credentials can create the first admin token.
- An admin token can read refs and act in every tenant. Runner and service tokens can't.
