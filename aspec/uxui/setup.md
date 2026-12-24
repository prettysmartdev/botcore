# Setup

## User installation

Download:
- Server: the `botcore` binary or container image (planned, #15). Today, `make build` in a clone makes the binary.
- SDK: the Go modules and `@botcore/sdk` from npm (planned, #15), or the Rust crate (planned). Today, use them from a clone, as the README says.

Initial configuration:
- Point `BOTCORE_DATABASE_URL` at a Postgres database or a SQLite file.
- Run `botcore migrate`, then `botcore serve`.
- Create a runner token that names its runtimes and tenants, `botcore token create runner --runtime agent --tenant acme`, and start a runner with `BOTCORE_URL` and `BOTCORE_TOKEN`.
- Create a service token for each app: `botcore token create service --scope acme --verbs read,write,decide`.
- To try botcore on one machine, set the same `BOTCORE_TOKEN` for `botcore serve`, the runner and the client instead. For the server it is an admin token.
- For a single binary, embed the server module in a Go program instead. No tokens or ports are needed:
  - Call `server.Migrate`, then `server.New`, and keep `Run` going for as long as the program works.
  - If one of the two fails, `errors.Is` tells why: `server.ErrNotMigrated`, `ErrSchemaTooNew`, `ErrUnreachable`, which may pass, or `ErrConfig`.
  - Set `Handler` in the configuration of the SDK's runtime and client to the server's `Handler()`, in place of a URL and a token.
  - To stop, stop the runner first and botcore after it. If the process is killed instead, its turns go on after the next start, once the old leases have run out (`BOTCORE_LEASE_TTL`, 30 seconds by default).
  - [`example/cmd/embedded`](../../example/cmd/embedded) is a complete program.

Superuser access:
- `botcore token` works directly on the database, so whoever holds the database credentials can create the first admin token.
- An admin token can read refs and act in every tenant. Runner and service tokens can't.
