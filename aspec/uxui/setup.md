# Setup

## User installation

Download:
- Server: the `botcore` binary or container image
- SDK: the Go modules, `@botcore/sdk` from npm, or the Rust crate

Initial configuration:
- Point `BOTCORE_DATABASE_URL` at a Postgres database or a SQLite file.
- Run `botcore migrate`, then `botcore serve`.
- Create a runner token that names its runtimes and tenants, and start a runner with `BOTCORE_URL` and `BOTCORE_TOKEN`.
- For a single binary, embed the server module in a Go program instead. No tokens or ports are needed.

Superuser access:
- `botcore token` works directly on the database, so whoever holds the database credentials can create the first admin token.
- An admin token can read refs and act in every tenant. Runner and service tokens can't.
