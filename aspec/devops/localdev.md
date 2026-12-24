# Local Development

Development: local, with Postgres and NATS in containers
Build tools: make, go, npm, cargo, buf

## Workflows:

Developer Loop:
- `make generate` after a change in `proto/`. It needs `make tools` once, and npm for the TypeScript generator.
- `make build` builds everything. It runs `npm ci` in `ts/` when the lock file has changed.
- `make dev` runs botcore on SQLite with the memory bus and an example runner, in one process. It needs no containers. It takes orders for the example agent from the terminal, and runners and clients on `127.0.0.1:8080` with the token `dev`.

Local testing:
- `make test` runs the unit tests of Go and TypeScript and the store suite on SQLite.
- `make test-all` starts Postgres, then adds the same on Postgres, and the failure tests and the conformance suite on both databases. NATS joins it with the bus.
- `make conformance-sqlite` is the quickest check of a change to an SDK against a real botcore. It needs Go and Node, and no container.
- Tests use scripted model endpoints and a small test agent for ACP. They need no API keys.
- Test storage behaviour against real databases, not mocks.

Version control:
- Work on a branch and merge through a pull request with passing checks.
- Keep a schema change and its generated code in the same commit.

Documentation:
- `aspec/` is the specification. A change in behaviour updates it in the same pull request.
- Public Go, TypeScript and Rust APIs have doc comments.
