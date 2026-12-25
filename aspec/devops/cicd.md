# Continuous Integration and Deployment

Platform: GitHub Actions

## Pipelines:

Build:
- Build every Go module, the npm package and the Rust crate (planned).
- Regenerate code from `proto/` and fail if the result differs from what is committed.

Test:
- Lint: `go vet`, TypeScript in strict mode, `buf lint`.
- `make outside`: the published Go modules, packed as a release would, install and build outside of the repository.
- `buf breaking` against the default branch.
- The store suite on Postgres and on SQLite.
- The conformance suite against each SDK, on Postgres and on SQLite. It runs the SDK as a separate process, kills it at chosen points and compares what botcore stored with one expected record for all languages. Random kills run for more rounds at night.
- With two or more SDKs, every pair of them on one botcore: a parent in one language joins children in the other, and one finishes a turn that the other began.
- The bridge suite, against a plain table. Each bridge in both directions against the real library, for every version it supports (planned).
- Failure tests, on Postgres and on SQLite: runners killed at random, the bus killed during live turns, and every wake deleted.
- On a schedule: 1,000 running turns with one reader on a whole tenant. Stored events reach the reader within 250 ms at the 99th percentile. Every pull request runs a small version with 100 turns, which checks that every event arrives in order, and has no limit on the time. The large one has a job, and so a machine, of its own, because anything beside it would be measured too. It prints the 50th and 99th percentile either way.
- On the same schedule: `make vuln`, which runs `govulncheck` over every Go module.

Each job has a time limit above that of the tests in it (`TEST_TIMEOUT`, `FAILURE_TIMEOUT` and `CONFORMANCE_TIMEOUT` in the `Makefile`), so that a test that hangs is named in the output instead of being cut off with the job. The stress tests of the store that run one after the other have no limit of their own but that of the package: they fail when nothing has moved for a minute. `StressSharedDatabase` runs beside the other tests and has five minutes, as each of them does.

The actions that the pipelines use are pinned to a commit, with the version beside it. A tag can be moved to other code, a commit can't.

Releases:
- Tagged from the default branch once every pipeline passes. Nothing is tagged yet (planned, #15).
- The Go modules need three steps, because `sdk` and `server` name the version of `proto` that they need. Until the first release that is a commit on main, and it can lack what a later commit added to `proto`:
  1. Tag `proto/vX.Y.Z`.
  2. Commit `go get github.com/prettysmartdev/botcore/proto@vX.Y.Z` in `sdk/` and in `server/`, each with `GOWORK=off`.
  3. Tag that commit `sdk/vX.Y.Z` and `server/vX.Y.Z`.

Versioning:
- Semantic versions for the server, each SDK and each bridge.
- The protocol version is separate. From version 3 on, the server supports the current and the previous one (planned).

Publishing (planned, #15):
- Server: binaries and a container image.
- SDKs: Go modules, the npm package `@botcore/sdk` and a Rust crate (planned).

Deployment:
- None from this repository. Users deploy their own. A Helm chart and an operator (planned, #17).
