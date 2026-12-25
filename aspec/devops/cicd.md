# Continuous Integration and Deployment

Platform: GitHub Actions

## Pipelines:

Build:
- Build every Go module, the npm package and the Rust crate (planned).
- Regenerate code from `proto/` and fail if the result differs from what is committed.

Test:
- Lint: `go vet`, TypeScript in strict mode, `buf lint`.
- From an empty directory to a first reply, on Linux, macOS and Windows: `botcore dev` with the starter in Go, `npx botcore dev` in a new npm project with the packed packages, and a dev database that an earlier version left. See [Local Development](localdev.md).
- Everything that a release builds, for every system, and the container image, which is started. Nothing is published.
- `make outside`: the published Go modules, packed as a release would, install and build outside of the repository.
- `buf breaking` against the default branch.
- The store suite on Postgres and on SQLite.
- The conformance suite against each SDK, on Postgres and on SQLite. It runs the SDK as a separate process, kills it at chosen points and compares what botcore stored with one expected record for all languages. Random kills run for more rounds at night.
- With two or more SDKs, every pair of them on one botcore: a parent in one language joins children in the other, and one finishes a turn that the other began.
- The bridge suite, against a plain table. Each bridge in both directions against the real library, for every version it supports (planned).
- Failure tests, on Postgres and on SQLite: runners killed at random, the bus killed during live turns, and every wake deleted.
- On a schedule: 1,000 running turns with one reader on a whole tenant. Stored events reach the reader within 250 ms at the 99th percentile. Every pull request runs a small version with 100 turns, which checks that every event arrives in order, and has no limit on the time. The large one has a job, and so a machine, of its own, because anything beside it would be measured too. It prints the 50th and 99th percentile either way.
- On the same schedule: `make vuln`, which runs `govulncheck` over every Go module.

The actions that the pipelines use are pinned to a commit, with the version beside it. A tag can be moved to other code, a commit can't.

Releases:
- Tagged from the default branch once every pipeline passes. Nothing is tagged yet.
- Everything has one version: the binary, the image, the Go modules and the npm packages.
- The Go modules come first. They go one after the other, because each names the versions of those that it needs: `sdk` that of `proto`, and `server` those of `proto` and `sdk`, whose client `botcore tui` uses. Until the first release these are commits on main, and they can lack what a later commit added:
  1. Tag `proto/vX.Y.Z`.
  2. Commit `go get github.com/prettysmartdev/botcore/proto@vX.Y.Z` in `sdk/`, with `GOWORK=off`. Tag that commit `sdk/vX.Y.Z`, once it is on main and CI has passed there.
  3. Commit `go get` of `github.com/prettysmartdev/botcore/proto@vX.Y.Z` and `github.com/prettysmartdev/botcore/sdk@vX.Y.Z` in `server/`, with `GOWORK=off`. Tag that commit `server/vX.Y.Z`, once it is on main and CI has passed there. Nothing in `proto/` or `sdk/` may have changed since their tags.
- Then tag the same commit `vX.Y.Z` and push that tag, by itself: GitHub starts nothing if more than three tags come at once. It starts [`release.yml`](../../.github/workflows/release.yml), which does this:
  1. It checks that the commit is on main, that CI has passed for it there, that the tags of the Go modules are there, and that `sdk` and `server` require this version of the others, and that `proto/` and `sdk/` are what their tags have. If not, nothing is published.
  2. It builds the binaries for Linux, macOS and Windows on amd64 and arm64, without cgo, and makes the GitHub release with an archive for each and `checksums.txt` (SHA-256). The release is a draft until all files are there.
  3. It pushes the image for `linux/amd64` and `linux/arm64` to `ghcr.io/prettysmartdev/botcore`, as `X.Y.Z`, and as `latest` if no higher version was released.
  4. It publishes `@botcore/sdk` and `@botcore/cli` on npm, the second with the checksums of this release in it, after it has tried that package against the public release. The npm tag is `latest`, `next` for a prerelease such as `v0.2.0-rc.1`, or `previous` for a fix to an older version.
- If a job fails, run the failed jobs again. What is public already stays as it is: a release with other files than the new build fails the job.
- To try all of it but the publishing, start the workflow by hand.
- A release with a new schema version adds the database of the version before it to `tools/localrun/testdata`.

What the owner of the repository sets up once:
- The secret `NPM_TOKEN`: a granular access token of npm that may publish in the scope `@botcore`, which has to belong to the project. Without it the npm step says so and is skipped, and everything else is published.
- After the first release, make the package `botcore` on ghcr.io public. GitHub makes it private.
- The rest uses the token of the workflow itself. Only the job that makes the release can write to the repository, and only the one for the image to its packages. The workflow never runs for a pull request.

Versioning:
- Semantic versions for the server, each SDK and each bridge.
- The protocol version is separate. From version 3 on, the server supports the current and the previous one (planned).

Publishing:
- Server: binaries, a container image, the Go module and the npm package `@botcore/cli`, which fetches the binary.
- SDKs: Go modules, the npm package `@botcore/sdk` and a Rust crate (planned).
- Released binaries are built with the newest fix release of the version of Go that CI tests with (`1.26.x`). They are not signed, but the checksums are published with them and inside `@botcore/cli`.

Deployment:
- None from this repository. Users deploy their own. A Helm chart and an operator (planned, #17).
