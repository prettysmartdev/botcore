# Continuous Integration and Deployment

Platform: GitHub Actions

## Pipelines:

Build:
- Build every Go module, the npm package and the Rust crate (planned).
- Regenerate code from `proto/` and fail if the result differs from what is committed.

Test:
- Lint: `go vet`, TypeScript in strict mode, `buf lint`.
- From an empty directory to a first reply, on Linux, macOS and Windows: `botcore dev` with the starter in Go, `npx botcore dev` in a new npm project with the packed packages, and a dev database from before the first release, which is refused and begun anew with `--reset`. See [Local Development](localdev.md).
- Everything that a release builds, for every system: the binaries, the npm packages, both Helm charts and the three container images, each of which is tried. Nothing is published.
- `make test-operator`: the operator against the API server of Kubernetes, without nodes. Each step of a token, an upgrade and a pool is cut off before and after every write, and has to end right all the same. The objects of the operator are compared with those of the Helm chart. The versions of the API server and of the tools are pinned in the `Makefile`.
- `make e2e`: botcore, the operator, runners in Go and TypeScript and a load generator in a cluster that kind makes, installed with the chart in a namespace with the strictest rules for pods. A pull request runs the tests of what upgrades, drained nodes and scaling do to turns that run, and the night runs all of them. More is below.
- `make e2e-agent-hosts`: the [agent hosts](../../docs/kubernetes-agent-hosts.md) in a cluster of k3s, with botcore and both charts. A pull request runs it in two jobs, one with awman and its microVMs and one with a stand-in for awman. The night runs all of it with microVMs. More is below.
- `make outside`: the published Go modules, packed as a release of this commit would, install and build outside of the repository. It replaces the versions of `proto` and `sdk` that the `go.mod` files name by the modules of this commit, and says which, so it doesn't check those versions.
- `make committed`, only on main: each Go module builds as it is committed, with `GOWORK=off`, so with the versions that its `go.mod` names. A pull request that changes `proto` or `sdk` and what uses them can't pass that, because a `go.mod` can only name a commit that is on main already.
- `make chart`: what each of the two Helm charts makes of the values in its `ci/` is what `ci/golden` has, with Helm 3 and Helm 4, and fits the schemas of the oldest and the newest Kubernetes that it is for. It refuses the values that it should, and its README has every value. What the chart `botcore` has from elsewhere in the repository is the same there, and its settings are those of `botcore serve`.
- `make observability`: the dashboard and the alerts ask only for metrics that botcore has, and each alert fires when it should.
- `buf breaking` against the default branch.
- The store suite on Postgres and on SQLite.
- The conformance suite against each SDK, on Postgres and on SQLite. It runs the SDK as a separate process, kills it at chosen points and compares what botcore stored with one expected record for all languages. Random kills run for more rounds at night.
- With two or more SDKs, every pair of them on one botcore: a parent in one language joins children in the other, and one finishes a turn that the other began.
- The bridge suite, against a plain table. Each bridge in both directions against the real library, for every version it supports (planned).
- Failure tests, on Postgres and on SQLite: runners killed at random, the bus killed during live turns, and every wake deleted.
- On a schedule: 1,000 running turns with one reader on a whole tenant. Stored events reach the reader within 250 ms at the 99th percentile. Every pull request runs a small version with 100 turns, which checks that every event arrives in order, and has no limit on the time. The large one has a job, and so a machine, of its own, because anything beside it would be measured too. It prints the 50th and 99th percentile either way.
- On the same schedule: `make vuln`, which runs `govulncheck` over every Go module, also `tools/observability` and `tools/chart`, which are not in `go.work`.

The existing read-only Nightly workflow can be dispatched on a repair branch with `validate_ci: true` before opening a pull request. It also calls the complete CI workflow at the caller's exact source, with all existing jobs and platforms. `committed` retains its main-push-only policy; the separate `Committed modules (branch validation)` job runs the same `make committed` for a repair that changes no unpublished module API. Its isolated readonly builds are required evidence for that validation, not a passing skipped main-only job. Branch validation compares `make breaking` with the fetched main branch, since dispatch events have no push predecessor. Manual validations have separate concurrency groups per run. CI prints the checked-out source and tree, and retains the verbose Postgres/race test log even on failure so a timeout can be diagnosed.

Each job has a time limit above that of the tests in it (`TEST_TIMEOUT`, `FAILURE_TIMEOUT`, `CONFORMANCE_TIMEOUT`, `E2E_TIMEOUT` and `E2E_AGENT_HOSTS_TIMEOUT` in the `Makefile`), so that a test that hangs is named in the output instead of being cut off with the job. The stress tests of the store that run one after the other have no limit of their own but that of the package: they fail when nothing has moved for a minute. `StressSharedDatabase` runs beside the other tests and has five minutes, as each of them does.

The Postgres planner-count regression uses a private database: creating or dropping another schema invalidates cached search paths throughout its database. It deliberately changes a schema in the shared test database after warming its connection, and still requires zero new plans for the next ten threads. The test role needs to create databases and enable planner statistics, as the hosted superuser does.

The actions that the pipelines use are pinned to a commit, with the version beside it. A tag can be moved to other code, a commit can't.

In Kubernetes: [`e2e/`](../../e2e) is the one suite that has everything of botcore together. The agent hosts have [one of their own](#agent-hosts-on-kubernetes). What a part does by itself is tested where it is cheaper: the operator in `make test-operator`, what the chart makes in `make chart`.

- Every test installs what it needs in a namespace of its own: a Postgres, botcore, runners and a load generator that goes through the Service. Then it does one thing to them under load, such as an upgrade.
- What must hold is looked at from three sides: the clients, which know each turn that they submitted and each event that they got; a ledger outside of botcore, in which the runners write each step that they do; and botcore's tables.
- After each test, every turn has ended once, no step that must not be repeated was done twice, and every reader has the same log as botcore, without a gap. No token is in a log, an Event or a resource.
- No call of a client may fail, and no turn may use up an attempt, but for the two tests in which botcore or its database is away on purpose: an upgrade with other tables, and a Postgres that goes away. There the errors are counted and printed, and each has to say that botcore or its database was away.
- The suite also has bounds for the slowest submit, for how long a reader has no event, and for how often readers have to read their threads again: 10 seconds, 10 seconds and never, and more where something is away on purpose. They are ten times what a quiet machine shows, so they find what hangs, and don't measure how fast botcore is. `e2e/site_test.go` has the numbers.
- The version with other tables is this copy with one more migration, which [`next-tables.sh`](../../e2e/next-tables.sh) adds. The two versions with the same tables are the same code with two numbers.
- What isn't tried here:
  - a Postgres that fails over to a standby. Only one that restarts is.
  - streams through an Ingress or a gateway. All clients and runners use the Service. The chart's tests only look at what they get to see.
  - Argo CD, KEDA, cert-manager, and an adapter for external metrics.
  - a cluster with more than one machine: the nodes of kind are containers.

### Agent hosts on Kubernetes

[`e2e/agenthosts/`](../../e2e/agenthosts/doc.go) makes a cluster of k3s in Docker containers, one server and three workers, and installs botcore and the chart `botcore-agent-hosts` there. It submits turns as an app does, and then does to the hosts what happens to them. Only the API of the cluster has a port, on the loopback, and the suite checks that.

What runs in the pods is one of two:

| `AGENT_HOSTS` | awman | What it shows |
|---|---|---|
| `kvm` | The image as a release has it, with the real awman, and a microVM for each turn. The agent is a script that reports as Claude Code does. No model is called | That the whole works |
| `standin` | A stand-in that runs each agent as a process, and a `/dev/kvm` that is only a file. The chart, the runner, botcore and the cluster are the real ones | That the chart and the runner do their part. Nothing about awman or about what a microVM keeps in |

| Job | Mode | Tests | Limit of the tests, and of the job |
|---|---|---|---|
| `agent-hosts` in CI | `kvm` | Two pools beside each other, killed containers and pods, a stop in the middle of turns, the time limit on a turn also with a microVM that hangs, what an agent can reach, and the device plugin | 45 and 60 minutes |
| `agent-hosts-standin` in CI | `standin` | Nodes without KVM or with another group, too little disk, the NetworkPolicy, a node that is drained and one that is cut off, upgrades of the hosts and of botcore under load, and a soak of 40 turns | 45 and 60 minutes |
| `agent-hosts (suite)` at night | `kvm` | All of these but the soak | 85 and 100 minutes |
| `agent-hosts (soak)` at night | `kvm` | 1,000 turns, while pods, containers and nodes go away at random | 205 and 220 minutes |

- A job with `kvm` fails if its machine has no `/dev/kvm`. So one that is green has run microVMs.
- After each test, every turn has ended once, no turn's agent has begun twice, and no sandbox is left on a node. With `kvm`, the files of each turn that ended well are on its thread's branch in Git.
- A turn that loses its host fails, because the tests' runtime has no journal, and its thread has to go on with the next turn. The soak lets turns fail for that reason only, and prints how many did. It also prints its `SOAK_SEED`, with which the choices are the same again.
- What isn't tried here:
  - a turn with aw and a scripted model, and that such a turn survives a drained node and the end of awman.
  - a real agent with a model.
  - a real cloud, with its disks, its network and its autoscaler.
  - more than one machine: the nodes are containers, and share a kernel and a disk.
  - Kubernetes in another version than 1.33. `make chart` compares the resources with the schemas of the newest one, too.

Between releases, `sdk/go.mod` names a commit on main for `proto`, and `server/go.mod` one for `proto` and one for `sdk`. `go get` of a commit works for others only if these have what the module uses. A pull request can't name its own commits: they are squashed, so they never get to main. So a change to `proto/` or `sdk/` that `sdk` or `server` uses needs a second pull request:
1. Merge the change. `make committed` fails for it on main, and so does CI, until step 3 is merged.
2. Take the commit that it became on main, `<commit>`. With `GOWORK=off`, and in this order:
   - in `sdk/`: `go get github.com/prettysmartdev/botcore/proto@<commit>`, then `go mod tidy`.
   - in `server/`: `go get github.com/prettysmartdev/botcore/proto@<commit> github.com/prettysmartdev/botcore/sdk@<commit>`, then `go mod tidy`.
3. Check it with `make committed`, and merge it. One commit is enough for both, because `server` names the `proto` that it needs itself and doesn't depend on which one `sdk` named at that commit.

Releases:
- Tagged from the default branch once every pipeline passes. Nothing is tagged yet.
- Everything has one version: the binary, the images, the Helm charts, the Go modules and the npm packages.
- The Go modules come first. They go one after the other, because each names the versions of those that it needs: `sdk` that of `proto`, and `server` those of `proto` and `sdk`, whose client `botcore tui` uses. Do what is left of the steps between releases first, so that CI passes on main. Then:
  1. Tag `proto/vX.Y.Z`.
  2. Commit `go get github.com/prettysmartdev/botcore/proto@vX.Y.Z` in `sdk/`, with `GOWORK=off`. Tag that commit `sdk/vX.Y.Z`, once it is on main and CI has passed there.
  3. Commit `go get` of `github.com/prettysmartdev/botcore/proto@vX.Y.Z` and `github.com/prettysmartdev/botcore/sdk@vX.Y.Z` in `server/`, with `GOWORK=off`. Tag that commit `server/vX.Y.Z`, once it is on main and CI has passed there. Nothing in `proto/` or `sdk/` may have changed since their tags.
- Then tag the same commit `vX.Y.Z` and push that tag, by itself: GitHub starts nothing if more than three tags come at once. It starts [`release.yml`](../../.github/workflows/release.yml), which does this:
  1. It checks that the commit is on main, that CI has passed for it there, that the tags of the Go modules are there, that `sdk` and `server` require this version of the others, that `proto/` and `sdk/` are what their tags have, and that npm can take the version: neither `@botcore/sdk` nor `@botcore/cli` has it already, unless this GitHub release is public. If not, nothing is published.
  2. It builds the binaries for Linux, macOS and Windows on amd64 and arm64, without cgo, packs them as archives with `checksums.txt` (SHA-256), and checks that the one for this machine knows its version and commit. Nothing from npm runs in this job. Another one builds the npm packages and installs them, to see that they work.
  3. It builds the image for `linux/amd64` and `linux/arm64` into one file, and tries the one for amd64 from that file. Nothing starts the one for arm64, or a binary for macOS, Windows or arm64. Another job packs both Helm charts with [`tools/release/chart.mjs`](../../tools/release/chart.mjs), which puts the version and the commit into them, and has Helm render them. The image of the agent hosts has a job as well, for `linux/amd64` only. It is always built and tried, whether it is published or not, and before that `make verify-awman` fetches the awman that [`Dockerfile.agent-host`](../../Dockerfile.agent-host) names, compares its SHA-256 with the one there, and has `gh attestation verify` check that awman's own release workflow built it. If any of that fails, the image and the chart of the agent hosts aren't published. Everything else is: the job can be run again by itself.
  4. When all of that has worked, it makes the GitHub release. It is a draft until all files are there.
  5. It pushes the image from step 3 to `ghcr.io/prettysmartdev/botcore`, as `X.Y.Z`, if the GitHub release is still public then: this job can be run again by itself, days later.
  6. In the same way, and also only while the release is public, it builds, tries and pushes the image of the operator, as `ghcr.io/prettysmartdev/botcore-operator`.
  7. After both images it pushes the chart, also only while the release is public, to `ghcr.io/prettysmartdev/charts/botcore`, as `X.Y.Z`. If that is there already, it has to be from the same commit.
  8. The image and the chart of the agent hosts follow in the same way, as `ghcr.io/prettysmartdev/botcore-agent-host` and `ghcr.io/prettysmartdev/charts/botcore-agent-hosts`, **but only with an awman that is new enough**: `oldest` in [`tools/release/awman.mjs`](../../tools/release/awman.mjs), which is v0.16.0, the first that has awman PR #208 (restart recovery and leases). With an older one both jobs are skipped, a notice in the run says why, and `publish.mjs` would refuse them, too. Everything else is published all the same.
  9. It builds the npm packages again, with the `checksums.txt` that is public now, and tries them against the public release. Then it publishes `@botcore/sdk` and `@botcore/cli`.
- What builds has no secret and may write nothing. What publishes takes the files from there, installs nothing and runs only [`tools/release/publish.mjs`](../../tools/release/publish.mjs), with its tests in `make test-release`.
- Every job of a run can replace the files that another one left for the next. So the job that makes them also hands over their digest, as an output of the job, and the one that publishes compares it.
- The job that publishes on npm never publishes the packages that it is handed. It reads their files, checks them and packs them again with the writer of this repository, so what npm gets has nothing of the archive that came. For `@botcore/cli`, the files have to be exactly those of the commit, with the checksums of the public release. For `@botcore/sdk`, `package.json`, `README.md` and `LICENSE` have to be those of the commit, and everything else is below `dist/`, without another `package.json` or a `node_modules` there. Both are checked before the first one is published.
- After each `npm publish`, it gets the version back from npm and compares it with what it made, byte for byte but for the compression. The same decides about a version that is on npm already: if it is the same, an earlier run published it and this one goes on, and if not, the job fails. So a run that is repeated can finish, and a version that somebody else published is never taken for this one.
- What is still taken on trust:
  - For `dist/` of `@botcore/sdk`, the TypeScript compiler and the packages in `ts/package-lock.json`, which make it. One that was tampered with could change what is in `dist/`, and that runs in the programs that use the SDK. It can't add an install script, and can't change the binaries, the image or `@botcore/cli`.
  - For the binaries, Go and its modules, with the checksums in `go.sum`.
  - For the chart, only this repository. Helm, from Go's modules, tries it before and has no part in what is packed.
  - For the image of the agent hosts, also awman's release and Ubuntu's packages for Git and the certificates. awman is pinned by its checksum, and its attestation says which workflow made it, not what is in it.
  - For the image, the same, the base image and BuildKit, which are pinned by digest in the [`Dockerfile`](../../Dockerfile) and the [`Makefile`](../../Makefile).
  - For everything, the pinned actions and what GitHub's machines have installed: Docker, skopeo, Helm, `gh`, and Node with npm.
- `latest`, on GitHub, in the registry of the image and on npm: each step decides it when it publishes, from the GitHub releases that are public at that moment, and not from tags. So a job that is run again days later doesn't take it from a higher version. On npm, a prerelease such as `v0.2.0-rc.1` gets the tag `next`, and a fix to an older version `previous`.
- One release runs at a time. GitHub lets only one more wait: if a third tag comes, the one that waited is cancelled. Push the next tag when a release is done, or run the cancelled one again.
- npm makes the first version of a package `latest`, whatever it is told. So a prerelease is refused while `@botcore/sdk` or `@botcore/cli` isn't on npm. The first release is one that everybody may get, such as `v0.1.0`.
- A fix to an older version, such as `v0.1.1` after `v0.2.0`, can only be released from a commit on main. There is no way yet to release from a branch: the checks refuse a commit that isn't on main, and CI doesn't run for one.
- To try all of it but the publishing, start the workflow by hand.

If a job of a release fails:
- Run the failed jobs again. They take what was built before. What is public stays as it is: a GitHub release that is complete and from this commit is accepted, also if its files have other bytes than a new build, as after a fix release of Go. npm gets the checksums of what is public.
- GitHub allows that for 30 days. After that, delete the tag `vX.Y.Z` and push it again for the same commit. That can turn the public release into a draft, and the new run then publishes that same draft again. If the earlier run got as far as npm, the first job refuses the version, because it is on npm and its release isn't public. Then publish the draft by hand on GitHub and run the job again. Do that only if it was this release that put the version on npm.
- A draft is deleted and made again only if a file is missing in it or isn't right. If it can't be fetched, the job fails and the draft stays.
- If the release can't be finished, take a new version. Never move a tag of a version that was public: Go's proxy and npm keep what they have seen.

Go in a release:
- The binaries take the newest fix release of the version that CI tests with (`1.27.x`).
- The image takes the one that [`Dockerfile`](../../Dockerfile) names, with its digest. Nothing updates that by itself. Look for a newer one before each release: `docker buildx imagetools inspect golang:1.27` prints the digest, and `docker run --rm golang:1.27 go version` the version. Change both in the `Dockerfile`, in a pull request. `BUILDKIT` in the `Makefile` is the same for the program that builds the image.
- `Dockerfile.operator` and `Dockerfile.agent-host` name the same Go, and change with it.

awman in a release:
- [`Dockerfile.agent-host`](../../Dockerfile.agent-host) names the version and the SHA-256 of `awman-linux-amd64`, in the two `ARG` lines at its top. All else that builds, tests or releases reads them there. Change both together, with the checksum from `SHA256SUMS` of awman's release, and run `make verify-awman`. CI doesn't run that, only a release does. The build of the image compares the checksum as well.
- It names awman v0.16.0, the first release that the runner works with. If one of the two lines is no version or no checksum, the build of the image, `make test-release` and every step of a release fail, also those for everything else. So such a commit must not be merged.
- `AWMAN_BINARY=/path/to/awman` has `make agent-host-image`, `make e2e-agent-hosts` and `make chaos-demo` take an awman that was built by hand. The image's label and `botcore-awman version` then say `local-` and the start of its checksum. `make agent-host-image-archive`, which builds what a release pushes, and `make verify-awman` refuse it.
- `oldest` in `tools/release/awman.mjs` has what to look at before it is raised.

The database in a release:
- A release with a new schema version adds the database of the version before it to `tools/localrun/testdata`, and a part that upgrades it to `localrun.mjs`.

What the owner of the repository sets up once:
- The environment `release`, in the settings of the repository, before the first tag. Every job that publishes uses it. Allow it only for tags that match `v*`, and add required reviewers if somebody should agree to each release. If it isn't there, GitHub makes one without any protection.
- In that environment, and not in the repository, the secret `NPM_TOKEN`: a granular access token of npm that may publish in the scope `@botcore`, which has to belong to the project. Without it the npm step says so and is skipped, and everything else is published.
- Better, later: npm's trusted publishing, where npm trusts this workflow and there is no token to keep. It is set up for each package once that is on npm. The workflow would need a change for it.
- A rule that lets only maintainers push or delete tags that match `v*`, `proto/v*`, `sdk/v*` and `server/v*`.
- After the first release, make the packages `botcore`, `botcore-operator` and `charts/botcore` on ghcr.io public. GitHub makes them private. The same goes for `botcore-agent-host` and `charts/botcore-agent-hosts` after the first release that has them.
- The rest uses the token of the workflow itself. Only the job that makes the release can write to the repository, and only those for the images and the charts to its packages. The workflow never runs for a pull request.

Versioning:
- Semantic versions for the server, each SDK and each bridge.
- The protocol version is separate. From version 3 on, the server supports the current and the previous one (planned).

Publishing:
- Operator for Kubernetes: a container image. Its Go module isn't published.
- Server: binaries, a container image, a Helm chart, the Go module and the npm package `@botcore/cli`, which fetches the binary.
- Agent hosts: a container image and a Helm chart, once their awman is new enough. The Go module of the runner isn't published.
- SDKs: Go modules, the npm package `@botcore/sdk` and a Rust crate (planned).
- Released binaries are not signed, but the checksums are published with them and inside `@botcore/cli`.

Deployment:
- None from this repository. Users deploy their own, on Kubernetes with the Helm charts that a release publishes.
