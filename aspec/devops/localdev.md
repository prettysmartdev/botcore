# Local Development

Development: local, with Postgres in a container
Build tools: make, go, npm, buf, and cargo for Rust (planned)

## Workflows:

Developer Loop:
- `make generate` after a change in `proto/`. It needs `make tools` once, and npm for the TypeScript generator.
- `go.work` joins the Go modules, so each is built with the others as they are in your copy. It is committed. With `GOWORK=off`, `sdk` and `server` take the version of `proto` that their `go.mod` names, and `server` that of `sdk`. After a change to `proto` or `sdk` these are too old until a commit on main has raised them, so your copy may not build that way.
- `make outside` checks that the Go modules would work without the rest of the repository in a release of your copy. For that it puts the modules of your copy in place of the versions that `go.mod` names, and says which. It can need the network.
- `make committed` builds each module with the versions that its `go.mod` names. If it fails after your change to `proto` or `sdk`, nothing is wrong with the change: the versions follow once it is on main, see [`cicd.md`](cicd.md).
- `make observability` checks the dashboard and the alerts in `deploy/observability/` against the metrics that the botcore of your copy has. Run it after you change a metric.
- `make generate-operator` after a change in `operator/api` or to a `+kubebuilder` comment. `make generate` has it too. It writes the CRDs, the role and `docs/kubernetes-resources.md`.
- `make build` builds everything. It runs `npm ci` in `ts/` when the lock file has changed.
- `botcore dev` is for an app's own project, see [`cli.md`](../uxui/cli.md). `make botcore` builds it as `bin/botcore`. Each project has a usual port between 8080 and 8179, from the path of its directory, so several can run at once. Read the URL from what it prints or from `.botcore/dev.env`. In a terminal it shows a view of the threads, `--no-tui` prints the log. A program that starts it can add `--stop-with-stdin`, so that it never outlives that program. In this repository, `make dev` runs botcore on SQLite with the memory bus and an example runner, in one process. It needs no containers. It keeps its data in `make-dev.db`, and its installation key beside it. If it refuses that file because its layout is from before the first release, stop it, delete `make-dev.db`, `make-dev.db-wal` and `make-dev.db-shm`, and start again. It takes orders for the example agent from the terminal, and runners and clients on `127.0.0.1:8080` with the token `dev-token-for-this-machine`.

- What `botcore new` writes is in `server/internal/command/starter/`. The files end in `.tmpl`, so that Go doesn't build them there. `example/starter_test.go` and `ts/src/e2e/starter.test.ts` compile and run them with the SDKs of your copy.

- The view in the terminal is `server/internal/tui`, on [Bubble Tea](https://github.com/charmbracelet/bubbletea). Its tests run the model without a terminal, on an embedded botcore with a runner, and draw every part at many sizes. `BOTCORE_URL=http://127.0.0.1:8080 BOTCORE_TOKEN=dev-token-for-this-machine bin/botcore tui` shows the botcore of `make dev`.

Local testing:
- `make test` runs the unit tests of Go and TypeScript and the store suite on SQLite.
- `make test-operator` tests the operator for Kubernetes against a real API server, which `make envtest` fetches once. It takes about 15 minutes, and needs Helm to compare the operator with the chart. `make test` runs them too if the API server is there, with fewer of the steps cut off, and skips them if not.
- `make e2e` makes a cluster with [kind](https://kind.sigs.k8s.io), installs botcore there with the chart of your copy, with the operator and without, and upgrades, drains, scales and removes it while runners and a load generator work. It needs Docker, kind, kubectl, Helm and Node. `make kind` gets the version of kind that CI has.
  - `make e2e E2E=TestDrain` runs one of the tests, which are in [`e2e/scenarios_test.go`](../../e2e/scenarios_test.go). With `KEEP=1` the cluster stays, and the next run with `KEEP=1` uses it again, with the images that are there then.
  - `make e2e-images` builds the images, and `make e2e-run` runs the tests with them. Where a container can't get at Go's modules, build them in another way under the same names, and use only the second one.
  - `KIND_IMAGE` is another image for the nodes. kind's own network enforces NetworkPolicies, but not with every kernel. Where it doesn't, the test of the policies skips and says so. `KUBE_ROUTER_IMAGE` names an image of [kube-router](https://www.kube-router.io) that enforces them there. kind can't load one that Docker has pulled for one processor of many, so build it: `echo 'FROM cloudnativelabs/kube-router:v2.12.1' | docker build -t kube-router:e2e -`.
  - `E2E_SIZING=1 make e2e E2E=TestSizing` measures what a pod does and takes.
- `make e2e-agent-hosts` does the same for the [agent hosts](cicd.md#agent-hosts-on-kubernetes): it builds the images and makes a cluster of k3s with four nodes in Docker containers. It needs an x86-64 machine with Docker, and Go. It takes Helm from `tools/chart` unless `HELM` names one. The nodes are privileged containers, as those of kind are.
  - With a `/dev/kvm`, awman runs a microVM for each turn. Without one, a stand-in plays awman, and the tests that need microVMs skip. `AGENT_HOSTS=kvm` or `AGENT_HOSTS=standin` chooses. Only `kvm` says anything about awman.
  - `E2E=TestDrain` and `KEEP=1` are as above. At the end of a run with `KEEP=1`, the command that removes the cluster is printed.
  - `make e2e-agent-hosts-images` builds the images, and `make e2e-agent-hosts-run` runs the tests with them.
  - `make e2e-agent-hosts E2E=TestSoak SOAK_TURNS=300` runs that many turns, 40 without it, while pods and nodes go away at random. `SOAK_SEED`, which each run prints, repeats the choices of that run.
  - `E2E_AGENT_HOSTS_TIMEOUT` is how long all tests may take, 90 minutes by default. For many turns it has to be longer.
  - Behind a proxy with a certificate of its own, `AGENT_HOSTS_CA` names a file with the certificates that the nodes should trust.
- `make test-all` starts Postgres, then adds the same on Postgres, and the failure tests and the conformance suite on both databases.
- `make conformance-sqlite` is the quickest check of a change to an SDK against a real botcore. It needs Go and Node, and no container.
- `CONFORMANCE_LEAKS=1 make conformance-sqlite` also looks for stored values in all telemetry and in botcore's log. Run it after a change to a span, a metric or a log line.
- `testkit/` starts the processes for the conformance suite and for the tests of `example/`: botcore at an address that nobody else can get, with a token of its own, and runners that end when their test does. So several runs can share a machine, and what an interrupted one leaves behind gets no work from the next. `ts/src/e2e` keeps the same rules.
- A test waits for what it needs, not for a while: with `testkit.Until`, in the server's module with `await.Until`, and in the SDK's with `wiretest.Wait`. To show that something does not happen, it sends something later through the same path, counts how often the code has looked, or checks that nothing is left that could cause it.
- `TEST_TIMEOUT` is how long the tests of one package may take in `make test` and `make test-db`. The default is 20 minutes, and `FAILURE_TIMEOUT` and `CONFORMANCE_TIMEOUT` are the same for theirs. On a slow machine they can be longer.
- Tests use scripted model endpoints and a small test agent for ACP. They need no API keys. `make test-real` is the exception, see below.
- Test storage behaviour against real databases, not mocks.

## botcore in the tests of a program:

Both SDKs have a helper that gives a test a real botcore on a temporary SQLite file, and stops it afterwards. They are for people who build on botcore. botcore's own tests have their own ways to start one.

- Go: `botcoretest.Start(t, server.Options{})`, from the package [`server/botcoretest`](../../server/botcoretest). It is an embedded botcore in the test's process. `Handler()` is for the `Handler` field of the SDK's runtime and client, and `Listen()` gives a URL and a token for other processes. The options are those of the package `server`, so a test can use a bridge, a queue driver or a setting. It makes an installation key if the options and `Getenv` have none, so a test that starts botcore again on the same database passes one of its own. Only `DatabaseURL` names another database: a `BOTCORE_DATABASE_URL` from `Getenv` is ignored, so that a test never migrates the database that the shell happens to name. It has the defaults of `botcore serve`: a test that kills runners sets a shorter `BOTCORE_LEASE_TTL`.
- TypeScript: `await startBotcore()`, from `@botcore/sdk/testing`. It runs `botcore dev` with a temporary directory on a free port, and has `url`, `token` and `stop()`. The binary is that of `@botcore/cli` in the project, else the one on the `PATH`, or the one in the option `binary`. It starts the binary itself and not the launcher, whose `lib/path.js` prints where it is. botcore runs with `--stop-with-stdin`, and the helper holds that pipe: `stop()` closes it, and so does the end of the test's process, even if it is killed. What hasn't stopped after 15 seconds is killed, with all that it started. A test process that is killed by a signal leaves the temporary directory behind. It ignores `BOTCORE_` variables that are set, so a test never gets at another botcore's database. The option `env` has settings by these names, such as `{ BOTCORE_LEASE_TTL: "4s" }` for a test that kills runners. It refuses other names, and the database, the address, TLS, the token and the installation key, which the helper or `botcore dev` chooses itself.
- Both fail the test if botcore ended by itself.

## What a developer outside gets:

- `make test-localrun` goes from an empty directory to a first reply, with what this copy builds in place of a release: `botcore dev` with the starter of `botcore new` in Go, the same with `npx` in a new npm project, and a database from before the first release, which `botcore dev` refuses and begins anew with `--reset`. It needs Go, Node and the network. `node tools/localrun/localrun.mjs go` runs one part.
- `make test-release` tests the launcher of `@botcore/cli` and the scripts of a release.
- `make dist` makes the archives of a release, `make npm-packages` the npm packages, and `make image` the container image, which `make test-image` tries. `VERSION=v0.0.0-try.1` gives them a version. `make image-archive` builds the image for both processors as a release does, after `make image-builder`, and `make image-load`, which needs skopeo, loads the one for this machine out of it.
- `make agent-host-image` makes the image of the agent hosts, for linux/amd64 only, and `make test-agent-host-image` looks whether it has what the chart needs, without a microVM. `make verify-awman` checks the awman in it as a release does. It needs `gh`, logged in to GitHub.
  - `AWMAN_BINARY=/path/to/awman` puts an awman in it that you have built, also for `make e2e-agent-hosts` and `make chaos-demo`. It has to work with the image's glibc 2.39.
- `make chart-package VERSION=v0.0.0-try.1` packs both Helm charts into `dist/chart`.
- `BOTCORE_TEST_CLI_RELEASE` has `@botcore/cli` take the binary from a local directory with archives and `checksums.txt`, such as `dist/release`. It is for these tests and for trying a build. It prints a line whenever it is used. The checksum always comes from the package itself, which `make npm-packages` puts there, and never from that directory.

## Against real agents and endpoints:

`make test-real` runs the ACP and Open Responses runtimes against real programs, with the runner of each SDK. It is not in `make test-all` or in CI. What the variables don't name is skipped. They can stay in your shell: these tests cost model calls, so they run only with `BOTCORE_TEST_REAL=1`, which `make test-real` sets for itself and no other target passes on.

| Variable | Names |
|---|---|
| `BOTCORE_TEST_REAL_OPENRESPONSES`, `_MODEL`, `_KEY` | The endpoint without `/responses`, the model, and the key if it needs one |
| `BOTCORE_TEST_REAL_ACP` | The agents, as `name=command`. The top of [`acp_real_test.go`](../../example/acp_real_test.go) has the rest. |

With a model on your own machine, no key is needed. For the endpoint, [Ollama](https://ollama.com) and a small model that calls tools well:

```sh
ollama pull granite4:micro-h   # the test used the same model from Docker Hub, ai/granite-4.0-h-micro
export BOTCORE_TEST_REAL_OPENRESPONSES=http://127.0.0.1:11434/v1 BOTCORE_TEST_REAL_OPENRESPONSES_MODEL=granite4:micro-h
make test-real
```

For ACP, OpenCode (`npm install --prefix ~/acp-agents opencode-ai`) with the same model, and these settings in a file:

```json
{
  "model": "ollama/granite4:micro-h", "small_model": "ollama/granite4:micro-h",
  "enabled_providers": ["ollama"], "autoupdate": false, "share": "disabled",
  "provider": { "ollama": {
    "npm": "@ai-sdk/openai-compatible",
    "options": { "baseURL": "http://127.0.0.1:11434/v1", "timeout": false },
    "models": { "granite4:micro-h": { "tool_call": true, "limit": { "context": 10240, "output": 2048 } } }
  } },
  "agent": {
    "title": { "disable": true },
    "build": {
      "prompt": "You write files. Every message you send must contain a write call for the next file that is missing. Add your comment on the last file as text in the same message. Send a message without a tool call only when all the files the user asked for exist, or when the user asks you a question. To list the files, call read with the working directory.",
      "temperature": 0, "steps": 14, "permission": { "edit": "ask" },
      "tools": { "bash": false, "glob": false, "grep": false, "task": false, "todowrite": false, "webfetch": false, "websearch": false, "skill": false, "question": false }
    }
  }
}
```

```sh
export OPENCODE_CONFIG=~/opencode-test.json BOTCORE_TEST_REAL_ACP="opencode=$HOME/acp-agents/node_modules/.bin/opencode acp"
make test-real
```

- Give Ollama a context of at least 10,000 tokens (`OLLAMA_CONTEXT_LENGTH`).
- With Granite 4, limit what its `llama-server` keeps: `LLAMA_ARG_CACHE_RAM=256 LLAMA_ARG_CTX_CHECKPOINTS=3`. It grew to 11 GB without that.
- The runner's lease is 10 seconds, so on a machine that stalls for longer the turn fails with "lost its runner", which says nothing about the agent.
- A small model often fails by itself: it ends the second turn after one file, or doesn't look before it answers. The report and the log show which it was.

What was run, in December 2026:

| What | With | Result |
|---|---|---|
| Open Responses, Go and TypeScript, on the stand-in for botcore | Ollama 0.40.25, Granite 4.0 H Micro (3B, Q4_K_M) | All 6 cases pass in both: a conversation carried on by another runner, a tool, an approval given and refused, a lost runner, a cancel, an error |
| The same, Go only | Ollama 0.40.25, Qwen3 1.7B (Q4_K_M), which reasons | 5 of 6. In the tool case the model said that the tool had not named the city, which it had. |
| ACP stop test, Go and TypeScript runner, on a real botcore, with SQLite and with Postgres, files lost | OpenCode 1.19.6, Granite as above | Pass: resume and load fail, the new session gets the transcript, and the code word comes back |
| The same, files kept | The same | Pass: OpenCode's own resume, and the story is continued |
| ACP cancel, Go and TypeScript runner | The same | Pass, on SQLite: the turn ends within half a second, and the same session goes on |
| ACP stop test, Go runner, on a real botcore with Postgres | claude-agent-acp 0.119.2, Claude Haiku, in an earlier change | Pass, files lost and kept |

The model ran at temperature 0 on two CPU threads. Earlier OpenCode runs failed for the last two reasons in the list above, and settled the settings that are shown here.

What that doesn't show:

- Another Open Responses provider. Ollama puts readable text where others put encrypted reasoning, and has no hosted tools, so neither those nor items of its own (`x.*`) were seen.
- Whether OpenCode's work after a loss is good enough. With this small model it wasn't: it named files that were gone, and went on in the first host's directory, whose path is in the transcript, although it was told the new one. In some runs it wrote no file in the last turn.

Version control:
- Work on a branch and merge through a pull request with passing checks.
- Keep a schema change and its generated code in the same commit.

Documentation:
- `aspec/` is the specification. A change in behaviour updates it in the same pull request.
- Public Go and TypeScript APIs have doc comments.
