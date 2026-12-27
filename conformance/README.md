# Conformance suite

Every SDK has to behave the same. This suite starts a real botcore on a real database and an SDK's *conformance runner* as a separate process, plays scenarios through the client API, kills the runner or botcore at chosen points, and compares what botcore stored with an expected record. The record is the same for every language.

```sh
make conformance                                   # every SDK in sdks.json, on Postgres
make conformance-sqlite                            # the same on SQLite
make conformance CONFORMANCE_TESTS=Steer           # some scenarios
CONFORMANCE_SDKS=go,ts make conformance            # some SDKs
CONFORMANCE_ROUNDS=500 make conformance            # more random kills
CONFORMANCE_LEAKS=1 make conformance               # and look for stored values in all telemetry
```

| Variable | Meaning |
|---|---|
| `BOTCORE_TEST_DATABASE_URL` | The database. In a Postgres, each deployment gets a schema of its own, and with `sqlite:DIR` a file under that directory. Without it, `make conformance` starts a Postgres in a container, and plain `go test` uses SQLite in a temporary directory. Scenarios that lock a row need Postgres, and are skipped on SQLite. |
| `CONFORMANCE_SDKS` | Names from `sdks.json`, with commas. The default is all of them. |
| `CONFORMANCE_ROUNDS` | Turns in the test with random kills. The default is 20, and the nightly run has 500. |
| `CONFORMANCE_LEAKS` | With `1`, every botcore, runner and client of the run sends its spans and metrics to the suite. At the end of each deployment the suite takes every text of 8 characters or more that is stored in an input, the key of a submit, a result, an answer, an error, a ref, a label, a job or an event, every token, and every grant that a client sent, and fails if one of them is in anything that was sent, in `/metrics`, or in botcore's log. Codes of errors and the keys of steps don't count. It also fails if a name of a tenant, a runtime, a runner or a client, or a tier of a scope, is in a span or a metric, whether botcore or an SDK has sent it. A name of fewer than 8 characters counts only as a whole text, or as one between two slashes. The log may have names. |

## How it works

- **It imports neither side.** botcore, the runners and the ACP test agent are programs it starts. It calls the client API with the code generated from the schema. It reads the step journal, the refs, the outbox and the lease from the database, because the client API doesn't show them. `testkit` opens it, and the records are the same for both databases.
- **The client and BFF parts** of an SDK are tested by a second program, the *conformance client*. The suite tells it what to call, and is its browser. What an SDK's client answers is compared with botcore's own API, and the bytes a BFF sends with those the suite makes from that API by the spec. So every BFF sends the same. An SDK without these parts is left out of those scenarios.
- **Runners reach botcore through the suite.** A runner is given the address of a proxy of its own, which reads each call and passes it on. A kill point is the moment before a call reaches botcore, or the moment after botcore has answered and before the runner knows. Those are all the moments botcore can tell apart, and a runner needs no code for them. The calls with kill points are `AcceptTurn`, `BeginStep`, `StreamText`, `CommitStep`, `EndTurn`, `NextTurn` and `SaveRefs`. A kill is a SIGKILL of the runner's process group. The proxy also restarts botcore at such a moment, killed or told to stop, loses answers or holds them back, cuts a runner off from its heartbeats, changes its protocol version, and refuses its first calls of `Work`, or any call for a while.
- **Two runs don't disturb each other**, also if one was interrupted and left processes behind. Each deployment has an address that no other program can get while it is used, and a token of its own, `conformance-` and 64 hex digits. The path of the calls to the suite can't be guessed either. So a runner that comes back to an address it knew is refused by botcore, and by the suite. [`testkit`](../testkit) has what starts and ends the processes.
- **Leases.** A scenario that waits until a dead runner has lost its lease uses `shortLease`, 10 seconds. A runner that lives must not lose its own because the machine stands still. If a scenario fails and a runner had no heartbeat answered for longer than its lease, the output says so. Only the test with random kills has a shorter lease: there, a lost one is part of the test. `TestConformanceSuspendedRunner` stops a runner with SIGSTOP for longer than its lease and lets it go on: no turn may be stored as failed for that, and no `once` step may be done twice.
- **Two instances.** `TestConformanceRollingRestart` has two botcores on one Postgres behind a balancer that knows of each only whether it is ready, as a Service of Kubernetes does. They are replaced one after the other by a build with another version, and back, under load. Its source is the same, so this doesn't show what two builds with different code do.
- **Tokens.** Most runners have the admin token of the configuration. `TestConformanceRunnerToken` makes runner tokens with botcore's command. The SDKs have no call for the log of a parent or a child, so there the suite reads with the runner's token and leases itself.
- **Telemetry.** `telemetry_test.go` takes what is sent with OTLP over HTTP, at an address of its own for each sender. `TestConformanceTraces` has a turn with every kind of step, a child and a runner that is killed, and checks that each turn is one trace. `testdata/traces.json` has the spans that every SDK makes, together for each run of a turn, with their attributes, their `tracestate`, their flags, and the number of each. It also has every metric with its kind, its unit, its description and its labels. Their numbers are compared with what happened. The name of the instrumentation scope is not in it, because each language has its own: it is in `sdks.json` as `telemetry`. The spans and metrics of a killed runner are not compared, because it takes some with it. botcore's own spans have to link to the runner's: the beginning and the result of each step, the end of the turn, and the submit of the child.
- **Expected records** are in `testdata/`. Ids have names in them, and times and epochs are left out. Runs without a kill are compared as a whole. For a run with a kill, `outcome` in `record_test.go` lists what may differ: attempts, `turn.started`, `turn.requeued`, `turn.parked`, `step.retried`, `step.unknown` and early text.
- `go test . -update` writes the records again. A change in them is a change in what every SDK has to do, so read the diff.

## Adding an SDK

1. Write a runner that follows the contract below.
2. Add it to `sdks.json`. `dir` is relative to this directory, and `{bin}` stands for a file the suite chooses:

   ```json
   "ts": { "dir": "../ts", "build": ["npm", "run", "--silent", "build"], "run": ["node", "dist/conformance/main.js"], "telemetry": "@botcore/sdk" }
   ```

   With the client and BFF parts there is one more command line, `"client"`, for the program that follows [the client contract](#the-client-contract).

   `telemetry` is the name of the instrumentation scope that the SDK gives its spans and metrics.

   `build` is an optional command that runs once, before the first test. What it needs, such as installed packages, `make conformance` and the CI job have to provide.
3. Run it alone with `CONFORMANCE_SDKS=<name>` until it passes with the records as they are, and then with the others. Never use `-update` for this: a record that doesn't fit means that an SDK or this document is wrong.

No scenario changes. With more than one SDK, the `Mixed` scenarios run every ordered pair of languages: a parent in one joins children in the other, and one goes on with a turn the other began.

## The runner contract

A runner is one program that connects to botcore with its SDK and serves the runtimes it is told to. It uses only the SDK's public API. The Go one is in [`runners/go`](runners/go). The TypeScript one is in [`ts/src/conformance`](../ts/src/conformance), where it is built and checked with the package. It isn't published with it.

### Process

- The environment variable `CONFORMANCE_CONFIG` holds the configuration as JSON. There are no arguments.
- Logs go to stdout or stderr. They are shown when a test fails.
- On SIGTERM it shuts down as the SDK does on a deploy, and ends with code 0.
- If botcore refuses it, or the configuration is wrong, it ends with code 1.
- Nothing is written to its stdin. When that ends, the suite is gone, and it ends with code 1.
- It doesn't start itself again, and doesn't handle being killed.

```json
{
  "botcore_url": "http://127.0.0.1:4001",
  "suite_url": "http://127.0.0.1:4001/suite-9b1e...",
  "token": "conformance-5f0c...",
  "runner_id": "a.w1",
  "max_turns": 4,
  "idle_ms": 3600000,
  "finish_ms": 0,
  "runtimes": [
    { "kind": "script", "name": "script.w1", "version": "v1", "pause": true,
      "capabilities": { "replay": true, "steer": true, "park": true } },
    { "kind": "openresponses", "name": "agent.w1",
      "tools": [{ "name": "pay", "effect": "once", "approval": true, "unknown": true }] },
    { "kind": "acp", "name": "coder.w1", "command": ["/tmp/testagent", "-load"], "root": "/tmp/threads" }
  ]
}
```

- `botcore_url` and `token` can be wrong on purpose. The runner gives them to the SDK as they are.
- `max_turns` is the number of slots. 0 goes to the SDK as it is, whose default is 10.
- `idle_ms` is how long an idle instance is kept. 0 is the SDK's default too. Below 0, a thread is given up as soon as it has no turn.
- `finish_ms` is how long running turns may go on after a SIGTERM before the SDK tells them to stop. 0 or a missing one is not at all.
- `version`, `pause`, `tools`, `approval` and `unknown` may be missing: then there is no version, no tool, or the answer is no.
- Effects are `pure`, `idempotent` and `once`.
- `traces_url` is where the program sends its spans with OTLP over HTTP, as protobuf without compression. It gives the SDK a tracer provider that sends each span when it ends, and has sent all when the program ends well. A trace that the program begins itself gets the `tracestate` `conformance=begun` from its sampler, so that the suite sees whether the SDK passes that on. `metrics_url` is the same for its metrics, which it sends five times a second and once more at the end. If they are missing or empty, the SDK gets no providers. They are always there together.

### Calls to the suite

Every path is relative to `suite_url`. A call is a POST with a JSON body, and any 2xx status is success. With any other status the operation that made the call fails, and the error's message is the answer's text without white space at its ends. Scenarios use that to make a runtime fail.

| Path | Body | When |
|---|---|---|
| `/note` | see below | The SDK called the runtime |
| `/ran` | `thread`, `turn`, `key`, `attempt`, `idempotency_key`, `span` | First thing in the function of a scripted step. `attempt` and `idempotency_key` are what the SDK gives a step, and `span` is the id of the span that is active in the function, if there is one. |
| `/gate` | `name` | To wait. The answer comes when the gate is open. A turn that is stopped gives the call up. |
| `/tool` | `tool`, `call_id`, `arguments` (JSON, not a string), `idempotency_key`, `unknown` | A tool of the Open Responses runtime was called. The answer is its result as JSON. |

A note has `what`, `thread` and what the SDK gave the runtime:

| `what` | When | Other fields |
|---|---|---|
| `open` | An instance is opened | `scope`, `refs` as `{"<key>": {"value": "", "seq": 0}}`, `last_seq`, `epoch` |
| `run` | A turn starts to run | `turn` |
| `stopped` | The turn's function has returned, and the SDK had stopped the turn. Not for a turn that parked. | `turn`, `code`: `cancelled`, `lease_lost`, or `stopping` for a shutdown |
| `pause` | An instance is paused | |
| `close` | An instance is closed | |
| `deleted` | The runtime is told to clean up a deleted thread | `scope`, `refs` |

If `open`, `run`, `pause` or `deleted` can't be noted, that method of the runtime fails with the message. The answer to a note can take seconds, as a slow clean-up does. The method lasts as long.

### The scripted runtime

A custom runtime with the name, version and capabilities of the configuration. Its instance counts the turns it ran. If `pause` is true, a pause returns the ref `snap` with the value `<runner_id> after <turns>`, for example `a.w1 after 2`; otherwise it returns no refs.

A turn's input says what it does. For each message, in order:

- With the role `child`, the text is parsed as JSON and becomes the outcome `child`.
- With any other role, the text is a script: a JSON array of ops, which run one after the other. If it can't be read as one, the turn fails with the message `the input is not a script`.

When all ops have run and no `result` op has, the turn's result is the object of all outcomes. If there are none, the turn has no result.

Fields of every op:

- `op`: what it does.
- `as`: the name under which its outcome is kept. Without it, the outcome is dropped.
- `catch`: if true, a failure becomes the op's outcome and the script goes on. Otherwise the error ends the turn, unchanged. Never caught are the errors for a parked turn, a lost lease and a cancel, or any error once the SDK has stopped the turn.

A caught failure is one of

- `{"error": "step_failed", "message": "..."}` for a step or question that is stored as failed, with the message it was stored with;
- `{"error": "<code>"}` for a typed error of the SDK, for example `outcome_unknown` or `invalid`;
- `{"error": "other", "message": "..."}` for anything else.

| `op` | Fields | Does | Outcome |
|---|---|---|---|
| `step` | see below | Runs a step | Its stored result |
| `ask` | `key`, `question`, `data` | Asks the question with that text and data. Data that is null or missing is not sent. | The answer |
| `spawn` | `key`, `runtime` or `bot`, `script`, `refs` | Spawns a child. `script` is a string and is its input as it is. | The child's thread id |
| `join` | `keys` | Joins the children spawned under these keys in this run, in this order. Without `keys`, all of them, in the order of the spawns. | A list with, for each, `{"result": ...}`, `{"error": "failed"}` or `{"error": "cancelled"}`. No result is null. |
| `steer` | `key` | Takes the steered input, with this key | The list of the messages' texts |
| `history` | `after` | Reads the thread's log after this number, or all of it | A list of `"<seq> <type>"` |
| `gate` | `gate` | Waits for the gate, outside a step | null |
| `drain` | | Waits until the SDK stops the turn, and then succeeds | null |
| `send` | `queue`, `kind`, `data` | Sends a job with the end of the turn. A missing `kind` is empty, and a missing `data` is null. | null |
| `result` | `value` or `broken` | Sets the turn's result, which may be null | null |
| `fail` | `fail` | Fails with this message | |

A `step` has a `key` and an `effect`, and its function does the following. Every field but those two may be missing.

1. Report `/ran`.
2. Stream each string of the list `text`, with `text_pause_ms` between two of them.
3. Wait for the gate `gate`.
4. Add each of `events` to the step: `type`, `id` and `data`. A missing `data` is null.
5. Set each of `refs`.
6. Send each of `jobs` from the step: `queue`, `kind` and `data`, as the op `send` has them.
7. If `fail` is there and not empty, fail with this message.
8. Return `value`. A missing one is null.

If `broken` is true, for a `step` or a `result`, a value whose encoding as JSON breaks takes the place of `value`: a method or getter of it panics or throws. What the SDK does then is the same in every language. What its message says of the value is the language's own, so no record has it.

If `deaf` is true, the function takes no notice when the SDK stops the turn: a call to the suite isn't given up.

**Values.** `value`, `data`, results and answers go through the language's own types and are written again by the SDK. Numbers are IEEE doubles, so `12345678901234567890` is stored as `12345678901234567000` by every language. The order of an object's fields doesn't count.

### The Open Responses runtime

The SDK's own runtime with the base URL `suite_url`, the model `scripted` and no key. The endpoint, `/responses`, makes its ids from the conversation in the request's `input`: SDKs that send another one store other ids.

Each tool has its name and effect, and needs an approval if `approval` is true. When it is called, it posts to `/tool` with `unknown` false, and returns the parsed result. If `unknown` is true, the tool can look up an unknown outcome, and does so with the same call and `unknown` true.

A result that isn't a string becomes the text of its JSON, without spaces and with only the escapes that JSON asks for: none for `<`, `>`, `&` or anything above ASCII, U+2028 and U+2029 included. The order of an object's fields is the language's own, so the suite sends them in alphabetical order.

The items of the conversation go back to the endpoint with every field they had. A number in them may be written in another way, such as 1.5 for 1.50.

### The ACP runtime

The SDK's own runtime with the agent's `command`, and a workspace that gives each thread the directory `<root>/<thread id>` and removes it with the thread. The suite builds the agent, [`sdk/acp/testagent`](../sdk/acp/testagent), and every language is tested with that one.

Agents leave out what the protocol requires. Text, numbers and lists that are missing in an update count as empty. [`updates.jsonl`](../sdk/acp/testdata/updates.jsonl) has what is stored of each update, and every SDK's unit tests read it.

### What has to be the same

The files in `testdata/` say which step has which key, kind, effect and result, and which events and refs it stores. In particular:

- The key of a join is `join/` and the first 16 hex digits of the SHA-256 of the children's thread ids, each followed by a newline.
- Open Responses: `steer/N` and `model/N` for round N of the turn, and `approve/N/I/<call id>`, `tool/N/I/<call id>`, `tool/N/I/<call id>/unknown` and `tool/N/I/<call id>/skipped` for call I of that round.
- ACP: `acp/session`, `acp/N` and `acp/ask/N`.
- The transcript that a new ACP session starts with, whose length is in `acp.session`, shows a tool's input and output as the text of their JSON, written as the result of an Open Responses tool is, with the fields of objects in the order of their names' bytes.
- No event of the ACP runtime has the value of one of its refs. `acp.session` says how the session was restored and not its id, and in an error of the agent the id becomes `<session>`.
- Jobs are in the outbox in the order they were sent, a step's with its result and a turn's with its end. A step or a turn that fails, is cancelled or can't be stored sends none.
- A `once` step is stored as failed after its work only if botcore refuses what came of it with `invalid`, or if that can't be encoded. If the runner stood still for longer than two thirds of its lease, no failure is stored, and the outcome is unknown. The runner repeats the commit until botcore gives a definite answer or the lease is lost. `internal` is one only after a minute of nothing else, and then the outcome is unknown. It repeats the last text for a minute at most, or 5 seconds if the turn has to stop, and then stores the step without it.
- A ref, a label or a step can have any name, `__proto__` and a space included. None is dropped or special.
- If botcore refuses to store what came of a `once` step, the last of its text included, the step is stored as failed, with a message that says the work was done. Any other step stays without a result, and the refusal is the error.
- The texts of errors that end a turn are part of the record, also those the SDK writes itself. Names in them are quoted as Go's `%q` does. A zero character, or text that isn't Unicode, is replaced by U+FFFD. The part that a language's library or the system wrote, for example about a broken connection or JSON that can't be read, is the language's own, and no scenario has it.
- If an agent can't be started, the text says `there is no such program, or no such directory` or `it may not be run`, after the program's name.

## The client contract

The program with an SDK's client and BFF parts, started with the command `client`. It uses only the SDK's public API. It is one connection to botcore, a loop that reads commands, and an HTTP server with the BFF. The TypeScript one is [`ts/src/conformance/client.ts`](../ts/src/conformance/client.ts).

### Process

- `CONFORMANCE_CONFIG` holds the configuration as JSON, and there are no arguments:

  ```json
  { "botcore_url": "http://127.0.0.1:4001", "token": "conformance-5f0c...", "heartbeat_ms": 15000, "max_stream_age_ms": 600000, "login_recheck_ms": 1000, "max_streams_per_login": 0 }
  ```

  `traces_url` and `metrics_url` can be there too, as for [a runner](#process).

- stdout is for the protocol: one JSON object on each line, and nothing else. Logs go to stderr.
- The first line, once the BFF listens, is `{"bff_url": "http://127.0.0.1:4002/bff"}`.
- Each line on stdin is a command. Commands run at the same time, and their answers can come in any order.
- When stdin ends, the program ends with code 0.

### Commands

`{"id": 1, "op": "submit", "grant": {"scope": ["acme"], "verbs": ["write"]}, ...}` is answered with `{"id": 1, "ok": <result>}` or `{"id": 1, "error": {"code": "denied", "retryable": false, "unreachable": false}}`. The code is the one of the SDK's typed error. It is empty for any other error, such as a broken connection. `retryable` and `unreachable` are what the SDK's own two tests say of the error (`isRetryable` and `isUnreachable`).

The call is made with the token given in the configuration. With `grant`, it is made with a client that was narrowed to it (`withGrant`), and without one, with a client that has none. The program checks nothing itself. Fields that a table marks with `?` may be missing.

| `op` | Fields | Result |
|---|---|---|
| `create` | `scope`, `runtime` or `bot`, `labels?` | The thread's id |
| `submit` | `thread`, `text?`, `messages?` (a list of `role` and `text`), `key?`, `mode?` (`queue` or `steer`) | `{"turn": "", "created": true, "steered": false}` |
| `answer` | `thread`, `turn`, `key`, `answer` (any JSON) | `{"accepted":false,"refusal":"expired"}`. The refusal is `answered`, `expired`, `turn_ended`, or empty if the answer was accepted |
| `cancel` | One of `turn`, `thread`, and `tree` for a whole tree | null |
| `delete` | One of `thread`, and `tree` for a whole tree | null |
| `events` | `thread`, `after?`, `limit?` | `{"events": [...], "last_seq": 12}`, one page |
| `put_bot` | `name`, `runtime`, `refs?` | `{"name": "", "version": 1, "runtime": "", "refs": {}, "created": true}` |
| `get_bot` | `name`, `version?` (the newest without it) | The same without `created` |
| `list_threads` | `under?`, `runtime?`, `status?`, `id_prefix?`, `limit?`, `page?` | `{"threads": [...], "next": ""}`, one page |
| `all_threads` | `under?`, `runtime?`, `status?`, `id_prefix?` | The ids, from the SDK's own walk through all pages |
| `list_runners` | `limit?`, `page?` | `{"runners": [...], "next": ""}`, one page |
| `all_runners` | | The ids, from the SDK's own walk through all pages |
| `list_turns` | `thread`, `limit?`, `page?` | `{"turns": [...], "next": ""}`, one page |
| `all_turns` | `thread` | The turns, from the SDK's own walk through all pages |
| `list_tenants`, `list_runtimes` | `ids?`, `limit?`, `page?` | `{"names": [{"id": "", "name": ""}], "next": ""}`, one page |
| `all_tenants`, `all_runtimes` | `ids?` | The list of `id` and `name`, from the SDK's own walk through all pages |
| `subscribe` | `sub`, `selector`, `cursor?`, `start?` (`now` or `beginning`) | null, at once |
| `unsubscribe` | `sub` | null |
| `login` | `session`, `login`, `times?` | How often the BFF had asked for this session's login before |
| `asked` | `session` | How often the BFF has asked for this session's login |
| `close_streams` | `session` | null, after the SDK's call that closes a login's streams, with the session's name as the key |

- If a submit has messages and a text, the messages come first and the text is one more, with the role `user`.
- An event is written with the fields that the BFF gives it: `thread`, `seq`, `turn`, `step_key`, `type`, `id`, `data` and `time`. Here it is compared as JSON and not by its bytes, so numbers in `data` may go through the language's own types.
- A thread of a list has `id`, `scope`, `runtime`, `bot`, `bot_version`, `status`, `unfinished_turns`, `runtime_version`, `question_open`, `runner`, `lease_expired`, `created` and `active`. A runner has `id`, `token`, `runtimes` (a list of `name`, `version`, `replay`, `steer` and `park`), `tenants`, `max_threads`, `held_threads`, `connected`, `seen`, `instance` and `protocol`. No field is left out, lists are never null, and times are written as in an event.
- A turn of a list has `id`, `status`, `attempts`, `runtime_version`, `question_open`, `created`, `started`, `ended`, `steps` and `more_steps`, and a step `key`, `effect`, `status`, `attempts` and `began`. A time that has not come is null.
- `selector` is `{"thread": id}`, `{"tree": id}`, `{"under": [tiers]}` or `{"any_of": [selectors]}`.

- `login` sets what the login function says for a session from now on: what [the header](#the-bff) can hold but for a session, or null for no login. With `times`, it counts for only as many calls of the function, and what was set before applies again after them.

A subscription follows on its own and prints a line for each thing it says, under the name in `sub`:

- `{"sub": "all", "update": {"type": "event", "cursor": "", "event": {...}, "step": {...}}}`
- `{"sub": "all", "update": {"type": "text", "text": {...}, "step": {...}}}`, which has no cursor
- `{"sub": "all", "update": {"type": "checkpoint", "cursor": "", "live": true}}`
- `{"sub": "all", "update": {"type": "reload", "cursor": ""}}`
- `{"sub": "all", "end": {}}` when it has ended because of `unsubscribe`, and `{"sub": "all", "end": {"error": {...}}}` for any other reason. A refusal can also be the answer to `subscribe` itself, if the SDK finds it before it connects.

`text` is the piece of early text. `step` is there if the update changed the text of a step, and is what the SDK's own helper (`Texts`) returns for the update: all of the step's text so far. Both have `thread`, `turn`, `step_key`, `attempt`, `offset` and `text`. The program feeds one such helper per subscription with every update.

### The BFF

The SDK's own BFF, on a free port of 127.0.0.1, with the prefix `/bff` for its paths. It uses a client without a grant, `heartbeat_ms` as its time to a heartbeat and `max_stream_age_ms` as the age at which it closes a stream. It asks for the login of an open stream again every `login_recheck_ms`, and not at all if that is 0. `max_streams_per_login` is how many open streams a login can have, or 0 for the SDK's default.

Its login takes the header `Conformance-Login`, whose value is a grant as JSON, percent-encoded. Without the header there is no login. Instead of a grant, it can be `{"error":{"code":"denied","message":"…"}}`: the login then fails with an error of the SDK's own type, or with any other error if there is no `code`. A grant that can't be one, such as `{}`, goes to the BFF as it is. It can also be `{"session":"ann"}`: the login is then what the command `login` has set for that name, and the name is its key. A session that was never set has no login. The others have no key. No real app may let a browser choose its grant.

### What has to be the same

[`apis.md`](../aspec/architecture/apis.md) is the specification: "BFF: requests" for paths, statuses, codes and bodies, and "BFF: server-sent events" for every byte of a stream and of the events in a page. Other bodies are compared as JSON. In particular:

- Checks come in this order: the path (404), the method (405), the site that a POST comes from (403), the login (401), and only then the type and the body of the request, or its parameters.
- A cursor is passed on as it is. `Last-Event-ID` counts more than `cursor` in the URL, which isn't even looked at then.
- A stream ends with its login, as "The login of an open stream" says: the next check ends it when there is no login any more or another grant, the third failure in a row does, and the first two don't. The call that closes a login's streams needs no check.
- The client part goes on by itself after a broken connection, also if botcore is away for a second, without a gap or a repeat. It tries `events` again, and not `submit` without a key.
- Neither part shows a ref, in any type of event. A bot's refs are empty for everyone but an administrator.
- Codes are botcore's. The message of a BFF's error is the BFF's own, the same for a code in every language, and never the one that botcore gave.

## Not covered

- What a bridge does with a job. botcore as a program has no bridges yet, so the outbox is where a job stays.
- A runner on the previous protocol version. The current version is 2 and botcore refuses version 1, so there is no such runner. The suite checks the refusal instead.
- Real model providers and real ACP agents. `make test-real` has those, see [`localdev.md`](../aspec/devops/localdev.md).
