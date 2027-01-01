# Agents

botcore ships no agents, prompts or tools, and never calls a model. Those belong to the user's runners. This file specifies the runtimes that connect agents to botcore. Model and provider are the runner's choice in every case.

## The runtime contract

```go
type Runtime interface {
  Name() string
  Capabilities() Capabilities
  // Open creates the instance, or restores it from th.Refs.
  Open(ctx context.Context, th Thread) (Session, error)
}

type Session interface {
  RunTurn(ctx context.Context, t Turn) error
  Close() error
}

// Optional, on a Session. Called before the runner gives up a thread with no
// turn running: on idle, when the runner is full, and on shutdown. The refs
// commit under the lease.
type Pauser interface {
  Pause(ctx context.Context) (refs map[string]string, err error)
}

// Optional, on a Runtime. Called after a thread was deleted, with its last
// refs, on any runner that offers the runtime. It can be called twice.
type Deleter interface {
  Deleted(ctx context.Context, th Thread) error
}

type Thread struct {
  ID       core.ThreadID
  Refs     map[string]Ref // the bot's refs, overlaid with the thread's
  LastSeq  int64          // where the log ends now
  Epoch    int64          // rises with each owner; for sandboxes
  LeaseTTL time.Duration  // how long botcore's lease lasts if it isn't renewed
}

// Turn is all a runtime can touch. Every call carries the lease.
type Turn interface {
  Input() []core.Message
  History(ctx context.Context, after int64) iter.Seq2[core.Event, error]
  Step(ctx context.Context, key string, e Effect, fn StepFunc) (json.RawMessage, error)
  Ask(ctx context.Context, key string, q Question) (Answer, error)
  Spawn(ctx context.Context, key string, c Child) (core.ThreadID, error)
  Join(ctx context.Context, ids ...core.ThreadID) ([]ChildResult, error)
  Steer(ctx context.Context, key string) ([]core.Message, error)
  SetResult(v any)                    // for a parent's Join; stored if the turn ends well
  Send(queue, kind string, data any) // a job for the app; stored if the turn ends well
}

// Step is what a step's function gets. All of it is stored with the step's
// result, or not at all.
type Step struct{ … }

func (s *Step) Emit(typ, id string, data any)       // an event; id is the runtime's own and may be empty
func (s *Step) SetRef(key, value string)
func (s *Step) Send(queue, kind string, data any)   // a job for the app
func (s *Step) Text(chunk string)                   // shown early, before the step is stored
func (s *Step) Interrupted() bool                   // the work may have broken for a reason that isn't its own
```

- The order of the parameters is the same in every SDK, with the data last: `step.emit(type, id, data)` in TypeScript.
- `History` reads the turn's own thread, under its lease. If the lease is lost, it fails like any other call and the turn stops.
- An error of `RunTurn` or `Open` fails the turn for good only if the runner can tell that it is the turn's own. If the runner stood still for too long to keep its lease, or if a call of the turn gave up because botcore couldn't be reached for as long as a lease lasts, the runner drops the turn, and it runs again. That costs an attempt, and a turn that had its last one fails with botcore's message, while the runtime's error is only in the runner's log. With a short time limit of the runtime's own on its calls, a slow botcore can use up all attempts within seconds. A turn of a runtime that can't replay fails with the runtime's error. A `once` step whose function failed after the runner stood still gives `outcome_unknown`, now and on a rerun. A runtime doesn't have to tell these cases apart, and can wrap or replace the errors it gets. Only a function of a step that makes a result of a failure, such as "the tool failed", has to ask `Interrupted` first (`interrupted` in TypeScript), and return the error if it is true. See "No failure without a lease" in [`design.md`](../architecture/design.md).
- `Spawn` fails with `denied` if the runner's token names the child's runtime neither as one that it runs nor with `--spawn`. The runtime can handle that and go on. If it doesn't, the turn fails with it. In a test, `Spawns` of `runtimetest.Config` (`spawns` in TypeScript) lists what may be spawned, and the stand-in refuses the rest in the same way.
- `Spawn` fails with `limit_exceeded` if the tree is at one of its limits. The runtime can handle that and go on. The refusal is part of the turn's journal: a rerun gets it again under the same key, even if there is room by then, so the turn takes the same way as before. To try again later in the turn, spawn with a new key.
- `LeaseTTL` (`leaseTtl` in TypeScript, in milliseconds) is the lease length that botcore gave when the runner accepted the turn that `Open` is for. 0 means unknown, and in `Deleted` it is always 0.
- If `Open` can't restore from a ref, it returns an error and the turn fails with it.
- A runner keeps a thread between turns, with the instance open, until the thread has been idle for a while, the runner is full or the runner stops. Then it pauses the instance, stores the refs and gives the thread up.
- The runner's settings have the same names and rules in every SDK. A setting that is 0 or missing has its default:
  - `MaxThreads` (`maxThreads`) is how many threads the runner holds at once, 10 by default. Threads that are idle count too, so it is a limit on slots, and with it on running turns. In the protocol it is the field `max_turns`. botcore counts, and the runner takes what it is offered.
  - `IdleTimeout` (`idleTimeout`) is how long an idle thread is held, 5 minutes by default. Below 0, it is given up as soon as it has no turn.
  - `FinishTimeout` (`finishTimeout`) is how long running turns may go on after the runner was told to stop, 0 by default. Below 0 it is an error.
  - `PauseTimeout` (`pauseTimeout`) bounds a pause, and all of them together when the runner stops, 30 seconds by default. Below 0 it is an error.
- A runner stops when the context of `Run` ends, or in TypeScript the `signal` of `run`. The program decides when that is, because the SDK installs no handlers for signals:
  - Go: `ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)`.
  - TypeScript: `process.once("SIGTERM", () => stop.abort())`, with an `AbortController` called `stop`.
- This is what happens then:
  1. The runner ends its stream, so it is offered no more turns. It accepts none and asks for none. One that it had accepted and not begun goes back, and that is no attempt either, within the limit below. Threads without a turn are paused and given up at once.
  2. Running turns go on for `FinishTimeout`, and their leases are renewed. A turn that ends in this time ends as ever.
  3. The others are told to stop: their context ends. Each has the time until `PauseTimeout` to return. Then its instance is paused, the refs are stored, and the thread is given up.
  4. Another runner has such a turn at once, without waiting for a lease to run out. It goes on from the journal: steps that are done are not done again, and one that was cut off follows the rule of its effect, as after a crash. Being stopped, or given back before it began, is no attempt the first 10 times since the turn last parked, so a few restarts leave a turn its attempts. After that each of these counts, because a turn that makes its runner stop would never end.
  5. `Run` returns without an error, and the program ends with 0.
- So with the default of 0 a deploy is quick, and turns move. Set `FinishTimeout` for a runtime that can't replay, whose turns fail when they are stopped, and where `once` steps take long and an unknown outcome is a nuisance. The platform must not kill the process before `FinishTimeout` and `PauseTimeout` are over: in Kubernetes, `terminationGracePeriodSeconds` is their sum and 5 seconds more.
- A URL of botcore that can't be one, for example `localhost:8080` without `http://`, is an error with the code `invalid` before anything is sent, and never one to try again. In Go, `client.New` has no error: `Client.Err` has it, `bff.New` returns it, and so does every call. The rule is the same in every language, also for odd ones that URL parsers don't agree on:
  - `http` or `https`, a host, and optionally a port up to 65535 and a path. A user and a password can come before the host.
  - The host is a name of ASCII letters, digits, `.`, `-` and `_`, or an IPv6 address in brackets without a zone. If the last part of a name is a number, it has to be a whole IPv4 address such as `127.0.0.1`.
  - Only printable ASCII is allowed, and no space, `\`, `?` or `#`. A `%` begins an escape of two hex digits, and a host has none.
- `Pause` is not called after a crash, when the lease is lost, or when a turn parks, because the lease is gone by then. The refs of the last commit stand. A runtime that needs fresher ones sets them in a step.
- `Send` queues a job for the app's own workers, on a queue that botcore has a bridge for. A step has the same method, and its job is stored with the step's result.
- If botcore can't store what came of a step, such as a result with a zero character, an event that is too large or a job without a queue, nothing of it is stored but the text that was stored while it ran. A `once` step has done its work by then and must not do it again, so it is stored as failed, and the message says that the work was done and why its result is lost. A rerun gets the same failure. For the other effects the refusal is the error of `Step`, and a rerun may do the work again. A step whose result can be any bytes encodes them first.
  - The last of its text is a part of what came of it. If botcore refuses that with `invalid`, the result isn't stored either.
  - Only `invalid` is such a refusal. When the work of a `once` step is done, nothing that passes makes it a failure: not an outage, and not a single `internal` error. The runner repeats the commit until botcore gives a definite answer, as it does with the end of a turn. If the lease is lost before that, nothing more is stored. The turn runs again, and gets what was stored, or `outcome_unknown`.
  - The result, the events and the jobs count for more than the end of the text: without them nobody would know that the work was done. So the last text is repeated for a minute at most, whatever the fault. If the turn was cancelled or the runner stops, it gets 5 seconds, or a fifth of `PauseTimeout` if that is less, and the commit has the rest of the time. After that the step is stored as done without the end of its text, and the runner logs an error.
  - An `internal` error of the commit counts as definite after a minute of nothing else. `Step` returns `outcome_unknown` then. A rerun gets that too, or what was stored after all.
  - A runner that waits like this for longer than 10 seconds logs a warning, and again after ever longer times, up to 10 minutes.
  - The result or the failure that `Step` returns for a `once` step is what every rerun gets.
  - A result, an event or a job that can't be encoded as JSON fails the step in the same way, and a `once` step stores that, also if the turn has to stop by then. The message is that of the encoding. After the runner stood still for too long, no failure of a `once` step is stored, this one included. `Step` returns `outcome_unknown`, and the message says that the work was done.
- If a turn or a `once` step fails because botcore couldn't be reached, the stored error is the fixed text `can't reach botcore` in every SDK. The error itself names the address that was tried, and that stays in the runner's log: everyone who can read the thread sees what is stored. For a `once` step the runner logs it as a warning with the step's key, also if the failure can't be stored.
- What a runtime hands over can have code of its own: a method or getter that JSON calls, or that gives an error's text or cause. If that panics or throws, only the turn or the step fails that it was handed over for, with a message that says so. The runner and its other turns go on. That includes the reason that a runtime ends a signal or a context of its own with. An error of an Open Responses tool that can't be read is reported to the model as a failure of the tool, and one whose result can't be written as JSON as a tool that ran. In Go, a step's own function that panics is not caught where the runtime calls `Step` on a goroutine it started itself: that ends the process, as any such panic does.
- An error's text that is over botcore's limit is cut by the SDK to its first 900 bytes, with a note of how long it was. That goes for a turn and for a `once` step, so both still end as failed, once.
- The log has what a runtime needs to rebuild a conversation: each turn's input is in its `turn.started` event.
  - A turn can have more than one, with the same input: one for each attempt, and one for each time it goes on after it was parked.
  - `turn.requeued` undoes the `turn.started` before it: the runner gave the turn back before it began.
  - A turn that was cancelled before it started has only `turn.ended`. That can come between the events of the turn that runs.
- The context that a step's function gets has the span of the step, and that of `RunTurn` the span of the turn. So a model or tool client that is instrumented with OpenTelemetry appears below the step that called it, and the runtime has to do nothing for it but pass on the context. A span that the runtime begins itself between two steps goes below the turn, and the steps under it below that. [`operations.md`](../devops/operations.md) has the spans.
- A step's key is a name. It must not hold a secret or anything of a user's, because every reader of the thread sees it, and botcore's log has it. It is in no span.
- A runtime must not put a ref's value into an event, a result or an error: everyone who may read the thread gets those, and botcore can't tell, because refs are opaque to it.
- The TypeScript SDK, and the Rust one (planned), offer the same contract in their own style.

In TypeScript:
- Methods return promises, and `pause`, `close` and `deleted` are optional. An `AbortSignal` takes the place of the context, and `turn.signal` ends with the turn.
- Typed errors are `BotcoreError` with the code from the schema. A runtime lets the code `parked` out of `runTurn`, as it does `core.ErrParked` in Go.
- `step` and `ask` return a decoded value. `step` returns what JSON kept of the result on the first run too, so a rerun sees the same.
- `turn.send` and `step.send` are `Send`. A job that can't be encoded fails the step or the turn it was added to.
- The span of the step, or of the turn, is the active one of OpenTelemetry instead of being in a context argument. That needs a context manager in the program, as its SDK for Node sets.
- There is no in-memory transport. Only a Go program can embed botcore, so a TypeScript runner always connects to one.
- An integer that a JavaScript number can't hold exactly is a `bigint`, in and out, up to 64 bits. A value that JSON can't carry, such as `NaN` or a `Map`, is an error instead of being dropped.
- The runner renews its leases on Node's event loop. Code that blocks the loop for as long as a lease loses the thread.

| Capability | If false | Custom | Open Responses | ACP | AX (planned) | awman (in progress, #27) |
|---|---|---|---|---|---|---|
| Replay | A turn that loses the runner that had accepted it fails | Declared | Yes | No | No | Only with a journal |
| Steer | Mid-turn messages wait for the next turn | Declared | Yes, between steps | No | No | No |
| Park | A question holds the runner, up to a limit. `Join` is refused, and each child's result arrives as a new turn. | Declared | Yes | No | No | No |

- At the limit, a held question fails, the log gets `question.expired`, and the runtime decides what that means. The ACP runtime answers the agent "cancelled".
- A child's result arrives as input with the role `child` and the result as JSON. The children of a turn that can't park outlive it when it ends well.
- Steer input that no step took before the turn ended runs as the thread's next turn.

## Runtime 1:
Name: Custom
Purpose: run any agent loop written in an SDK language
Description:
- A function that takes a turn, or a full `Runtime` where instances need opening and pausing.
Guidance:
- Give each step a stable key and the strictest effect that is true.
- Declare Replay only if a rerun asks for the same steps.
- To use another engine's steps, such as DBOS workflows, use the turn's ID as the workflow's ID and record the outcome in botcore.

## Runtime 2:
Name: Open Responses
Purpose: run any model behind an Open Responses endpoint
Description:
- The SDK runs the loop. Each model call is a `pure` step and each tool call is a step with the tool's declared effect.
- It sends `store: false` and resends the raw items from the log each time, including encrypted reasoning, so it can always be rebuilt.
Guidance:
- A tool can require approval before it runs. The SDK adds the question, because the protocol has none.
- Tools that the provider runs on its side can't be journaled.
- Provider extensions pass through as `x.*` events.
- The adapters in every SDK use the same step keys and store the same events, down to the digits of a number. The text of an error that the SDK writes is the same too. If the error of a tool can't be read, that is "The tool failed, and its error can't be read.", and if its result can't be encoded, "The tool ran, but its result can't be written as JSON." What broke is only in the runner's log, as it is told in the language's own way. What a library or the system says, such as about a broken connection or unreadable JSON, is the language's own.
- In TypeScript an endpoint may be silent for 5 minutes, and for 10 in Go, because Node's `fetch` waits no longer. A `fetch` of the app's own can.

## Runtime 3:
Name: ACP
Purpose: run any agent that speaks the Agent Client Protocol over stdio
Description:
- The agent runs its own tools and keeps its own session. botcore reports its tool calls and passes on its text, thinking, plans and usage.
- `session/request_permission` becomes a question. A cancel answers pending questions as cancelled.
Guidance:
- The promise is "the next turn works", not "this turn survives". An interrupted prompt is never repeated.
- To restore, try the agent's own resume, then its load, then a new session seeded with the transcript from the log.
- The event `acp.session` says which of them it was, and not the session's id, which is a ref. The id is taken out of the agent's errors too. What the agent itself writes is stored as it is.
- Child results arrive as a new turn, because the agent can't park.
- The protocol library stays inside this package, so a new ACP version touches nothing else.
- An agent must not outlive its runner, because another runner soon has the thread. After a crash of the runner, Go has the kernel end the agent, on Linux only and without what the agent started. TypeScript starts a small `/bin/sh` next to each agent that ends both, wherever there is a `/bin/sh`.
- The adapters in every SDK store the same events, refs and results. An update that breaks the schema, such as a tool call without a title, may be stored by one and dropped by the other, because the protocol libraries check differently.

## Runtime 4:
Name: Google AX (planned)
Purpose: run each agent in a sandbox on Kubernetes through Google's Agent Executor
Description:
- One thread is one AX task. The runner stays outside the sandbox, holds the lease and talks to a small server inside it.

| botcore | AX |
|---|---|
| Open, no ref yet | Create the task, resume it, keep its name and atespace as a ref |
| Open, with a ref | Resume the task |
| Run a turn | A request through AX's router to the server in the sandbox |
| Pause | Suspend the task, then commit the ref |
| Thread deleted | Delete the task |

Guidance:
- The server in the sandbox refuses a runner with an older epoch, and keeps its output until botcore has stored it.
- Files survive a pause and memory doesn't. The agent loads its session from files or from the event log.
- After a sandbox dies, the files are older than the log. The ref's position shows by how much, and the adapter tells the agent.
- botcore's database stays the only history. AX's `sessionId` is only a label.

## Runtime 5:
Name: awman (in progress, #27)
Purpose: run a coding agent in a sandbox for each thread, through the awman daemon on the runner's machine
Description:
- One runner sits beside one awman daemon and talks to its owner-only local socket. It stays outside the sandbox and holds the lease. An agent's image has no botcore code in it.
- Each `[[runtime]]` entry of `botcore-awman.toml` is one botcore runtime: an agent, optionally a model, and the repositories that its threads may name.
- A thread says what to work on with the refs `repo`, `base` and `prompt_prefix`, from its bot or its own.

| botcore | awman |
|---|---|
| Open | Reuse the thread's session on this machine and stop what an earlier owner left running in it. If there is none, clone one: from `base` at first, and from the thread's own branch once a turn was pushed |
| Run a turn | Submit one `exec prompt` with the thread's profile, follow its events, store its result |
| The turn has to stop | Cancel the command and wait, for a bounded time, until awman says that it has ended |
| Pause | Store the conversation of a turn that was stopped, if that turn could not |
| Close | Nothing. The session stays, because the next turn is often soon |
| Thread deleted | Stop what runs in the thread's sessions on this machine and close them |

Guidance:
- Before any command starts, awman can refuse concurrent first image imports with its image-lock busy message. The runner closes the failed session under its owner lease before trying a fresh clone, using the existing polling interval and 30-second `DaemonWait` bound. Cancellation stops that wait. Missing images, denied registry access, setup deadlines, unknown errors and commands that have started are not retried by this rule.
- Without a journal, the promise is that of the ACP runtime: the next turn works, not this one. No capability is declared, so a turn that lost its runner fails, and the command is submitted in a `once` step. An interrupted turn is never started again (`on_interrupt = "stop"`, the default). `continue` and `rerun` are planned.
- `journal = true` is for the agent aw, whose journal component asks a service before each model and tool call and gives it the result. The runner is that service. One HTTP server on `journal_port` of the address that awman gives its sandboxes answers for all turns, and tells them apart by their tokens. If the port is taken, the runner doesn't start. If awman gives another address later, the server moves there, and a turn whose agent couldn't reach it fails before the agent starts.
  - Such a runtime declares Replay. A turn that lost its runner runs again: leftover commands are stopped first, and then a new command starts. Each start has its own number, in its step `awman/start/<n>`, its key for awman and its label `botcore/start`. A step of the runner that an earlier run began is passed over, and the next number is used.
  - Each command gets a new random token as the secret `AW_JOURNAL_TOKEN`, which awman keeps only in memory. The token is in no step, ref, event, log or error; if the agent prints it, the runner takes it out of what it logs. A call whose input or output has it can't be changed without a rerun asking for something else, so it is refused and the turn fails. The journal takes the token before awman gets the command, and refuses it when the command is over, the lease is lost or the turn ends. If awman is started again while the command waits, the token is lost (`secrets_lost`), and the turn gets another command.
  - The command has `--yolo`, because awman's own default for that doesn't count for aw, and the variable `AW_MANIFEST` with the name from the key `manifest`, a manifest on awman's machine. Without it the repository's own `aw.toml` would win, and awman refuses that.
  - The agent begins a new conversation for each command. What was said before comes from the journal, so the thread has no ref `awman.conversation`.
  - It needs `command_secrets`, `workspace_snapshots` and `host_access` in awman's status. That is asked when the runner starts, and again when a thread is opened or gets a turn.
  - aw takes the journal's address from its manifest, not from its environment. So the port is fixed, `journal_port`, and the operator writes it in both places.
  - Each call is a step of the turn: `model/<n>` is pure, and a tool call has the key and the effect that aw gives it. The pure step `awman/asked/<key>` has what a tool call asked and how many outputs were stored then. What an interrupted turn does with a call:

    | The call | What the agent gets |
    |---|---|
    | Its output is stored | The output, in the same bytes. The call isn't made again |
    | A model call or a pure tool call that was cut off | It is made again |
    | An idempotent one that was cut off | It is made again if no output of another call was stored since it began. Otherwise it is unknown, because it could undo what came later |
    | A `once` call that was cut off | It is unknown: the model is told that it may have taken effect. It is never made again |

    A call stays unknown once it was. It is also unknown if a tool has a stricter effect than when the call began, or if the output is over the 4 MiB that a step can have; then the turn fails too. If a rerun asks for something else under a key than before, the turn fails and names the call.
  - **The price:** a call that did finish can be reported as unknown, if something dies between its end and its stored step. With `snapshot = "call"` that gap is as long as awman needs to store the files.
  - A command that was interrupted while the runner lives (its sandbox was killed, awman was started again, or awman gave no answer when it got the command) is followed by another one in the same turn, with a new token, up to three in one run of the turn. An agent that ends with an error of its own fails the turn. A killed sandbox is known by the exit code 137 in awman's result. An agent that ends well without having asked the journal has not used it, and the turn fails.
  - The thread's log has each answer of the model once. The text, `thinking` and `tool_call` events of an answer are written with its step, when the answer is whole, and what the agent prints is only in the runner's log. So the text comes answer by answer and isn't streamed, because aw gives its journal an answer only when it is whole. Text of an attempt that dies would do no harm: a reader drops it when the step begins again. The turn's `message` is the last answer.
  - The steps also write the events `awman.journal.*`, from which the next turn's history is made: the conversation up to where the run ended, with a result for each call, or a text that says that it was cut off or never ran. The step `awman/history` fixes the history of a turn. It is at most 256 KiB, cut at the front before a message of the user. If that isn't enough, old results give way first and then old exchanges. A message or an output that is over 1 MiB is replaced by a text that says so. One turn writes at most 64 MiB of messages and outputs into these events. After that, only what is at most 1 KiB is written whole, and a text stands for the rest. The steps still have the real output, so a turn that runs again isn't affected. To make a history, the runner first reads the names and sizes of the events, and then only the end of the conversation that can fit. The ref `awman.journal` has the number of the event after which all this begins, so a turn doesn't read the whole log.
  - aw refuses a whole history for one part that it doesn't know. So an output that hasn't the shape that aw's protocol gives it is refused before it is stored, and a history has only the roles, parts and fields that aw knows. A text stands for any other part, a call without a readable result gets one that says that it was cut off, and a result without its call is left out. Making a history fails only if the log can't be read, so one bad turn doesn't stop those after it.
  - What a turn did before its runtime had a journal is not in the history.
  - The manifest that the key `manifest` names is `manifests/<name>.toml` in aw's home, which aw trusts. The name has the form that awman wants: up to 64 small letters, digits, "-" and "_", with a letter or a digit first. With ".toml" at its end aw would take it for a path, and it runs no manifest from a path that nobody has approved. With `--yolo`, awman has to have aw run tools without asking (aw's `--approval allow-all`). The manifest has to have:
    - the journal as its first hook, so that no other hook changes a call after it. It must record both kinds of calls, which is its default
    - `url` with the address that awman gives its sandboxes and `journal_port`, and permission for that address over `http`
    - `token = { env = "AW_JOURNAL_TOKEN" }` and `history = true`
    - `plain_http_host` with the host and the port of that address, such as `host.awman.internal:7071`, unless it is a loopback address: aw sends its token unencrypted to no other host
    - a `timeout_ms` above the 20 seconds that the runner waits for a snapshot. The default of 30 seconds is

    The runner can't read the manifest. It sees what the agent asks for, and fails a turn whose agent never asks the journal, doesn't ask for the history, or has the result of a tool call that it didn't ask for. If a runner dies in the very first turn with such a manifest, before any of that shows, the turn runs again and does its work twice.
  - An interrupted turn always runs again, so `on_interrupt` is refused beside it. `effects` says what repeating a tool's call does, instead of what the tool declares.
- A command is always submitted with a profile. Without a journal it is also in awman's automation mode. awman refuses that mode for aw, so with a journal the command is a plain one. Every command runs under the runner's lease, and awman ends one that its own restart interrupted, with `daemon_restarted`, and never starts it again.
- The agent's own conversation id and the last pushed commit are refs. No ref, path on the machine or awman id appears in an event or an error: a refusal by awman is passed on as its code alone, and the runner's log has the rest.
- Events use the ACP runtime's types where they exist: `message`, `thinking`, `tool_call`. awman passes on summaries only, and `awman.start` says so. It passes them on as they happen only to a client that was there before the first one, and after awman had begun the command: a stream that is opened earlier is told that it waits, and looks again only a second later. So the runner waits until the command has left awman's queue, and then opens the stream again every few milliseconds until awman follows the command. If it is late all the same, the events come when the command ends, and the turn's result does not depend on them. `awman.stop` says how the agent got its memory, `fresh` or `resumed`.
- The session is repaired at the start of a turn: one that awman closed is replaced by a new clone, and a branch that is on the remote already is continued, also when the thread's refs still name a base.
- If awman refuses a command because of the conversation it was to go on in (the agent no longer has it, awman can't hand it over any more, or the agent has another login by now), awman has started nothing. The conversation is dropped and the same prompt is submitted once more, to a new conversation. Such a turn has two `awman.start` events, one per command.
- awman can leave the thread's settings profile busy: a run ended before the agent had named its conversation, or awman lost sight of a sandbox. It then refuses every command with the profile. The runner that holds the thread has awman close the profile, when no command of the thread is left, and submits the prompt once more. Closing stops a sandbox of the profile, which is why only the thread's holder does it. If awman can't close it, the turn fails.
- awman gives the agent's conversation id only when a command ends. A turn that was cut off stores none. When a thread is opened without one, the runner takes it from the newest of the session's last 20 commands that has one, so interrupted turns keep the conversation once awman has ended a command with a result. It does not look past a command that awman refused because of its conversation. If none has one, the next turn starts a new conversation in the same clone.
- awman owns the snapshots of a thread's files: it takes, stores, restores and removes them, and the runner keeps awman's id of one in the ref `awman.snapshot` without knowing what is behind it. The ref `awman.session` is the awman session that the thread last worked in.
  - A turn that ends well has its work on the thread's branch: its end clears `awman.snapshot`, and the runner then tells awman that none is needed. Any other turn gets a snapshot, and its id is stored in the same write as the step that ends the turn. A cancelled turn stores no step, so its id is stored when the thread is paused or with the start of its next turn. A turn that ends well without a push, in a clone whose files are in a snapshot, keeps a snapshot too: nothing says that the work is on the branch.
  - A new clone starts from the snapshot if the thread has one, and from the branch otherwise. If awman can't use the snapshot, the turn fails and says so; it never starts from other files by itself. That holds on a machine whose awman has no snapshots as well.
  - A session of the thread on this machine that is not the one in `awman.session` has older files, because another machine had the thread in between. It is closed and a new clone is made. So a turn names its session in the refs before the agent's command is submitted.
  - If awman can't store a snapshot within 20 seconds, or the session has none, the ref stays where it was. If awman could not store it, the turn's files are only on that machine: its `awman.stop` event says `"unsaved": true`, and the ref `awman.unsaved` names the awman session that alone has them. A later snapshot that is stored, or a good turn that is pushed, clears the ref. If the thread works in another clone while the ref is set, the files are lost: the first turn that gets as far as its agent there fails before the agent starts, and says so. The ref is cleared only with the next write after that, so the thread's refs remember what is to be said, not the runner: if the runner dies in between, it is said twice, and never not at all. The turn after it goes on from the older files. With each request the runner names only an id that botcore has stored as the one to keep.
  - When a thread is opened, the runner tells awman which snapshot the thread's refs hold, and when it is deleted, that none is needed. Neither can fail a turn. After a good turn and at opening, awman removes the others in the background, one clean-up at a time, so a slow remote holds up no turn without a journal; the next snapshot waits until a clean-up whose request is with awman is over, because a clean-up that names none would remove it. With `snapshot = "call"`, the agent starts only after such a clean-up, because its first tool call would have just 20 seconds to wait for it. If the clean-up isn't over after 5 minutes, the turn fails before the agent starts. If awman answers `worker_busy`, the runner asks again, for up to 5 minutes, and a delete is asked again by botcore. A clean-up that only waits to ask again gives way to a snapshot and to a newer clean-up.
  - A clone that was asked for with snapshots and comes back without them is closed, and the turn fails: that awman would start the thread from other files later. The runner then asks awman again what it can do.
  - awman never names a snapshot again that was released, and refuses a push to a branch that has moved on. A clone from a snapshot that the branch came after starts from the branch, with nothing merged; awman merges the two only if someone else pushed and the branch never came after the snapshot. A turn with nothing new to push counts as a push for this, a push on top by someone else takes nothing away, and after a push of awman's own the next snapshot is a new one whatever the files are. The stand-in does the same.
  - With `snapshot = "call"`, awman saves the files on the machine when a tool call ends, and then the agent is told that its output is taken and goes on. In the background the runner waits until awman has the files in a safe place, and then stores the output, the new `awman.snapshot` and `awman.session` in one write. Until all earlier outputs are stored, no answer of the model is taken, no tool call may begin that isn't pure, and the turn doesn't end. Outputs are stored in the order in which they were taken. If awman loses a snapshot because it was started again, the runner takes a new one.
  - If a snapshot of a call isn't stored within 20 seconds of the call's end, or awman refuses it, the runner refuses the token, stops the command and fails the turn with the reason. Calls that end together share that time. The turn ends before the call's step does, so botcore never has a failure stored for work that was done: the call counts as unknown. The turn fails with that reason also if its command was interrupted at the same time, and gets no other command.
  - If the turn has to fail for another reason (a call has the token in it, asks for something else than before, or has an output that is too large), the runner refuses the token at once, but first stores the outputs that the agent was told are taken.
  - `snapshot = "call"` needs the journal and is its default. `snapshot = "turn"` beside a journal is refused unless `allow_older_files = true`, because a turn that runs again on another machine would have its stored calls and older files. An awman without `workspace_snapshots` works as before, and `run` says so once.
- What is tested, and with what: the journal and its snapshots run against the real botcore and a stand-in for awman, with kills (`awman/killtest`), and the real aw has run against the runner's journal beside the stand-in. No real awman has run with a journal yet.
- One runner works beside one daemon. It takes a lock beside the daemon's socket, at the socket's real place whatever link leads to it, and a second runner refuses to start. When a runner starts, it stops every command that still runs in a session of a botcore thread, before it takes work. It tells all of them to stop and then waits for all, so that many take no longer than one.
- To stop a command, the runner waits 8 seconds for awman when it has lost the thread, and 20 seconds when it still holds it (a client cancelled the turn, or the turn failed), since awman gives an agent time to stop. If awman is away for all of that time, the runner goes on trying to cancel that one command in the background for up to an hour, so that it can't start when awman is back.
- awman may be away for 30 seconds while a turn's thread is opened or repaired, as during a turn, so a restart of the daemon fails no waiting turn.
- If botcore can't be reached, a turn's error says so without the address that was tried.
- The times of the leases nest: the runner relies on botcore's lease for two thirds of it, awman's lease is the last third less 4 seconds, and the sandbox is gone 2 seconds after that. For the default 30 seconds that is 20, 6 and 28. A lease of botcore under 18 seconds leaves no room. The runner works these times out from the lease length that botcore gives it with a thread (`Thread.LeaseTTL`), and opens no thread with a lease that is too short.
- **Stopping.** The runner has `finish_timeout` for turns that run, 0 by default. After it has handed back or ended what was left, it cancels every command that still runs in a session of a botcore thread and waits up to 30 seconds until awman says that they have ended. All of the stop takes 80 seconds more than `finish_timeout` at most. Otherwise awman, which waits for its commands without a limit, would be killed with them.
- **`turn_timeout`** of a `[[runtime]]` entry is how long a turn may run. It is off unless it is set. It counts from when the runner begins with the turn, also while an earlier turn's command is still being stopped, but not the first clone. When it is over, the runner cancels the command, the turn fails with an error that names the limit, and `awman.stop` has the code `turn_timeout`. It fails for good, also with a journal, because it would only hang or take too long again. It is for a sandbox that hangs, which awman doesn't notice, and it stops a real turn that takes longer just the same.
- **`disk_path` and `disk_min_free`**, both or neither: with less free space there, the runner takes no threads, gives running turns `finish_timeout` to end and says why. It looks every 10 seconds, and works again when there is a tenth more than the limit.
- A turn whose image awman can't get fails, and isn't tried again: asking again doesn't bring the image. The error has the rule for the image's name, and the runner's log the name.
- `botcore-awman doctor` makes the checks that `run` makes before it takes work, without the lock and without touching a command, and the one of the disk. It ends with 1 if one fails. Whether botcore can be reached isn't one of them.
- An awman daemon and its runner can also run as a pod, see [Infrastructure](../devops/infrastructure.md#agent-hosts-on-kubernetes).
- **Leases of awman.** awman has to be 0.16 or newer, with the capability `session_leases`. An older one takes no notice of a lease in a request, so the runner refuses to work with it.
  - The runner takes a lease on the thread's awman session while it opens the thread and for each turn, and holds none between turns, when nothing runs. It renews it every 2 seconds, or three times in the lease's length if that is more often, so that one late answer of awman ends no turn. It does so only while it relies on botcore's lease. When it no longer does, it gives awman's back at once.
  - awman stops what runs under a lease that is over. So the sandbox of a runner that died, hangs or is cut off is gone before botcore gives the thread to another one, on whatever machine. Several agent hosts can serve one runtime.
  - awman lets in only an owner with a higher epoch. The runner makes awman's epoch of botcore's epoch of the thread and a count, so a later owner in botcore is always the higher one. Each process has a name of its own, so a second one with the same epoch is refused.
  - A lease doesn't end a sandbox that hangs under a runner that lives. `turn_timeout` does.
- **When awman is started again,** a command that ran is over, and its sandbox is gone. With a journal the turn gets another command and goes on by replay. Without one it fails.
- **awman #211 (restart marks unpushed work as done):** awman can call a command done whose agent had ended when awman was killed, and push nothing. So the runner has a check of its own: a command that is done without a word on the push counts as interrupted with a journal, and fails the turn without one.
