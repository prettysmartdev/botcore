# APIs

Convention: rpc
Protocol: Connect with Protobuf, over HTTP/1.1 or HTTP/2

## Design:

Versioning:
- From version 3 on, the server accepts the current and the previous protocol version (planned). Upgrade botcore first, then the runners.
- Every call names its version in the header `Botcore-Protocol-Version`, which the SDKs send. One without it is refused as `unsupported version`, like one with a version that the server doesn't accept.
- The current version is 2, and today it is the only one the server accepts. Version 1 is refused: its runners expect the end of a turn to release the thread, which a version 2 server can't offer them.
- `buf breaking` in CI fails a schema change that an older SDK couldn't read.
- Readers get unknown event types passed through, never dropped.

Objects:
- Threads, turns, steps, events, signals, refs, bots, scopes, grants and cursors, as defined in [`foundation.md`](../foundation.md).
- The Protobuf schema in `proto/` is the only definition. Each SDK maps it to its language's own style.

Authentication:
- Every call carries a token, in the header `Authorization: Bearer <token>`. [`security.md`](security.md) says which kinds there are and what each may do.
- A client call can carry a grant that narrows what the token allows, in the header `Botcore-Grant: read,write;acme/eng`:
  - First the verbs, joined by commas. Then a semicolon. Then the tiers of the scope, joined by slashes. At least one of each, and no spaces.
  - Each tier is UTF-8 and percent-encoded on its own: `url.PathEscape` in Go, `encodeURIComponent` in TypeScript. Everything but visible ASCII must be encoded, and so must `%`, `/`, `;` and `,`.
  - The header comes at most once. An empty one is an error and not the same as none.
  - What can't be read is `invalid`. A grant that isn't within the token's is `denied`. So is any grant with a runner token.
  - Without the header, the token's own grant applies. An admin token with the header is held to it, like a service token.
- What a refusal looks like: a verb that is missing is `denied`. A thread outside of the scope is `not found`, like one that doesn't exist. A create and an `Under` selector outside of the scope are `denied`, because the caller named the scope itself.
- An error in the token is `denied`, and so are a missing and a revoked one. Over HTTP these are status 401 (`unauthenticated`), and every other `denied` is 403. SDKs go by the code in the `ErrorDetail`, which is the same. A stream that its token opened ends with `denied` too. A runner or a reader then stops instead of connecting again.

Traces:
- A call can carry the context of a trace, in the headers `traceparent` and `tracestate` of the W3C. All calls take them. A submit and a spawn store it with the turn.
- The SDKs send them. A client's calls have the span of the call, which is below the caller's active one. The calls of a turn have the span of the step, or else of the turn. Without a tracer in the program it is what was active or stored, so the trace isn't cut. The span is also the active one while the call is made, so an instrumentation of the HTTP client goes on below it. Its own span is then the one that botcore gets. `Work`, the heartbeats, `AcceptTurn` and `SaveRefs` have none, whatever is active: they belong to the runner. An instrumentation can begin traces of its own for them.
- `TurnInfo` in the assignment has it as `trace`, so the runner's spans go into the turn's trace. If botcore makes spans itself, it is that of its `submit` span, and otherwise what the caller sent. It is empty if there is none, and an SDK that doesn't know the field ignores it.
- `TurnInfo` also has `runtime_id` and `tenant_id`: the identifiers that botcore's metrics and spans have for the thread's runtime and tenant, whether or not this botcore has any metrics or traces itself. The SDKs put them into their telemetry instead of the names. They are empty from a botcore that is older than the fields, and if the database didn't answer when botcore looked them up. Then an SDK leaves them out of its spans, and its metric has `other`.
- The context of a spawn is only linked: the child's turn has a trace of its own. If the call has none, the link goes to the parent's turn.
- What can't be read counts as none and is no error. A `tracestate` of more than 512 bytes is left out.
- It is a hint and nothing else. No access and no decision depends on it.

Conventions:
- Only plain calls and server streams are used, so everything works over HTTP/1.1.
- Submits and spawns take a key. A repeat with the same key is a no-op that returns the first result. Keys that start with `child/` or `job/` are botcore's own, and a submit with one is refused: a child's result and a job from an app's queue arrive under them.
- Errors are typed, and each SDK exposes the same set: lease lost, parked, busy, denied, not found, unsupported version, outcome unknown, invalid, limit exceeded, has children, internal, unavailable. The code travels as an `ErrorDetail` in the details of the Connect error.
- `invalid` is input that a retry can't fix. A part of a message that is over its limit is `invalid` too, and the error names the field and the limit: [`operations.md`](../devops/operations.md) lists all of them. `busy` means that the thread has as much unfinished input or the tenant as many unfinished turns as it may, and nothing was stored, or, for `Work` and `Subscribe`, that the token has as many streams open as it may. It can work later, and a runner dials in again by itself. `limit exceeded` is a tree limit: depth, unfinished children per parent or unfinished threads per tree. `has children` is the refusal to delete a parent without its tree.
- `unavailable` comes from a botcore that was reached and can't do its work right now, for example because it can't reach its database. Its code doesn't tell whether the call took effect. Only the message can: it says that nothing was stored if other writes kept the threads locked for too long, or used all of botcore's connections to its database. That is another thing than a botcore that can't be reached: there the connection fails, or something on the way answers without an `ErrorDetail`, and the SDK's error has no code. `client.IsUnreachable` in Go and `isUnreachable` in TypeScript test for that. A wrong token is never `unavailable`: it is `denied`, at the latest a second later if many came from its address.
- **Trying again.** `client.IsRetryable` in Go and `isRetryable` in TypeScript say whether the same call can work later without a change. They are true for `busy`, for `unavailable` and for a botcore that can't be reached, and false for every other error. They don't say that a retry does no harm: of these, only `busy` says by its code that nothing happened, so a submit is repeated with its key. While botcore is unavailable or can't be reached, the SDKs repeat what is safe to repeat by themselves for a few seconds, and a subscription goes on from its cursor.
- **A submit can wait.** While other writes have its thread, or all of botcore's connections to its database, botcore holds the call: for 10 seconds, or until a quarter of a second before the call's own time is up. If the input isn't in the queue by then, the answer is `unavailable`. The message has one of these reasons:
  - The thread was busy with other writes. Nothing was stored.
  - Other writes used all of botcore's connections to its database. Nothing was stored.
  - This botcore is stopping. Nothing was stored.
  - botcore can't tell whether the input was stored, because it lost its database while it took it back. The input may still become a turn.
  - botcore can't reach its database. That says nothing about the input either.

  The code is the same for all of them, so an app always repeats the submit with the same key, and never needs to read the message. Without a key, a repeat can store the input twice. The SDKs repeat a submit with a key by themselves. One try lasts 2.5 seconds, and none begins after 5 seconds, so it takes 7.5 at most. One without a key is tried once.
- **A repeat never stores the input twice, but it can lose its place.** If the first try wasn't stored, the repeat comes after what was submitted to the thread meanwhile, also a repeat of the SDK's own. An app that needs an order waits until a submit has succeeded before it sends the next.
- **A subscription that was open goes on by itself** for as long as it takes: after a broken connection, and also if botcore is `unavailable` or `busy` when it connects again. `busy` is likely there, because all readers of an instance that stops come to the next one at once, and those of a BFF share one token. It waits as every reader does, see [Coming back](#bff-server-sent-events). `busy` on the very first connection is an error at once, which the caller can repeat.
- **Opening a Go stream.** The Go SDK gives the first message of a subscription or runner work stream 2.5 seconds, half the ordinary client retry budget. A stalled connection to an old service endpoint then yields to a fresh attempt. Once the first message arrives, the established stream keeps its one-minute silence watchdog; time spent in subscription callbacks remains excluded. Cursor, retry, lease and cancellation rules stay the same.

- A selector that isn't all within the grant is refused with an error, never quietly trimmed. [`security.md`](security.md) has the rules.
- A write whose threads other writes keep locked is `unavailable` too, for example a cancel, an answer, a delete or a runner's call. Its message says that the thread, or another one of its tree, is busy and that nothing was stored. The answer comes before the call's own time is up. The same call can work a moment later.

Error messages of the SDKs, the same in Go and TypeScript:
- The optional packages begin the errors about their setup and about the functions the app gave them with their name, such as `bff: ` or `acp: `. So a line in a log says which part to look at.
- The runtime and the client have no such prefix. Their messages name what is wrong, such as "the runner has no runtimes".
- What makes a turn fail is stored and shown to users. Both SDKs store the same words.

## Runtime service

```protobuf
service RuntimeService {
  // The runner dials in and says what it can run.
  rpc Work(WorkRequest) returns (stream WorkResponse);
  // The rest is unary, so any botcore instance can answer.
  rpc BeginStep(BeginStepRequest) returns (BeginStepResponse);
  rpc CommitStep(CommitStepRequest) returns (CommitStepResponse);
  rpc StreamText(StreamTextRequest) returns (StreamTextResponse);
  rpc EndTurn(EndTurnRequest) returns (EndTurnResponse);
  rpc Heartbeat(HeartbeatRequest) returns (HeartbeatResponse);
  rpc SaveRefs(SaveRefsRequest) returns (SaveRefsResponse);
  // Accepts a turn that was offered.
  rpc AcceptTurn(AcceptTurnRequest) returns (AcceptTurnResponse);
  // For a thread the runner holds between turns.
  rpc NextTurn(NextTurnRequest) returns (NextTurnResponse);
  // A deleted thread's runtime has cleaned up.
  rpc DeletionDone(DeletionDoneRequest) returns (DeletionDoneResponse);
}

// Sent with every runtime write. botcore refuses a stale one.
message Lease {
  string thread_id = 1;
  int64 epoch = 2;
  string runner_id = 3;
}
```

- `Work` announces the runner's runtimes, their versions, capabilities and free slots. Its stream carries offers of a thread's first turn after a claim, cancels, wakes for threads the runner holds, and thread deletions.
- `AcceptTurn` starts a turn that was offered. Only this counts the attempt and writes `turn.started`. The answer has the turn, its thread and a whole lease.
  - A repeat for the same lease and turn returns the same turn again and changes nothing, because an answer may have been lost. The SDKs repeat the call until botcore answers, with a success or a definite refusal, or the runner stops.
  - Without a turn in the answer, the offered one is not to be run any more, for example because it was cancelled. The answer may offer another one, under the same lease.
  - `lease_lost` says that the offer is over. Nothing was counted.
  - An offer that is not accepted lapses with its lease. One that came with a claim, on the stream, lasts at most 10 seconds, and no heartbeat extends it. One in the answer to `EndTurn` or `NextTurn` stands under the lease that the runner has. Heartbeats extend that until the turn has waited for one lease.
- `BeginStep` records the intent, or returns the stored result of a finished step. `CommitStep` stores the result, events, refs and any outbox jobs together.
  - A repeated `CommitStep` for a finished step changes nothing and is a success, whatever it carries. Its first outcome stays.
  - Once the work of a `once` step is done, the SDKs repeat `CommitStep` until botcore answers, with a success or a definite refusal, or the lease is lost or the runner's time to stop is over. `internal` counts as definite after a minute of nothing else. For other steps they give up after about as long as a lease lasts.
- `BeginStep` with `rerun` says that the runner ran the step before under the same lease, and that it failed. It counts as a new attempt. Without it, a repeated call is the same attempt, because an answer may have been lost.
- `StreamText` stores the text of a step from where the last stored piece ended, at least once a second and before the step commits. With `early`, the piece is not stored. It only goes to the live readers, after a check that the runner still holds the thread, and is `lease_lost` otherwise. With the bus `nats` it reaches those at every instance, and with another one those at the instance that gets the call. The SDK sends that at once and then every 100 ms, and doesn't repeat it.
  - A repeat of a piece is safe: botcore leaves out what it has stored.
  - The last text of a `once` step is repeated for a minute at most, whatever the fault, and for about 5 seconds if the turn has to stop. Then the SDKs commit the step without it. A refusal with `invalid` is stored as the step's failure instead.
- `Ask`, `Spawn`, `Join` and `Steer` in the SDK are journaled steps carried by the same calls.
- `BeginStep` with a spawn over a tree limit is `limit_exceeded`, and the turn goes on. The refusal is stored as the step's outcome: a repeat or a rerun with the same key gets it again, even if there is room by then. A spawn with a new key can pass.
- `BeginStep` with a spawn is `denied` if the runner's token doesn't allow the child's runtime. Nothing is stored, and the turn goes on. [`security.md`](security.md) has the rule.
- `EndTurn` stores the turn's status, result and any outbox jobs, and offers the thread's next turn. Without one, the runner goes on holding the thread and keeps renewing the lease. The SDKs repeat the call until botcore answers, with a success or a definite refusal, and don't release the thread before that. A repeat for a turn that has ended changes nothing.
- `NextTurn` is how a runner gets the next turn of a thread it holds. botcore never starts a turn under a held lease by itself: it says that one waits, on the stream or in the next heartbeat answer, and the runner asks. The answer is an offer and starts nothing, so a lost answer or a late request does no harm.
- `Heartbeat` renews all of a runner's leases and says for each whether it was. A lease that is not lost and was not extended, because another transaction has the thread locked or a turn waits that the runner hasn't accepted, ends when it would have. The runner asks again soon and doesn't count on it meanwhile.
- `SaveRefs` stores refs outside a step, after a pause. With `release` it gives the thread up in the same transaction. That is the only way a runner lets go of a thread it holds. A turn that it accepted and never began, named in `unstarted_turn_id`, goes back to the queue with that. The attempt doesn't count, and the log gets `turn.requeued`. If the turn has a step from an earlier run, it goes on like one that was stopped instead. The SDKs repeat a call with such a turn like the end of one, until the runner's time to stop is over.
  - `stopped_turn_id` names a turn that did begin and that the runner told to stop because it has to stop itself. Another runner goes on with it from the journal at once, and its last start doesn't count as an attempt. Otherwise a long turn would fail after a few deploys of its runners. The log says nothing of it but the next `turn.started`, whose attempt has the same number. That goes for the first 10 times since the turn last parked, those with `unstarted_turn_id` included. After them each further one of either kind counts, because a turn can be the reason that its runner stops, and would go around without end. A turn whose runtime can't replay fails all the same. A botcore that doesn't know the field counts the attempt.
- A deletion notice names a deleted thread and its last refs. It goes to one runner that offers the runtime and comes again until a runner answers `DeletionDone`, so a runtime can see one twice. Each notice has another `take`, and the answer names that of the last one: a runner whose notice was sent again since then, maybe to another runner, can't confirm for that one. So a clean-up that takes longer than `BOTCORE_DELETION_REDELIVERY` runs again, unless the runner that is at it gets the new notice too. The SDKs then confirm the newest. The time doubles with each notice, up to 32 times, so a clean-up that takes long is begun a few times and not again and again.

## Client service

| Operation | Shape | Verb |
|---|---|---|
| Create a thread, with scope, labels and a bot or runtime | unary | `write` |
| Put a bot: a new version, or nothing if the newest is the same | unary | admin token, without a grant |
| Get a bot, at one version or the newest | unary | `read` |
| Submit input, as queue, steer or interrupt (planned) | unary | `write` |
| Cancel a turn, a thread or a tree | unary | `write` |
| Answer a question | unary | `decide` |
| Delete a thread or a tree | unary | `write` |
| Read a page of a thread's events | unary | `read` |
| List threads, in pages | unary | `read` |
| List a thread's turns with their steps, in pages | unary | `read` |
| List the connected runners, in pages | unary | admin token, without a grant |
| List the tenants, or the runtimes, with their identifiers in the metrics, in pages | unary | `read` |
| Subscribe to a selector from a cursor | server stream | `read` |

- Steer input goes to the running turn if its runtime can steer, and the answer says so. Otherwise it is queued as a turn.
- Labels are stored with the thread and sent to its runner. No operation returns them or selects by them yet: the `Label` selector is planned.
- An answer that nobody would read is not accepted, which is no error. The reason is in the reply: `answered` if the question had an answer, `expired` if nobody answered in time, or `turn_ended`.
- Bots have no scope, because threads of any tenant can start from them. So putting one takes an admin token and no grant. Any `read` gets one, but only an administrator is told its refs: for others they are empty.
- `Read a page of a thread's events` also works with a runner token, with the `lease` of a thread that the runner holds: for that thread, its parent and its children. Without a lease that is `denied`, any other thread is `not found`, and a lease that is no longer held is `lease lost`, as for a write. With an admin token the lease isn't needed, and if there is one, the same rule applies. A service token can't send one. The SDK's `History` sends it and reads the turn's own thread.
- A Go app that shares the store's database can also submit inside its own transaction, and read what became of it by the turn's id. Such a commit is final: a limit that is reached meanwhile doesn't undo it.

### Lists

`ListThreads` gives the threads that the grant covers and that fit every filter which is set: `under` (a scope, and what is below it), `runtime`, `status` and `id_prefix`.

- **Status.** `running` if a turn is running, `parked` if one is parked, `queued` if turns only wait, and `idle` without an unfinished turn. [`design.md`](design.md) has the definition.
- **Fields.** The id, scope, runtime, bot and its version, status, how many turns are unfinished, the version of the runtime that the turn needs, whether a question is open, the runner that has the lease and whether that has run out, when the thread was created and when it was last active. The list has no refs, labels or input.
- **Rights.** An `under` that isn't within the grant is `denied`, as it is for a subscription. One without tiers is `invalid`: leave it out for all that the grant covers. Runner tokens are `denied`.
- **Unfinished turns** are those in the queue. Input that botcore has taken and not yet moved there isn't counted, which lasts a moment.

`ListRunners` gives the runners that are connected to any instance: the runner's id, the id of its token, its runtimes with their versions and capabilities, its tenants (none means all), how many threads it may hold and holds, since when it is connected, when it was last seen, its instance and its protocol version. Every instance gives the same list.

- It takes an admin token without a grant, because the runners of all tenants are in it.
- Connecting and leaving show a moment later. If an instance dies, its runners stay in the list for up to 30 seconds. One that connected again elsewhere is listed once, with its new connection.
- The list is for people and dashboards. Nothing is dispatched by it, and a runner that serves its turns can be missing while the database refuses writes.
- A runner's id is unique only together with its token's.
- Turns that wait for a runtime that no listed runner serves are what an operator looks for. Compare the runtime, the tenant and the version that the turn needs.

`ListTurns` gives the turns of one thread, the newest first, and with each its steps.

- **Turn.** The id, status, attempts, the version of the runtime that started it, whether a question is open, and when it was created, started for the first time and ended. The attempts are those since the turn last parked, which is what counts against the limit.
- **Step.** The key, effect, attempts, status and when it first began. A step whose work botcore does, such as a question or a join, has no effect. The keys give the order. No step has a time at which it ended, because the journal doesn't store one.
- **Status of a step:**

  | Status | Meaning |
  |---|---|
  | `running` | It has begun, no outcome is stored, and its turn has not ended. A question that waits is one, and so is a step whose runner was lost, until the turn comes to it again. |
  | `done` | Its result is stored |
  | `failed` | Its error is stored: that of a `once` step, or of a question that nobody answered in time. Any other step that fails can be run again, so the SDKs store no failure of it, and it stays `running` and then `unfinished`. |
  | `unknown` | Nobody knows whether its work was done: a `once` step that was lost with its runner, or that had no stored outcome when its turn ended |
  | `unfinished` | Any other step that had no stored outcome when its turn ended |

- **What it leaves out.** Input, results, the text of errors, questions and answers, refs and jobs. What a thread said is in its events.
- **Rights.** A thread outside of the grant's scope is `not found`, with the words for one that isn't there. Runner tokens are `denied`.
- **Pages.** 20 turns by default and 100 at most, and 100 steps with each turn. A page has about 1 MiB of step keys at most, so with long keys it has fewer steps and turns. If a turn has more steps, `more_steps` is the page token that gives this turn alone with the next ones.
- **The order of steps** is the one in which the database sorts their keys. It is stable, so pages neither skip a step nor repeat one. Postgres sorts by its collation and SQLite by bytes, so the same keys can come in another order on the other: `a`, `B` or `B`, `a`. An app that needs one order sorts them itself.
- Input that botcore has taken and not yet moved to the queue is no turn yet, as in `ListThreads`. A turn that is submitted while somebody goes through the pages isn't on those that follow.

`ListTenants` and `ListRuntimes` give the names behind `tenant_id` and `runtime_id` in the metrics, which the traces have as `botcore.tenant.id` and `botcore.runtime.id`, and a turn that goes to a runner as `tenant_id` and `runtime_id`. Each entry has an `id` and a `name`, and nothing else.

- **What is in them.** The tenant and the runtime of every thread that was ever created, also by a spawn. They stay if the thread is deleted after that. A runtime is there once a thread names it, whether a runner serves it or not. The database stores the name in the transaction that creates the thread. So every identifier that the metrics and the traces show has its name here from the start. An administrator also gets the runtimes that had no thread yet and that a runner token or a connected runner has named.
- **The identifier** is `t_` or `r_` and 16 hex digits. It is random: the database makes it when it stores the name, and it stays the same. If a backup is restored, a name that was stored after the backup gets a new one, and in a new database every name does.
- **Filter.** `ids` are identifiers, at most 100. More are `invalid`. Without any, the list has all. One that nothing has is left out, and so is one of the other kind.
- **Rights.** They take `read`. An administrator gets all tenants and all runtimes. A grant gets only the tenant of its scope, and only the runtimes that a thread of that tenant has or had, wherever in the tenant it is. The identifier of any other one is left out, as if nothing had it, so nobody learns from the answer that it exists. Runner tokens are `denied`.
- The BFF doesn't have them. A dashboard for people asks from its server.

Pages, the same for all of them:
- For all but turns, `limit` is 100 by default. More than 500 counts as 500.
- `next_page_token` goes into the next request with the same filters or the same thread. Any other with it is `invalid`. It is sealed: only botcore can read it, and one that botcore didn't give out, or that was changed, is `invalid`. It works at any instance of the installation, and has no end of its own. Only after the installation key was replaced it is `invalid`. Two tokens for the same place are different.
- Only an empty `next_page_token` says that the list is over. A page can have few entries or none before that, because botcore looks at a limited number of threads for each.
- Tenants and runtimes are sorted by the bytes of their names. One that is new meanwhile is on a later page or on none.
- The order of threads and runners is botcore's own and stays the same from page to page. A thread that is there and fits all the time comes exactly once. One that changes meanwhile can be missing.
- The SDKs also have a walk through all pages: `AllThreads`, `AllRunners`, `AllTurns`, `AllTenants` and `AllRuntimes` in Go, and the same with a small `a` in TypeScript. The one for turns gives each turn with all of its steps.

### Subscribe

`SubscribeRequest` has a selector and a `cursor`, or `start`: now, which is the default, or the beginning. Each `SubscribeResponse` has a cursor and one of these:

| Message | Cursor | Meaning |
|---|---|---|
| `event` | yes | A stored event. A reader passes types that it doesn't know through. |
| `early_text` | no | `thread_id`, `turn_id`, `step_key`, `attempt`, `offset` and `text`. Text that isn't stored yet. With the bus `nats` it comes at every instance, and with another one only at the instance that the runner sent it to. It can be missing. The same text follows in a `step.text` event. |
| `checkpoint` | yes | Nothing new. It is the first message, comes when the reader has caught up (`live`), and every 10 seconds of quiet. `live` is false while botcore can't read the log, or while an open transaction of botcore's own holds back something that is stored. Another one with `live` follows when that is over. |
| `reload` | yes | The reader's cursor is from an older generation. It drops what it has and reads its threads again with "read a page". |

- **Cursor.** An opaque string of digits, letters, `.` and `-`, such as `1798093606.1152767`. It is the reader's place in the log and works with any selector. The number up to the first `.` is the store generation, and nothing else in it is for readers. It isn't secret: on Postgres it contains a transaction id, so whoever compares two can tell how many transactions the whole Postgres cluster has begun in between.
- **Resuming.** Saving the cursor of the last message that has one, and sending it with the next `Subscribe`, is enough. The reader may do that at another instance.
- **Reload.** It comes instead of the first checkpoint, or later if the generation is raised meanwhile. The stream then goes on with what is stored from now on, so what a page shows and what the stream sends can overlap, and the event's number tells. A cursor that isn't one at all is an `invalid` error.
- **Merging text.** The data of `step.text` is `{"attempt":1,"offset":0,"text":"…"}`, and of `step.retried` `{"attempt":2}`. For each step, a reader keeps the attempt and the text:
  1. A lower attempt than its own is ignored. A higher one empties the text first.
  2. Bytes that it has already are skipped, and the rest is added.
  3. An early piece that starts after the end of the text is ignored. A stored one replaces the text: the reader joined in the middle and hasn't read what is before.
- **Ending.** "Not found" if a thread that the selector names is or gets deleted, "denied" if the token is revoked, and the connection breaks if the instance stops. After any broken connection the reader waits a random moment, with the same limits as [a browser](#bff-server-sent-events), and subscribes again. The SDK does all of this.
- Subscribers never get refs. No event that botcore writes has any.

## BFF

The BFF part of each SDK exposes input as HTTP requests and events as server-sent events, on the app's own origin. The paths, the JSON and the bytes of the events are the same in every language, so a browser that uses `/browser` works with any of them.

**Login to grant.** The app gives the BFF a function from a request to a grant. The BFF calls it for each request, and again for [an open stream](#bff-the-login-of-an-open-stream). It sends every call to botcore under that grant, so botcore enforces it. What a browser sends can choose among the threads that the grant allows and never changes the grant. Without a grant, the answer is 401 and botcore is not asked. The function can also fail:

- With botcore's error type, the browser gets its code and message, for example `denied` and "your trial is over". An error with the code `internal` is the exception. So the function must not pass on the error of a call to botcore as it is: that message isn't meant for browsers.
- With any other error, also one that wraps such an error, the answer is 500 without a detail. A failed call of the app's own is not meant for the browser.
- With a grant that can't be one, it is the same 500: one without a scope or without verbs, with an empty tier, a tier that isn't Unicode or an unknown verb. That is a mistake in the app. The BFF logs it and doesn't ask botcore.

The app's own endpoints can get a client under the same grant. Without a login, `Handler.Client` in Go returns `core.ErrDenied` and `bff.client` in TypeScript `undefined`.

### BFF: the login of an open stream

A stream goes on for only as long as the login it was opened with. The BFF asks the app's function for it again every 30 seconds. The app can set another interval, or none.

- **What the function gets** is a copy of the request that opened the stream, with its cookies and other headers as they were then. So it sees that a session was ended in the app's store. It doesn't see that the browser has another cookie, or none, since. It has to look the session up itself: what middleware read when the stream was opened is still the same.
- **What a check finds:**

| Found | The BFF | The browser |
|---|---|---|
| The same scope, verbs and key. The order of the verbs doesn't count. | Lets the stream go on | |
| No login | Sends `end` with the code `denied` and the status 401, and closes the connection | Doesn't come back |
| Other verbs or another key | Closes the connection | Comes back with its last id, and gets a stream under the new grant or a refusal |
| Another scope | The same. If the stream has no selector and so covers the scope of the grant, it sends `reload` with the last id first. | The same. After `reload` it reads its threads again, because it has some that it may not read any more, or lacks the older events of others. |
| The function fails | Tries again at the next check. After three failures in a row it closes the connection. | Comes back, and gets the function's error or, once it works, a stream |

- **A failure** is any error, also one of botcore's type, a grant that can't be one, or no answer within 10 seconds, or within the interval if that is shorter. To end a stream at once, the function returns no login instead of an error.
- **Cost.** The first check comes after a random part of the interval, so that streams that began together are spread. There is never more than one call at a time for a stream: while one hangs, the next checks count as failed without a call.
- **Closing at once.** With the grant, the function can return a key that says whose login it is, such as the id of the session or of the user: `LoginWithKey` in Go, and the field `key` in TypeScript. On logout the app first ends the session in its store, and then calls `Handler.CloseStreams(key)` or `bff.closeStreams(key)`. That closes the connections of the key's streams, also of one that is just being opened. A browser comes back once and gets the 401, or a new stream if it has another login of the same user.
- **How many.** A login can have 100 open streams at a time in one process, or another number that the app sets, or any: `MaxStreamsPerLogin` in Go and `maxStreamsPerLogin` in TypeScript. One more is refused with 429 and the code `busy`, and the browser comes back later. A stream that is over makes room at once, also if its browser hasn't taken all of it. It counts by the key, so without a key nothing is limited: the BFF can't tell logins apart then, and their grants can be the same.
- **Several processes.** That call reaches only the streams of its own process. The checks end the others. An app that needs it faster sends the key to all of its processes, over its own pub/sub, and each makes the call.

How long a stream sends events after the login has ended, with the defaults:

| Case | At most |
|---|---|
| `CloseStreams`, in the same process | At once |
| Another process, or without that call | 40 seconds: the interval of 30, and up to 10 for the function to answer |
| The function also fails from then on | 100 seconds: three intervals and the 10 seconds |
| The checks are off | 10 minutes, the age at which the BFF closes every stream |

What was already on its way to a browser can still arrive after that. The connection of one that takes nothing is cut 15 seconds later.

### BFF: requests

The app chooses the prefix of the paths. All bodies are JSON. A request is checked in this order: its path, its method, for a POST the site it comes from, the login, and then its type and body or its parameters.

| Request | Body | Answer | Verb |
|---|---|---|---|
| `GET /events` | | Server-sent events, see below | `read` |
| `GET /threads/{thread}/events?after=0&limit=100` | | `{"events":[…],"last_seq":12}`, a page of the log | `read` |
| `POST /threads/{thread}/submit` | `{"text":"…","key":"…","mode":"queue"}` | `{"turn":"…","created":true,"steered":false}` | `write` |
| `POST /threads/{thread}/answer` | `{"turn":"…","key":"…","answer":…}` | `{"accepted":true}`, or `{"accepted":false,"refusal":"expired"}` | `decide` |
| `POST /threads/{thread}/cancel` | `{}`, or `{"tree":true}` for all threads below it too | `{}` | `write` |
| `POST /turns/{turn}/cancel` | `{}` | `{}` | `write` |

- `after`, `limit`, `key` and `mode` are optional. `after` is a whole number from 0 to 9007199254740991, the largest one that JavaScript has exactly, and `limit` one from 0 to 2147483647. An empty one is 0, and 0 as a limit is botcore's default. Anything else is `invalid`. botcore gives at most its own largest page, whatever the limit. `mode` is `queue` or `steer`. The input is always one message with the role `user`: a browser doesn't choose the role. `text` must not be empty. A browser should always send a `key` with a submit: after a 503 it can't tell whether the input was stored, and only the same key makes a repeat safe.
- The events of a page are written as the data of server-sent events is. There is more to read while the last event's `seq` is below `last_seq`.
- Fields that the BFF doesn't know are ignored. A value of the wrong type is `invalid`, and so is null in place of a string: a key that got lost on the way would leave the submit without protection against repeats. Only `answer` can be null.
- Text is refused as `invalid`, and never repaired, if it isn't Unicode: bytes that are not UTF-8, or an escape such as `\ud83d` that is only half of a surrogate pair, anywhere in the body.
- A query with a wrong percent-escape, with a percent-escape that isn't UTF-8 or with a `;` that isn't escaped is `invalid`, also in a parameter that the BFF doesn't know. Leaving a parameter out could make a stream cover more.
- A wrong percent-escape in the path, such as `%zz`, is a 400 before everything else. Only the status is promised there, because some HTTP servers answer it by themselves, without JSON.
- A path is taken as it is. Without the prefix it isn't in the table, and neither is one with a segment `.` or `..`, also written as `%2e`: nobody resolves those. Both are a 404. Escapes are decoded once: `%252e%252e` is an id like any other, and a backslash is part of one and no slash. An empty segment is no id, so that path isn't in the table.
- What follows a `#` isn't part of a request, and is ignored. A byte that isn't ASCII has to be escaped, and is a 400 otherwise, like a wrong percent-escape.
- What stands before the BFF can answer first. In Go, an `http.ServeMux` answers a path with `.`, `..` or an empty segment with a redirect to the path without them, but not one with `%2e`.
- In TypeScript, a server other than Node's has to refuse `.` and `..` before it makes a `Request` for `Bff.handle`: a `Request` has them resolved, and nobody can tell afterwards. The same goes for `%2e` and for a backslash, which becomes a slash. So `/threads/%2e%2e/events` is a stream of `/events` there, within the login's grant as always. `nodeHandler` takes care of it.
- A POST needs the header `Content-Type: application/json`. Another site can't send that without permission from the app's origin, which the BFF never gives, so a user's cookie is of no use to it. A body has at most 1 MiB.
- **Posts of other sites** are refused with 403 as a second defence, which needs no configuration. Only a browser's own headers count:
  1. An `Origin` in the BFF's list of allowed origins is fine: `AllowedOrigins` in Go, `allowedOrigins` in TypeScript. The list is empty by default, and an entry is a scheme and a host, such as `https://app.example.com`.
  2. Else, if there is a `Sec-Fetch-Site`, it has to be `same-origin` or `none`. A subdomain of the same site is refused too.
  3. Else, if there is an `Origin`, its host and port have to be those of the header `Host`. Browsers leave out `Sec-Fetch-Site` on a page without TLS. If a proxy changes `Host` there, the app lists its origin.
  4. A request with neither header doesn't come from a page of another site, because a browser sends `Origin` with every such POST.
- The headers `traceparent` and `tracestate` are ignored. With `TrustTraceparent` (`trustTraceparent`) the calls to botcore go on in the trace that `traceparent` names, unless the app has begun a span itself. [`security.md`](security.md) says why that isn't the default.
- The BFF sends no CORS headers, also to an origin in the list. The app does that in front of it.
- Every answer, streams included, has the header `X-Content-Type-Options: nosniff`.
- Creating and deleting threads is up to the app's own backend, with the client part.
- An error is `{"error":{"code":"not_found","message":"…"}}` with the code of botcore's error, and one of these statuses:

| Status | Code | When |
|---|---|---|
| 400 | `invalid` | |
| 401 | `denied` | The app's function gave no grant |
| 403 | `denied` | botcore refused the grant, it lacks the verb, the app's function said so, or a page of another site sent the POST |
| 404 | `not_found` | Also a path that isn't in the table, and 405 for a wrong method |
| 409 | `has_children`, `limit_exceeded` and other codes | |
| 413, 415 | `invalid` | The body is too large, or isn't declared as JSON |
| 429 | `busy` | The thread or the tenant has too much waiting, or the login has too many open streams |
| 500 | `internal` | The same if the app's function fails with an error that isn't botcore's. |
| 503 | `unavailable` | botcore is `unavailable`, or the BFF can't reach it. For a browser that is the same. |

The message of an error that came from botcore is the BFF's own, one for each code and the same in every language. What botcore said can name the grant of the service token, so it only goes to the BFF's log, as do the details of everything that fails. A browser goes by the code. The BFF's own refusals say what is wrong with the request.

| Code | Message |
|---|---|
| `invalid` | botcore can't take this request |
| `denied` | this login may not do that |
| `not_found` | there is no such thing, or this login may not see it |
| `busy` | too much is waiting; try again later |
| `limit_exceeded` | a limit is reached |
| `has_children` | the thread has children |
| `internal` | internal error |
| `unavailable` | the service is not available right now; try again later |
| Any other | this can't be done now |

An answer with the status 429 or 503 has the header `Retry-After: 1`, in seconds. Many readers should wait longer, each a random time, as [below](#bff-server-sent-events).

### BFF: server-sent events

`GET /events` takes these parameters in the query:

| Parameter | Meaning |
|---|---|
| `thread` | The id of a thread |
| `tree` | The id of the root of a tree |
| `under` | The tiers of a scope, joined by slashes, each percent-encoded as in `Botcore-Grant`. The value is then encoded for the query like any other. |
| `cursor` | Where to go on |
| `start` | `now`, the default, or `beginning`. It counts only without a cursor. |

- `thread`, `tree` and `under` can come several times and together, and the stream covers all of them. Without any, it covers the scope of the grant. One outside of the grant is refused as botcore does it.
- The header `Last-Event-ID`, if it is there and not empty, wins over `cursor`: a browser's `EventSource` repeats its first URL when it reconnects.
- The BFF answers when botcore has sent its first message or an error. An error that comes instead has a status and a body as above. Otherwise the status is 200, with the headers `Content-Type: text/event-stream`, `Cache-Control: no-store`, `X-Accel-Buffering: no` and `X-Content-Type-Options: nosniff`.

Each message of botcore's `Subscribe` becomes one server-sent event, in the same order. An event is these lines in this order, each ended by one line feed, and then an empty line:

```
id: 1798093606.1152767
event: event
data: {"thread":"…","seq":3,"turn":"…","step_key":"greet","type":"message","id":"m1","data":{"text":"hi"},"time":"2026-12-24T06:53:31.042Z"}

```

| `event:` | `id:` | `data:` |
|---|---|---|
| `event` | yes | A stored event of any type, also one that the BFF doesn't know |
| `void` | yes | A stored event of the type `step.retried`, in the same form. The text of its step from attempts lower than `data.attempt` is void. |
| `text` | no line | Early text: `{"thread":"…","turn":"…","step_key":"…","attempt":1,"offset":0,"text":"…"}` |
| `checkpoint` | yes | `{"live":true}`. Nothing new, only a new place. `live` says that all that was stored so far has been sent. |
| `reload` | yes | `{}`. The cursor was from an older generation of the store. The browser drops what it has and reads its threads again. The BFF also sends it when the login of a stream without a selector has another scope, and then closes the connection. |
| `end` | no line | `{"code":"not_found","message":"…","status":404}`. The stream has ended with an error, for example because its thread was deleted, or because there is no login any more, which has the status 401. The code, the message and the status are those of a request's error. After 429 and 503, `"retry_after":1` follows, in seconds, as the header of an answer has it. The BFF closes the connection, and the browser goes by the status as if it were that of an answer. |

- **The id** is botcore's cursor after the message, unchanged. It is all that a browser needs to go on: early text has none, because it isn't stored.
- **The fields** come in the order shown. In a stored event, `turn`, `step_key` and `id` are left out if they are empty, and `data` if the event has none. `id` in the JSON is the runtime's own id and not the cursor. All other fields are always there. `offset` counts bytes of UTF-8.
- **`time`** is in UTC with exactly three digits for the milliseconds. Smaller parts are cut off, not rounded.
- **The JSON** is one line without white space between tokens. In strings, `"` and `\` are escaped with a backslash, U+0008, U+0009, U+000A, U+000C and U+000D as `\b`, `\t`, `\n`, `\f` and `\r`, the other characters below U+0020 as `\u00xx`, and `<`, `>`, `&`, U+2028 and U+2029 as `\u003c`, `\u003e`, `\u0026`, `\u2028` and `\u2029`, with lower-case digits. Everything else is written as it is.
- **`data` of a stored event** is the text that botcore sent, with only two changes: white space between tokens is taken out, and those last five characters are escaped if they aren't yet. Numbers, the order of fields and other escapes stay as they are. That is what Go's `json.Marshal` makes of a `json.RawMessage`.
- **Heartbeat.** After 15 seconds in which the BFF has sent nothing, it sends the comment `: ping` and an empty line, so that no proxy closes the connection. A reader that hears nothing for 45 seconds takes the connection for dead.
- **Ending without `end`.** The connection can close at any time, and the browser comes back with its last id. The BFF does that when [the login](#bff-the-login-of-an-open-stream) has changed, can't be checked or was closed by the app. It also closes each stream after 10 minutes, or another time that the app sets. The connection of a browser that takes nothing is cut 15 seconds after the end of its stream.
- **Coming back.** After a broken connection, and after a status of 408, 429 or 5xx in an answer or in an `end`, the reader waits and tries again. The wait is random, from 0 up to a limit of 1 second that doubles with each failed attempt up to 5, so that the readers of an instance that stops don't all come back at once. If there is a `Retry-After` in seconds, or a `retry_after`, it waits that long first, up to a minute. Any other status ends it, because no retry heals a 401, 403 or 404. A `Feed` of `/browser` tells the page how it goes, with `onState` and `state`: `connecting`, `open`, `reconnecting` with the number of the attempt and the last error, and `closed`.
- **Later versions** can add names, fields and types. A reader passes over an `event:` that it doesn't know and keeps its id.
- Refs are never in the stream: no event that botcore writes has any.

What a reader does with them, which `/browser` does for the app:
1. It drops a stored event whose `seq` isn't higher than the last one it had from the same thread.
2. It puts `step.text` events, early text and voids together by attempt and offset, by the rules of `Subscribe`.
3. A page that loads anew has no text any more. It reads the log of its thread, with `start=beginning` or as pages, and goes on from its cursor. What it gets twice, rule 1 drops.
4. After `reload` it forgets the numbers and texts, and does the same as a page that loads anew.
