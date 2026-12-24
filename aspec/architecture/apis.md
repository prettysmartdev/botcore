# APIs

Convention: rpc
Protocol: Connect with Protobuf, over HTTP/1.1 or HTTP/2

## Design:

Versioning:
- The server accepts the current and the previous protocol version. Upgrade botcore first, then the runners.
- The current version is 2, and version 1 is refused: its runners expect the end of a turn to release the thread, which a version 2 server can't offer them.
- `buf breaking` in CI fails a schema change that an older SDK couldn't read.
- Readers get unknown event types passed through, never dropped.

Objects:
- Threads, turns, steps, events, signals, refs, bots, scopes, grants and cursors, as defined in [`foundation.md`](../foundation.md).
- The Protobuf schema in `proto/` is the only definition. Each SDK maps it to its language's own style.

Authentication:
- Every call carries a service token. Client calls also carry a grant. See [`security.md`](security.md).

Conventions:
- Only plain calls and server streams are used, so everything works over HTTP/1.1.
- Submits and spawns take a key. A repeat with the same key is a no-op that returns the first result. Keys that start with `child/` or `job/` are botcore's own, and a submit with one is refused: a child's result and a job from an app's queue arrive under them.
- Errors are typed, and each SDK exposes the same set: lease lost, parked, busy, denied, not found, unsupported version, outcome unknown, invalid, limit exceeded, has children, internal. The code travels as an `ErrorDetail` in the details of the Connect error.
- `invalid` is input that a retry can't fix. `limit exceeded` is a tree limit: depth, children per parent or threads per tree. `has children` is the refusal to delete a parent without its tree.
- A selector outside the grant is refused with an error, never quietly trimmed.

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

- `Work` announces the runner's runtimes, their versions, capabilities and free slots. Its stream carries a thread's first turn after a claim, cancels, wakes for threads the runner holds, and thread deletions.
- `BeginStep` records the intent, or returns the stored result of a finished step. `CommitStep` stores the result, events, refs and any outbox jobs together.
- `BeginStep` with `rerun` says that the runner ran the step before under the same lease, and that it failed. It counts as a new attempt. Without it, a repeated call is the same attempt, because an answer may have been lost.
- `StreamText` stores the text of a step from where the last stored piece ended, at least once a second and before the step commits. With `early`, the piece only goes to live readers. The SDK sends that at once and then every 100 ms, and doesn't repeat it.
- `Ask`, `Spawn`, `Join` and `Steer` in the SDK are journaled steps carried by the same calls.
- `EndTurn` stores the turn's status, result and any outbox jobs, and returns the thread's next turn. Without one, the runner goes on holding the thread and keeps renewing the lease.
- `NextTurn` is how a runner gets the next turn of a thread it holds. botcore never starts a turn under a held lease by itself: it says that one waits, on the stream or in the next heartbeat answer, and the runner asks. If the answer that carries a turn is lost, the next heartbeat answer names the running turn, and the runner asks again and gets the same turn.
- `Heartbeat` renews all of a runner's leases and says for each whether it was. A lease that is not lost and was not extended, because an app's own transaction has the thread locked, ends when it would have. The runner asks again soon and doesn't count on it meanwhile.
- `SaveRefs` stores refs outside a step, after a pause. With `release` it gives the thread up in the same transaction. That is the only way a runner lets go of a thread it holds.
- A deletion notice names a deleted thread and its last refs. It goes to one runner that offers the runtime and comes again until a runner answers `DeletionDone`, so a runtime can see one twice.

## Client service

| Operation | Shape | Verb |
|---|---|---|
| Create a thread, with scope, labels and a bot or runtime | unary | `write` |
| Put a bot: a new version, or nothing if the newest is the same | unary | `write` |
| Get a bot, at one version or the newest | unary | `read` |
| Submit input, as queue, steer or interrupt | unary | `write` |
| Cancel a turn, a thread or a tree | unary | `write` |
| Answer a question | unary | `decide` |
| Delete a thread or a tree | unary | `write` |
| Read a page of a thread's events | unary | `read` |
| Subscribe to a selector from a cursor | server stream | `read` |

- Steer input goes to the running turn if its runtime can steer, and the answer says so. Otherwise it is queued as a turn. Interrupt is not built yet.
- Bots have no scope yet: every caller with a service token can put and get them. They need a scope or an admin verb once grants exist.
- A Go app that shares the store's database can also submit inside its own transaction.

### Subscribe

`SubscribeRequest` has a selector and a `cursor`, or `start`: now, which is the default, or the beginning. Each `SubscribeResponse` has a cursor and one of these:

| Message | Cursor | Meaning |
|---|---|---|
| `event` | yes | A stored event. A reader passes types that it doesn't know through. |
| `early_text` | no | `thread_id`, `turn_id`, `step_key`, `attempt`, `offset` and `text`. The same text follows in a `step.text` event. |
| `checkpoint` | yes | Nothing new. It is the first message, comes when the reader has caught up (`live`), and every 10 seconds of quiet. |
| `reload` | yes | The reader's cursor is from an older generation. It drops what it has and reads its threads again with "read a page". |

- **Cursor.** An opaque string of digits, letters, `.` and `-`, such as `1798093606.1152767`. It is the reader's place in the log and works with any selector. The number up to the first `.` is the store generation, and nothing else in it is for readers.
- **Resuming.** Saving the cursor of the last message that has one, and sending it with the next `Subscribe`, is enough. The reader may do that at another instance.
- **Reload.** It comes instead of the first checkpoint, or later if the generation is raised meanwhile. The stream then goes on with what is stored from now on, so what a page shows and what the stream sends can overlap, and the event's number tells. A cursor that isn't one at all is an `invalid` error.
- **Merging text.** The data of `step.text` is `{"attempt":1,"offset":0,"text":"…"}`, and of `step.retried` `{"attempt":2}`. For each step, a reader keeps the attempt and the text:
  1. A lower attempt than its own is ignored. A higher one empties the text first.
  2. Bytes that it has already are skipped, and the rest is added.
  3. An early piece that starts after the end of the text is ignored. A stored one replaces the text: the reader joined in the middle and hasn't read what is before.
- **Ending.** "Not found" if a thread that the selector names is or gets deleted, and "unavailable" if the instance stops. After any broken connection the reader waits a random moment and subscribes again. The SDK does all of this.
- Subscribers never get refs. No event that botcore writes has any.

### BFF

- The BFF part exposes input as HTTP requests and events as server-sent events on the app's own origin.
