# APIs

Convention: rpc
Protocol: Connect with Protobuf, over HTTP/1.1 or HTTP/2

## Design:

Versioning:
- The server accepts the current and the previous protocol version. Upgrade botcore first, then the runners.
- `buf breaking` in CI fails a schema change that an older SDK couldn't read.
- Readers get unknown event types passed through, never dropped.

Objects:
- Threads, turns, steps, events, signals, refs, bots, scopes, grants and cursors, as defined in [`foundation.md`](../foundation.md).
- The Protobuf schema in `proto/` is the only definition. Each SDK maps it to its language's own style.

Authentication:
- Every call carries a service token. Client calls also carry a grant. See [`security.md`](security.md).

Conventions:
- Only plain calls and server streams are used, so everything works over HTTP/1.1.
- Submits and spawns take a key. A repeat with the same key is a no-op that returns the first result.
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
}

// Sent with every runtime write. botcore refuses a stale one.
message Lease {
  string thread_id = 1;
  int64 epoch = 2;
  string runner_id = 3;
}
```

- `Work` announces the runner's runtimes, their versions, capabilities and free slots. Turns, cancels and thread deletions arrive on its stream.
- `BeginStep` records the intent, or returns the stored result of a finished step. `CommitStep` stores the result, events, refs and any outbox jobs together.
- `Ask`, `Spawn`, `Join` and `Steer` in the SDK are journaled steps carried by the same calls.

## Client service

| Operation | Shape | Verb |
|---|---|---|
| Create a thread, with scope, labels and a bot or runtime | unary | `write` |
| Submit input, as queue, steer or interrupt | unary | `write` |
| Cancel a turn, a thread or a tree | unary | `write` |
| Answer a question | unary | `decide` |
| Delete a thread or a tree | unary | `write` |
| Read a page of a thread's events | unary | `read` |
| Subscribe to a selector from a cursor | server stream | `read` |

- A Go app that shares the store's database can also submit inside its own transaction.
- The BFF part exposes input as HTTP requests and events as server-sent events on the app's own origin.
