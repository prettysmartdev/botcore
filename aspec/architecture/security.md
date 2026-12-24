# Security

## API Security

Transport:
- TLS for every connection to botcore, ended at botcore or at a proxy in front of it. Embedded mode is in memory and opens no port.
- An embedded botcore trusts a call that arrives over an in-memory connection (`net.Pipe`), because it comes from the program that holds the database. It asks the connection and not a header or the caller's address. A program that puts the same handler on a port gets the rules of `botcore serve`: every call from there needs a token, and all are refused if none is set. Such a program must not carry requests from outside to the handler over an in-memory connection.
- Runners dial out, so they need no inbound port.

Authentication:
- Runners and services use service tokens. botcore stores only a hash of each.
- A runner token names the runtimes and tenants it may serve, because a runner sees whole conversations.
- Browsers never talk to botcore. They talk to the app's BFF, which uses the app's own login.
- Only the SDK's `/browser` package may be bundled for a browser. The other packages hold a service token, so their browser build throws on import.

RBAC:
- The app builds a grant from its own login: a scope to stay within, and the verbs `read`, `write` and `decide`. botcore checks each call against it.
- A grant can be narrowed, never widened.
- `decide` is separate from `write`, so approvals can go to different people than input.
- Asking for a scope doesn't entitle anyone to it. A selector outside the grant is refused with an error, because a trimmed stream would look like nothing happened.
- Labels filter. They never grant access.
- A thread's scope is fixed when it is created, and a child's scope never leaves its parent's.
- NATS permissions per tenant are a second barrier where more than botcore can reach the bus.

## Data

- Only botcore holds database credentials. Agent code and its sandbox don't need them.
- Refs go to the runners that can run the thread and to administrators, not to subscribers. They must not contain secrets.
- The epoch check protects the database, not a sandbox. A runtime that controls a sandbox passes it the epoch, so the sandbox can refuse a stale runner.
