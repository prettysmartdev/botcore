# Security

## API Security

Transport:
- TLS for every connection to botcore, ended at botcore (`BOTCORE_TLS_CERT` and `BOTCORE_TLS_KEY`) or at a proxy in front of it. Without the two, botcore serves plain HTTP, by default on 127.0.0.1 only. Embedded mode is in memory and opens no port.
- An embedded botcore trusts the calls that the SDK makes through its `Handler` field, because they come from the program that holds the database. The SDK gets a second handler for them, by calling the method `InMemory` of the one that the program passes. Only code in the process can call a method, so nothing about a connection, an address or a header makes a call trusted. A program that puts the handler on a port gets the rules of `botcore serve`: every call from there needs a token, from the database or `BOTCORE_TOKEN`. Such a program must not serve what `InMemory` returns, or pass requests from outside to it.
- Runners dial out, so they need no inbound port.

Authentication:
- Every call over a network carries a token: `Authorization: Bearer <token>`. The database holds tokens of three kinds, and only the SHA-256 of each:
  - A service token has a grant, the most that its calls may do.
  - A runner token names the runtimes and tenants it may serve, because a runner sees whole conversations. It gets the turns, wakes, cancels and deletion notices of those threads and of no other, also when another runner died. Besides running them, its runners may only read events, and only of a thread that they hold, its parent and its direct children. The call carries the lease, and the statement that reads checks its id, epoch and owner. Without a lease it is `denied`. Any other thread is `not found`, also one that the token would let them run. Like a write, a read goes on after the lease has run out until somebody else has the thread.
  - A runner's turn may start children only on the runtimes that its token names, and on those that it lists with `--spawn`. The token doesn't run those. The check comes when the runtime of a bot is known, in the transaction that would store the child. A refusal is `denied`, stores nothing and leaves the turn and the lease as they were. Its text can end up in the thread's log, so it names the runtime or the bot that the turn asked for, and neither the bot's runtime nor what to do about it. Those are in a line of botcore's own log. A spawn that is stored is replayed without the check. A child's tenant is its parent's. Runners with an admin token and those of an embedded botcore may spawn on any runtime.
  - An admin token may do everything, in every tenant, including reading refs and putting bots.
- One token can have a limited number of streams open at an instance (`BOTCORE_MAX_STREAMS`), so a caller that opens them without end shuts out only itself.
- The token is checked by the headers alone, before the body of the request is read. What a refused caller still sends is thrown away, up to a bound. The size of everything that a caller sends is limited: [`operations.md`](../devops/operations.md) has the table.
- A token is `bct_<id>_<secret>`. The id finds the row and is no secret: it is what `botcore token list` shows and `revoke` takes. The secret has 130 random bits, so a plain hash is enough. The hashes are compared in constant time.
- `BOTCORE_TOKEN` in the server's environment is one more admin token, for local use and the first start. It is in no list, and goes away only with the variable. It must have at least 16 bytes, or botcore doesn't start, and a warning at every start says that it is in use. With none set and none in the database, every call over a network is refused.
- `botcore dev` has a token that is the same everywhere and in this repository: `botcore-dev-token-not-a-secret`. It is an admin token there, and no other botcore starts with it. So what protects a `botcore dev` is that nobody else can reach it:
  - It listens on `127.0.0.1`, and refuses an address that isn't a loopback one unless `--unsafe-listen` is given.
  - A call with this token that has an `Origin` header is refused. A browser sends that header, and a page of any site could otherwise have it call the developer's machine.
  - Every program and every user of the same machine can still use it. It isn't for a machine that is shared with people who may not see the data, and not for production.
  - All projects share the token, so a runner or a client that is left over from one project gets into the botcore of another one, if that has come to its port. Each project has a usual port from the path of its directory, and keeps the last one, which makes that rare. It can still happen: two paths can lead to the same port, a port can be taken when a project starts, and `--port` can name any. Stop the runners of a project along with its botcore.
- An instance reads a token again after 5 seconds, and with one query those of all streams that are open. So a revoked token is refused everywhere within that time, and the streams that it opened, of runners and of subscribers, end with `denied`. The threads that the runner held go to others once their leases have run out. While the database is away, nobody hears of a revocation: a stream goes on for as long as that lasts, because every outage would cut off all runners otherwise, and other calls fail as unavailable. The log has a line when the tokens of open streams can't be checked any more, and one when they can. To cut off a revoked token during an outage, restart the instances: nobody with a stored token gets in then.
- An instance remembers for one second that no token has an id, so a caller that repeats one costs few reads. A token that is created right after such a call works at every instance one second later at the latest.
- A right token always gets in, whatever other callers send. Everyone behind a proxy has one address, and a runner that was refused because of a neighbour there would lose its leases. So nothing is decided by the address before the token has been looked at, and `BOTCORE_TOKEN` is always compared, in constant time.
- Only refusals are slowed down, by address and at each instance: after 30 at once and 5 more every second, the answer to a wrong token comes one second late. That slows down a caller that waits for its answers, such as a runner with a wrong token in a loop. It doesn't stop one that opens many connections; a proxy can limit those. An IPv6 address counts with its whole /64 network. At most 1024 addresses are told apart, and the others share one count. botcore doesn't believe headers such as `X-Forwarded-For`.
- What protects against guessing is the length of the tokens and not this. The secret of a stored one has 130 random bits. `BOTCORE_TOKEN` is as good as what the operator chose, so it should be long and random.
- An instance reads at most 8 ids that it hasn't seen yet from the database at once, so a flood of made-up ones leaves connections for the work. A right token that is new to the instance waits in the same line, for a moment as long as the database answers. Tokens that the instance knows, and `BOTCORE_TOKEN`, don't wait there.
- A runner chooses its own id. botcore keeps the token's id with it as the owner of a lease, so a lease is of no use with another token, and a runner can't push out one of another token by taking its id.
- Browsers never talk to botcore. They talk to the app's BFF, which uses the app's own login.
- Only the SDK's `/browser` package may be bundled for a browser. The other packages hold a service token, so their browser build throws on import.

RBAC:
- The app builds a grant from its own login: a scope to stay within, and the verbs `read`, `write` and `decide`. botcore checks each client call against it, with the thread's own scope.
- The app sends the grant with the call, as [`apis.md`](apis.md) says. It must lie within the token's grant: one that is wider is refused, not trimmed. Without one, the token's grant applies. A grant can be narrowed, never widened.
- No verb includes another. Creating, submitting, cancelling and deleting need `write`, reading needs `read`, and answering a question needs `decide`.
- A call without the verb is `denied`, before anything is looked up. A thread outside of the scope is `not found`, with the same words as one that isn't there, so nobody can find out which ids other tenants have. Creating a thread outside of the scope is `denied`, because the caller named the scope itself.
- Scopes are compared tier by tier: `acme/eng` doesn't contain `acme/engineering`, and `%` or `_` in a tier means itself.
- In-memory calls to an embedded botcore, bridges and `server/submit` need no token and have no limits, unless they are given a grant. Then the same check applies.
- Bots belong to no tenant. Only an administrator puts them. Anyone with `read` gets them, without the refs.
- The list of the connected runners also belongs to no tenant, because it names those of all. So only an administrator gets it, without a grant. It has the ids of their tokens, which are no secret.
- A list of threads takes `read` and has only threads of the grant's scope. A scope that is wider or another is `denied`, as for a subscription. Refs, labels and input are never in it. What a page token holds comes from threads that the caller may see, and a token that somebody made up gives no thread outside of the scope, because every page is checked against the grant again.
- A list of a thread's turns takes `read` too, and a thread outside of the scope is `not found`. It has the keys of steps, which the runtime chooses, also of steps that stored no event. Input, results, errors, answers and jobs are never in it. Its page tokens work for the one thread, and the scope is checked again for each page.
- `decide` is separate from `write`, so approvals can go to different people than input.
- Asking for a scope doesn't entitle anyone to it. A subscription is checked before it starts, and covers only what the grant does:
  - `Under` outside of the grant's scope is `denied`, and so is one that is wider, because a trimmed stream would look like nothing happened. One below it is fine.
  - `Thread` and `Tree` outside of it are `not found`, like any other thread. A tree never leaves its root's scope, so the root decides.
  - Every part of an `AnyOf` is checked, and one that isn't allowed refuses the whole selector.
  - Runner tokens can't subscribe.
  - A cursor names no thread outside of the grant, and is checked for nothing: it is a place in the log and gives no access.
  - A cursor is opaque, but not secret. On Postgres it contains a transaction id, so whoever compares two can tell how many transactions the whole Postgres cluster has begun in between.
- A BFF's stream ends with the user's login. The BFF asks the app for the login of each open stream again every 30 seconds, and ends the stream if there is none or it has another grant. With the defaults, someone who has logged out reads on for at most 40 seconds, or for 100 if the app's login function also fails from then on. An app that closes the login's streams itself on logout ends them at once in that process. [`apis.md`](apis.md) has the rules.
- The check uses the cookies that the stream was opened with. So a logout has to end the session in the app's store: one that only deletes the browser's cookie is not seen, and a copy of the cookie would go on working too.
- A page of another site can't use a user's cookie to post to the BFF. Two defences work without configuration: the body has to be declared as `application/json`, which another site can't send without permission from the BFF's origin, and a POST whose `Sec-Fetch-Site` or `Origin` names another origin is refused. An app can allow more origins by name. Every answer has `X-Content-Type-Options: nosniff`, so no browser takes one for a script or a page. [`apis.md`](apis.md) has the rules.
- One login can have at most 100 open streams in a BFF's process, unless the app sets another number, so no user can take every connection. That needs the key that says whose login it is; without one the BFF limits nothing.
- A browser gets a code and a fixed message for each error of botcore, never botcore's own message, which can name the grant of the service token. The BFF logs the original.
- Labels never grant access. Nothing reads them yet, and the selector that filters by them (planned) will need a grant for the threads like any other.
- A thread's scope is fixed when it is created, and a child's scope never leaves its parent's.
- The bus is not trusted. On Postgres, any role that is allowed into the database can send and hear notifications, whatever tables it may read. So they only say that something of a kind happened, with an id of the sending instance: no thread, turn, runner, tenant or text. botcore looks in the database and acts on that alone.
- What such a role can still do costs time and no data:
  - It sees when something of a kind happens, and roughly how many instances there are.
  - It can make every instance look at the database more often, up to 40 times a second for each of the five kinds.
  - It can disturb the bus, for example by filling Postgres's notification queue. The instances then find everything by polling, later than usual.
- In a database that is shared with programs that aren't trusted, give botcore a database of its own: Postgres has no privilege that keeps a role from `NOTIFY`.
- Early text is checked against the lease like a write, so a runner that lost its thread can't show text to readers. [`design.md`](design.md) says what that check can't do.

## Data

- Only botcore holds database credentials. Agent code and its sandbox don't need them.
- botcore's database role needs no privilege beyond its own tables. A function that `botcore migrate` makes, `botcore_history()`, runs as the role that migrated and only reads: the cluster's identifier, its timeline, the time since when it keeps statistics, and the ids of the database and of the `events` table. Any role that is allowed into the database can take the feed's advisory lock too. With that it can hold up what botcore stores and its live events, but not make one be skipped. The same goes for the turn lock of a thread, with which it can hold up all writes to that thread. [`operations.md`](../devops/operations.md) lists these locks.
- Refs go to the runners that can run the thread and to administrators, not to subscribers. They must not contain secrets. botcore puts none into an event, and a runtime must not either.
- The epoch check protects the database, not a sandbox. A runtime that controls a sandbox passes it the epoch, so the sandbox can refuse a stale runner.
