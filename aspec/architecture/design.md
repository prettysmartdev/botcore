# Project Architecture

Pattern: stateless service in front of one database, with agent execution in external runners

## Design Principles

Where two of these pull apart, the priorities in `foundation.md` decide, in their strict order.

### Principle 1: The database is the source of truth
Description:
- Threads, turns, steps, signals, events, refs and bots live in the database. The bus, warm instances and connected readers can all be thrown away and rebuilt.
Reasoning:
- One thing to back up and reason about.
- The same code reads a live thread and a year-old one, so recovery is the normal read path and is exercised all day.

### Principle 2: One owner per thread, checked in every write
Description:
- A runner holds a lease on a thread, not on a turn. Each claim raises the thread's epoch, and every write checks epoch and owner in its own transaction.
Reasoning:
- A lease timer alone can't stop a stalled runner from writing after a takeover. The epoch check can.

### Principle 3: Adaptable at three corners
Description:
- Storage, agent runtime and I/O are interfaces. The core around them is fixed.
Reasoning:
- Users keep their database, their agents and their existing apps.

### Principle 4: Refs are opaque
Description:
- botcore stores refs and hands them back. It never reads a value, checks that its target exists or cleans it up.
Reasoning:
- An S3 key, a disk snapshot and a sandbox name all fit without a change to botcore.

### Principle 5: State the guarantee, don't fake it
Description:
- Runtimes declare what they can do, steps declare their effect, and an unknown outcome is reported as unknown.
Reasoning:
- If a process died after a payment call and before the commit, only the payment system knows what happened.

## High-level Architecture:
```mermaid
graph TD
    subgraph IO["I/O corner"]
        Apps[Apps and services] --> Client[SDK client]
        Browser --> BFF[Your BFF with the SDK's bff part]
        BFF --> Client
        Jobs["Apps on pg-boss, DBOS or River (planned)"] <--> Bridges
        Bus[Message bus]
    end
    subgraph RT["Agent runtime corner"]
        Runners["Your runners: custom, ACP, Open Responses, AX (planned)"] --> Tools[Tools, sandboxes, files]
    end
    Client <-->|turns, events| Core["botcore instances, stateless"]
    Bridges <--> Core
    Runners <-->|dial in, work under a lease| Core
    Core <-->|wake-ups, live text| Bus
    Core <-->|every read and write| Store
    subgraph ST["Storage corner"]
        Queue[Turn queue] --- Store[("Postgres or SQLite")]
    end
```

## Words with one meaning

These could mean several things, and in the code each means one. `foundation.md` has the terms that users see.

| Word | Means | What isn't called that |
|---|---|---|
| Feed | The stream of events across threads | The lock that a transaction takes before it stores events: the append lock |
| Inbox | The table of submits, and what moves them to the queue | What an ACP agent sent during a prompt: its arrivals |
| Slot | A place for a thread at a runner | Any other limit on what runs at once: places |
| Hold | A runner holds a thread while it has the lease | To keep the lease with no turn running: keep idle. The time that a question may wait at a runner: the ask limit, except in the setting `BOTCORE_ASK_HOLD_LIMIT` |
| Joined | The step `Join` has the results of a thread's children | A submit in the app's own transaction: in-app-tx |
| Scope | The ordered path of tenancy tiers | What ends work with its parent in the TypeScript SDK: a lifetime |

The error that Postgres raises for events that are stored without the append lock still calls it the feed's lock.

## Major Components

### Component 1:
Name: Store
Purpose: hold all state and enforce ownership
Description and Scope:
- One interface with Postgres and SQLite implementations, checked by one test suite.

| Table | Holds |
|---|---|
| `threads` | Scope, labels, parent, root, bot version, last event number, epoch, owner, lease, whether the owner holds it idle |
| `turns` | The queue: tenant, the root and the parent of the thread, input, status, attempts, key against double submits, and the context of its trace |
| `inbox` | Every submit, until it is a turn, with the id that the turn will have, whether it may steer, where it comes from, a call of the API or an app's own transaction, and the context of its trace |
| `steps` | Each turn's journal: key, effect, result |
| `signals` | Cancel, steer, answers, a child finishing. Steer has the context of its trace too, because it becomes a turn if no step takes it |
| `deletions` | Deleted threads whose runtime has not confirmed its clean-up |
| `events` | The log, numbered per thread, and with a position in feed order. On SQLite that is a row id in commit order, which is never used again. |
| `feed` | One row: the store generation, what the history of the database was when it began, and the number of deletes |
| `refs`, `bots` | Opaque refs and shared definitions |
| `outbox` | Jobs for the app's queues, stored with the commit that causes them and sent after it. They outlive their thread. |
| `tokens` | Service, runner and admin tokens: a hash, what each allows, when it was revoked |
| `runners` | The runners that are connected to any instance, only for the list of them |
| `installation` | One row with a check value of the installation key. The key itself is never in the database, see "Installation key" |
| `instances` | The instances that run on a Postgres database: an id, where the others reach its bus, and the last sign of life. For the bus between them, see "Message bus" |
| `known_names` | The name of every tenant and of every runtime that has or had a thread, and of runtimes that only a token or a runner has named, each with its random identifier in the metrics |
| `known_runtimes` | The runtimes that a thread of each tenant has or had. A grant may list these |

- **Fencing.** A write updates `threads` where id, epoch and owner match, and gets its event numbers from the same statement. No row back means the lease is gone, and the whole transaction rolls back.
- **One writer per log.** Only the lease holder appends to a thread's events. A submit, cancel or answer writes to `turns` or `signals`, never to `events`.
  - A cancelled turn that waits in the queue ends soon after the cancel, also behind a turn that runs. botcore then writes its `turn.ended` under the lease of the thread's runner.
- **Feed order.** Feeds across threads are ordered by transaction id on Postgres and stop at the oldest open transaction that may store events. A plain sequence number would skip rows that commit late. SQLite uses the row id.
  - A transaction can get its id before it gets the thread's lock. So an event takes the id of its transaction or the position of the event before it in its thread, whichever is higher. Without that, a feed would show a thread's events out of order.
  - Only a fenced write stores events. Its transaction takes a shared advisory lock before it gets an id. A reader takes the next free id from a snapshot, then looks up who has the lock and their ids, and then reads the events below all of these in a new snapshot. The order matters: whoever had an id below the first one also had the lock by then, so it is either found or has ended. Such writes don't wait for each other. On 4 cores the lock is no bottleneck: with 1 to 64 writers at once, under 1% of the sessions' time goes to it, and transactions with nothing but the lock run about eight times as often as writes do. `TestMeasureWriters` measures it. On many more cores it isn't known, and the test can be run there. So the lock stays one: to divide it into several would need a number of them that never changes, because a reader that doesn't know one of them would skip events.
  - So transactions of other programs and other databases hold no feed up, and neither do botcore's own that store no events, such as submits. `pg_locks` shows the lock and the ids to every role, so no privilege is needed.
  - The database refuses events from a transaction that doesn't have the lock or took it after its id. That catches a mistake in the code, and an instance of an older version that runs on after `botcore migrate`.
  - Locking a thread gives a transaction its id. So a write takes all its threads at once or none. If it can't have them, it ends its transaction, waits with nothing held, not even a connection, and tries again. So no feed waits for it.
  - Where others want these threads all the time, somebody has them again by the next try. So after a while the write waits for the threads in Postgres, one write per instance at a time. A runner's write does that after a tenth of a lease, and any other after a second. One that may store events holds the feeds up meanwhile. Correctness and durability rank above scalability here: live events that come late do less harm than the result of a turn that isn't stored before the lease is over.
  - It is then the next to get each thread, after those that have it and other such writes that were there before. A wait for the row alone doesn't give that: whoever comes right after a commit gets the row before Postgres has woken the one that waits, and that was seen several times in a row. So each thread has a turn lock, an advisory one. A write shares that of its own thread, and that of the parent if it needs the parent too. The one that waits takes the turn locks of all its threads alone. Once somebody waits for one, no write that shares it gets the thread before.
  - These can still come first: a write that wants the thread only because a turn above it ends, or a tree is cancelled or deleted; a claim and a heartbeat, which last for one statement; an instance of an older version; and another program that locks the row. None of botcore's own does so again and again.
  - One write takes 500 turn locks at most, because Postgres has room for a limited number. Only the delete or the cancel of a tree can have more threads. Then it takes those of the threads at the top, which others want the most, and waits for the rest by their rows alone.
  - A runner's write waits in Postgres until a third of its lease is over since it came. With a lease of 30 seconds, that is 7 seconds after 3 seconds of tries. Any other waits for a second at a time, with 2 seconds between the starts, for as long as it has. Meanwhile nobody else gets the threads that it has already, or the one that it waits for. If several instances have such a write for a thread, these go one after the other, before all that only try. Submits only try.
  - So a write gets its turn if what is before it ends in time. It doesn't if a transaction has the thread for longer than the write can wait.
- **Values.** Both databases refuse the same text and JSON, zero bytes and numbers beyond what Postgres can hold included. Postgres stores a number with all its digits, so the numbers of one value may take up four times its length and 128 KiB once their exponents are written out. Numbers beyond that go in as text. JSON means the same when it is read back, but its text can differ, so nothing may compare or hash stored JSON as bytes.
- **Lock order.** A transaction locks all the threads that it writes to before it writes, all of them or none. A write that ends a turn also needs the thread's parent and the children that have unfinished turns. The one that waits in Postgres locks the deepest thread first, and threads of one depth in the order of their ids. If one more thread turns out to be needed after that, it lets go of all and starts over. A write whose own thread is gone by then stores nothing, whichever others it has locked: its lease is lost, or the thread is not found. All others hold no lock while they wait. So none of this can deadlock, with one exception: the key of a turn lock is a hash of 32 bits, and two threads with the same one can break the order. Postgres then ends one of the two writes, and that is tried again.
  - Within an instance, writes that want the same thread take turns. Those of the thread's runner go first, because its lease can run out. Any other counts as much as a runner's once it has waited for a second.
  - A write that can't have its threads fails as unavailable and has changed nothing: after `BOTCORE_DB_LOCK_TIMEOUT`, and one of a runner after a third of a lease if that is less. It always ends a quarter of a second before the call's own time is up, or a quarter of what is left if that is less, so that the caller hears it.
  - A runner's write whose thread is deleted while it waits fails at once: its lease is lost.
- **Scope** is one text column, such as `acme/eng/u17/`, with a prefix index.
- **Status of a thread.** It isn't stored. A thread has at most one turn that is running or parked, and its status is that turn's. Without one it is `queued` if a turn waits, else `idle`. The lease doesn't count: a turn whose runner has died is `running` until another runner or the end of its attempts settles it, and the list says that the lease has run out. Both stores have to give the same, which the store suite checks.
- **Lists of threads.** A page goes along one index, checks the other filters on what it finds, and looks at 1000 threads at most. Then it ends, even with nothing found, and says where to go on. So a page costs the same with a thousand threads and with millions.

  | What is set | Index | Order |
  |---|---|---|
  | An id prefix of 4 characters or more, or a shorter one without a scope | The primary key | Id |
  | Else: the status `queued`, `running` or `parked` | Unfinished turns by status, tenant and thread: `turns_status`, on SQLite `turns_tenant` | Tenant, id |
  | Else: a scope, of the filter or the grant | `threads_scope` | Scope, id |
  | Else: a runtime | `threads_runtime` | Id |
  | Else, also for `idle` alone | The primary key | Id |

  - Every thread that a page comes by counts, also one that is outside of the scope: a query that passed over those by itself could read all unfinished turns of a tenant. A thread outside is never read further. It counts once, however many unfinished turns it has. A page can end at one, and its token then names it, which the caller can't read. An empty page that says more follow tells the caller that the tenant has many threads in that status, and nothing about which.
  - The threads that a page looks at are read 250 at a time, whatever its `limit` is.
  - What is rare in what the index gives takes many pages: a runtime that few threads of a large scope have, or a narrow scope in a tenant with many unfinished turns.
- **Page tokens.** A token is the place where a list goes on, with a hash of the filters, the grant's scope or the thread, sealed by XAES-256-GCM with a random nonce. So a caller can't read it, change it or make one up. The place has to stay secret and be botcore's choice: whether more follows a place tells how many threads come after it, those outside of the scope included, and a caller who could choose places would find their ids that way.
  - The key is made from the installation key, so it is the same at all instances: a token works at each of them and after a restart. With another installation key, the tokens that were given out are `invalid`.
- **Names of tenants and runtimes.** A trigger on `threads` stores the names of the tenant and the runtime of each new thread in `known_names`, if they aren't there. So both are there or neither, whatever becomes of the transaction, and whoever began it. In the same way it stores the runtime with its tenant in `known_runtimes`. It looks in both tables each time. On Postgres that is a function with fixed statements, so that a connection makes their plans once. It makes a thread take about a seventh longer to create ([`operations.md`](../devops/operations.md) has the numbers).
  - On Postgres it comes at the very end of the transaction. If two transactions bring the same new name at once, the second one waits only while the first one commits. It has to wait: if it passed over the name and the first one were rolled back, nobody would store it. All store the tenant first and then the runtime, so they can't end in a deadlock.
  - The database makes the identifier of a name when it stores the name: `t_` or `r_` and 16 hex digits, of which 62 bits are random on Postgres and 64 on SQLite. So it says nothing about the name. It stays the same with another installation key and in a backup. If a backup is restored, a name that was stored after the backup gets a new identifier, and in a new database every name does.
  - A unique index keeps two names from having one identifier. For a million names, the chance that this ever comes up is about 1 in 10 million. Then that transaction fails, and the next try makes another identifier. On Postgres the index doesn't have the name beside the identifier, because an entry of an index can only be so long, and any name that a thread can have must fit.
  - A runtime can have its name stored before its first thread: by `botcore token add` for a runner token, and by an instance that finds it in a token or at a connected runner when it samples the gauges. So a pool without runners has the numbers that it is scaled by. The names in a call that is refused are never stored.
  - An instance reads an identifier when it first needs it, and keeps it for 10 minutes, so a restored database is noticed. It keeps 20,000 names of each kind. All who wait for new names share one read, which waits for a second at most. Nobody asks with a transaction open or a lock held, because the read needs a connection of its own. While the database doesn't answer, an instance goes on with the identifiers that it has read. Names that are new to it count as `other` in the metrics, and their spans have no identifier.
- **Installation key.** Every installation has one key of 32 random bytes. The person who installs botcore makes it, and gives the same one to every instance from outside the database. It is in no table, statement, parameter or log line.
  - As text it is `bck_1_`, 52 characters of base32, `_` and a checksum of 8 characters. The 1 is the version of the form. So a scanner of secrets can find one that leaked, and a key that was cut off or mistyped is refused as such. Nothing else is taken, so a password can't be the key.
  - All other keys are made from it with HKDF-SHA256, in memory, each with a text of its own that says what it is for and has a version: the one of the page tokens, those of the bus for sealing and for labels, its certificate authority, and the check value. None leads to another or back. `data/instkey` is the only place that sees the bytes of the key.
  - The check value is all that the database has. The first instance that starts on a database stores it, and every instance compares its own with it before it serves, joins the bus or takes work. If two start with different keys at once, one stores its value and the other one ends.
  - An instance compares once more after it has written down for the first time that it is alive. `botcore key replace` first stores the new value and then looks for instances that are alive, in one transaction. So an instance that starts at that moment is seen, or sees the new value itself. It compares again whenever it could not write that down for 10 seconds, because nobody could see it then and the key can have been replaced.
  - With another key than the database's, an instance ends with the exit code 7, and an embedded one with `server.ErrWrongKey`.
  - The key can only be changed while no instance runs: instances with different keys don't let each other in, and refuse each other's page tokens.
- **Lists of a thread's turns.** A page goes along the unique index on the thread and the turn's number, from the newest turn down, and reads the steps of each turn by the primary key of `steps`. It has at most 100 turns with 100 steps each and about 1 MiB of step keys, and is one statement, so a turn and its steps are of the same moment. What became of a step is not stored as such: it follows from the step's state and effect and from the status of its turn, by one rule for both stores. Postgres doesn't send the keys that are beyond the 1 MiB, although it reads them, 26 MB at the most. SQLite stops reading at the turn after that.
- **Connected runners.** Each instance writes its own runners to `runners`: when one connects, every 10 seconds, and it deletes the row when one leaves. A row that wasn't written for 30 seconds by the database's clock isn't listed, and is deleted later. This is done beside all other work. No turn, claim or connection waits for it, and a write that fails is logged once and made up for by the next.
  - A row names its connection, so an instance that is slow to notice that a runner left doesn't delete the row of the runner's new connection.
  - The table is no source of truth: it can be emptied at any time and fills again within 10 seconds. Leases alone say who has a thread.

| | Postgres | SQLite |
|---|---|---|
| Claims | `FOR UPDATE SKIP LOCKED`. The look for ready threads before that locks nothing, so it never keeps a lease from being renewed. | One writer at a time, so a plain update |
| Writers | Many. Each locks the threads it touches. | One. It holds the file's write lock from its start, others wait, and reads don't. The lock has no queue, so a process that writes without a break leaves it free for about a fifth of the time, for ten seconds after it saw another one commit or have the lock. Without such a sign it leaves it free for a tenth of a second every half-second of lock holding, in case several programs wait for their first turns without yet making commits that change data. |
| JSON comes back | With its keys sorted, without repeated ones, and with numbers and spaces rewritten | As the text that was stored |
| Clock | The database server's | The host's. A process that sees it set forward goes on comparing leases with the old time for as long as a lease lasts, so owners that are alive keep their threads. |
| Hosts | Many | One, and any number of botcore processes on it |
| Used for | Anything shared | Local work, tests, single-binary apps |

### Component 2:
Name: Turn queue
Purpose: say which thread to look at next
Description and Scope:
- The queue never decides who runs a thread. The store's lease does.

```go
type Queue interface {
  // Wake records that a thread may have work. It comes after the commit.
  Wake(ctx context.Context, w Wake) error
  // Run calls next on at most n goroutines until ctx ends.
  // On an error, it delivers the wake again.
  Run(ctx context.Context, n int, next Next) error
  Info() QueueInfo // its name, for messages
}
```

- The built-in driver claims from the store and takes a few threads per tenant, so a busy tenant can't starve the others.
- A thread that waits here for a pause to be over, after a hand-over that failed or an offer that nobody accepted, is still ready and gets listed. So a look asks for as many more threads as wait like that, in all and of each tenant. They keep no other thread of their tenant back. It asks for twice as many in all at most. If more than that wait, the others of their tenant can wait for up to 10 seconds too.
- Any other driver may lose or repeat a wake. A sweep over ready threads, which every instance runs whatever the driver, finds missed work, and a late wake finds nothing to do. So a lost wake costs up to a second by default (`BOTCORE_SWEEP_INTERVAL`).
- A look for ready threads reads about as many as it lists, however many are ready. The index `threads_runnable` has the threads without an owner by runtime, tenant and time, and a look goes through it from tenant to tenant. On Postgres it draws the tenants from up to twice as many as one look takes, from a random place on. On SQLite the tenants stand in a ring in the order of their names, and each offer, which is a runtime at a version for all tenants or for one, has a place in it. A look begins at the place that hasn't moved for the longest time, and takes along the places that it comes by. An offer gets its place with the first look for it that lists anything while there is work for it, wherever that work lies in the ring. So every tenant gets its turn, also if the runners of one runtime are full while others have room.
  - If a look has room for only a part of a tenant's share, it takes that part, and the next one begins with that tenant and its whole share. So a tenant can get up to twice its share in two looks. That only moves its turn forward, and the others still get theirs.
  - A turn is the tenant's and not a runtime's: its share is the threads that have been ready longest, whatever their runtime. As long as those can't be claimed, its threads of another runtime can wait behind them. On Postgres too.
  - An instance keeps the places in memory only, 4,096 for offers to all tenants and as many for offers to one. If there is work for more offers of a kind, some of them lose their places at random, and begin where the last look ended unless others beside them have a place. The offers of one runner soon share a place, which stays as long as one of them has it. So past that number, a tenant can wait longer if its runners offer only a few things.
  - A look goes from tenant to tenant for a second at most. Then it lists what it has found, and the next one goes on from there. That one follows at once, whatever the sweep interval is, until the looks that ended like that have gone round the ring.
- A tenant whose ready threads all wait for a runtime version that nobody here has costs a look more: its threads are gone through one by one.
- The store provides one running turn per thread, turn order, completion and cancel. No driver has to.

### Component 3:
Name: Turn engine
Purpose: run a turn exactly as far as its runtime allows, through any crash
Description and Scope:
- **Claim:** raises the epoch and offers the turn to a runner. The lease of an offer lasts at most 10 seconds.
- **Accept:** starts the turn, counts the attempt and gives the runner a whole lease. Nothing else starts a turn. Past the attempt limit the turn is marked failed and the thread moves on.
  - A turn that no runner accepted goes back uncounted. The log says nothing of it, and it never fails for that. If the runner's stream ends, its offers go back at once. Otherwise, or if the instance died, they go back when their lease runs out.
  - Such a turn is offered again without a limit, first to runners that haven't let it go. If there are none, botcore waits before each new offer, from a tenth of a second up to 10 seconds, so that a runner at another instance can have the turn. The log has a warning each time a lease ran out like that, and when an offer has come back with a broken stream more than once.
  - A runner that never accepts can't keep a turn from the others for long. A heartbeat doesn't extend the lease of an offer that came with a claim, which lasts 10 seconds at most. An offer in the answer to `EndTurn` or `NextTurn` stands under the lease that the runner has. Heartbeats extend that until the turn has waited for one lease, so it can take two leases until somebody else gets the turn.
  - If botcore itself fails between the claim and the offer, or at sending the offer, it gives the thread back, and the runner keeps its stream. Any other instance can have the thread at once. This one waits before it tries that thread again, from a tenth of a second up to 10 seconds if the failure stays. If it failed at sending, only that runner waits, and the others here can have the thread at once. The pause is short again once the thread was handed over, also by another instance.
  - A runner repeats its accept until botcore gives a definite answer, however long that takes: nothing of the turn runs meanwhile, and botcore may have started it. If it has to stop before that, it gives the turn back as one that never began.
  - A cancel can reach the runner before the answer to its accept does. The runner remembers it, and the runtime never hears of the turn.
  - A runner that dies after its accept was stored, and before it called the runtime, looks like one that began. So without replay that turn fails.
- **Run:** the runner gets the turn, its journal and the refs. Each step commits its result, events and refs in one checked transaction.
- **Stay warm:** the runner keeps the lease between turns, with the instance open. botcore tells it when a turn waits, on its stream or with the next heartbeat, and the runner asks for the turn, is offered it and accepts it. The answer to the end of a turn can offer the next one too. botcore never starts a turn under a held lease by itself. A held thread uses one of the runner's slots, of which `MaxThreads` says how many there are.
- **Slots:** botcore counts them, and a runner takes every offer. It can count itself full for a moment when botcore already knows of a free slot, for example while the answer to a parked turn is on its way.
  - A thread uses a slot while its lease lasts. If the runner has accepted its turn, it goes on using one after that, until the turn ends or somebody else claims the thread. So a runner that couldn't store the end of a turn in an outage isn't given another one on top.
  - A thread whose turn its runner has lost needs no second slot at that runner. So one whose slots are all taken by such turns still gets them again, and the slots become free with that.
- **Give back:** the runner pauses the instance, stores its refs and releases the thread in one transaction. It does so when the thread has been idle for a while, when the runner stops, and when it is full: a runner that holds as many threads as it has slots gives back the one that has been idle the longest. A turn that it hasn't accepted goes back by itself. One that it accepted and never began goes back uncounted if the runner says so, and the log gets `turn.requeued`. If it has steps from an earlier run, it stays the running turn, and the log says nothing. Turns that were stopped and those that never began have one limit together: after 10 such returns since the turn last parked, each further one counts. The runner repeats that for as long as it may, also after internal errors, because otherwise the turn counts. The lease is not renewed any more by then. If botcore can't be reached until it has run out and the thread was claimed, the turn counts all the same.
- **End:** a runner repeats the end of a turn until botcore gives a definite answer, also past the end of its lease, and keeps the thread until then. So an outage of botcore or its database doesn't cost a finished result. It gives up in three cases: botcore refuses the end, botcore answers with nothing but internal errors for a minute, or the runner has to stop and its time for that is over. In the last case it doesn't release the thread.
- **Take over:** when a lease runs out, another runner claims the thread and replays. Finished steps return their stored result. Once it is claimed, a late result of the runner before is lost, because the epoch check refuses it. So botcore claims such a thread only if somebody gains by it, and gives a runner that may be on its way back a moment. That moment is 15 seconds, or one lease if that is shorter. It is longer than an attempt of the SDKs that hangs, the pause after it and the next attempt.
  - **After a start or an outage.** After a start of an instance and after an outage of the database, an instance first waits for that moment. The runners that are alive use it to renew their leases and to store what they have finished. That goes for idle threads too: the runner may be giving one back, with the refs of its pause. So a new turn on such a thread waits as well, if the lease has run out. An error of the database begins the wait again, and so does a time in which the process stood still. A slow database doesn't. The log has a warning once a minute while an instance can't get past the wait. One that never runs for that long takes nothing over. If it is the only one, turns that lost their runner don't go on until it stays up.
  - **Without a runner for it.** A thread whose turn was accepted stays with its runner, however long ago the lease ran out, until another runner with room for it is connected. So the result of a runner that was cut off isn't lost while nobody else could have run the turn. The instances without such a runner leave the thread to the others. What needs no runner is done all the same: a cancelled turn ends at once, and a deletion works as ever. A turn that may not be started once more fails a lease and that moment after its lease ran out.
  - **A runner that has just come** gets lost turns only after that moment, and all others at once. If several runners were cut off together, the first that is back would else shut the others out. A runner whose stream broke for less than that moment hasn't been away.
  - **The runner itself.** If its stream is open and nobody else can have the turn, it is offered its own lost turn again a lease and that moment after its lease ran out. So a runner whose heartbeats and `EndTurn` fail for two leases, while no other runner is there, still stores its result. The price is that a turn that the only runner stopped by itself, because it couldn't renew the lease, waits for that long before it goes on: 45 seconds with the default lease.
  - The order is durability before speed. With a second runner connected, a turn goes on as soon as the lease runs out, and a result that comes after that is lost.
- **Self-stop:** a runner that can't renew in time stops its own work, when two thirds of the lease have gone by since the last call that extended it. The epoch check covers the case where it doesn't.
  - It is for the runtime's code, which may do what botcore can't refuse. So it is on while a turn runs, while the instance waits for the next one, and while it is paused.
  - It is off while the runner only talks to botcore: from the offer until the accept is answered, and from the end of the turn's work until botcore has the end. Then botcore says whether the thread is lost.
  - After the end of a turn it is on again at once, with what is left of the lease. If heartbeats fail from then on, the runner closes the idle instance, without a pause, before anybody else can have the thread. If more than two thirds had gone by before the end was stored, it counts from the next heartbeat that works.
- **No failure without a lease:** a runner stores that a turn failed only if the failure is the turn's own. Otherwise it drops the turn as lost, whatever error the runtime returned, and the turn runs again. That is so in two cases:
  - At least two thirds of the lease went by without a call that extended it, at some time since the turn was accepted. The process may have stood still, and then every call that was on its way, to botcore or to anybody else, fails at once when it goes on, maybe before the self-stop runs. The runner looks at the time of day as well, because the clock that timers use can stop with a suspended machine. The time of day decides only this, and never stops a turn: it can be set.
  - A call of the turn gave up, after as long as a lease lasts, without a definite answer: botcore couldn't be reached or was unavailable. The lease may still stand, because the heartbeats arrived. A time limit that the runtime set for the call counts in the same way if it ends the call before botcore has answered. One that is over before the call is made doesn't, and neither does one on a wait, such as `Ask`, after botcore has said that there is nothing yet. A cancel by the runtime doesn't either, unless its cause is a time limit: it wanted the call no more. Neither does a try to store a part of a step's text that a later try makes up for.
  - The runner gives the thread of a dropped turn back: it closes the instance, without a pause, and then releases the thread. The turn runs again at once, at any runner, and what this one still had on its way to botcore is refused from then on. The run counts as an attempt.
  - A step's function that the runtime didn't wait for has been told to stop, but nothing makes it. Right after a drop, a `pure` or `idempotent` function can so overlap with its own rerun, which those effects allow. A `once` function isn't run again. A runtime avoids it if `RunTurn` waits for its steps.
  - Nothing waits between the runs. A call without an answer takes a whole lease, so an outage uses up the attempts slowly. But if the runtime has a short time limit, and botcore is slow and not away, each run ends with that limit, and the attempts can be used up within seconds. The turn then fails with botcore's message.
  - If botcore can't be told, or the self-stop has ended the turn already, the thread isn't released, and its lease isn't renewed any more. Late writes are refused once the thread is claimed again, not once the lease has run out. This has two costs. If no other runner can have the turn, it waits as long as any lost turn does, up to 75 seconds with the default lease. And when botcore offers the thread elsewhere, it takes the runner for dead and ends its work stream, which a healthy runner opens again.
  - A turn whose runtime can't replay is not dropped. It would only fail later, with less of a reason. So its failure is stored as it is, and a `once` step's too. Only after the self-stop it fails as it does when a runner dies.
  - A turn that had its last attempt is dropped like any other, because the runner doesn't know how many there are. It fails with botcore's message, and the runtime's error is only in the runner's log.
  - A definite refusal of botcore's, such as `invalid`, `busy` or `internal`, is an answer: the runtime gets it, and the turn can fail with it. A turn that is done or cancelled ends as such, also past the end of the lease.
  - In the first case, no `once` step is stored as failed either, whether its work failed or what came of it can't be stored. The runtime gets `outcome_unknown` at once, and so does a rerun, because nobody knows whether the work was done. A success is still stored as long as the runner has its lease and botcore takes it. Once the self-stop has run, it isn't offered any more, unlike the end of a turn, because other code of the runtime may still run. That can cost a known result. A runtime that turns failures into results can ask the step whether it was interrupted. The Open Responses runtime does that for its tools.
  - The commit of a `once` step doesn't give up without an answer, as long as the runner has the lease. The work can't be done again, so its outcome is worth the wait, like the end of a turn. botcore ignores a commit of a step that is stored already, so a repeat after a lost answer does no harm. The last text before it is worth less and mustn't hold it back: it gets a minute, or a few seconds if the turn has to stop. [`agents.md`](../genai/agents.md) has the rules.
  - The server doesn't refuse the end of a turn because its lease has run out, as long as nobody else has claimed the thread. Without that, an outage would cost finished results.

| Effect | On a rerun | Used for |
|---|---|---|
| `pure` | Repeated | Model calls, reads |
| `idempotent` | Repeated with the same key | APIs that take an idempotency key |
| `once` | Not repeated. Returns "outcome unknown". | Payments, emails |

- **Input during a turn** is queued (the default), steers the running turn before its next model call, or interrupts it (planned).
- **Questions:** `Ask` stores the question as an event and parks the turn, so nothing is held while a person thinks. A parked turn goes on when its question is answered, when a child of the thread ends or is deleted, whatever turn spawned it, or to end after a cancel. Other input waits behind it and doesn't start it. The answer needs the `decide` verb. A runtime that can't park holds its runner instead, and the question fails after a limit. Then the log gets `question.expired`, so whoever shows the question knows that it is closed. An answer that nobody would read isn't taken, and the reply says why: the question had an answer, it has expired, or its turn has ended.
- **Steer:** steer input is a signal for the running turn. A journaled step takes it, so a rerun reads the same input at the same place. What no step took before the turn ended becomes the next turns. Whether a turn can take the input is decided when the submit is: a turn that was only offered to a runner, or that is parked, takes none. A steer submit has an id of its own. A cancel with that id takes the input back as long as no step has taken it, and is refused as invalid after that. It never cancels the running turn.
- **Submit:** every submit is first a row in the inbox. Whoever has the thread locked moves its rows to the queue, in their order, and decides what becomes of each: a turn, input for the running turn, a repeat of a key, or a refusal.
  - A call of the API puts its row in and decides it in the same transaction if nobody else has the thread locked. That is one commit. Otherwise the row is committed, and the call waits in memory without a connection to the database, so any number of them takes none from others.
  - An instance asks for the decisions of all its waiting calls with one query, every 25 ms for a call's first half second and then every 250 ms, and tries their threads again meanwhile. Whoever decides a row tells the call, if it waits in the same instance, and the other instances over the bus.
  - A call that isn't decided within 10 seconds, or a quarter of a second before its own time is up, takes its row back and is `unavailable`. Then nothing is stored. The same happens when the caller goes, and at once when the instance stops. If the row was decided at that very moment, the call returns the decision. A call that still waits for a connection to the database, to read the limits or to write, has no row yet. That wait has the same limits, a stop ends it within a tenth of a second, and nothing is stored. A call that has its connection, or finds one free, goes on.
  - A caller that goes while its row is being committed doesn't stop the commit, which has another second. If the row still waits after that, it is taken back. If the same commit has made it a turn, which is the usual case, the turn runs. That is the same as an answer that got lost, and a repeat with the same key finds the turn.
  - If the database can't be reached to take the row back, the row may still become a turn. The error says that the outcome isn't known, and a repeat with the same key finds the turn. It is the same if the connection to the database breaks during the commit of the row, or that takes longer than the second: the call fails, and the row may be there.
  - An API submit is final when the call answers, and one in an app's transaction when that commits. An app's row is never refused for a limit after that.
- **Limits:** each thread has a maximum of unfinished input, and each tenant a maximum of running and waiting turns. Past those, a submit is `busy`. Limits are back-pressure and no quotas.
  - What counts for a tenant is its turns that have not ended, queued, running and parked, and its rows that wait in the inbox. For a thread, steer input that no step has taken counts too.
  - Both limits are checked before the row is put in, with one read and without a lock. So a full tenant's callers get `busy` at once, and never `unavailable`, however many they are and whatever has the threads locked. A repeat of a key is never busy. Neither is steer because of the tenant, if a turn runs that can take it.
  - The thread's limit is checked again when a row of the API is moved, because calls that came together can all have passed the first check.
  - The tenant's limit is not checked again: moves of different threads run side by side, and it would take a lock for the tenant. Each instance keeps a gauge of a tenant in memory: the last count, and what it has let in since. It counts again after a second, or after 100 ms if the tenant has more than half of what it may, and stops counting past the limit. Nobody waits for another one's count. If a count fails, one that is younger than 5 seconds does.
  - So a tenant can get past its limit by what the other instances let in between two counts, and by the submits in apps' transactions that were open at the count. In turn, a tenant can stay busy for up to a tenth of a second after its turns have ended.
  - The turns that botcore stores by itself count, but are never refused: a spawned child, a child's result, and steer input that no step took or that found no running turn any more. A spawn is part of a turn that was let in, and failing it would fail work that is half done. The tree limits bound it.

### Component 4:
Name: Runtimes
Purpose: run agents inside runners
Description and Scope:
- Runners dial in over one server stream and make unary calls for everything else, so any instance can answer. Cancel arrives on the stream, or with the next heartbeat.
- Runners that can't hold a connection use an HTTP callback or stdio transport with the same messages (planned).
- Custom, ACP, Open Responses and Google AX (planned) runtimes all implement the interface in [`genai/agents.md`](../genai/agents.md).
- **Open** creates an instance or restores it from refs. **Pause** runs before a runner gives a thread back, and returns refs to commit. A crash skips Pause, and so does a turn that parks, because parking releases the lease. The refs from the last commit stand then.
- A crashed or parked turn resumes only on the runtime version that started it.

### Component 5:
Name: Refs and bots
Purpose: restore an instance anywhere
Description and Scope:
- A ref is accepted only from the lease holder, with a step or after a pause, and commits with that step's events.
- A value is at most 4 KB. Each ref carries the log position it was committed at, so a runtime can restore a snapshot and then read the events after it.
- A runtime writes a new object and then the ref. It never overwrites the object a ref points to.
- When a thread is deleted, the runtime is told, with the last refs. The notice is a row written with the delete. It is sent to a runner that offers the runtime, again and again until one confirms it.
- A bot holds a name, a runtime and default refs, and nothing else. Putting a bot stores a new version, unless nothing changed. A thread keeps the bot version it started with, and its own refs win over the bot's.

### Component 6:
Name: Threads in trees
Purpose: let agents delegate
Description and Scope:
- A child is an ordinary thread with a parent and a root. It has its own queue, log, lease and refs, and can run on any runner.
- `Spawn` takes a key, so a replayed parent finds the same children. The parent's runner needs a token that allows the child's runtime: see [`security.md`](security.md). `Join` parks the parent, which frees its slot until the children end.
- A parent that can't park gets each child's result as a new turn, and can't join. Its children outlive the turn that spawned them when that turn ends well. A child that was cancelled along with its parent doesn't report. When such a parent's turn later fails or is cancelled, only its direct children are cancelled: a grandchild under a child that has already ended runs on, unless the tree is cancelled.
- A failed child gives the parent a result with an error. The parent decides what to do.
- When a parent ends early, its children are cancelled, unless they are detached (planned).
- Cancelling a tree stops running work and keeps the logs. Deleting a parent is refused while children exist, unless the whole tree is deleted.
- A child's scope is the parent's or deeper, never outside it. It gets only the refs its parent passes, plus the bot's.
- Default limits: 4 levels, 64 unfinished children per parent, 256 unfinished threads per tree. All are configurable.
  - A thread is unfinished while it has a turn that is queued, running or parked. The root always counts. So a parent can start one child after another for as long as it lives.
  - A spawn over a limit fails with `limit_exceeded`, which the runtime can handle. The refusal is stored as a failed step. So a turn that runs again, or a call that is repeated because its answer was lost, gets the same refusal under that key, also if there is room by then. A spawn with a new key is checked anew.
  - The limits on levels and children are exact. Nobody locks the tree to count it, so its total can end up over the limit by as many threads as spawn at the same moment. A submit to a thread that had finished isn't checked against these limits either.

### Component 7:
Name: Subscriptions
Purpose: deliver output to any number of readers
Description and Scope:

| Selector | Gives |
|---|---|
| `Thread(id)` | One thread |
| `Tree(root)` | A thread and everything spawned below it |
| `Under("acme", "eng")` | Every thread at or below that tier |
| `Label("project", "p7")` (planned) | Threads with that label |
| `AnyOf(...)` | A mix, as one stream |

- Selectors are rules, not lists. A thread created later is included at once.
- **Labels** are given when a thread is created, and don't change. botcore stores them, gives a child those of its parent, and sends them to the runner with each turn. That is all: no call returns them, the SDKs don't hand them to a runtime, and nothing selects by them until there is the `Label` selector (planned).
- A selector must lie within the caller's grant. [`security.md`](security.md) says how that is checked.
- A tree is named by its root. Another thread of the tree is refused. The error doesn't say which root it has, because that can be outside of the caller's grant.
- Order within a thread always holds. Across threads it is roughly by time.
- Nothing stored is lost. After a restart from an older cursor an event can repeat. Its thread and number make it easy to drop.
- A slow reader loses only its early text, and catches up from the log.
- **Deleted threads.** Their events are gone from every feed, read or not. An instance also drops what it keeps of them in memory: at once if the bus tells it, else with its next poll, because the store counts deletes. A subscription that names the thread, or the root of the tree, ends with "not found". One on a scope just hears no more of it.
- **One read for all.** Each instance reads what is new once for all its readers, when the bus says so and at every poll interval, and hands it out. If the bus says for which tenants something was stored, an instance without live readers of these leaves that read out. It keeps the last few thousand events, so a reader whose connection broke rarely needs the database. These are a cache. They are served only while the last read is recent, was of the same generation and left out the threads that are gone. While the log can't be read, a reader that comes back gets "unavailable" and tries again, and those that are live wait. Only a reader that is further behind reads on its own, and only a few of those reads run at once.
- **Text takes two paths.** Small batches go at once to the live readers, and the text so far is committed at least once a second. The stored text is the truth. The instance that gets a batch hands it to its own readers, and once to the bus, which brings it to the other instances that have readers for it. If the bus carries no text or is away, readers at other instances get only the stored text, so they see it about a second later. Offsets let a reader merge both without gaps or repeats. If a model call is repeated, its earlier text is marked void.
  - A piece of text, early or stored, has the attempt of its step and its offset in bytes. A step that runs again has a higher attempt, and `step.retried` in the log says so. All text of lower attempts is void.
  - An early piece is a preview and can get lost. Before the instance that gets one passes it on, it reads in the database that the runner still holds the thread and that the step runs, and adds the step's attempt. It doesn't wait for the bus before it answers the runner. The read begins after the piece arrived. So a runner gets nothing through that it sent after the loss of its thread was committed. One query runs at a time and checks all pieces that wait, so the load doesn't grow with the number of steps.
  - A slow database costs early text and nothing else. At most 1,000 pieces wait for the next query. If more come, the oldest are dropped, and so is one whose runner no longer waits for the answer. If a query takes longer than 2 seconds, the pieces that it was for and those that wait are dropped.
  - Early text stores nothing, so this check can't be one with the act, as it is for a write. A thread can be taken over, or a turn can end, between the check and the moment the reader gets the piece. If the step runs again, the piece has the old attempt, and readers drop it with the void text. If the turn is over, there is no newer attempt. So once an instance has read the end of a turn from the log, it passes on no more early text of it, neither to live readers nor to those who join. The same goes for a deleted thread. A piece that comes before the instance has read the end is shown, and the end follows it.
  - An instance can also have begun to follow the log after the end of a turn, or have let go of what it knew of it. So each piece carries what its check saw: the store generation, how far in the log it saw everything, and the store's count of deletes. An instance drops a piece of another generation. It also drops one of a step that it doesn't know, if the check saw less of the log than the place from which the instance knows everything, or fewer deletes than the instance knows of. That place is where the instance began to follow the log or last let go of something. The text then comes with the stored text. No rule compares two clocks, and all of them hold in the same way for a piece that the instance got itself.
  - A reader can be ahead of its instance in the log: it began at the end, or its own read went further. It gets no early text until the instance has read that far too, because what the instance still keeps could be of a turn that is over for this reader.
  - On Postgres, what a check knows of the log can be up to 20 ms old, so that the checks don't look it up each time. An instance that has just begun to follow the log can drop early text for that long.
  - A runner's calls can reach any instance, so the pieces of one step can come from several. A reader that misses one, because it got lost or the bus carries no text, waits at the gap until the stored text fills it.
  - Nothing orders the early pieces of a step but the runner, which sends one after the other has been answered. The SDKs do. If one sends them side by side, or if they come over the bus from two instances, they can overtake each other, and a reader then waits at a gap in the same way. The stored text is right in any case.
  - Only the store decides what is stored: it refuses a gap, and leaves out what it has.
- On Postgres every transaction that botcore begins itself, and so every one that stores events, begins with a limit on how long it may sit idle and one on how long it may wait for a lock. A writer that hangs would otherwise hold up every reader until TCP gives its connection up. The limits are set in the transaction and not for the session, so they also work behind a connection pooler and don't reach the transactions of apps. Single statements outside of a transaction, such as a claim, a heartbeat or a look at the outbox, have neither limit. They store no events, so no reader waits for them. There is no limit on how long a statement may run, except for the one with which a write waits in line for its threads. The background loops give each call to the store 15 seconds, and so does a live reader that catches up, because it keeps a turn from others meanwhile.
- Every cursor starts with a store generation number. When the generation is raised, readers reload their threads instead of skipping events. It is the time in seconds at which it was raised, or what it was before if that is higher, above 31 random bits. So it only grows, and a database that is restored and raised twice from the same backup gets two numbers, also within a second or with a clock that is behind. That two are the same has a chance of about one in two billion for each pair. To clients a cursor is text, and none reads the number.
  - Another Postgres cluster counts transactions from somewhere else. So the generation is stored with the cluster's system identifier, and in a cluster with another one botcore refuses to read feeds, and says why, until the generation is raised. That also shifts the positions that follow, so new events come after old ones. Turns run and events are stored meanwhile.
  - A cluster made by `pg_upgrade` has a new identifier too. Its transaction ids go on, but botcore can't tell it from a restored dump, so it asks for a raise as well.
  - A database can also have lost commits and keep the identifier. So the generation is stored with the database's history as well: the timeline of the cluster's log, the time since when Postgres keeps its statistics, and the ids of the `events` table and of the database. A promoted standby and a restore to a point in time begin a timeline. Postgres begins its statistics anew when it starts without having been shut down, and so also from the copy of a running server's disk. A restored dump makes a new table, and `CREATE DATABASE ... TEMPLATE` a new database. Each of these is a column of its own in `feed`, and one that can't be read is null.
  - Reads of a feed write nothing. One that finds another history gives no events and reports what was and what is. The feed of the instance, in one place for all its reads, then has the store raise the generation, or for another cluster write down that the log was moved, and reads again. Of several instances one raises it, and the others find the new generation. Between the two nobody gets an event, also not from memory. If the instance fails there, the next read finds the same.
  - A crash counts as well, because it is not free of loss: transaction ids that nothing durable was written with are given out again, and a cursor can be past them already. One raise too many costs a reload.
  - On SQLite the generation is stored with the inode of the file and the time at which it was made. `botcore migrate` writes them down, and a file without them counts as another one. If the first read after a start finds another file, the generation is raised in the same way: an older copy may have taken its place. This doesn't see a copy that was written over the file in place, or a disk that was put back as a whole, and it works on Linux only. There the operator raises the generation. The file must not be replaced while botcore has it open.
  - What this doesn't see on Postgres: the copy of a disk that was made while Postgres was shut down, and rows that were put back into the same tables. Before version 15, Postgres doesn't always tell the time of its statistics, so a crash could go unseen there. botcore doesn't start on such a server. If the timeline can't be read, or on SQLite the file has no identity, botcore logs that once. Then the operator raises the generation, and a cursor that is ahead of the log is noticed in any case.
  - If the role that migrates may not read the identifier (`pg_control_system()`), botcore only notices a move when the log is ahead of the cluster's transaction ids. That is written down, so it doesn't pass by itself.

### Component 8:
Name: Message bus
Purpose: wake instances, and bring live text to all of them
Description and Scope:

| Bus | Used for |
|---|---|
| Embedded NATS (`nats`) | Any number of instances on Postgres, with nothing extra to run. Wake-ups and live text arrive at once. |
| Memory (`memory`) | One process |
| Polling, no bus (`poll`) | Any number of instances. What was stored arrives up to a poll interval later. |
| Postgres `NOTIFY` (`postgres`) | Wake-ups with low delay across instances, and no live text. Notifications are sent in small batches, outside the transaction that commits the events. |

- `BOTCORE_BUS` picks one. The default is `nats` on Postgres and `memory` on SQLite. `nats` on SQLite is refused at the start, because there is one instance.
- All buses but `poll` carry wake-ups, and `nats` also carries pieces of early text. Events never go over a bus: readers get them from the database, in the order of the log.
- A wake-up says that something of a kind happened. It names no thread, turn or runner, and has no text. With `nats`, one that says that something was stored also names the tenants that it was stored for, or none if there are more than 32, which means any. An instance that hears a wake-up looks in the database and believes only what it finds there. The kinds are:

  | Kind | What an instance does |
  |---|---|
  | Something was stored | Reads the log for its live readers |
  | A thread may be ready | Looks for threads that its runners can run |
  | A thread was deleted | Compares the store's count of deletes with its own, and drops what is gone. Sends the deletion to a runner. |
  | A running turn was cancelled | Reads which turns of the runners connected to it are cancelled, and tells each once. This also goes for a child's turn that was cancelled when its parent's ended. |
  | A runner has a free slot again | The same as for a ready thread, if a runner is connected to it. A runner's calls can reach another instance than its stream, so the one that frees the slot may not be the one that can fill it. It is only sent if the runner has no stream at the instance that took the call. If that stream is dead and not yet known to be, the next sweep finds the thread. |
  | Submits that waited were decided | Asks at once what became of those that calls wait for here. It is only sent if the call doesn't wait at the instance that decided its submit. |

- Commit first, announce second, in one place: the store reports what each commit did to one function of the engine, which sends the kinds for it. Only a free slot is sent by the operation that frees it. The write has succeeded by then. If something goes wrong in one part of that, the caller doesn't hear of it, the other parts go out, and the sweep, a poll or a heartbeat makes up for the rest.
- A cancel is always sent, also if the runner has a stream at the instance that took the call: that stream can be dead, and the runner connected elsewhere.
- An instance that stops sends once more, after its last calls, what they have committed. It takes a second at most for that. With `nats`, its server and its connections to the others stay up until then, and it acts on nothing that arrives meanwhile.
- With `nats`, an instance that takes nothing while its connection stays open, such as one that hangs, doesn't hold up what goes to the others: what is for it is dropped once too much waits, and its readers get the text from the log.
- Any message may get lost. The poll, the sweep and the heartbeats find the same things later, so a dead bus never fails a call. What `postgres` couldn't send is sent when the bus is back, whatever its kind: since a wake-up has no content, any number of them melt into one. What `nats` can't send now is lost. For that, an instance that begins to hear another one acts as if every kind of wake-up had come from it.
- An instance acts on wake-ups of others a limited number of times: for each kind 5 at once, and then one every 25 ms. What is over that melts into one that comes when there is room, so the last one always counts. [`security.md`](security.md) says why.
- With any bus, a reader gets the same stored events. With `nats` it also gets early text at any instance, and with the others only at the one that the runner sent it to.
- Each instance runs one shared poll for all its readers. After the bus returns, it reads the log once more to close the gap. With `nats` it also does that when it begins to hear another instance.
- **Embedded NATS.** Each instance runs a NATS server in its own process. The servers of an installation are connected each to each, so a message goes straight to the instances that listen for it.
  - Only the core of NATS is used. JetStream, its storage, is off, so there is no leader and nothing is stored. Monitoring, leaf nodes, gateways, WebSocket and MQTT are off too. The server's port for clients is a random one on 127.0.0.1, asks for a password that is new with each start, and is of no use to anybody: the instance itself is connected within the process.
  - **Finding each other.** Each instance writes its address into the table `instances` every 3 seconds, and reads who else is alive: whoever wrote in the last 10 seconds, by the database's clock. It connects to all of these. An instance that stops deletes its row, and the others delete one that is more than 200 seconds old. No list of addresses has to be configured. The table only leads to connections and never ends one: after an outage of the database, all rows are old for a moment.
  - **Hearing each other.** A connection isn't enough, because the other side may not know yet what this instance listens to. So each instance says its id over the bus, and another one counts as heard once that has arrived.
  - **Fallback.** If the table shows that an instance is alive and this one doesn't hear it, this one polls until it does. It logs a warning that names the port, and `botcore_bus_listening` is 0. The same happens if the instance can't listen on its port. Then it tries again after half a second, and up to 15 seconds later each time, and its row has no address meanwhile. Text and wake-ups from those that it does hear go on arriving.
  - An instance with another bus on a Postgres database writes a row too, without an address. So those with `nats` know that there is one that they can't hear, and poll. If it sees that others are alive, it warns once that its bus carries no live text between them, or with `memory` nothing at all.
  - **Text goes only where a reader is.** A piece has two labels, for its tenant and for the root of its thread's tree. For a selector `Thread` or `Tree` an instance listens to the root, and for `Under` to the tenant, which covers all of its roots. It listens to each label once, however many readers need it, and an instance without a reader for a piece doesn't get it. The instance listens before it tells a reader that it is `live`, or has tried for 2 seconds.
  - Listening decides nothing about rights. Access is checked when a subscription begins, and which reader gets a piece is decided by its selector, in the same way for a piece from the bus as for one from the instance itself. One reader of a narrow scope makes its instance hear all live text of the tenant.
  - A piece of more than 256 KiB doesn't go over the bus. Its text comes with the stored text.
  - **Every connection between instances is mutual TLS 1.3.** The certificate authority is an ML-DSA-65 key that is made from the installation key, so it is the same at every instance and is never stored. An instance makes a new key pair and its certificate at each start, in memory. So there is nothing to set up, no file and no cert-manager.
    - Both sides check that the other's certificate comes from this authority and has the name `instance.bus.botcore.internal`, which is the same for all. So it doesn't matter by which address or name an instance is reached.
    - A certificate is valid from 24 hours before the start to 20 years after it, so neither clocks that are apart nor a process that runs for long break a connection. What gives access is the installation key, so a certificate that ends sooner would add nothing.
    - Two instances have one connection between them. NATS would open three, but botcore's messages all belong to one account, and that uses one.
    - TLS takes between a tenth and a quarter of the texts that can go from one instance to another in a second, by measurements on two machines.
  - **Messages are sealed** with a key made from the installation key if `BOTCORE_BUS_ENCRYPT` says so, and always on a carrier that isn't private to the two instances. The embedded NATS is, because of its mutual TLS. Labels are keyed hashes either way, and the same ones, so that instances with different settings hear each other. [`security.md`](security.md) has what that keeps out and what it doesn't.
- **Postgres `NOTIFY`** has two connections per instance outside the pool, one that listens and one that sends. Notifications are sent after an event's commit, in batches of their own every 10 ms at most, because Postgres lets commits that notify through one at a time in the whole cluster. A payload is a random id of the sending instance, by which that one knows its own, and a letter for each kind. An instance ignores a payload in any other form. `LISTEN` needs a direct connection or a pooler in session mode. Behind a pooler in transaction mode, use `nats` or `poll`.
- Reconnecting readers are spread out in time, over a second from their first attempt on, and catch-up reads are limited, so an outage doesn't flood the database.
- How many catch-up reads run at once follows the size of the instance's connection pool. One tenant gets at most half of them by default, and tenants that wait are served in turn, one read each. So a tenant with many readers slows down its own and not those of others.
- A catch-up in a scope below a tenant reads only the threads in that scope. If they are too many for that, it goes through the events of the tenant.

### Component 9:
Name: Bridges
Purpose: connect apps that already use pg-boss, DBOS or River
Description and Scope:
- The interface, the outbox and what an embedded botcore does with a bridge are built. The three bridges are not (planned).
- Bridges sit at the I/O corner because an app's job carries a payload. The turn queue only carries wakes.

```go
type Bridge interface {
  // Receive takes the jobs of a queue and calls fn for each, in a transaction
  // where the queue shares the store's database, else with a nil tx.
  // If fn fails, the same job comes again with the same ID.
  // It returns once every call of fn has returned.
  Receive(ctx context.Context, queue string, fn OnJob) error
  // Send queues a job for the app's workers. It is called from the outbox,
  // and again with the same ID until it returns nil once.
  Send(ctx context.Context, queue string, j Job) error
  Info() BridgeInfo // its name
}
```

- **App to botcore:** a job becomes a turn, with the key `job/<bridge>/<queue>/<job ID>`. A repeated delivery changes nothing, and jobs of two queues that have the same ID are two turns. A slash in the first two parts is escaped. The bridge's name is a part of the key, so it must not change. The job's data is JSON: `{"thread_id": "...", "input": [{"role": "user", "text": "..."}], "mode": "queue"}`, where `mode` is optional and can be `steer`. Any other job is refused, and what becomes of it is up to the rules of its queue. So is one whose thread or tenant is full when it comes. One that was accepted has its turn, however full they are by the time of the commit.
- **botcore to app:** a step or a finished turn stores a job in the same commit as its events. Every job goes through the outbox: otherwise an app's queue that is broken would fail the turn's own commit. A turn that botcore ends by itself, such as a cancelled one that no runner holds, sends no job.
- **Delivery:** a job is sent right after the commit, or with the next sweep, and again with the same ID until the queue accepts it. The wait between attempts doubles up to a minute, without a limit on their number. It can arrive twice, after a crash or a send that took over 15 seconds, and the ID tells. An instance whose job was taken by the next one meanwhile can't remove it or put it off any more. Jobs mostly arrive in order, but one that failed doesn't hold up the others. Queues never wait for each other: one whose sends hang holds up only itself.
- A job for a queue that no bridge sends to waits in the outbox, and is logged.
- **Submit in the app's own transaction:** a Go program that shares the store's database can submit in a transaction of its own, with `server/submit`. That only inserts a row into the inbox, with the id that the turn will have. There is a turn exactly if the app commits.
  - After the commit, an instance decides the row in a transaction of botcore's own, like that of any other submit. Every instance looks for such rows, every 100 ms at the latest. It looks sooner after a submit in its own process, such as a bridge's job. The app's transaction sends no notification: on Postgres that would make all commits of the database wait for each other.
  - On Postgres the app's transaction locks neither the thread nor the tenant, however long it is open. Runners go on writing, and cancels, answers and other submits go through, also one with the same key.
  - A commit is final. The submit is busy if the thread or the tenant is full as far as its transaction can see, and the app can roll back. After the commit no limit refuses it. Only if the thread was deleted meanwhile is there no turn. Then the row itself says `not_found`, for seven days. The row of a repeat whose key had been used by then stays for as long, so that its id leads to the turn that has the key. Such rows of submits over the API stay for an hour. An hourly purge removes them in batches, whether the thread lives or not.
  - A key that was used meanwhile, over the API or in another app's transaction, is no error. The input that is decided first has the turn, the other adds nothing, and its id leads to that turn. A submit over the API that isn't decided yet can still be withdrawn or refused, so an app's submit with its key adds a row of its own.
  - Steer is decided with the row. The input goes to the turn that is running then, or is a turn of its own if none can take it.
  - `server/submit` reads what became of a submit by its id. Cancel knows the id from the commit on. It marks what waits, however much that is, and doesn't wait for it to be decided. Such a row becomes a turn that is cancelled before it begins. One whose key was used cancels the input that has the key, as far as a cancel of that input itself could. Until the row is decided, it reads as pending.
  - Rows are decided once each, whatever the number of instances. Those of one transaction keep their order, and what was committed before another submit began comes first, whether it came from an app or over the API. Transactions that overlap have no order. A child's result is no submit: it is queued with the end of the child, and can come before rows that wait.
  - A thread that another transaction has locked is skipped after a moment, and holds up no other thread. An instance tries it again after 50 ms, then less and less often, down to once a second, and a few such threads at a time. Its rows keep their order. If that lasts for 2 seconds, the instance logs it, and again each time that this has doubled. A thread whose rows can't be moved for another reason is treated the same way, and logged each time.
  - On Postgres the transaction is a `pgx.Tx`. On SQLite it is a `*sql.Tx` of `modernc.org/sqlite`, on a file opened with `_txlock=immediate` and a `busy_timeout` of about 10 seconds. Every connection of the program that writes to the file needs both, also for its own tables. botcore can't check that beforehand, because SQLite doesn't tell a transaction that got the write lock later from one that began with it. If such a transaction can't get the lock, a submit in it fails as unavailable and says which setting is missing. The inbox works the same there, but SQLite has one writer: everything botcore writes waits for such a transaction, so it must be short, and a program that writes without a break must leave gaps as botcore does.
- A queue goes one way. botcore refuses to start if one that is received from is also sent to, by the same bridge or another: a job from a runner would come back as input, with the rights of the bridge.
- A bridge takes one job at a time per queue by default, because several at once can be stored out of order.
- A bridge never migrates an app's queue tables. It reads the schema version at start and refuses one it doesn't support.

Planned:

| | pg-boss | DBOS | River |
|---|---|---|---|
| Go side | botcore's own SQL adapter | DBOS Go library | River Go library |
| Taking a job shares the transaction | Yes | No. The turn's key covers it. | Yes |

- Taking a job in the store's transaction needs the app's tables and the store in the same database. Otherwise the turn's key covers it. Sending never shares the transaction: the outbox and the job's ID cover that.
- A DBOS workflow in a bridge only stores the turn. botcore's journal is in charge of the turn.

### Component 10:
Name: BFF helpers
Purpose: serve front ends safely
Description and Scope:
- Turns the app's login into a grant, takes input, and sends events over server-sent events. The cursor is the SSE event id, so a browser that reconnects carries on where it stopped.
- Ends a stream when the login it was opened with ends or changes: it asks the app again at a short interval, and the app can close a login's streams at once.
- Encodes events in the native format, which keeps everything including thread trees, or as AG-UI for existing chat components (planned).

## What each failure costs

| What dies | What is lost |
|---|---|
| The bus | Nothing. What an instance learns from others it finds up to a poll interval later, or with the next sweep or heartbeat. Live text from other instances comes with the stored text, about a second later. |
| A botcore instance | Nothing. Runners and readers reconnect to another. |
| A reader or BFF | Nothing. It resumes from its cursor. |
| A runner, replayable runtime | Up to a second of text. The current model call runs again and is paid for again. |
| A runner, ACP | Up to a second of text, and the turn that it had accepted. The next turn starts from refs or the transcript. |
| Postgres primary, synchronous standby | Nothing that was confirmed |
| Postgres primary, asynchronous standby | The last commits. A forgotten `once` step can then run again. |
| The SQLite host | About a second, with Litestream |
| Files behind refs | Outside botcore |
| The whole database, for a while | No confirmed data, but everything stops until it returns |
