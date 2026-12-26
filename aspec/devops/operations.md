# Operations

## Installing and running
Installation:
- The `botcore` binary of a release, from GitHub, `go install`, npm or the container image, or the Go server module embedded in a program. [`uxui/setup.md`](../uxui/setup.md) has them all. Until the first release is tagged, `make build` in a clone makes the binary.
- `botcore version` says which one runs.

Setup and run:
- Run `botcore migrate`, then `botcore serve`.
- Create a token for each service and runner. See [`uxui/setup.md`](../uxui/setup.md).

Environment variables:

| Variable | Read by | Meaning |
|---|---|---|
| `BOTCORE_DATABASE_URL` | Server | Postgres URL (`postgres://…`) or SQLite file (`sqlite:PATH`) |
| `BOTCORE_BUS` | Server | `memory`, `poll` or `postgres`. By default `postgres` on Postgres and `memory` on SQLite. |
| `BOTCORE_LISTEN` | Server | Address to listen on |
| `BOTCORE_TLS_CERT`, `BOTCORE_TLS_KEY` | Server | Optional. PEM files with a certificate, followed by those that signed it, and its private key. Then botcore serves TLS on that address and nothing else. Both or neither. They are read at the start, so restart botcore after a renewal. |
| `BOTCORE_TOKEN` | Server | Optional. An admin token besides those in the database, for local use and the first start. At least 16 bytes, and not the token of `botcore dev` |

The SDKs read no environment variables. A runner or an app gives them the URL and the token in the configuration, from wherever it keeps its secrets. The programs in `example/` and those of `botcore init` read `BOTCORE_URL` and `BOTCORE_TOKEN` for that, and a program of your own can do the same. `botcore doctor` and `botcore tui` read the two in the same meaning.

A SQLite file is always written with its prefix: `sqlite:botcore.db` is relative to the working directory, and `sqlite:/var/lib/botcore/botcore.db` is absolute. `botcore migrate` creates the file. `botcore serve` doesn't, so a wrong path is an error and not an empty database. The file must be on a local disk, because all botcore processes that share it must run on one host. SQLite keeps two more files next to it, with `-wal` and `-shm` added to the name, and they belong to the database: back it up with SQLite's own tools or Litestream, not by copying the one file while botcore runs. Stop botcore before you replace the file, and remove all three first.

SQLite has no clock of its own, so leases use the host's. If it is set forward by more than a second, instances that run notice and no lease runs out for that. One that starts right after can still take threads from runners that are alive. Their turns are then lost and count as an attempt. If the clock is set back, the threads of a runner that is gone wait that much longer. Jobs in the outbox and deletions that are being delivered can be sent once more. Let the host's time service slew the clock and not step it.

Other settings have a flag and a `BOTCORE_` variable of the same name. `botcore serve --help` lists them. These are the limits, and what matters for runtimes, bridges and live readers:

| Variable | Default | Meaning |
|---|---|---|
| `BOTCORE_MAX_QUEUED` | 100 | How many unfinished turns one thread may have before a submit is refused as busy |
| `BOTCORE_MAX_TENANT_TURNS` | 10000 | How many unfinished turns one tenant may have, queued, running and parked, over all its threads, before a submit is refused as busy. Each instance counts by itself about once a second, and more often near the limit, so a tenant can get past it by what others let in meanwhile. All instances, and programs that use `server/submit`, should have the same value |
| `BOTCORE_ASK_HOLD_LIMIT` | 15m | How long a question may hold a runner whose runtime can't park, before it fails |
| `BOTCORE_DELETION_REDELIVERY` | 1m | How long botcore waits for a runtime to confirm a deletion before it sends the notice again. Each further notice waits twice as long as the one before, up to 32 times this. It should be longer than a clean-up takes, because a confirmation counts only for the last notice. |
| `BOTCORE_OUTBOX_REDELIVERY` | 1m | How long an instance keeps the jobs it took from the outbox before another one may send them. After a crash they wait this long. One send may take a quarter of it. |
| `BOTCORE_SWEEP_INTERVAL` | 1s | How often an instance looks without being told for ready threads, for deletions to send and for jobs in the outbox. If it is under 100 ms, that is also how often it looks at the inbox at least. It doesn't say how long to wait after a failure: an inbox that can't be read and a bridge that stopped receiving are tried again after a second, and a job that was refused after a second and then twice as long each time, up to a minute. The instance that sent the job looks when it is due. If that one has stopped meanwhile, another one finds the job with its next look. |
| `BOTCORE_NO_RUNNER_AFTER` | 10s, and 3s for `botcore dev` | How long a turn waits before the log says that no runner of this instance has its runtime |
| `BOTCORE_POLL_INTERVAL` | 1s | How often an instance looks for new events for its live readers when the bus says nothing. Without a bus (`BOTCORE_BUS=poll`) this is how late a stored event can be. |
| `BOTCORE_CATCH_UPS` | Half of the pool's size, and at least 2 | How many live readers that are behind may read the database at once on an instance. On SQLite the default is 4, and more than 6 count as 6. |
| `BOTCORE_TENANT_CATCH_UPS` | Half of `BOTCORE_CATCH_UPS`, rounded up | How many of these reads may be for one tenant, also when no other tenant has any |
| `BOTCORE_DB_IDLE_TIMEOUT` | 10s | How long a transaction of botcore's own may sit idle before Postgres ends it, at least 1s |
| `BOTCORE_DB_LOCK_TIMEOUT` | 10s | How long a transaction of botcore's own may wait for a lock in Postgres, and a write for all its threads, at least 1s. A runner's write waits for a third of `BOTCORE_LEASE_TTL` at most. What waited fails as unavailable and is tried again. |

What one call may carry has limits too. botcore checks them before it does anything with a message, and answers `invalid` with the field, its size and the limit. All of them are in `server/internal/data/config/limits.go`:

| Variable | Default | Limits |
|---|---|---|
| `BOTCORE_MAX_REQUEST_BYTES` | 8388608 (8 MiB) | The body of one request, as it arrives and unpacked. The others only matter below it. |
| `BOTCORE_MAX_INPUT_BYTES` | 1048576 (1 MiB) | The input of one submit or spawn, all its messages together. It goes into the log, the runner's assignment and to every live reader. |
| `BOTCORE_MAX_RESULT_BYTES` | 4194304 (4 MiB) | The result or the error of a step or a turn, a question, and an answer |
| `BOTCORE_MAX_EVENT_BYTES` | 1048576 (1 MiB) | The data of one event |
| `BOTCORE_MAX_OUTBOX_BYTES` | 1048576 (1 MiB) | The data of one job for an app's queue |
| `BOTCORE_MAX_TEXT_BYTES` | 4194304 (4 MiB) | One piece of a step's text. A runner sends what it collected since the last piece that was stored, so after an outage this can be much. A piece that is refused fails its step. |
| `BOTCORE_MAX_STREAMS` | 10000 | How many streams one token may have open at one instance, of runners and of live readers together. More are refused as `busy`. |
| | 4096 | The value of a ref |
| | 64 | Labels of a thread, with keys up to 256 bytes and values up to 1024 |
| | 16 | Tiers of a scope, with up to 128 bytes each |
| | 10000 | Entries of any other list in a request, except the leases in a heartbeat |
| | 2600 | Bytes in any other text, such as a name, a key or an id |
| | 16384 | Bytes in the page token of a list |
| | 65536 | Bytes in a request's headers. More is status 431. |
| | 1m | How long a caller may take to send a request's body, and 10s for its headers |

- Streams are counted at each instance, so with several a token can have that many at each. All readers of a BFF share its one service token: raise the limit if more people than that read at once.
- The rows without a variable can't be set.
- botcore looks at the token before it reads a request's body. What a caller without a good one sends is thrown away as it comes.
- A caller that sends too much, or has no good token, gets the answer at once, while it still sends. Over HTTP/1.1 botcore then reads the rest and throws it away, so that a caller that reads only after it has sent everything gets the answer too: up to four times `BOTCORE_MAX_REQUEST_BYTES`, but at least 32 MiB, and for at most 5 seconds. After that it closes the connection, and a caller that hasn't read the answer by then may see a reset instead, which the SDKs report as a botcore that can't be reached.
- An embedded botcore has the same limits for its calls in memory. They don't hold for jobs that a bridge receives and for `server/submit`, whose input comes from the app's own transactions. The limits on headers and on the time for them are those of the HTTP server that the program itself starts.

botcore needs Postgres 15 or later, and refuses an older server when it starts.

Connections to Postgres: each instance has a pool for calls, which has as many connections as the host has cores and at least 4, and one more, plus up to `BOTCORE_CATCH_UPS` and one more for live readers, and 2 for the `postgres` bus. `pool_max_conns` in the database URL sets the size of the pool. Transactions use all but one of its connections, which is left for heartbeats and token lookups, and those that don't come from a runner use three quarters of them at most. A write that waits for a thread that is locked has no connection between its tries, and neither has a submit, however long it waits. Only one per instance waits in Postgres itself, once it has tried for long enough. botcore asks for TCP keepalives on them after 15 seconds of silence, so that one to a host that vanished is closed within about half a minute.

An embedded botcore takes the same settings under the same names, from the environment or wherever the program gets them. It has no use for `BOTCORE_LISTEN` and the TLS files, and `BOTCORE_TOKEN` matters only if the program puts it on a port.

A misspelt setting doesn't start with the default:
- Names that begin with `BOTCORE_` belong to botcore. The binary refuses one that is no setting, says which name it probably means, and lists every wrong one at once. The settings are what `botcore serve --help` lists.
- A setting that is there but empty is refused too, except `BOTCORE_TOKEN`, where empty means that there is none.
- These are left alone: `BOTCORE_URL`, because one file of variables can serve botcore and its runners. Names that begin with `BOTCORE_TEST_`, which only botcore's own tests read. And what Kubernetes sets for a service called `botcore` or `botcore-…`, such as `BOTCORE_SERVICE_HOST` and `BOTCORE_PORT_8080_TCP`.
- An embedded botcore sees only the names that it asks for. A program that takes the settings from its environment calls `server.CheckEnviron(os.Environ())` first.

Secrets:
- The database URL and service tokens come from the environment or a secret manager, never from the repository.
- Model keys belong to runners. botcore never sees them.

## Ongoing operations

Tokens:
- `botcore token create`, `list` and `revoke` work on the database and need no running instance. See [`uxui/cli.md`](../uxui/cli.md).
- A revoked token is refused by every instance within 5 seconds, and the runners and live readers that are connected with it are cut off within that time.
- To replace a token, create the new one, give it to the service or runner, and revoke the old one. A runner that restarts with a new token is a new owner, so stop the old one first: it then gives its threads up.
- Give instances no `BOTCORE_TOKEN` in production once there is an admin token, because it can't be revoked.

How exact the limits are:
- The limits per thread, per tenant and per tree are back-pressure. They keep a caller that submits too much, or an agent that spawns too much, from filling the database and starving others. They are not exact quotas: don't bill by them, and don't rely on them for a number that must never be passed.
- The limits per tree count unfinished threads, those with a turn that is queued, running or parked. Threads that have finished stay in the database until they are deleted, so delete trees that nobody needs any more. For all of these limits, a turn whose runner was lost counts until it has ended. If no runner comes for it, cancel it to make room.
- A count can end up over its limit by what is stored at the same time or without a check: submits in apps' own transactions that commit together, those that several instances let in for one tenant within the same moment, instances with different values, and what botcore stores itself, such as a child's result. [`design.md`](../architecture/design.md) has the cases.
- So set a limit below what the database and the runners can take, not at it. Over a limit nothing breaks: new submits are refused as `busy` until enough turns have ended, and what was accepted runs.
- `busy` says to try again later. Callers should wait between attempts. If a tenant is busy for long, it needs more runners or a higher limit.

Version upgrades/downgrades:
- **An upgrade that changes the schema is a full downtime.** Stop all instances, run `botcore migrate`, start the new ones. From the first step to the last no instance answers: submits, answers and page reads fail, live readers wait, and no turn goes on. Nothing stored is lost. Runners and readers of the SDK connect again by themselves. A runner stops a turn that still runs once it couldn't renew its lease for two thirds of `BOTCORE_LEASE_TTL`, which is 20 seconds by default. So after a longer downtime such a turn is taken over from its journal, or fails if its runtime can't replay. A turn that has finished meanwhile is safe: its runner goes on trying to store the result, and the new instances leave it 15 seconds for that, or one lease if that is shorter. Turns that lost their runner go on after that time. An upgrade without downtime is planned (#17).
- If `botcore migrate` has nothing to do for the new version, the instances can be replaced one after the other. Whether it has shows only when it runs, so plan for the downtime.
- Upgrade botcore first, then the runners.
- Protocol version 2 changed what the end of a turn means: the runner now keeps the thread. A version 1 runner would wait for work that never comes, so botcore refuses it instead of serving the previous version this once.
- A crashed or parked turn resumes only on the runtime version that started it. Keep old runners until their turns drain.

Stopping:
- `botcore serve` stops on SIGTERM and SIGINT, and an embedded botcore when the context of `Run` ends. Both do the same, in this order:
  1. The engine takes no new work. A thread that it has just claimed for a runner is handed over or given back first, for which it has 3 seconds.
  2. New calls are refused with status 503, and the port closes.
  3. The streams of runners and live readers end as unavailable. Turns that were offered on them and not accepted go back at once, uncounted. That may take 2 seconds, for example while another program locks the database. What isn't given back by then is offered again once its lease has run out, 10 seconds after the offer at most. The SDKs connect again, to another instance if there is one.
  4. Submits that wait for their thread are taken back and answered as unavailable at once. The other calls that are open have 3 seconds to finish. Those that are left are cut off, and the SDKs repeat them.
  5. It waits for the engine and for the bridges. A bridge that doesn't return when it is told to holds the end up, without a limit.
  6. It tells the other instances what the last calls have done, and gives that a second at most. If it fails, they find it a little later by themselves.
  7. It ends the reads that calls shared, such as the one that looks for revoked tokens, waits for them, and closes the database.
- That takes a few milliseconds if no call hangs, and seldom more than 7 seconds. Give it 10 or more before a SIGKILL. A kill loses nothing that was stored.
- It also stops if its port or the engine fails. Then `botcore serve` ends with code 1 and says why. After a SIGTERM the code is 0, also if calls were cut off, unless something else failed. A SQLite file that can't be closed, because something still reads or writes it, is such a failure: the log says so, and the `-wal` and `-shm` files may stay. Nothing committed is lost, and the next start takes them up.
- Runners go on with their turns meanwhile, if another instance answers before their leases run out.

Database migrations:
- `botcore migrate` is a separate, explicit step. `botcore serve` refuses a schema version it doesn't know, and says what to do: migrate if the schema is older, and use a newer botcore if it is newer, because a schema never goes back.
- The first version is 100. The layouts below it are from before the first release, and there is no upgrade from them. `botcore migrate` and `botcore serve` refuse such a database and change nothing in it. Use a new, empty database or Postgres schema, or drop botcore's tables, and run `botcore migrate`.
- Version 101 adds what the lists of threads and runners need: the table `runners`, two indexes on `threads`, of which one replaces an older one, one on `turns`, and the table `installation` with the key of the page tokens. Building the indexes reads both tables whole, so it takes longer the more threads and turns there are. On Postgres:
  - It begins by waiting for the transactions that have written to `threads` or `turns`, or have locked rows there. From then on, nobody can write to either until it is done, and everybody can read. A write that comes meanwhile waits, and fails as unavailable if that takes longer than it may.
  - Then it drops the old index on `threads`, in a transaction of its own. That waits for everybody who has read `threads` in a transaction that is still open, and until it has it, new reads and writes of `threads` wait too. The rest takes a moment. If this is interrupted, the database is at version 101 and works, and the next `botcore migrate` drops the index.
  - It doesn't get into the way of a transaction that has read or locked threads and writes them later. Only one that writes to `turns` first and to `threads` after that can end in a deadlock with it. botcore has none. Postgres then ends one of the two, and if that is the migration, nothing has changed and it can be run again.
  - `botcore dev --postgres URL` migrates too, at its start: point it only at a database whose other users can take that.
- An instance checks the version only when it starts. Stop all instances of the old version, migrate, and start the new ones, which is the downtime above. Nothing makes it safe to leave an old instance running, and no version is tested next to a newer schema.
- On Postgres, two `botcore migrate` for one schema go one after the other. Installations in other schemas of the same database don't wait for them.
- botcore migrates only its own tables, never those of an app behind a bridge.

Backup and restore:
- The database is the only thing to back up.
- Raise the store generation with `botcore generation raise` when the database is not simply the one it was. It works on the database itself, so do it before the instances start. Readers then reload their threads instead of trusting old cursors. One raise too many costs only that reload. On Postgres it waits for a transaction that has the events locked, such as an index build, for `BOTCORE_DB_LOCK_TIMEOUT`. Then it fails and has changed nothing: run it again. botcore does it by itself where it sees that something was restored.

| What happened | Raise? |
|---|---|
| A dump was restored into another cluster | Yes |
| A dump was restored into the same cluster | By itself |
| The database was copied in its cluster with `CREATE DATABASE ... TEMPLATE` | By itself, in the copy |
| The database got a new name | No |
| A dump of the rows alone was restored into tables that are there | Yes. `pg_restore` needs `--disable-triggers` for it. |
| Logical replication moved the database to another cluster | Yes, after the switch |
| `pg_upgrade` | Yes |
| Restore to a point in time | By itself |
| A standby was promoted | By itself |
| A disk snapshot of a running Postgres was restored | By itself |
| A disk snapshot of a Postgres that was shut down was restored | Yes |
| Postgres was restarted | No |
| Postgres crashed and came back on the same disk | By itself |
| A SQLite file was removed, and an older copy or one from Litestream took its place | By itself on Linux, else yes |
| An older copy was written over a SQLite file, as `cp` does, or its disk was put back | Yes |
| A SQLite file was moved to another host or disk | By itself on Linux. Nothing was lost, so it isn't needed. |

- When the database is in another cluster than at the last raise, botcore refuses live reads until the next one and logs why. Turns go on. `pg_upgrade` makes another cluster in this sense. In the other cases with a "yes" botcore may notice nothing: without a raise, readers can miss events silently.
- When botcore raises the generation by itself, the instance that did logs a warning that contains `the store generation was raised`, with the old generation and what the history was and is. Nothing is raised while nobody reads live. `pg_stat_reset_shared('bgwriter')` looks like a crash and causes one too.
- botcore logs once per start if the database can't show every restore (`doesn't tell all that would show a restore`): a Postgres that doesn't tell its timeline, or a SQLite file anywhere but on Linux. Raise by hand after a restore or a promotion there.

Logical replicas on Postgres:
- The database refuses events that were not stored under the append lock, which its error calls the feed's lock, because readers could skip them. The trigger that does it doesn't fire where `session_replication_role` is `replica`, which is how a subscription applies rows, nor where `pg_restore --disable-triggers` has turned it off. So nothing checks the events that come in these ways, and they have the positions of the database that they come from.
- Run no instance on a logical replica while its subscription is active, also not for reads alone. It refuses live reads at first, but after a raise its readers would skip events silently.
- To switch to the replica: stop the instances, let the subscription catch up and drop it, set the sequences of the identity columns past what is in their tables (logical replication leaves the sequences behind, and the inbox takes its order from one), raise the generation, and start the instances there.
- Restore rows with `--disable-triggers` only while no instance runs, and raise the generation after it.

Standbys on Postgres:
- A physical standby is a copy of everything, and none of the above applies to it. It is for failover only, never for reads: it shows neither the locks of those who store events nor all that is committed, so its readers would skip events.
- botcore refuses a server that is in recovery: `botcore serve` and `botcore migrate` don't start on it, every new connection checks it, and a read of a feed checks it again. Don't put a load balancer that sends reads to replicas in front of the database.
- `BOTCORE_DATABASE_URL` can name several hosts, `postgres://user@one,two/botcore`. Each connection then goes to the one that is the primary, also after a failover.

Retention:
- Events are kept until their thread is deleted. Removing part of a log would mean the thread can't be rebuilt.

Long transactions on Postgres:
- Transactions of other programs and other databases don't hold live events back, however long they are, prepared ones included.
- While a transaction of botcore's own that may store events is open, no subscription of this database gets the events that were stored after it began. They arrive once it ends, in order and with none missing. Early text, page reads, submits and the turns themselves are not held back. SQLite doesn't have this limit. Such a transaction takes milliseconds, except in two cases:
  - Its instance vanished or hangs in the middle of it. The server ends it after `BOTCORE_DB_IDLE_TIMEOUT`. Nothing needs to be set on the server or on botcore's role.
  - It waits for something that somebody else has locked, such as an index build or a program that locks botcore's tables by hand. It gives up after `BOTCORE_DB_LOCK_TIMEOUT` for each lock. For threads that are locked it waits with no transaction open, except for one write per instance that has tried for a while: one of a runner for a tenth of a lease, any other for a second. An app that submits in its own transaction locks none of them.
- A transaction that keeps a thread locked also keeps that thread's submits in the inbox. Other threads go on. botcore logs a warning that contains `another transaction has their thread locked`, with the thread, after 2 seconds and then at growing intervals.
- Alert when the oldest one is older than a few seconds. This gives its age, whose it is, and in `waits_for` the sessions that it waits for:

```sql
SELECT now() - a.xact_start AS age, a.pid, a.usename, a.state, pg_blocking_pids(a.pid) AS waits_for
FROM pg_locks l JOIN pg_stat_activity a USING (pid)
WHERE l.locktype = 'advisory' AND l.classid = 1651471459 AND l.objsubid = 2
  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
ORDER BY age DESC;
```

- `xact_start` of other roles needs `pg_read_all_stats` or the same role. botcore itself needs neither.
- botcore logs a warning that contains `holds up stored events` after 10 seconds, and again every minute. Alert on that too.
- `1651471459` is the class of this advisory lock.

Advisory locks on Postgres. botcore takes these three and no others. They have two keys, which Postgres keeps apart from locks with one. For the first two, the second key is an id that only one installation in the database has. An app must not take locks of these classes. If one holds a turn lock, no write to that thread gets through, although its row is free: they fail with `a write had to wait for too long`, and `pg_locks` shows who has the lock.

| Lock | Class | Second key | Taken |
|---|---|---|---|
| Append | `1651471459` | The oid of the `events` table | Shared, by every transaction that may store events, from its first statement to its end |
| Migration | `1651471460` | The oid of the Postgres schema that the tables are in | Alone, by `botcore migrate`, until it is done |
| Turn | `1651471461` | A hash of the thread's id: `uuid_hash(id)`, which `pg_locks` shows in `objid` as `uuid_hash(id)::bigint & 4294967295` | Shared, by a write to the thread, and alone by one that waits for it in Postgres. Until the transaction ends |

Log lines to know. botcore logs to stderr, one line each, with the cause of trouble in `err`. A token itself is never in the log, only its id:

| Line contains | Means |
|---|---|
| `BOTCORE_TOKEN is set` | At the start: there is an admin token that nobody can revoke |
| `there is no token` | No `BOTCORE_TOKEN`, and none in the database that isn't revoked. `botcore serve` looks at the start, an embedded botcore at the first call that isn't made in memory. |
| `botcore is serving`, `botcore is stopping`, `botcore has stopped` | The start and the end. The last one comes once the database is closed. If a part failed, the second one is an error and says `because a part of it failed`. |
| `http: ` | At a warning: what Go's HTTP server has to say about a connection, such as a TLS handshake that failed |
| `calls took too long and were cut off` | At the end: with how many. Their callers repeat them. |
| `calls that were cut off go on` | At the end: such a call didn't return either, and botcore closes the database without it |
| `a runner has connected`, `a runner has left` | With the runner, the id of its token, its runtimes and tenants. `why` is there if its token was revoked. |
| `a token was refused` | With the address and why: `wrong`, `unknown` or `revoked`. One line a minute for each address and reason, with how many there were since the last one. A call without any token is not logged. |
| `a spawn was refused` | A turn wanted a child on a runtime that its runner's token doesn't allow. With the child's `runtime`, also for a bot, the thread, the runner and its token. If it should be allowed, give the runner a token that also has `--spawn` with that runtime: a token can't be changed. The turn itself is only told that the runtime may not be spawned. |
| `another one takes it over` | A turn lost its runner and goes on with another one |
| `did not accept the turn that it was offered` | A runner let an offer lapse, or lost its stream with one more than once. The turn is offered again, to another runner if there is one, and nothing is counted. If one runner comes up again and again, it is stuck or can't reach botcore. |
| `for the last time and has failed` | A turn lost its runner as often as `BOTCORE_MAX_ATTEMPTS` allows, or its runtime can't replay |
| `no runner that is connected here serves its runtime` | A turn has been waiting for `BOTCORE_NO_RUNNER_AFTER`, and this instance has no runner for its runtime and tenant. `connected` has the runtimes that it has runners for. Again every minute. With several instances, the runner can be at another one and busy. Turns that waited already when the instance started aren't noticed. |
| `a turn started`, `a turn waits for an answer or for its children`, `a turn ended` | Only in `botcore dev`, and in an embedded botcore whose logger has the debug level. With the thread, the turn, the tenant and the runtime. The last one has the `status`, and the `duration` if this instance also started the turn. |
| `turns that lost their runner are not taken over` | For a minute or longer, the database has failed again and again, or this process has stood still, for example because it gets no CPU time. New turns run, except on a thread whose runner went away while it held it. Again every minute. |
| `a submit was withdrawn` | Other transactions had its thread locked for the whole time that the call had. Nothing was stored, and the caller was told `unavailable`. |
| `a submit could not be withdrawn` | The same, or the instance stopped, and the database couldn't be reached. The input may still become a turn, and the caller was told so. |
| `a write had to wait for too long and was given up` | Other writes had the thread or one of its tree locked, or used all connections for writes, for as long as the call could wait. `err` says which. Nothing was stored, and the caller was told `unavailable`. The database itself is there. If it is about connections and comes often, raise `pool_max_conns` in the URL of the database. |
| `a mistake in botcore was caught` | One look, thread or job failed because of a bug in botcore or in a driver. `doing` says at what, `stack` where in the code, and there is the `thread`, the `queue` or the `job` if it was about one. The rest goes on, and it is tried again as after any other failure, so a mistake that stays comes up again and again. A write that was stored has succeeded all the same, and live readers miss no event. Report it with the line. |
| `the database is lost`, `the database is back` | One line each per outage. Everything else that fails only because of the outage is counted in the second one. |
| `bus: this instance can't hear others`, `bus: can't tell other instances` | The connection for notifications broke. It is opened again by itself, and until then instances find things by polling. |
| `bus: messages that are not botcore's were ignored` | Something else sends on botcore's notification channel. `messages` counts them, and there is one line a minute. |
| `the tokens of open streams can't be checked`, `are checked again` | Between the two, a revoked token still has the streams it opened |

Monitoring (planned, #16; today botcore has its log, and the query above):
- One OpenTelemetry trace per turn, with a span per step and links to child turns.
- Numbers that show trouble first:
  - Age of the oldest ready turn, per tenant
  - Leases taken over, and writes refused by the epoch check
  - Steps ending in "outcome unknown"
  - Age of the oldest open Postgres transaction that may store events, as above
