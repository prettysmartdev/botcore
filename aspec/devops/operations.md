# Operations

## Installing and running
Installation:
- The `botcore` binary, the container image, or the Go server module embedded in a program.

Setup and run:
- Run `botcore migrate`, then `botcore serve`.
- Create a token for each service and runner. See [`uxui/setup.md`](../uxui/setup.md).

Environment variables:

| Variable | Read by | Meaning |
|---|---|---|
| `BOTCORE_DATABASE_URL` | Server | Postgres URL (`postgres://…`) or SQLite file (`sqlite:PATH`) |
| `BOTCORE_BUS` | Server | `memory`, `poll` or `postgres`. By default `postgres` on Postgres and `memory` on SQLite. |
| `BOTCORE_LISTEN` | Server | Address to listen on |
| `BOTCORE_URL` | Runners, clients | Where botcore is |
| `BOTCORE_TOKEN` | Runners, clients | The token to send |
| `BOTCORE_TOKEN` | Server | Optional. An admin token besides those in the database, for local use and the first start |

A SQLite file is always written with its prefix: `sqlite:botcore.db` is relative to the working directory, and `sqlite:/var/lib/botcore/botcore.db` is absolute. `botcore migrate` creates the file. `botcore serve` doesn't, so a wrong path is an error and not an empty database. The file must be on a local disk, because all botcore processes that share it must run on one host. SQLite keeps two more files next to it, with `-wal` and `-shm` added to the name, and they belong to the database: back it up with SQLite's own tools or Litestream, not by copying the one file while botcore runs.

Other settings have a flag and a `BOTCORE_` variable of the same name. `botcore serve --help` lists them. These are the limits, and what matters for runtimes, bridges and live readers:

| Variable | Default | Meaning |
|---|---|---|
| `BOTCORE_MAX_QUEUED` | 100 | How many unfinished turns one thread may have before a submit is refused as busy |
| `BOTCORE_MAX_TENANT_TURNS` | 10000 | How many unfinished turns one tenant may have, queued, running and parked, over all its threads, before a submit is refused as busy. All instances, and programs that use `server/submit`, need the same value |
| `BOTCORE_ASK_HOLD_LIMIT` | 15m | How long a question may hold a runner whose runtime can't park, before it fails |
| `BOTCORE_DELETION_REDELIVERY` | 1m | How long botcore waits for a runtime to confirm a deletion before it sends the notice again |
| `BOTCORE_OUTBOX_REDELIVERY` | 1m | How long an instance keeps the jobs it took from the outbox before another one may send them. After a crash they wait this long. One send may take a quarter of it. |
| `BOTCORE_POLL_INTERVAL` | 1s | How often an instance looks for new events for its live readers when the bus says nothing |

Connections to Postgres: each instance has a pool for calls, which has as many connections as the host has cores and at least 4, and one more, plus up to 3 for live readers and 2 for the `postgres` bus. `pool_max_conns` in the database URL sets the size of the pool. Transactions use all but one of its connections, so calls that wait for a lock leave one for heartbeats and token lookups.

An embedded botcore takes the same settings under the same names, from the environment or wherever the program gets them. It has no use for `BOTCORE_LISTEN`, and `BOTCORE_TOKEN` matters only if the program puts it on a port.

Secrets:
- The database URL and service tokens come from the environment or a secret manager, never from the repository.
- Model keys belong to runners. botcore never sees them.

## Ongoing operations

Tokens:
- `botcore token create`, `list` and `revoke` work on the database and need no running instance. See [`uxui/cli.md`](../uxui/cli.md).
- A revoked token is refused by every instance within 5 seconds, and the runners and live readers that are connected with it are cut off within that time.
- To replace a token, create the new one, give it to the service or runner, and revoke the old one. A runner that restarts with a new token is a new owner, so stop the old one first: it then gives its threads up.
- Give instances no `BOTCORE_TOKEN` in production once there is an admin token, because it can't be revoked.

Version upgrades/downgrades:
- Upgrade botcore first, then the runners.
- Protocol version 2 changed what the end of a turn means: the runner now keeps the thread. A version 1 runner would wait for work that never comes, so botcore refuses it instead of serving the previous version this once.
- A crashed or parked turn resumes only on the runtime version that started it. Keep old runners until their turns drain.

Database migrations:
- `botcore migrate` is a separate, explicit step. `botcore serve` refuses a schema version it doesn't know.
- botcore migrates only its own tables, never those of an app behind a bridge.

Backup and restore:
- The database is the only thing to back up.
- Raise the store generation with `botcore generation raise` when the database is not simply the one it was. It works on the database itself, so do it before the instances start. Readers then reload their threads instead of trusting old cursors. One raise too many costs only that reload.

| What happened | Raise? |
|---|---|
| A dump was restored, into another cluster or the same one | Yes |
| Logical replication moved the database to another cluster | Yes, after the switch |
| `pg_upgrade` | Yes |
| Restore to a point in time, or of a disk snapshot | Yes |
| A standby was promoted, and may have lacked commits (asynchronous replication) | Yes |
| A standby was promoted that had every commit (synchronous replication) | No |
| Postgres restarted or crashed and came back on the same disk | No |
| A SQLite file was replaced by an older copy | Yes |

- When the database is in another cluster than at the last raise, botcore refuses live reads until the next one and logs why. Turns go on. `pg_upgrade` makes another cluster in this sense. botcore can't notice the other cases: without a raise, readers can miss events silently.

Retention:
- Events are kept until their thread is deleted. Removing part of a log would mean the thread can't be rebuilt.

Long transactions on Postgres:
- While a transaction that has written or locked rows is open, no subscription gets the events that were stored after it began. This counts for the whole Postgres cluster: other databases and other programs too, and transactions that were prepared and never finished. The events arrive once it ends, in order and with none missing. Early text, page reads, submits and the turns themselves are not held back, also not by a transaction in which an app has submitted. A transaction that only reads doesn't matter. SQLite doesn't have this limit.
- Set `idle_in_transaction_session_timeout` for every role in the cluster, for example to `10s`. It ends sessions that began a transaction and forgot it.
- Limit how long a transaction may take: `transaction_timeout` from Postgres 17 on. Postgres 16 has only `statement_timeout`, which limits each statement. Run migrations, index builds and bulk writes that need longer in small parts or at a quiet time.
- Alert when the oldest such transaction is older than a few seconds. This gives its age, and `pid`, `datname` and `usename` of the first row say whose it is:

```sql
SELECT now() - xact_start AS age, pid, datname, usename, state
FROM pg_stat_activity WHERE backend_xid IS NOT NULL ORDER BY age(backend_xid) DESC;
```

- `pg_prepared_xacts` has the prepared ones, which `pg_stat_activity` doesn't show.
- botcore logs a warning that contains `holds up stored events` after 10 seconds, and again every minute. Alert on that too.

Monitoring:
- One OpenTelemetry trace per turn, with a span per step and links to child turns.
- Numbers that show trouble first:
  - Age of the oldest ready turn, per tenant
  - Leases taken over, and writes refused by the epoch check
  - Steps ending in "outcome unknown"
  - Age of the oldest open Postgres transaction that has written, in the whole cluster
