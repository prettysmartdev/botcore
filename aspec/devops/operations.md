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
| `BOTCORE_BUS` | Server | `memory`, `poll`, `postgres`, or a NATS URL. By default `postgres` on Postgres and `memory` on SQLite. |
| `BOTCORE_LISTEN` | Server | Address to listen on |
| `BOTCORE_URL` | Runners, clients | Where botcore is |
| `BOTCORE_TOKEN` | Runners, clients | Service token |

A SQLite file is always written with its prefix: `sqlite:botcore.db` is relative to the working directory, and `sqlite:/var/lib/botcore/botcore.db` is absolute. `botcore migrate` creates the file. `botcore serve` doesn't, so a wrong path is an error and not an empty database. The file must be on a local disk, because all botcore processes that share it must run on one host. SQLite keeps two more files next to it, with `-wal` and `-shm` added to the name, and they belong to the database: back it up with SQLite's own tools or Litestream, not by copying the one file while botcore runs.

Other settings have a flag and a `BOTCORE_` variable of the same name. `botcore serve --help` lists them. These matter for runtimes, bridges and live readers:

| Variable | Default | Meaning |
|---|---|---|
| `BOTCORE_ASK_HOLD_LIMIT` | 15m | How long a question may hold a runner whose runtime can't park, before it fails |
| `BOTCORE_DELETION_REDELIVERY` | 1m | How long botcore waits for a runtime to confirm a deletion before it sends the notice again |
| `BOTCORE_OUTBOX_REDELIVERY` | 1m | How long an instance keeps the jobs it took from the outbox before another one may send them. After a crash they wait this long. One send may take a quarter of it. |
| `BOTCORE_POLL_INTERVAL` | 1s | How often an instance looks for new events for its live readers when the bus says nothing |

Connections to Postgres: each instance has a pool for calls, which has as many connections as the host has cores and at least 4, plus up to 3 for live readers and 2 for the `postgres` bus. `pool_max_conns` in the database URL sets the size of the pool. With hundreds of turns at once, give it 16 or more.

An embedded botcore takes the same settings under the same names, from the environment or wherever the program gets them. It has no use for `BOTCORE_LISTEN`, and needs `BOTCORE_TOKEN` only if the program puts it on a port.

Secrets:
- The database URL and service tokens come from the environment or a secret manager, never from the repository.
- Model keys belong to runners. botcore never sees them.

## Ongoing operations

Version upgrades/downgrades:
- Upgrade botcore first, then the runners.
- Protocol version 2 changed what the end of a turn means: the runner now keeps the thread. A version 1 runner would wait for work that never comes, so botcore refuses it instead of serving the previous version this once.
- A crashed or parked turn resumes only on the runtime version that started it. Keep old runners until their turns drain.

Database migrations:
- `botcore migrate` is a separate, explicit step. `botcore serve` refuses a schema version it doesn't know.
- botcore migrates only its own tables, never those of an app behind a bridge.

Backup and restore:
- The database is the only thing to back up.
- After restoring a logical dump into a new cluster, or a failover that lost commits, raise the store generation with `botcore generation raise`. It works on the database itself, so do it before the instances start. Readers then reload their threads instead of trusting old cursors. The same goes for a SQLite file that was replaced by an older copy.

Retention:
- Events are kept until their thread is deleted. Removing part of a log would mean the thread can't be rebuilt.

Monitoring:
- One OpenTelemetry trace per turn, with a span per step and links to child turns.
- Numbers that show trouble first:
  - Age of the oldest ready turn, per tenant
  - Leases taken over, and writes refused by the epoch check
  - Steps ending in "outcome unknown"
  - Age of the oldest open Postgres transaction
