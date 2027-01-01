# Operations

## Installing and running
Installation:
- The `botcore` binary of a release, from GitHub, `go install`, npm or the container image, or the Go server module embedded in a program. [`uxui/setup.md`](../uxui/setup.md) has them all. Until the first release is tagged, `make build` in a clone makes the binary.
- `botcore version` says which one runs.

Setup and run:
- Make the installation key once, with `botcore init` or `botcore key create`, and give the same one to every instance.
- Run `botcore migrate`, then `botcore serve`.
- Create a token for each service and runner. See [`uxui/setup.md`](../uxui/setup.md).

Environment variables:

| Variable | Read by | Meaning |
|---|---|---|
| `BOTCORE_DATABASE_URL` | Server | Postgres URL (`postgres://…`) or SQLite file (`sqlite:PATH`). In the user, the password and the name of the database of a URL, `@` is written as `%40` and `/` as `%2F`. |
| `BOTCORE_INSTALLATION_KEY_FILE` | Server | The path of a file with the installation key. No instance starts without a key, and all on a database need the same one. `botcore init` or `botcore key create` makes it. Only botcore's user should be able to read the file. |
| `BOTCORE_INSTALLATION_KEY` | Server | The installation key itself, in place of the file. Both together are an error. The file is better: whoever can read the environment of the process can read this. |
| `BOTCORE_BUS` | Server | `nats`, `postgres`, `memory` or `poll`: how instances tell each other of news. By default `nats` on Postgres and `memory` on SQLite, where `nats` is refused. Only `nats` brings live text from other instances at once. With the others it comes about a second later, with the stored text. Give all instances on a database the same one. |
| `BOTCORE_BUS_LISTEN` | Server | Where the bus `nats` takes the connections of the other instances, by default `:6222`. Only they need to reach it, and nobody else should: see [`security.md`](../architecture/security.md). Several instances on one machine need a port each, and with port 0 each takes a free one. |
| `BOTCORE_BUS_ADVERTISE` | Server | Where the other instances reach the bus of this one, as `host:port`. By default the host of `BOTCORE_BUS_LISTEN`, or else an address of the machine that isn't local to it, and the port that it listens on. An IPv6 address may come without brackets, as in `fd00::5:6222`: the port is what follows the last colon. |
| `BOTCORE_BUS_ENCRYPT` | Server | `true` has the bus `nats` seal each message once more inside of its mutual TLS. By default `false`. Instances with different values hear each other, and each sends as its own value says, so it can be changed one instance after the other. Other buses carry no content. |
| `BOTCORE_LISTEN` | Server | Address to listen on |
| `BOTCORE_TLS_CERT`, `BOTCORE_TLS_KEY` | Server | Optional. PEM files with a certificate, followed by those that signed it, and its private key. Then botcore serves TLS on that address and nothing else. Both or neither. botcore looks at the files again every 10 seconds at most, when somebody connects, so a renewal needs no restart. While the new files don't work, end in the middle of a certificate or don't fit together, it goes on with the certificate it has, and the log says so. |
| `BOTCORE_TOKEN` | Server | Optional. An admin token besides those in the database, for local use and the first start. At least 16 bytes, and not the token of `botcore dev` |

The SDKs read no environment variables. A runner or an app gives them the URL and the token in the configuration, from wherever it keeps its secrets. The programs in `example/` and those of `botcore new` read `BOTCORE_URL` and `BOTCORE_TOKEN` for that, and a program of your own can do the same. `botcore doctor` and `botcore tui` read the two in the same meaning.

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
| `BOTCORE_WAIT` | 0s | For how long `botcore serve` goes on trying to reach a database that it can't reach at the start. With 0 it tries once. The flag is `--wait`, and botcore's chart always sets that. It is for a new pod, whose first connections can be refused. A wrong password or tables of another version aren't waited for |
| `BOTCORE_DRAIN_DELAY` | 0s | How long an instance goes on taking calls after it was told to stop, while `/readyz` already says no. Behind a load balancer it should be longer than that takes to notice. See "Stopping". |
| `BOTCORE_STOP_TIMEOUT` | 15s | How long the stop may take after that, at least 1s. It also holds if the database hangs. |
| `BOTCORE_OPS_LISTEN` | | Address for `/livez`, `/readyz` and `/metrics`. Without it they are at the address of `BOTCORE_LISTEN`, and with it only here. It has no TLS and no token. |
| `BOTCORE_METRICS_TENANT_LABELS` | true | Whether metrics have a label for the tenant. Set it to false if there are more than some hundred tenants |
| `BOTCORE_TRACE_BACKGROUND_RATIO` | 0.01 | The share of the work that belongs to no turn, such as the sweep, that is traced, from 0 to 1, if traces are exported |
| `BOTCORE_DB_POOL_SIZE` | | How many connections to Postgres the pool for calls may have. It wins over `pool_max_conns` in the database URL. Set one of the two wherever several instances share a Postgres, because the size goes by the cores of the host otherwise. See below. |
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

Connections to Postgres: each instance has a pool for calls, which has as many connections as the host has cores and at least 4, and one more, plus up to `BOTCORE_CATCH_UPS` and one more for live readers. The bus `postgres` takes 2 more, and `nats` none. `BOTCORE_DB_POOL_SIZE`, or else `pool_max_conns` in the database URL, sets the size of the pool. So with a pool of 8 an instance has at most 13: 8, and 5 for live readers. With the bus `postgres` it is 15. Transactions use all but one of its connections, which is left for heartbeats and token lookups, and those that don't come from a runner use three quarters of them at most. A write that waits for a thread that is locked has no connection between its tries, and neither has a submit, however long it waits. Only one per instance waits in Postgres itself, once it has tried for long enough. botcore asks for TCP keepalives on them after 15 seconds of silence, so that one to a host that vanished is closed within about half a minute.

An embedded botcore takes the same settings under the same names, from the environment or wherever the program gets them. The installation key can also come as a value, in `server.Options.InstallationKey`, which wins over the two settings. The package `server/installation` makes and reads such keys. It has no use for `BOTCORE_LISTEN`, `BOTCORE_OPS_LISTEN` and the TLS files, and `BOTCORE_TOKEN` matters only if the program puts it on a port. With the bus `nats` it listens at `BOTCORE_BUS_LISTEN` like any other instance.

A misspelt setting doesn't start with the default:
- Names that begin with `BOTCORE_` belong to botcore. The binary refuses one that is no setting, says which name it probably means, and lists every wrong one at once. The settings are what `botcore serve --help` lists.
- A setting that is there but empty is refused too, except `BOTCORE_TOKEN`, where empty means that there is none.
- These are left alone: `BOTCORE_URL`, because one file of variables can serve botcore and its runners. Names that begin with `BOTCORE_TEST_`, which only botcore's own tests read. And what Kubernetes sets for a service called `botcore` or `botcore-…`, such as `BOTCORE_SERVICE_HOST` and `BOTCORE_PORT_8080_TCP`.
- An embedded botcore sees only the names that it asks for. A program that takes the settings from its environment calls `server.CheckEnviron(os.Environ())` first.

Secrets:
- The installation key, the database URL and service tokens come from the environment, a file or a secret manager, never from the repository.
- Model keys belong to runners. botcore never sees them.

### Behind a pooler

botcore works through PgBouncer, which the [Helm chart](../../docs/kubernetes.md#the-pooler) can bring. This was tried with PgBouncer 1.26 and Postgres 16:

| `pool_mode` | `BOTCORE_BUS` | |
|---|---|---|
| `transaction` | `nats` | Works, and saves connections. The bus doesn't go through the pooler: the instances must reach each other at its port. It needs `max_prepared_statements` above 0, which is the default since PgBouncer 1.24 |
| `transaction` | `poll` | Works in the same way, without a port between the instances. News from other instances comes after `BOTCORE_POLL_INTERVAL` at most |
| `transaction` | `postgres` | Don't. `LISTEN` needs a session of its own. Nothing fails, and `botcore_bus_listening` says 1, but no news arrives, so readers get events only after a second, as with `poll` |
| `session` | `postgres` | Works. Every connection of botcore holds one to Postgres, so it saves none. The pool has to be as large as all of them together, or instances wait for each other |
| `statement` | any | Doesn't work: botcore uses transactions |

- Prepared statements: botcore's are prepared by the driver. With `max_prepared_statements = 0` in the mode `transaction` most calls fail, with the codes 42P05 and 26000 in the log.
- Advisory locks: botcore only takes those that end with their transaction, so any mode will do.
- `botcore migrate` works through a pooler in the mode `transaction`. Still run it on Postgres itself: a pooler can end a client that waits long, and a migration may have to.
- A Postgres schema that is chosen in the URL or with `PGOPTIONS` depends on the version of PgBouncer. 1.26 passes it on. Safer for all of them is `ALTER ROLE … IN DATABASE … SET search_path = …`, with a role for each installation.
- When an instance of the pooler stops, the calls that use it fail as unavailable, and the SDKs repeat those that are safe to repeat. The log says that the database is lost and is back, a second apart.

### TLS to Postgres

Postgres chooses the key exchange, and by default it takes only curves that NIST has deprecated. botcore accepts those, because a Postgres with its own defaults couldn't be reached otherwise. To do better, change Postgres:

- Version 18, built with OpenSSL 3.5 or later: `ssl_groups = 'X25519MLKEM768:secp384r1'`.
- Before that: `ssl_ecdh_curve = 'secp384r1'`.
- A certificate for P-384 or RSA with 3072 bits or more, and `sslmode=verify-full` in the URL. A managed Postgres decides this itself.

### Behind a proxy

What a proxy or a gateway in front of botcore has to do:

- Speak HTTP/2 to botcore, with TLS if botcore has a certificate and as h2c if not. It isn't needed: every call is a plain one or a stream from the server, so all of them work over HTTP/1.1, which is what the SDK for TypeScript speaks, and that for Go without TLS. But with HTTP/2 the streams of many readers and runners share a few connections.
- Pass on each message as it comes, and set no limit on how long a call takes or how large a stream gets.
- Leave a stream alone on which nothing comes. botcore sends a runner something every 10 seconds, and a BFF sends a browser something every 15. But a reader of a quiet tenant gets nothing until something happens, and many proxies end such a stream after a while.
- When a stream breaks because an instance stops, the connection is lost or a proxy ends it, the SDKs connect again and go on after the last event that they have seen, without a gap or a repeat. That is also so if the proxy resets the stream with `INTERNAL_ERROR`, as Envoy does at a limit of its own. An error that botcore returns is a message in the stream, so the SDKs tell the two apart, and an internal error of botcore still ends a subscription. A limit costs a new connection and a moment without news each time, so it is better to have none. Without settings, a route of Envoy ends every stream after 15 seconds.
- Go by `/readyz` at `BOTCORE_OPS_LISTEN`, and give no session to an instance: every call can go to any.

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
- **An upgrade that changes the schema is a full downtime.** Stop all instances, run `botcore migrate`, start the new ones. From the first step to the last no instance answers: submits, answers and page reads fail, live readers wait, and no turn goes on. Nothing stored is lost. Runners and readers of the SDK connect again by themselves. A runner stops a turn that still runs once it couldn't renew its lease for two thirds of `BOTCORE_LEASE_TTL`, which is 20 seconds by default. So after a longer downtime such a turn is taken over from its journal, or fails if its runtime can't replay. A turn that has finished meanwhile is safe: its runner goes on trying to store the result, and the new instances leave it 15 seconds for that, or one lease if that is shorter. Turns that lost their runner go on after that time.
- An upgrade that leaves the schema alone needs no downtime: replace the instances one after the other. `botcore migrate --check`, run with the new version, says which of the two it is and changes nothing.
- Upgrade botcore first, then the runners.
- Protocol version 2 changed what the end of a turn means: the runner now keeps the thread. A version 1 runner would wait for work that never comes, so botcore refuses it instead of serving the previous version this once.
- A crashed or parked turn resumes only on the runtime version that started it. Keep old runners until their turns drain.

On Kubernetes, the operator does these steps:
- A changed `image` of a `Botcore` first starts a Job with `botcore migrate --check` of the new image. If the tables are right, the instances are replaced one after the other. If not, all of them stop, and `botcore migrate` runs once no pod is left. If a pod is there that should have ended before, as on a node that was lost, nothing stops, and the condition has the reason `InstanceSurvives`. A downgrade below the schema is refused, and nothing changes.
- The Jobs and the new instances wait up to 30 seconds for the database, because some networks refuse the first connections of a new pod.
- A migration that fails is tried again until it works, and no instance runs until then. A Job tries 7 times with longer and longer pauses, and a minute after it gave up there is a new one. One that takes longer than `migration.activeDeadlineSeconds`, 30 minutes by default, is stopped and counts as failed. The versions that it has finished stay, and so do the transactions of a version that has several.
- It never runs more instances than `maxConnections` allows. The condition `ConnectionBound` has the numbers.
- Before you restore a database, set `suspend` to true. After the restore, set it back. The operator asks what the tables are, and stores the tokens again that the backup doesn't have. Tokens that were revoked since the backup are valid again, so [revoke them again](../../docs/kubernetes.md#after-a-restore).
- A `RunnerPool` is scaled by the metrics of one instance. An instance tells at most 600 runtimes apart there. If a pool's runtime is among the others, the pool keeps its size, and says so in its condition `Scaling`.
- [The operator](../../docs/kubernetes.md#the-operator) has the conditions, the Events and what to do about each.

Agent hosts on Kubernetes, which are experimental. [The guide](../../docs/kubernetes-agent-hosts.md) has the commands, and [Infrastructure](infrastructure.md#agent-hosts-on-kubernetes) the reasons:
- **Drain.** When a pod is told to stop, its runner takes no new turns and gives up idle threads. Running turns have `drain.timeout` to end (`finish_timeout` of the runner). Those that are left are told to stop, and are handed back or fail, by their runtime. Then the runner cancels every command that still runs in a session of a botcore thread, and waits until awman says that it has ended. Only then does it exit, and awman after it.
- The time after `drain.timeout` has a bound: 80 seconds, of which up to 30 are for awman to end the last commands. The grace period is `drain.timeout` and 90 seconds, 570 by default. If something cuts it short, the pod is killed with its sandboxes, and its threads go to other hosts when their leases have run out.
- **A time limit on turns** (`turn_timeout` of a runtime) is off unless it is set. When a turn reaches it, the runner cancels the command, and the turn fails with an error that names the limit, also with a journal. It is for sandboxes that hang, which awman doesn't notice. It stops real turns that take longer just the same, so it has to be well above the longest one.
- **The disk.** With `disk_path` and `disk_min_free`, a host with less space than that behaves as if it was told to stop, but doesn't exit. It looks every 10 seconds, and connects again by itself when there is a tenth more than the limit, so that it doesn't go back and forth. With too little at the start it waits. If it can't tell the space at the start, it ends with an error.
- **`botcore-awman doctor`** makes the checks that `run` makes before it takes work, and the one of the disk. It prints a line for each, which begins with `ok`, `failed` or `skipped`, and ends with 1 if one fails. It doesn't look whether botcore can be reached. It takes no lock and touches no command, so it can run beside the runner. It is the readiness probe of the pod.
- **A pod that shows its memory at the limit is healthy.** Most of that is file cache from the disks of the guests. The sign of trouble is `OOMKilled`.
- **A memory limit that is too low kills awman and all sandboxes of the pod at once**, whichever grew last. With the same slots it happens again. The chart refuses such a limit, and no repository's own configuration can make a guest larger than it has reckoned with.
- **What awman 0.15.3 does after it was killed:** it doesn't run a turn's command again once its agent has started, and the turn fails (`execution_lost`). It does start one that had not got that far. The runner then stops it, and the turn fails. A plain command, as in the trial, is run again.
- awman must not be restarted to repair something while turns run: every sandbox ends with it.
- A new token is a new Secret in the namespace of the hosts and a restart of them, before the old token ends. The operator does neither.

Stopping:
- `botcore serve` stops on SIGTERM and SIGINT, and an embedded botcore when the context of `Run` ends. Both do the same. From the first moment on, `/readyz` says that botcore is stopping.
- First comes the drain, if `BOTCORE_DRAIN_DELAY` is set. For that long everything goes on as before: calls are answered, streams stay, runners get turns. Load balancers have that time to send new calls elsewhere. Every answer tells the client to close its connection, or with HTTP/2 to open no new calls on it, so that its next call can go to another instance. The drain ends early if a part of botcore fails, or if a newer botcore migrates the database meanwhile.
- Then it stops, in this order:
  1. The engine takes no new work. A thread that it has just claimed for a runner is handed over or given back first, for which it has 3 seconds.
  2. New calls are refused with status 503, and the port closes.
  3. The streams of runners and live readers end as unavailable. Turns that were offered on them and not accepted go back at once, uncounted. That may take 2 seconds, for example while another program locks the database. What isn't given back by then is offered again once its lease has run out, 10 seconds after the offer at most. The SDKs connect again at once, to another instance if there is one. Readers go on after the last event that they had.
  4. Submits that wait for their thread are taken back and answered as unavailable at once. The other calls that are open have 3 seconds to finish, or a quarter of `BOTCORE_STOP_TIMEOUT` if that is less. Those that are left are cut off, and the SDKs repeat them.
  5. It waits for the engine and for the bridges.
  6. It tells the other instances what the last calls have done, and gives that a second at most. If it fails, they find it a little later by themselves.
  7. It ends the reads that calls shared, such as the one that looks for revoked tokens, waits for them, and closes the database.
  8. `botcore serve` sends the spans and metrics that are left to the collector, if it has one, and gives that 2 seconds at most. An address of `BOTCORE_OPS_LISTEN` closes after that, so `/livez` answers until the end.
- That takes a few milliseconds if nothing hangs, and never longer than `BOTCORE_STOP_TIMEOUT`. If the database doesn't answer, or a bridge doesn't return, botcore logs an error that contains `ends without waiting any longer`, does the last step, and ends. Nothing that was stored is lost by that, and no commit is stored in part.
- So the process is gone after `BOTCORE_DRAIN_DELAY` and `BOTCORE_STOP_TIMEOUT` together. Send no SIGKILL before that, and leave some seconds more. In Kubernetes, `terminationGracePeriodSeconds` is the sum of the two and 5.
- Choose `BOTCORE_DRAIN_DELAY` by the load balancer: the time between two of its checks, times how many must fail, and some seconds for the news to get around. 10s goes with Kubernetes and a check every 5 seconds that may fail once. A `preStop` hook that sleeps isn't needed: it would leave `/readyz` at yes meanwhile, clients would keep their connections, and the container image has no program to sleep with.
- Another signal changes nothing. A signal while botcore still starts ends it at once.
- It also stops if its port or the engine fails, without a drain. Then `botcore serve` ends with code 1 and says why. After a SIGTERM the code is 0, also if calls were cut off or something hung, unless something else failed. A SQLite file that can't be closed, because something still reads or writes it, is such a failure: the log says so, and the `-wal` and `-shm` files may stay. Nothing committed is lost, and the next start takes them up.
- Without a drain, a proxy that goes by `/readyz` can send it a few calls that are refused. The SDKs repeat those that are safe to repeat.
- Runners go on with their turns meanwhile, if another instance answers before their leases run out. So instances behind one address can be restarted one after the other, and no turn fails and no reader misses an event. Wait until each is ready before the next one stops. That is tested with two instances on one Postgres behind a load balancer, with both SDKs, while clients submit, turns run and stream text, readers follow and a question waits.
- A runner stops in its own way, which is in [`agents.md`](../genai/agents.md). Its turns go to other runners at once, whether they had begun there or not, and that counts as no attempt the first 10 times since the turn last parked. After that each time counts, so a turn that makes its runners stop fails in the end. A turn that lasts longer than that many deploys of its runners needs a `FinishTimeout` or a higher `BOTCORE_MAX_ATTEMPTS`.

Database migrations:
- `botcore migrate` is a separate, explicit step. `botcore serve` refuses a schema version it doesn't know, and says what to do: migrate if the schema is older, and use a newer botcore if it is newer, because a schema never goes back.
- The first version is 100. The layouts below it are from before the first release, and there is no upgrade from them. `botcore migrate` and `botcore serve` refuse such a database and change nothing in it. Use a new, empty database or Postgres schema, or drop botcore's tables, and run `botcore migrate`.
- Version 101 adds what the lists of threads and runners need: the table `runners`, two indexes on `threads`, of which one replaces an older one, one on `turns`, and the table `installation` with the key of the page tokens, which version 106 takes out again. Building the indexes reads both tables whole, so it takes longer the more threads and turns there are. On Postgres:
  - It begins by waiting for the transactions that have written to `threads` or `turns`, or have locked rows there. From then on, nobody can write to either until it is done, and everybody can read. A write that comes meanwhile waits, and fails as unavailable if that takes longer than it may.
  - Then it drops the old index on `threads`, in a transaction of its own. That waits for everybody who has read `threads` in a transaction that is still open, and until it has it, new reads and writes of `threads` wait too. The rest takes a moment. That comes after the later versions, whose tables are there by then. If it is interrupted, the database is at the newest version and works, and the next `botcore migrate` drops the index.
  - It doesn't get into the way of a transaction that has read or locked threads and writes them later. Only one that writes to `turns` first and to `threads` after that can end in a deadlock with it. botcore has none. Postgres then ends one of the two, and if that is the migration, nothing has changed and it can be run again.
  - `botcore dev --postgres URL` migrates too, at its start: point it only at a database whose other users can take that.
- Version 102 adds a column for the trace of a turn to `inbox`, `turns` and `signals`. It changes no row, so it takes a moment however large the tables are. On Postgres:
  - Each table is changed in a transaction of its own. That waits for everybody who has used the table in a transaction that is still open, also only to read it. Until it has the table, new reads and writes of it wait too, and after that for a moment. So a long transaction on one of the three holds up everybody else who needs it. End such transactions first.
  - While it waits for one table it has none of the others, so it can't end in a deadlock with somebody who uses several.
  - If it is interrupted, the database is still at version 101, and the next `botcore migrate` does the rest.
- Version 103 adds the table `known_names`, with the names of tenants and runtimes and their identifiers in the metrics, the table `known_runtimes`, with the runtimes that the threads of each tenant have or had, and a trigger on `threads` that stores both for each new thread. On Postgres:
  - To add the trigger, it waits for every transaction that has written to `threads` and is still open. Whoever wants to write there after that waits too, until it is done, and everybody can read. Once it has the table, that takes a moment. So end long transactions first.
  - The trigger also works for an instance of an older version that was running when the migration came and still is. So no thread is missed, whether it was there before, in a transaction that was open, or comes from such an instance later. It also stores names again that a restore took away.
  - `botcore migrate` goes through the threads only this once. If somebody deletes rows of `known_runtimes`, a tenant doesn't see such a runtime until its next thread with it.
  - All of that is one transaction. After it, the migration goes once through all threads that are there and stores the runtimes of each tenant, 1000 threads in a transaction. With a million threads that took 11 seconds. It only reads `threads`. Whoever creates a thread waits only if the tenant has no other with this runtime and that transaction is just storing the two.
  - If it is interrupted before the end of that, the database is still at version 102, and the next `botcore migrate` does it again.
  - Then it stores the names of the threads that are there. It jumps from name to name in two indexes, so the time goes by how many tenants and runtimes there are and not by how many threads: with 300,000 threads of 100,000 tenants it took 3 seconds. It only reads `threads`, and it stores 1000 names at most in one transaction. Whoever creates a thread with a name that it is just storing waits for that transaction, which took less than 50 ms.
  - At its end, every `botcore migrate` looks for names that are missing in the same way. It stores each with a new identifier. If it is interrupted there, the next one does the rest.
- Version 104 adds two columns to `turns`: how often a runner that stopped has handed the turn back, and whether it had run by then. It changes no row, so it takes a moment. On Postgres it waits for everybody who has used `turns` in a transaction that is still open, and holds up others meanwhile, as version 102 does.
- Version 105 adds the table `instances`, where the instances find each other for the bus. It changes no other table and waits for nobody, so it takes a moment.
- Version 106 takes the installation key out of the database. It makes the table `installation` anew, with only a check value of the key, which the first instance that starts stores. It gives each name in `known_names` a random identifier in place of the one that was made with the old key, and has the trigger of version 103 make one for each new name. On Postgres it drops the function `botcore_name_id`. It changes each row of `known_names` once and no other table, so the time goes by how many tenants and runtimes there are.
  - Before you start the new instances, make a key with `botcore init` or `botcore key create`, and give it to every instance. `botcore migrate` needs none. The old key isn't carried over, and copies of the database from before still have it, but nothing uses it any more.
  - Page tokens that were given out before are `invalid`, so a list that somebody is paging through begins again. The identifiers of tenants, runtimes and runners in the metrics and the traces change this once, so a dashboard or an alert that names one needs the new one.
- Version 107 changes no table. On Postgres it has autovacuum count the rows of `turns` and `threads` again after 2000 changes, whatever the size of the table, because Postgres picks wrong plans for the looks at unfinished turns with old statistics. It waits for an `ANALYZE` or a `VACUUM` of the two that is running, and holds up no other use of them.
- On Postgres each version has at least one transaction of its own. If one fails, those before it stay, and `botcore migrate` says which ones they are. A database that was empty gets all of them or none.
- **Which versions can run side by side.** botcore compares the version of the tables with the one that it was built for, and only the same one will do. It doesn't compare the versions of botcore.
  - `botcore serve`, a program that embeds botcore, and every command that opens the database check it when they start. They refuse tables that are older or newer. `botcore migrate` refuses only newer ones.
  - An instance that runs looks every 5 seconds. If a newer botcore has migrated the database, it stops working for good a second later: it takes no turns, ends its streams and answers every call with `unavailable`. It doesn't end, so that it can be seen: `/readyz` says `this instance is older than the database's tables`, the metric `botcore_schema_outdated` is 1, and the log has one error. Replace it.
  - A `Submitter` of `server/submit` checks it until it was right once, and never again.
  - **Two versions of botcore with the same version of the tables may run side by side.** So the instances of one can be replaced by those of the other, one after the other. `botcore version --json` has the version of the tables as `schema_version`, and `botcore migrate --check` compares it with the database.
  - That is a rule for whoever changes botcore: a change to what instances tell each other over the bus, or to what they store for each other, needs a new version of the tables, unless both versions can live with it. An instance skips a message on the bus that it can't read. What was in it, it finds in the database a little later. Nothing compares the versions of botcore.
  - A test runs two instances with different version stamps side by side. They are built from the same source, so it shows that nothing goes by the stamp, and not that two releases get on.
  - With another version of the tables, stop all instances of the old version, migrate, and start the new ones, which is the downtime above. What an old instance does in the seconds until it notices the migration is not tested. Only the names of version 103 are made for one that goes on.
- On Postgres, two `botcore migrate` for one schema go one after the other. Installations in other schemas of the same database don't wait for them.
- botcore migrates only its own tables, never those of an app behind a bridge.

Another installation key, because the old one is lost or somebody has seen it:
- It is a downtime. Instances with different keys don't let each other in, and one with another key than the database's doesn't start, so the key can't be changed one instance after the other.
- Stop all instances. Set the new key in place of the old one, and run `botcore key replace` with it. It refuses while an instance was alive within the last 10 seconds. Then start all instances with the new key.
- No thread, message or token is lost. Tenants and runtimes keep their identifiers in metrics and traces. As after version 106, page tokens are `invalid`.
- On Kubernetes, stop the instances with `suspend`. A new key in the Secret alone replaces the instances one after the other, and the first new one ends, because its key isn't the database's. The old ones go on. [The guide](../../docs/kubernetes.md#another-installation-key) has the steps.

Clocks:
- The clocks of the machines may differ. On Postgres, everything on which instances have to agree is timed by the database's clock: leases, when a turn or a job is due, which runners are connected, the times in the log, and how long a turn has waited, in the metrics too.
- An instance and a runner use their own clock only to measure how long something took or to wait, and that doesn't change when the clock is set: the drain and the stop, timeouts and pauses, how old a cached token is, and when a runner renews its leases. botcore gives a runner a lease as a duration and not as a time. The runner counts from before it asked, so it stops too early rather than too late.
- What does change with a wrong clock is only what is shown: the times in the logs and of spans, and `botcore_feed_lag_seconds`.
- After a failover the clock is that of the new primary. If it is ahead by more than a lease, threads look as if their runners were lost. They are taken over then, and the late results are refused as always. If it is behind, a lost runner is noticed that much later.
- When several instances notice a promotion at once, one of them raises the store generation, and the others see that it is done. So readers load their threads again once.

Backup and restore:
- The database is the only thing to back up regularly. The installation key isn't in it and never changes by itself: keep one copy of it in a safe place, and not with the backups. A database that was restored or copied needs the same key. With another one, no instance starts until `botcore key replace` has stored it.
- The identifiers of tenants and runtimes in metrics and traces are in the database, and so in its backups. After a restore, a name that was stored after the backup gets a new one, and in a new database every name does. So look at the dashboards, alerts and autoscalers that name one. For up to 10 minutes, an instance that ran during the restore can still show an identifier that the database no longer has.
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
- The metric `botcore_feed_oldest_transaction_seconds` has the age of the oldest one, without the query. It is missing if botcore's role may not see it, which is so if the instances have different roles.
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
| `botcore is not ready`, `botcore is ready again` | What `/readyz` says has changed, with the `reason`. botcore looks only when somebody asks. |
| `telemetry could not be recorded or sent` | The collector is away or refuses what it gets, or a metric couldn't be read. One line a minute, with how many `more` there were. The work goes on. |
| `BOTCORE_TOKEN is set` | At the start: there is an admin token that nobody can revoke |
| `there is no token` | No `BOTCORE_TOKEN`, and none in the database that isn't revoked. `botcore serve` looks at the start, an embedded botcore at the first call that isn't made in memory. |
| `is about to stop, and still takes calls` | The drain has begun, `for` as long as `BOTCORE_DRAIN_DELAY` says |
| `ends without waiting any longer` | At the end: something still hung after `BOTCORE_STOP_TIMEOUT`, such as the database |
| `a newer botcore has migrated the database` | This instance is too old and does nothing any more. Replace it. |
| `botcore is serving`, `botcore is stopping`, `botcore has stopped` | The start and the end. The last one comes once the database is closed. If a part failed, the second one is an error and says `because a part of it failed`. |
| `http: ` | At a warning: what Go's HTTP server has to say about a connection, such as a TLS handshake that failed |
| `the TLS certificate can't be read again` | The files of `BOTCORE_TLS_CERT` and `BOTCORE_TLS_KEY` have changed and don't work, end in the middle of a certificate, or don't fit together. The certificate from before is still used. Once per cause. |
| `calls took too long and were cut off` | At the end: with how many. Their callers repeat them. |
| `calls that were cut off go on` | At the end: such a call didn't return either, and botcore closes the database without it |
| `a runner has connected`, `a runner has left` | With the runner, the id of its token, its runtimes and tenants. `why` is there if its token was revoked. |
| `a token was refused` | With the address and why: `wrong`, `unknown` or `revoked`. One line a minute for each address and reason, with how many there were since the last one. A call without any token is not logged. |
| `a spawn was refused` | A turn wanted a child on a runtime that its runner's token doesn't allow. With the child's `runtime`, also for a bot, the thread, the runner and its token. If it should be allowed, give the runner a token that also has `--spawn` with that runtime: a token can't be changed. The turn itself is only told that the runtime may not be spawned. |
| `another one takes it over` | A turn lost its runner and goes on with another one |
| `did not accept the turn that it was offered` | A runner let an offer lapse, or lost its stream with one more than once. The turn is offered again, to another runner if there is one, and nothing is counted. If one runner comes up again and again, it is stuck or can't reach botcore. |
| `for the last time and has failed` | A turn lost its runner as often as `BOTCORE_MAX_ATTEMPTS` allows, or its runtime can't replay. A runner that stopped in order counts only after 10 such returns of the turn |
| `no runner that is connected here serves its runtime` | A turn has been waiting for `BOTCORE_NO_RUNNER_AFTER`, and this instance has no runner for its runtime and tenant. `connected` has the runtimes that it has runners for. Again every minute. With several instances, the runner can be at another one and busy. Turns that waited already when the instance started aren't noticed. |
| `a turn started`, `a turn waits for an answer or for its children`, `a turn ended` | Only in `botcore dev`, and in an embedded botcore whose logger has the debug level. With the thread, the turn, the tenant and the runtime. The last one has the `status`, the `duration` if this instance also started the turn, and `error_bytes`, the size of the error, if there is one. The error itself comes from the runtime, so it is only in the thread's log. |
| `turns that lost their runner are not taken over` | For a minute or longer, the database has failed again and again, or this process has stood still, for example because it gets no CPU time. New turns run, except on a thread whose runner went away while it held it. Again every minute. |
| `a submit was withdrawn` | Other transactions had its thread locked for the whole time that the call had. Nothing was stored, and the caller was told `unavailable`. |
| `a submit could not be withdrawn` | The same, or the instance stopped, and the database couldn't be reached. The input may still become a turn, and the caller was told so. |
| `a write had to wait for too long and was given up` | Other writes had the thread or one of its tree locked, or used all connections for writes, for as long as the call could wait. `err` says which. Nothing was stored, and the caller was told `unavailable`. The database itself is there. If it is about connections and comes often, raise `BOTCORE_DB_POOL_SIZE`. |
| `a mistake in botcore was caught` | One look, thread, job or call failed because of a bug in botcore or in a driver. `doing` says at what, `stack` where in the code, and there is the `thread`, the `queue` or the `job` if it was about one. The rest goes on, and it is tried again as after any other failure, so a mistake that stays comes up again and again. A write that was stored has succeeded all the same, and live readers miss no event. Report it with the line. |
| `the database is lost`, `the database is back` | One line each per outage. Everything else that fails only because of the outage is counted in the second one. |
| `the identifiers of names can't be read` | The database didn't answer within a second. `names` counts those that go without one in metrics and spans. It is asked again a second later at the earliest. |
| `bus: this instance is alone on the bus`, or `can't hear` some of the `other instances that are alive` | With `nats`: the database shows instances that this one doesn't hear. It finds things by polling until it hears them, and live text from them comes with the stored text. The line names the port. `address` is where the others look for this instance, and `unreachable` has the addresses of those that it can't hear. Let the instances reach each other at that port, set `BOTCORE_BUS_ADVERTISE` if the address is a wrong one, and give all of them the same `BOTCORE_BUS`. |
| `bus: this instance hears all other instances again` | The end of that |
| `bus: this instance can't run its NATS server` | It can't listen at `listen`, for example because another program or instance has the port. `err` says why. It tries again by itself, and polls meanwhile. |
| `bus: this instance can't read which instances are alive` | The database is away. The connections to other instances stay as they are. |
| `another installation key than the one that the database was set up with` | At the start, after `botcore serve:`. This instance has a wrong key, and ended with the exit code 7 before it served. Trying again doesn't help: look at `BOTCORE_INSTALLATION_KEY_FILE` or `BOTCORE_INSTALLATION_KEY`, and give it the key that the others have. |
| `the installation key of this instance is not the database's any more` | `botcore key replace` ran while this instance started. It stops, with the exit code 7. Start it with the new key. |
| `other instances use this database` | Once per start, with `postgres`, `poll` or `memory`: this bus carries no live text between instances, and `memory` nothing at all. `BOTCORE_BUS=nats` does both. |
| `bus: another instance has another value of BOTCORE_BUS_ENCRYPT` | Once per start, as while the setting is being changed. They hear each other. If it stays, an instance was forgotten. |
| `bus: messages that no instance of this installation made` | With `nats`: messages that don't open with this installation's key or have an unknown form. As only instances with the key get in, that is mostly an instance of another version. The messages were dropped. `messages` counts them, and there is one line a minute. |
| `bus: this instance can't hear others`, `bus: can't tell other instances` | With `postgres`: the connection for notifications broke. It is opened again by itself, and until then instances find things by polling. |
| `bus: messages that are not botcore's were ignored` | Something else sends on botcore's notification channel. `messages` counts them, and there is one line a minute. |
| `the tokens of open streams can't be checked`, `are checked again` | Between the two, a revoked token still has the streams it opened |

When a call or a turn belongs to a trace, its lines have `trace_id` and `span_id`, also with `botcore dev --json`. A program that embeds botcore or uses `server/submit` gets them in the log that it passes as `Logger`.

## Monitoring

Health. Both need no token, answer a GET or a HEAD in plain text, and work also when botcore has a TLS certificate, then over TLS:

| Path | 200 means | Use it |
|---|---|---|
| `/livez` | The process runs and answers. It asks nothing else, not the database either. | To restart botcore if it fails for long |
| `/readyz` | The instance can take calls. Otherwise it is 503, and the text says why. | To send calls to the instance or not |

- `/readyz` is 503 while botcore starts and stops, if the database doesn't answer within 2 seconds, and if the tables have another version than this botcore knows. A bus that is away doesn't matter, because the instances then find everything by polling. Only before the bus has been tried for the first time, the instance isn't ready yet.
- An answer counts for one second, and all who ask at once share one check. So asking often puts no load on the database. The check uses the same connections as everything else: an instance on which calls find none for 2 seconds isn't ready.
- If the database is away, all instances are not ready at once. Don't restart them for that. They go on by themselves when it is back.
- An answer has 30 seconds, until the last of it is written. After that botcore closes the connection, or in HTTP/2 only the stream. The end of a stream has to be sent. If the connection takes too little data for that, and a page of `/metrics` is still being written 5 seconds later, botcore closes the connection, with all calls in it. No other connection ends for this, however long it is silent. This is so for `/metrics` too, and also with `BOTCORE_OPS_LISTEN`. In HTTP/1.1 each answer closes its connection.
- A program that embeds botcore gets the two as handlers, `Server.Livez()` and `Server.Readyz()`, and puts them wherever it wants. The handler for the API doesn't have them there.

Metrics:
- `botcore serve` and `botcore dev` have them at `/metrics`, in the format of Prometheus, without any setting. Each instance has its own. To add them up is the business of Prometheus.
- An instance answers 4 calls of `/metrics` at once. One counts until its page is written, for 30 seconds at most, or for 35 if an HTTP/2 connection has to be closed for that. One more gets a 503.
- They can also be sent to an OpenTelemetry collector, see below. The names are the same.
- A label never has the id of a thread, a turn, a runner or a token, and never a name that somebody chose. So whoever can read `/metrics` learns no name from it.
- `tenant_id` and `runtime_id` stand for the first tier of the scope and for the runtime that the thread was created with. Each is `t_` or `r_` and 16 hex digits, such as `t_90210012142c0334`. It is random: the database makes it with the first thread of the name, or with a runner token or a connected runner that names the runtime. It is the same on all instances, after each start and with another installation key. Only a restore or another database changes it, see "Backup and restore" above.
- While the database is away, an instance goes on with the identifiers that it has read. What it counts for a name that is new to it is in `other`, and a span has no identifier for such a name.
- The calls `ListTenants` and `ListRuntimes` give the name behind an identifier, to whoever has a token that may read: for its own tenant, or for all with an admin token: [`apis.md`](../architecture/apis.md) has them. `botcore tenants ID` and `botcore runtimes ID` print it from the database.
- `BOTCORE_METRICS_TENANT_LABELS=false` leaves `tenant_id` out. It is for very many tenants. A metric has at most 2000 series in an instance. What comes after that is counted in one with the label `otel_metric_overflow`.
- A program that embeds botcore passes an OpenTelemetry `MeterProvider` in `Options`. Without one, nothing is measured.

| Metric | Type | Unit | Labels | Of | Meaning |
|---|---|---|---|---|---|
| `botcore_turns_submitted_total` | counter | turn | `tenant_id`, `origin` | instance | Turns that got into the queue of a thread. |
| `botcore_turns_started_total` | counter | turn | `tenant_id`, `runtime_id` | instance | Turns that a runner accepted, each time that one did. |
| `botcore_turns_ended_total` | counter | turn | `tenant_id`, `runtime_id`, `status` | instance | Turns that ended, by how they did. |
| `botcore_turn_queue_seconds` | histogram | s | `tenant_id`, `runtime_id` | instance | How long turns were in the queue until they first started. |
| `botcore_turn_run_seconds` | histogram | s | `tenant_id`, `runtime_id` | instance | How long turns took from their first start to their end, parked time included. |
| `botcore_turns_lost_total` | counter | turn | `tenant_id`, `runtime_id`, `outcome` | instance | How often a running turn lost its runner, by what was done about it. One that a stopping runner handed back is in it if it failed, and also each time after the first 10 since the turn last parked. |
| `botcore_turns_unfinished` | gauge | turn | `tenant_id`, `status` | database | Turns that have not ended. |
| `botcore_turn_oldest_ready_seconds` | gauge | s | `tenant_id` | database | How long the thread that has waited longest for a runner has done so. |
| `botcore_runtime_turns_ready` | gauge | turn | `runtime_id` | database | Turns that a runner of the runtime could start now, one for each thread. |
| `botcore_runtime_oldest_ready_seconds` | gauge | s | `runtime_id` | database | How long the one of them that has waited longest has done so. |
| `botcore_runtime_turns_running` | gauge | turn | `runtime_id` | database | Turns of the runtime that a runner has now. |
| `botcore_tenant_turns_max` | gauge | turn |  | instance | Turns that have not ended that a tenant may have. |
| `botcore_busy_total` | counter | call | `limit` | instance | Submits that were refused as busy, by the limit that was reached. |
| `botcore_step_attempts_total` | counter | attempt | `runtime_id`, `effect` | instance | Steps that a runner began to run, repeats included. |
| `botcore_steps_total` | counter | step | `runtime_id`, `kind`, `effect`, `outcome` | instance | Steps that have an outcome, by what they were and what it was. |
| `botcore_lease_claims_total` | counter | claim | `owner` | instance | Threads that were claimed, for a runner or by botcore itself. |
| `botcore_lease_renewals_total` | counter | lease | `outcome` | instance | Leases that a heartbeat named, by what became of them. |
| `botcore_lease_refused_writes_total` | counter | write |  | instance | Writes that were refused because their lease was lost. |
| `botcore_runners_dropped_total` | counter | runner | `reason` | instance | Runners whose stream this instance ended because they seemed to be gone. |
| `botcore_runners` | gauge | runner |  | instance | Runners that are connected. |
| `botcore_runner_slots` | gauge | slot |  | instance | Threads that the connected runners can have at once. |
| `botcore_runner_slots_in_use` | gauge | slot |  | instance | Threads that the connected runners have. |
| `botcore_feed_lag_seconds` | histogram | s |  | instance | How long it took from the storing of an event until a live reader had it, once for each reader. |
| `botcore_feed_oldest_transaction_seconds` | gauge | s |  | database | The age of the oldest open transaction that may store events, and so holds later ones up. |
| `botcore_feed_reads_total` | counter | read | `kind` | instance | Reads of the database for live readers, by whom they were for. |
| `botcore_feed_readers` | gauge | reader | `state` | instance | Subscriptions, by whether they are live or still read the database on their own. |
| `botcore_feed_readers_behind_total` | counter | reader |  | instance | How often a live reader was too slow and had to go back to the database. |
| `botcore_feed_early_text_dropped_total` | counter | step | `reason` | instance | How often the early text of a step was dropped before readers had it. |
| `botcore_store_generation` | gauge | generation |  | database | The store generation, which is another number after each raise. |
| `botcore_store_generation_raises_total` | counter | raise |  | instance | How often this instance raised the store generation by itself, after a restore. |
| `botcore_inbox_rows` | gauge | row |  | database | Submits that wait in the inbox. |
| `botcore_inbox_oldest_seconds` | gauge | s |  | database | How long the oldest of them has waited. |
| `botcore_inbox_moves_total` | counter | row | `origin`, `outcome` | instance | Submits that were decided, by where they came from and what they became. |
| `botcore_inbox_locked_total` | counter | try |  | instance | How often the submits of a thread were left for later because its thread was locked. |
| `botcore_outbox_rows` | gauge | job |  | database | Jobs in the outbox that nobody has accepted yet, up to 100000. |
| `botcore_outbox_oldest_seconds` | gauge | s |  | database | How long the oldest of them has been there. |
| `botcore_outbox_sends_total` | counter | job | `outcome` | instance | Tries to send a job from the outbox, by how they went. |
| `botcore_calls_total` | counter | call | `kind` | instance | Calls over the network that were let in, by whether they are streams. |
| `botcore_schema_outdated` | gauge | instance |  | instance | 1 if a newer botcore has migrated the database, so that this instance does nothing any more, and else 0. |
| `botcore_bus_sent_total` | counter | message |  | instance | Messages sent to the other instances. |
| `botcore_bus_received_total` | counter | message |  | instance | Messages received from the other instances. |
| `botcore_bus_reconnects_total` | counter | connection |  | instance | How often the instance heard the others again after it could not. |
| `botcore_bus_fallbacks_total` | counter | fallback |  | instance | How often the instance stopped hearing the others and began to poll. |
| `botcore_bus_listening` | gauge | instance |  | instance | 1 if the instance hears the others, and 0 if it polls. |
| `botcore_bus_sent_bytes_total` | counter | By |  | instance | Bytes of the messages sent to the other instances. |
| `botcore_bus_received_bytes_total` | counter | By |  | instance | Bytes of the messages received from the other instances. |
| `botcore_bus_dropped_total` | counter | message | `reason` | instance | Messages on the bus that were not used, by why. |
| `botcore_bus_instances_connected` | gauge | instance |  | instance | Instances that this one hears on the bus, itself among them. |
| `botcore_bus_instances_alive` | gauge | instance |  | instance | Instances that the database lists as alive, this one among them. |
| `botcore_db_transaction_seconds` | histogram | s |  | instance | How long writes under a lease had their threads locked, until the end of the commit. |
| `botcore_db_lock_wait_seconds` | histogram | s |  | instance | How long writes under a lease waited before that, for a connection and for their threads. |
| `botcore_unavailable_total` | counter | call | `cause` | instance | Calls that were told that botcore is unavailable, by why. |
| `botcore_db_connections` | gauge | connection | `pool`, `state` | instance | Connections to the database that are open. |
| `botcore_db_connections_max` | gauge | connection | `pool` | instance | Connections to the database that there may be. |
| `botcore_db_connection_waits_total` | counter | wait | `pool` | instance | How often something had to wait for a connection, because none was free. |
| `botcore_db_connection_wait_seconds_total` | counter | s | `pool` | instance | How long that took, all of it together. |

What a metric is about, its column "Of":
- `instance`: what this one instance did or has. Add these up over all instances.
- `database`: how it stands with the whole database. Every instance reports the same number, so take the `max` over the instances and never the `sum`. Each asks the database every 15 seconds, for all scrapes together, so a number is up to 15 seconds old, and between two instances it can differ by that. If the database can't be asked for about a minute, the metrics are missing until it can.

What the labels can be. There are no other values:

| Label | Values |
|---|---|
| `tenant_id` | The identifier of a tenant. In the two metrics of the database that have it, the 600 tenants with the most turns, or with the oldest ready thread, have a series each, and the others are together in `other`. |
| `runtime_id` | The identifier of a runtime that a runner has served, so there are as many as your runners' tokens allow. A turn that ended before any runner started it has `other`, because a client can name any runtime. For the three `botcore_runtime_…` metrics, a runtime has its identifier if a runner token that isn't revoked names it, or if a runner that is connected offers it. Those have their series also while there is nothing to do. All others are together in `other`, and so is what is over 600, first those that no token names. |
| `status` | `done`, `failed` and `cancelled`, and for turns that have not ended `queued`, `running` and `parked` |
| `origin` | `api` for a submit over the API, `app` for one in an app's own transaction or from a bridge. For turns also `child` for a spawn, `result` for what a child has to say to a parent that can't park, and `steer` for input that came too late for the turn that it was to steer |
| `outcome` | Of a lost turn: `taken_over` by another runner, `failed` or `cancelled`. Of a step: `done`, `failed` or `unknown`. Of a renewal: `renewed`, `not_renewed` if the lease still stands, or `lost`. Of a submit: `queued`, `steered`, `repeated`, `busy` or `no_thread`. Of a job: `accepted`, or `failed` and to be sent again |
| `kind` | Of a step: `step`, `ask`, `spawn`, `join` and `steer`. Of a read for live readers: `shared` for all of them together, `single` for one that begins or is behind. Of a call: `unary` or `stream` |
| `effect` | `pure`, `idempotent` and `once`, and `none` for a step that botcore does itself |
| `owner` | `runner`, or `engine` for botcore itself, which claims a thread to end what needs no runner |
| `reason` | Of a runner: `lease` if one ran out, `stream` if its stream took nothing more. Of early text: `reader` if one was too slow, `store` if too much of it wasn't stored yet, `late` if its turn has ended, its thread is gone or its step has begun again, `unknown` if the instance doesn't know the step and can't tell whether it still runs, `generation` if the store has another one by now. Of a message on the bus: `stranger` if no instance of this installation made it or it was changed on the way, `unreadable` if its form is of another version |
| `limit` | `thread` for `BOTCORE_MAX_QUEUED`, `tenant` for `BOTCORE_MAX_TENANT_TURNS` |
| `cause` | `write_lock` (SQLite's), `thread_locked`, `no_connection`, `not_in_time` and `stopping` for a submit that was withdrawn, `unknown` for one that may still become a turn, `database` if that is away, `cut_short` if the caller has gone or had no more time |
| `pool` | The name of a pool of connections: `main` on Postgres, `read` and `write` on SQLite |
| `state` | Of a connection: `in_use` or `idle`. Of a reader: `live` or `behind` |

Good to know:
- A turn is counted as submitted once it is in the queue. Input that steers a running turn is no turn. If a thread is deleted whose parent waits for its result, the turn that tells the parent isn't counted.
- The time in the queue is recorded with the first start. If a runner gives back a turn before it has done anything, that start is undone. The next one is then a first start again, so the turn is in `botcore_turn_queue_seconds` once more, with its whole time, and in `botcore_turns_started_total` too. The time that it ran begins with the last of them.
- `botcore_turns_ended_total` and `botcore_turn_run_seconds` differ by the turns that never started.
- `botcore_feed_lag_seconds` compares the clock of the database with that of the instance. If they differ, so does the lag, and never by less than nothing. It is about events that came while the reader was live. How long an open transaction held an event back is in it.
- `botcore_db_transaction_seconds` and `botcore_db_lock_wait_seconds` are about what runners store. Submits wait in the inbox instead of for a lock.
- `botcore_turn_oldest_ready_seconds` counts from when the thread was ready. For a turn that lost its runner, that is when the lease ran out. A thread that a runner holds between two turns isn't in it. `botcore_runtime_oldest_ready_seconds` counts the same way.
- To scale runners by their work: a runtime can use as many slots as `botcore_runtime_turns_ready` and `botcore_runtime_turns_running` together. A thread runs one turn at a time, so turns behind another one of their thread don't count. Take the last runner away only if both are 0. Give each group of runners a token of its own, so that its runtimes have series before the first runner is there.
- To scale instances: `rate(botcore_calls_total[1m])` is the rate of calls, and `botcore_runners` and the sum of `botcore_feed_readers` are the streams that an instance has. A stream counts as one call when it begins.
- On SQLite, `botcore_feed_oldest_transaction_seconds` and `botcore_inbox_locked_total` don't exist, because nothing of the kind happens there, and neither do the numbers of the bus, but for `botcore_bus_listening`, which is always 1. With `BOTCORE_BUS=poll` that is always 0.
- `botcore_bus_dropped_total`, `botcore_bus_instances_connected` and `botcore_bus_instances_alive` exist only with `BOTCORE_BUS=nats`. If fewer are connected than alive for more than some seconds, the instances can't reach each other.
- `botcore_bus_sent_total` and `botcore_bus_sent_bytes_total` count a message once, however many instances it goes to, also if it goes to none because nobody there reads that text. `botcore_bus_received_total` counts it at each instance that gets it.
- A few dropped pieces of early text with the reason `late` or `unknown` are normal, when turns end and when readers come. Their text is in the log.
- `botcore_store_generation` is above 2^53, so `/metrics` and Prometheus have it rounded, by a few hundred. A raise adds far more in practice, so it still shows as a change. For the exact number, read the column `generation` of the table `feed`.
- A counter has no series until it has counted for the first time.

Alerts that are worth having. The limits are only to start with. [`deploy/observability/alerts.yaml`](../../deploy/observability/alerts.yaml) has them for Prometheus, and [`dashboard.json`](../../deploy/observability/dashboard.json) beside it is a dashboard for Grafana. `make observability` checks both against the tables here:

| Alert | When | For | Because |
|---|---|---|---|
| `BotcoreTurnsWait` | `max by (tenant_id) (botcore_turn_oldest_ready_seconds) > 60` |  | Turns wait for a runner: there are too few slots, or none for that runtime |
| `BotcoreLiveReadersHeldUp` | `max(botcore_feed_oldest_transaction_seconds) > 5` |  | Live readers get nothing new until that transaction ends |
| `BotcoreInboxStuck` | `max(botcore_inbox_oldest_seconds) > 10` |  | Submits don't get into the queue, because something has their thread locked |
| `BotcoreOutboxStuck` | `max(botcore_outbox_oldest_seconds) > 300` |  | Jobs aren't accepted, or no instance has a bridge for their queue |
| `BotcoreTurnsLost` | `sum by (runtime_id) ((increase(botcore_turns_lost_total[5m]) > 0) or (botcore_turns_lost_total unless last_over_time(botcore_turns_lost_total[1h] offset 5m)) or (botcore_turns_lost_total and count_over_time(botcore_turns_lost_total[5m]) < on (job, instance) group_left () max by (job, instance) (count_over_time(botcore_runners[5m]))))` | 15m | Runners die or are cut off in the middle of turns |
| `BotcoreUnknownOutcome` | `sum by (runtime_id) ((increase(botcore_steps_total{outcome="unknown"}[1h]) > 0) or (botcore_steps_total{outcome="unknown"} unless last_over_time(botcore_steps_total{outcome="unknown"}[1h] offset 1h)) or (botcore_steps_total{outcome="unknown"} and count_over_time(botcore_steps_total{outcome="unknown"}[1h]) < on (job, instance) group_left () max by (job, instance) (count_over_time(botcore_runners[1h]))))` |  | Nobody knows whether something that must happen only once has happened |
| `BotcoreUnavailable` | `sum by (cause) (rate(botcore_unavailable_total{cause!="cut_short"}[5m])) > 0` | 10m | Callers are sent away, and `cause` says why |
| `BotcoreBusAway` | `min by (instance) (botcore_bus_listening) == 0` | 10m | The instance doesn't hear all others, so it finds everything by polling, which is slower. Not with `BOTCORE_BUS=poll` |
| `BotcoreOldInstance` | `max by (instance) (botcore_schema_outdated) == 1` | 5m | The instance is older than the tables and does nothing any more. Replace it |
| `BotcoreGenerationRaised` | `changes(max(botcore_store_generation)[10m:1m]) > 0` |  | The database was restored or somebody raised the generation, and all live readers load again |
| `BotcoreNoMetrics` | `absent(botcore_store_generation)` | 5m | No instance is there, or none can ask the database. Then the alerts above that ask it say nothing either |
- For lost turns and unknown outcomes, `increase` alone isn't enough: a counter is there from the first time that it counts, and Prometheus sees no increase in that. The second part finds the counters of an instance that is new itself. The third finds those that came while their instance was already read, also after a restart in which the new counter gets to the number of the old one: there are fewer samples of it than of `botcore_runners`, which every instance always has. Times in which Prometheus read nothing are missing from both, so they set off no alert.
- `cut_short` isn't in the alert about unavailable, because callers go away all the time.
- "Long transactions on Postgres" has more about the second one.
- What isn't measured: deletions, and the errors of calls, but for `busy` and `unavailable`.

What telemetry costs. This was measured in December 2026 on a virtual machine with 4 cores of an Intel Xeon at 2.1 GHz and 15 GB, with Postgres 16 in a container on it, as it comes and with `fsync`. Other programs were at work there too.

One turn of 5 steps, each with 3 events, from the submit to the end. The turns go one after the other, straight to botcore's operations: the network and the SDKs aren't in it. These are the medians of 10 rounds with 300 turns each:

| Telemetry | Postgres: time | on a processor | SQLite: time | on a processor | Allocations more than without |
|---|---|---|---|---|---|
| None | 22.7 ms | 7.5 ms | 9.2 ms | 10.0 ms | |
| Metrics | 22.7 ms | 7.7 ms | 9.2 ms | 10.2 ms | 80, of 7 kB |
| Traces, and the caller's trace isn't sampled | 23.0 ms | 7.6 ms | 9.3 ms | 10.3 ms | 50 to 75, of 9 kB |
| Traces, all sampled | 24.2 ms | 9.0 ms | 11.1 ms | 11.5 ms | 860 to 890, of 115 kB |
| Metrics, and all traces | 24.4 ms | 9.2 ms | 10.6 ms | 11.6 ms | 940 to 970, of 122 kB |

- Telemetry asks the database nothing for a turn. On Postgres a turn like this has 113 round trips with it and without it, and a new thread has 3. A test holds that.
- Metrics, and traces that aren't sampled, cost less than what the rounds of one row differ by, which is a tenth to a half.
- A turn whose trace is sampled takes about 1.5 ms more of a processor, for its 15 or so spans. That has everything in it: making the spans, sending them and the stand-in for a collector that took them in the same process. If one turn in ten is sampled, that should come to about 0.15 ms for each turn. That number is reckoned and not measured.
- With each new thread, the database looks whether the names of its tenant and its runtime are stored, and stores them if not. Postgres does it with a trigger at the commit. These are the medians of 14 rounds of 600 threads, with the trigger and without it in turns:

  | | Postgres: known names | a new tenant | SQLite: known names | a new tenant |
  |---|---|---|---|---|
  | Without | 0.52 ms | 0.54 ms | 0.38 ms | 0.38 ms |
  | With | 0.58 ms | 0.79 ms | 0.40 ms | 0.46 ms |

  So on Postgres a thread takes about a seventh longer to create if its names are known. It has as many round trips as without. A test holds that Postgres makes no new plan for a thread, which would nearly double the time.
- That was when the identifiers were hashes that the database made, and before it also stored the runtimes of each tenant. In 6 rounds of 1000 threads with that and without it, on a machine that had other work, a thread with known names took as long as before, and one of a new tenant about 0.05 ms longer, on either database.
- Every 15 seconds each instance asks for the numbers of the whole database. With 2 million threads of 100,000 tenants on Postgres, that took 7 ms with 1000 turns that hadn't ended, 0.34 s with 100,000 and 0.86 s with a million. So it goes mostly by how much is unfinished and by how many tenants have some of it, and not by how much there is. In all of these the two large queries read only an index, right after a `VACUUM`. Between two of them, Postgres also has to look at rows that have changed. If nearly every turn that there is hasn't ended, Postgres reads both tables whole instead, which is right then: with 300,000 threads of 3000 tenants it did so at 300,000 turns, in 0.13 s, and not yet at 150,000. With 2 million it did so if none had ended, in 0.5 s, and not at 300,000.
- `/metrics` is 8 kB for one tenant. For 100 it is 500 kB, in 8 ms. With the 2000 series for each metric that has tenants, the most that there can be of them, it is 9.5 MB and takes 0.11 s. Prometheus asks for it with gzip, which makes 350 kB of it and wasn't timed. With so many tenants, turn the labels off.

What these numbers don't show: many turns at once, a collector that is far away, metrics that are also sent to a collector, the SDKs, and the queries for the gauges on SQLite. On another machine, only how the rows compare with each other means something. In `server/`, with the variables of the tests on Postgres (`BOTCORE_TEST_DATABASE_URL`):

```sh
go test ./internal/telemetry/cost -run '^$' -bench Telemetry -benchtime 300x      # one round
go test ./internal/telemetry/cost -run '^$' -bench CreateThread -benchtime 1000x
go test ./internal/telemetry/cost -run RoundTrips -v
BOTCORE_TEST_MEASURE=1 go test ./internal/data/store/postgres -run TestMeasureDepths -v   # takes 4 minutes
go test ./internal/telemetry/cost -run '^$' -bench Scrape
```

Traces:
- A turn has one trace, from the call that submitted it to its end, whatever instances and runners work on it. If the caller has a trace, the turn's spans are in that one: the SDK or the program sends the W3C headers `traceparent` and `tracestate`. [`apis.md`](../architecture/apis.md) has the details.
- A child's turn has a trace of its own, with a link to the span that started it.
- The first span of a turn is `submit`. All others of botcore's are right below it, and each says what botcore has stored: it is recorded after the commit, and is as long as that took. None is open while a turn runs or waits, so the trace of a turn that takes days can be read at any time. A turn that waits for an answer shows as a gap between its `step.begin` with the outcome `parked` and the next `offer`.
- Any instance adds to the trace. If a runner is lost, or stops while the turn runs, the next `start` has the outcome `taken_over`, whichever instance it is at.
- The runner gets the trace with the turn. If its call has a span of its own, botcore's span links to that one, and isn't below it: a runner that dies never sends its spans, and botcore's would hang from nothing. The SDK adds the spans of the turn's runs and steps to the trace, as [below](#telemetry-of-the-sdks).
- A crash between the commit and the span loses the span and never data.
- If a parent's runtime can't park, the result of a child is a new turn of the parent's thread. That one goes on in the trace of the child. `botcore.turn.id` tells the turns of a trace apart.
- Whether a turn is traced is decided once, at its submit, and stored with it. The sampler goes by the caller's trace if there is one. All instances keep to that, and so do the SDKs. A child's trace has a decision of its own. A turn that isn't traced has no spans and costs next to nothing.
- Work that belongs to no turn is traced for `BOTCORE_TRACE_BACKGROUND_RATIO` of the time, because it goes on all day. Each piece of it is a trace of its own.
- The context of a turn's trace is stored with it, so turning traces off or on needs no migration, and a turn from before has no spans.
- [`security.md`](../architecture/security.md) says what a span may contain.

| Span | What it is | What it says besides the ids |
|---|---|---|
| `submit` | The call that stored the input | `botcore.origin`, `botcore.submit.mode`, `botcore.input.bytes`. `botcore.outcome`: `queued`, `repeated` for a key that was used before, `steered`, `pending` in a transaction of an app's own |
| `queue` | From when the turn was in the queue until it first started | |
| `offer` | botcore offered the turn to a runner | `botcore.outcome`: `claimed` for a thread that the runner got with it, `held` for one that it had, `undelivered` if the runner couldn't be reached |
| `start` | A runner accepted the turn, so an attempt begins | `botcore.attempt`. `botcore.outcome`: `started`, `resumed` after the turn was parked, `taken_over` from a runner that was lost or has stopped. The last one has an event `takeover` with the attempt that was lost |
| `requeue` | A runner gave back a turn that it had not begun | `botcore.attempt`, the one that doesn't count |
| `step.begin` | A runner asked for a step, and the journal decided | `botcore.step.kind`, `botcore.step.effect`, `botcore.attempt`. `botcore.outcome`: `run`, `stored` for a result from before, `done` for one that botcore made itself, `unknown`, `parked`, `waiting` if the runtime can't park, `refused` by a limit |
| `step.text` | A piece of a step's text was stored | `botcore.events.bytes`, `botcore.attempt` |
| `step.commit` | The outcome of a step was stored, with its events | `botcore.status`, `botcore.step.effect`, `botcore.attempt`, `botcore.events.count`, `botcore.events.bytes` |
| `steer`, `cancel`, `answer` | Somebody sent this to the turn. A link leads to the call's span, if it had one and it is known. | `botcore.origin` for `steer` |
| `end` | The turn ended | `botcore.status`, `botcore.attempt`, `botcore.events.bytes`. `error.type` is `lost_runner` if no attempt was left |
| `inbox.move` | Input went from the inbox to the queue of a thread, with links to the turns | `botcore.count`, `botcore.outcome` |
| `outbox.send` | A job went to an app's queue | `botcore.attempt`, `botcore.outcome`, and the turn that it comes from |
| `sweep` | An instance looked for threads that are ready | `botcore.count` of what it found |
| `feed.read`, `feed.catchup` | A read of new events for all live readers, and one for a reader that is behind | `botcore.events.count` |
| `bus.wake` | A message came from another instance | `botcore.bus.kinds` |

- Spans of a turn have `botcore.thread.id` and `botcore.turn.id`, and where it is known at no cost `botcore.tenant.id`, `botcore.runtime.id` and `botcore.runner.id`. The `submit` has the tenant, and that of a child the runtime too. A `submit` in a transaction of an app's own has neither, and the `queue` below it has both.
- `botcore.tenant.id` and `botcore.runtime.id` are the identifiers that the metrics have as `tenant_id` and `runtime_id`, so the same calls and commands [give the names](#monitoring). No span has a name of a tenant, a runtime or a runner, or any other part of a scope, because a collector can belong to others.
- `botcore.runner.id` is `rn_` and 16 hex digits: a hash of the name under which the runner holds the thread. A runner has the same one for as long as it keeps its name and its token. It tells runners apart, and nothing gives the name behind it.
- `error.type` is a word of botcore's own, such as `failed`, and marks the span as failed. The error itself is in the thread's log.
- The key of a step is in no span, because the code of an agent makes it up. The order and the times say which step it was.
- A `cancel` is there for each turn that a runner has when somebody calls Cancel. The children of a turn that ends are cancelled without one, and a turn that waits just ends.
- A `step.begin` for a question that the runtime waits for without parking is there once, and not for each time that it asks again.

Sending both to a collector. `botcore serve` and `botcore dev` read the variables that every program with OpenTelemetry has. Nothing is sent unless there is an address:

| Variable | Meaning |
|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | The collector's address, such as `http://localhost:4318`. Also for one of the two, as `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` and `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`, which is the whole URL then |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | Only `http/protobuf`, which is the default. With `grpc` botcore doesn't start: use the collector's port for HTTP, usually 4318. |
| `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER` | `none` sends none of them although there is an address. `otlp` is the default. `prometheus` for metrics means that they are only at `/metrics`. |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | Which turns are traced. By default all, except those whose caller has decided not to |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | What is said about this botcore. Only the collector gets it, with the build's version. `/metrics` has none of it, because that needs no token. `service.name` is `botcore` by default, and `service.instance.id` a new random one at each start. |
| `OTEL_SDK_DISABLED` | `true` turns everything off, `/metrics` too |

- The other `OTEL_EXPORTER_OTLP_`, `OTEL_BSP_` and `OTEL_METRIC_EXPORT_` variables work too: headers, certificates, timeouts, and how much is sent how often. botcore checks only the names of `BOTCORE_` variables, so a wrong `OTEL_` one isn't noticed.
- Nothing waits for the collector. Spans are in a queue of 2048 by default, and dropped if it is full. So a trace can have gaps, and no count should come from spans.
- A program that embeds botcore passes its own `TracerProvider` in `Options`, and `submit.Options` has one too. botcore reads none of these variables there.

### Telemetry of the SDKs

A runner and a client of the SDK make spans and metrics too, with the same names in every language. They use only the API of OpenTelemetry: the program brings its SDK, says where the data goes, and stops it at its end. The SDK of botcore reads no environment variables for this.

- The configurations of the runner and the client take a `TracerProvider` and a `MeterProvider` (`tracerProvider` and `meterProvider` in TypeScript). Without them, the global ones of OpenTelemetry count. Until the program sets others, nothing is recorded, and the trace of a turn is still passed on.
- Without a provider, the span of a step or a call costs less than a microsecond: in Go 3 small allocations with 240 bytes together, and in TypeScript about 800 bytes. Its attributes are not put together, and the metrics cost nothing. A step makes at least one call over the network, so nothing tries to save this.
- In TypeScript, "the active span" is up to the context manager that the program sets. The SDK of OpenTelemetry for Node sets one, and without it there is no active span: a model client's spans are then not below the step's, and a submit isn't in its caller's trace. What the SDK itself makes is in the right place either way.
- `@opentelemetry/api` is a peer dependency of the SDK for TypeScript, from 1.3.0 on. The program and the SDK have to use the same copy, or the SDK doesn't see the program's providers.
- A provider can't change what becomes of a turn. If one throws or panics, the SDK goes on without what it asked for, and tells the diagnostic logger or the error handler of OpenTelemetry (`diag`, `otel.Handle`) what it was doing. The text of the exception isn't passed on, because the SDK can't know what is in it.
- A provider can still be slow, because it is called in the program's own code. Use a processor that sends in batches. One that sends each span when it ends holds up the turn, and in Go what gives its thread back too. In TypeScript, one that blocks holds up the whole process with the renewal of its leases, and a runner that doesn't renew them loses its threads.
- A span ends after what it is about is stored. So a step or a turn whose span says `done` is in the database, and a provider that is slow or stuck at the end of a span holds up only what comes after.
- A program can instrument its HTTP client as well. The spans of the calls of a client, a step and the end of a turn are then below the SDK's own, and botcore's link to them. The calls that belong to the runner (`Work`, the heartbeats, `AcceptTurn` and `SaveRefs`) are below no span, so an instrumentation begins a trace for each. If that is too much, have it leave out calls to botcore.

| Span | What it covers |
|---|---|
| `turn` | One run of a turn on one runner, from when the runner has the turn until its end is stored, it parks, or the runner loses it or stops. So no span is open while a turn is parked, however long. A runtime that can't park keeps waiting instead: its `ask` or `join`, and the `turn`, stay open for as long as the answer takes, and are lost if the runner dies. It is below the turn's `submit`, and `botcore.attempt` above 1 says that the runner before was lost. After a turn was parked it counts from 1 again. |
| `step` | One call of `Step`, below the `turn`. It is the active span in the step's function, so what an instrumented model or tool client does there is below it. If the result was stored already, the status is `replayed` and there is no attempt. |
| `ask`, `spawn`, `join`, `steer` | One call of these. The trace of a child has a link to `spawn`. botcore's own spans of a step link to the SDK's and are not below it. |
| `client.create`, `client.submit`, `client.answer`, `client.cancel`, `client.delete`, `client.events`, `client.put_bot`, `client.get_bot`, `client.list_threads`, `client.list_turns`, `client.list_runners`, `client.list_tenants`, `client.list_runtimes` | One call of a client, with its retries, below the active span. The turn's `submit` is below `client.submit`. |
| `client.subscribe` | The making of one connection for a subscription, until its first message. `botcore.attempt` is its number, so a value above 1 is a reconnect. No span lasts as long as the subscription. |

| Attribute | On |
|---|---|
| `botcore.thread.id`, `botcore.turn.id` | All spans that are about one. Only what has the exact form of botcore's ids is there, so a wrong id that a caller gives is left out. |
| `botcore.tenant.id`, `botcore.runtime.id` | `turn` and all steps. They are the identifiers that botcore's own spans and metrics have, and come with the turn. They are left out if botcore is too old to send them or couldn't read them. The spans of a client have neither: the `submit` in the same trace has the tenant's. |
| `botcore.step.effect` | `step` |
| `botcore.attempt` | `turn`, a `step` that ran, `client.subscribe` |
| `botcore.status` | `turn` and all steps: `done`, `failed`, `cancelled`, `parked`, `replayed`, `lost` (the lease is another runner's, or the runner stood still or was cut off and gave the turn up, so that it runs again), `stopped` (the runner shuts down) or `unknown` (nobody can tell if a `once` step, or the end of a turn, was done) |
| `botcore.submit.mode` | `client.submit` |
| `botcore.outcome` | `client.submit`: `queued`, `steered` or `repeated`. `client.answer`: `accepted`, or the reason why not |
| `error.type` | Spans that failed. It is the code of botcore's error, `unreachable`, `deadline_exceeded` if the caller's time was up, or `other` for everything else, and the description of the span's status is the same. The error's text is never there. A call that its caller gave up has `cancelled`, and is no failure. |

- A step's key isn't in a span, because the runtime makes it of whatever it likes.
- A runner that is killed takes its open spans with it, and those that its exporter hasn't sent. So the steps that it had finished can be there without the `turn` above them. The next runner's `turn` is in the same trace.
- A turn without a stored trace, such as one from before traces, begins a new one with each run.
- A span that is active when `Run` is called has nothing to do with the turns, and isn't used. While an instance is opened or paused no span is active, because it outlives the turn.
- The SDK's spans follow the sampling of the turn's trace, if the program's sampler goes by the parent. That is the default.

| Kind | Metric | Labels | Meaning |
|---|---|---|---|
| up-down counter | `botcore_sdk_threads_held` | | Threads that the runner holds, those between turns included. These are the slots in use. It can be above `botcore_sdk_threads_max` for a moment: botcore can offer the next thread before the runner has the answer that frees the slot. |
| up-down counter | `botcore_sdk_threads_max` | | Threads that the runner holds at most |
| counter | `botcore_sdk_turns_total` | `runtime_id`, `status` | Runs of turns that ended on the runner, with the status of the span `turn`. A turn that parks twice counts three times. |
| counter | `botcore_sdk_reconnects_total` | | How often the runner's connection to botcore broke |
| counter | `botcore_sdk_stream_restarts_total` | | How often the connection of a subscription broke |

- `runtime_id` is the identifier that botcore's own metrics have for the runtime, and comes with the turn. It is `other` if botcore is too old to send it or couldn't read it. So there are only as many as the program has runtimes. No metric of the SDKs has the name of anything, a tenant, or the id of a thread, a turn or a runner.
- What the program says about itself, such as `service.name` and the other attributes of its resource, goes with its spans and metrics as it is. That is up to the program, and so is what is in it. To tell runners apart, name its `service.instance.id`.
- The up-down counters are gauges that can be added up: summed over all runners, they are the slots in use and all slots. They are read when the program exports, so they are right also if its provider was set after the runner started, and if other runners started later. In TypeScript, a provider that comes later gets them with the next message from botcore, or when a runner next takes or gives up a thread. Two copies of the SDK for TypeScript in one program are counted together. The numbers are 0 after the runner has stopped. A client has none.
- The counters begin with the first provider that the program sets. What was counted before is lost.
- An exporter for Prometheus may add `_total` to a name. It leaves one that has it as it is.
