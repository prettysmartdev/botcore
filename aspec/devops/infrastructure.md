# Infrastructure

Deployment platform: any host that runs a binary, or a container (planned, #15). A Helm chart and an operator for Kubernetes (planned, #17).
Cloud platform: any
Automation: the user's own

## Architecture:

| Shape | Parts |
|---|---|
| Single binary | A Go program with botcore embedded, and SQLite |
| One host | `botcore`, SQLite or Postgres, and runners |
| Many hosts | Several `botcore` instances behind a load balancer, Postgres and runners. The Postgres `NOTIFY` bus carries wake-ups across instances. A reader sees a reply's text sooner if it is connected to the instance that the runner sends it to, and about a second later at the others. |

Best practices:
- botcore instances are stateless and interchangeable. No sticky sessions are needed.
- The load balancer must allow long-lived server streams.
- Runners are long-lived processes and scale separately from botcore.
- The database takes every write, so it is the ceiling. A standby takes no load off it: it is for failover only, and botcore refuses to work on one, also for reads. A reader there would skip events.
- botcore can share a Postgres cluster, and a database, with other programs. Their long transactions don't delay its live events, but an app that submits in its own transaction must keep that one short. See [Operations](operations.md) for the settings and the alert.
- Use a synchronous standby, for failover, where `once` steps move money.
- SQLite runs on one host. Litestream keeps a copy about a second behind.
- The bus needs no persistence and no backup.
- The Google AX runtime (planned) needs a Kubernetes cluster with AX installed. botcore itself doesn't.

Security and RBAC:
- Only botcore can reach the database.
- Runners need outbound access to botcore, and no inbound port.
