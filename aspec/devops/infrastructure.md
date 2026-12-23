# Infrastructure

Deployment platform: any host that runs a binary or a container
Cloud platform: any
Automation: the user's own

## Architecture:

| Shape | Parts |
|---|---|
| Single binary | A Go program with botcore embedded, and SQLite |
| One host | `botcore`, SQLite or Postgres, and runners |
| Many hosts | Several `botcore` instances behind a load balancer, Postgres, runners, and NATS where early text must cross instances quickly |

Best practices:
- botcore instances are stateless and interchangeable. No sticky sessions are needed.
- The load balancer must allow long-lived server streams.
- Runners are long-lived processes and scale separately from botcore.
- The database takes every write, so it is the ceiling. Page reads can use a read replica.
- One long write transaction on the same Postgres server holds up every wide feed. Set a transaction time limit and alert on the oldest open transaction.
- Use a synchronous standby where `once` steps move money.
- SQLite runs on one host. Litestream keeps a copy about a second behind.
- The bus needs no persistence and no backup.
- The Google AX runtime needs a Kubernetes cluster with AX installed. botcore itself doesn't.

Security and RBAC:
- Only botcore can reach the database.
- Runners need outbound access to botcore, and no inbound port.
- Restrict NATS subjects by tenant where anything besides botcore can reach it.
