# Infrastructure

Deployment platform: any host that runs a binary, or a container. For Kubernetes there is a Helm chart, [`deploy/chart/botcore`](../../deploy/chart/botcore/README.md), with an operator.
Cloud platform: any
Automation: the user's own

## Architecture:

| Shape | Parts |
|---|---|
| Single binary | A Go program with botcore embedded, and SQLite |
| One host | `botcore`, SQLite or Postgres, and runners |
| Many hosts | Several `botcore` instances behind a load balancer, Postgres and runners. The Postgres `NOTIFY` bus carries wake-ups across instances. A reader sees a reply's text sooner if it is connected to the instance that the runner sends it to, and about a second later at the others. |

## Kubernetes

[`docs/kubernetes.md`](../../docs/kubernetes.md) says how to install and upgrade botcore there. The decisions behind the chart:

- It works with the operator, or without it as plain resources. The `Botcore` that it makes for the operator and the plain resources come from the same values, and end in the same pods.
- It needs Kubernetes 1.30 or newer. `make chart` checks what it makes against the schemas of 1.30 and of the newest version.
- It brings no Postgres. The URL is in a Secret that is there already, and never in a value.
- **Connections are bounded before anything starts.** The chart works out the most that botcore can have during a rolling update, and refuses values with which that is more than Postgres has. An autoscaler that goes over it would make the database refuse everybody, botcore's own instances included. So that no more than one old pod still has connections, a new one has to be ready for as long as an old one may take to stop.
- **Migrations are a Job before the upgrade**, which the operator or the chart runs. The chart's changes tables only if it sees that no pod of the release runs. Else it makes tables only in an empty database, and the upgrade fails without having changed anything if there are older ones.
- Requests for CPU and memory, a limit for memory, and none for CPU: at a limit, botcore would be slowed down while the node has time left, and miss leases.
- A pod that is told to stop says so at `/readyz` and works on for 10 seconds (`BOTCORE_DRAIN_DELAY`), and then has 15 to stop. A `preStop` hook isn't needed.
- A new pod goes on trying to reach the database for 30 seconds (`--wait`), because a network that enforces policies can refuse its first connections. After that it ends and is started again, so a database that is away shows as restarts.
- The chart has the definitions of the operator's resources in `crds/`, because it makes such a resource itself in the same step. Helm never changes what is there, so an upgrade begins with `kubectl apply`. Definitions as templates would be deleted with the release, and every installation in the cluster with them.
- The operator may work in the namespaces that it is told, with a Role in each. Only for all of them does it get a ClusterRole.
- The pods spread over nodes and zones as far as they can, and an eviction takes one at a time.

Best practices:
- botcore instances are stateless and interchangeable. No sticky sessions are needed.
- The load balancer must allow long-lived server streams, and leave a stream alone on which nothing comes for a while. It should speak HTTP/2 to botcore, so that many streams share a connection. See [Operations](operations.md#behind-a-proxy).
- Runners are long-lived processes and scale separately from botcore.
- The database takes every write, so it is the ceiling. A standby takes no load off it: it is for failover only, and botcore refuses to work on one, also for reads. A reader there would skip events.
- botcore can share a Postgres cluster, and a database, with other programs. Their long transactions don't delay its live events, but an app that submits in its own transaction must keep that one short. See [Operations](operations.md) for the settings and the alert.
- Use a synchronous standby, for failover, where `once` steps move money.
- SQLite runs on one host. Litestream keeps a copy about a second behind.
- The bus needs no persistence and no backup.
- On Kubernetes, the [operator](../../docs/kubernetes.md#the-operator) runs the instances, the migrations, the tokens and the runners from three resources: `Botcore`, `BotcoreToken` and `RunnerPool`. The database is not among them: bring your own.
- One pod of the operator is enough, because botcore and the runners go on without it. A second one takes over sooner when a node is lost.
- The Google AX runtime (planned) needs a Kubernetes cluster with AX installed. botcore itself doesn't.

Security and RBAC:
- Only botcore can reach the database. In Kubernetes the chart's NetworkPolicy says so for botcore's side. The database's own side is that of whoever runs it.
- Runners need outbound access to botcore, and no inbound port.
- [`security.md`](../architecture/security.md) has what the operator for Kubernetes may do and read.
