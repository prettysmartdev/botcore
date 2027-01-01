# Infrastructure

Deployment platform: any host that runs a binary, or a container. For Kubernetes there is a Helm chart, [`deploy/chart/botcore`](../../deploy/chart/botcore/README.md), with an operator. Agent hosts have a chart of their own, `botcore-agent-hosts` (experimental, not released).
Cloud platform: any
Automation: the user's own

## Architecture:

| Shape | Parts |
|---|---|
| Single binary | A Go program with botcore embedded, and SQLite |
| One host | `botcore`, SQLite or Postgres, and runners |
| Many hosts | Several `botcore` instances behind a load balancer, Postgres and runners. The instances connect to each other, which brings wake-ups and live text to each of them. No other service is needed for that. |
| Agent hosts on Kubernetes (experimental) | One of the above, and a pool of nodes with KVM on which pods with an awman daemon and `botcore-awman` run coding agents in microVMs |

## Kubernetes

[`docs/kubernetes.md`](../../docs/kubernetes.md) says how to install and upgrade botcore there. The decisions behind the chart:

- It works with the operator, or without it as plain resources. The `Botcore` that it makes for the operator and the plain resources come from the same values, and end in the same pods.
- It needs Kubernetes 1.30 or newer. `make chart` checks what it makes against the schemas of 1.30 and of the newest version.
- It brings no Postgres. The URL is in a Secret that is there already, and never in a value.
- **It makes no installation key.** The key is in a Secret that is there already, from `botcore init`, or from `botcore key create` and `kubectl`. The chart takes the name of that Secret and the key in it (`installationKey.existingSecret`), and a `Botcore` in `installationKeySecret`. Both are required: without the name, the chart fails and says how to make one. The instances get it as a read-only file. No Job gets it.
- **Connections are bounded before anything starts.** The chart works out the most that botcore can have during a rolling update, and refuses values with which that is more than Postgres has. An autoscaler that goes over it would make the database refuse everybody, botcore's own instances included. So that no more than one old pod still has connections, a new one has to be ready for as long as an old one may take to stop.
- **Migrations are a Job before the upgrade**, which the operator or the chart runs. The chart's changes tables only if it sees that no pod of the release runs. Else it makes tables only in an empty database, and the upgrade fails without having changed anything if there are older ones.
- **The pods connect to each other** at port 6222, for the bus `nats`. Each tells the others its own address, which Kubernetes gives it in a variable. They find each other through the database, so there is no list of addresses and no Service for that port. The connections are mutual TLS with certificates that the pods make from the installation key, so it needs no cert-manager. The NetworkPolicy lets only the pods of the same installation reach it. This bus takes no connections to Postgres, so only `postgres` counts two for each pod.
- Requests for CPU and memory, a limit for memory, and none for CPU: at a limit, botcore would be slowed down while the node has time left, and miss leases.
- A pod that is told to stop says so at `/readyz` and works on for 10 seconds (`BOTCORE_DRAIN_DELAY`), and then has 15 to stop. A `preStop` hook isn't needed.
- A new pod goes on trying to reach the database for 30 seconds (`--wait`, or `BOTCORE_WAIT`), because a network that enforces policies can refuse its first connections. After that it ends and is started again, so a database that is away shows as restarts.
- The chart has the definitions of the operator's resources in `crds/`, because it makes such a resource itself in the same step. Helm never changes what is there, so an upgrade begins with `kubectl apply`. Definitions as templates would be deleted with the release, and every installation in the cluster with them.
- The operator may work in the namespaces that it is told, with a Role in each. Only for all of them does it get a ClusterRole.
- The pods spread over nodes and zones as far as they can, and an eviction takes one at a time.

## Agent hosts on Kubernetes

[`docs/kubernetes-agent-hosts.md`](../../docs/kubernetes-agent-hosts.md) is the guide. #28 (Agent hosts on Kubernetes) asked for a trial first, and [its results](../../deploy/agent-hosts/trial/RESULTS.md) are behind most of what follows. All of it is experimental while awman's microVM runtime is. Where nodes have no KVM, agent hosts stay outside of the cluster and dial in.

**A chart of its own**, `botcore-agent-hosts`, with the version of the other one:
- It needs another namespace, with another Pod Security level, and a cluster can have several pools.
- A `RunnerPool` is a Deployment for a runtime. An agent host needs a second container, a device, storage and nodes of its own as well.
- It works without the operator, and makes no resource of the operator's.
- It needs Kubernetes 1.33 or newer, because native sidecar containers are stable from there on.

**It is released only with an awman that has awman PR #208 (restart recovery and leases).** `Dockerfile.agent-host` names v0.16.0, the first release with it. The release workflow sees to it: it pushes the image and the chart of the agent hosts only if the awman that `Dockerfile.agent-host` names is v0.16.0 or newer, and leaves them out of the release otherwise. It always builds and tries both, and checks awman's checksum and attestation. See [Continuous Integration](cicd.md).

**The pod:**
- One pod is one agent host: `awman` as a native sidecar, and `runner`. So awman starts first and stops last, and a runner that stops still has awman to cancel its commands with.
- Both come from one image with one awman, so the pair that was tested is the pair that runs. It is for amd64 only, as awman's microVMs are.
- Both configurations are in annotations of the pod, which it mounts as files, and not in a ConfigMap. So a change of the values replaces the pods, and an old pod that starts again in the middle of an update doesn't get a new configuration that needs more memory than it has.
- They share the pod's loopback, on which the runner's journal listens for the microVMs, and a small volume with awman's socket, and run as one user, because awman checks who connects. Nothing listens for the outside, so there is no Service and no port. The runner has no metrics yet.
- Agent images are always built elsewhere and pulled, because awman builds only with Docker beside it and a pod has none. awman takes only a host for a registry. So for a path or a digest, the chart writes the whole name of each image into awman's configuration, from the list `agentImages.repositories`.

**Decisions:**
1. **`kvm.mode` is `privileged` by default**, because that needs nothing else in the cluster. `device-plugin` passed everything in the trial with an unprivileged container, so the guide recommends it for production. CI runs both, so it has no label of its own. The name of the plugin's resource is a value, because it has changed before.
2. **The chart deletes the files that a killed awman left behind before it starts awman.** In a new container awman is process 1 again, finds that number in them, takes itself for another daemon and doesn't start: awman #210 (stale awman.pid blocks restart). This stays until that is fixed. They were also the guard against two daemons on one data folder, so something else has to be:
   - **Only one pod can ever use a volume.** The chart makes a claim for each pod itself, with `ReadWriteOncePod`, and has no value for a claim that is there already, which two replicas would share. `ReadWriteOnce` can be chosen for storage without that mode. Then only the StatefulSet keeps to one pod, and nobody may delete a pod by force.
3. **The release waits for awman**, as above.
4. **`kvm.gid` is required and has no default.** The device belongs to a group of the node whose number differs between distributions. With a wrong default awman would start, and only the first turn would fail. An init container compares the two and names both.
5. **One init container is root**, with `CHOWN`, `FOWNER` and `DAC_OVERRIDE` alone. A new volume belongs to root, and awman refuses directories that aren't its own and closed to others. It has ended before awman starts.
6. **The runner cancels what still runs before it exits.** awman waits for its commands without a limit when it is told to stop. So the pod would wait out its whole grace period, and Kubernetes would then kill awman. The grace period is the time for turns to finish, plus the 80 seconds that the runner may need to cancel and hand back, plus 10. The chart works it out and refuses a shorter one. The default is 480 and 90 seconds, because many node autoscalers wait for 600 at most.
7. **A time limit on a turn, off by default**, for sandboxes that hang. awman didn't notice one in the trial, and the runner's lease doesn't help while the runner lives. It is off because it can't tell such a sandbox from a turn that takes long.
8. **A runtime with a journal works in a pod.** The runner listens on the pod's loopback, and awman's `network.hostPorts` lets a microVM reach that port at `host.awman.internal`. The chart sets it for port 7071 by itself. aw's manifest comes from the value `awman.manifests`, because awman runs only one from its own home, and nothing else in the chart can put a file there. The runner can't read a manifest, so the chart refuses one that lacks a setting without which every turn would fail.

**Memory:** the limit is slots × (guest + overhead + cache) + a base, and the request is the same. The guests are child processes of awman, and the kernel kills all of the container at once if it goes over. So the chart works it out, and refuses one below what was measured: about 15 MiB for each guest on top of its size, and about 100 MiB for awman. The sizes of a guest are also variables of awman, which win over a repository's own configuration, so that no repository can break this sum. There is no limit for CPU, as for botcore.

**Storage:** a StatefulSet, with a volume for each pod for clones, images and the conversations of agents. What has to be right is in botcore and Git, so a lost volume costs time, those conversations and what an interrupted turn had neither pushed nor stored in a snapshot. Snapshots are refs in the thread's repository, and objects in its clone on the volume. That is why a host may also run without one.

**Probes:** readiness is `botcore-awman doctor`. It doesn't ask botcore, so an outage of botcore makes no pod unready. **awman has no liveness probe**, because a restart kills every sandbox, which is worse than most of what a probe would find.

**Nodes:** the chart needs a node selector and a toleration, and puts one host on a node. Who works together there is in [Security](../architecture/security.md#agent-hosts).

**Scaling:** a fixed number by default, because a new node with KVM takes minutes and a host that goes has to drain. An autoscaler by the metrics of the queue is optional.

Not built: `on_interrupt = "continue"` and `"rerun"`, see [Agents](../genai/agents.md).

## In general

Best practices:
- botcore instances are stateless and interchangeable. No sticky sessions are needed.
- The load balancer must allow long-lived server streams, and leave a stream alone on which nothing comes for a while. It should speak HTTP/2 to botcore, so that many streams share a connection. See [Operations](operations.md#behind-a-proxy).
- Runners are long-lived processes and scale separately from botcore.
- The database takes every write, so it is the ceiling. A standby takes no load off it: it is for failover only, and botcore refuses to work on one, also for reads. A reader there would skip events.
- botcore can share a Postgres cluster, and a database, with other programs. Their long transactions don't delay its live events, but an app that submits in its own transaction must keep that one short. See [Operations](operations.md) for the settings and the alert.
- Use a synchronous standby, for failover, where `once` steps move money.
- SQLite runs on one host. Litestream keeps a copy about a second behind.
- The bus needs no persistence and no backup.
- All instances of an installation have the same installation key. Keep a copy of it outside of the database and its backups.
- On Kubernetes, the [operator](../../docs/kubernetes.md#the-operator) runs the instances, the migrations, the tokens and the runners from three resources: `Botcore`, `BotcoreToken` and `RunnerPool`. The database is not among them: bring your own.
- One pod of the operator is enough, because botcore and the runners go on without it. A second one takes over sooner when a node is lost.
- The Google AX runtime (planned) needs a Kubernetes cluster with AX installed. botcore itself doesn't.

Security and RBAC:
- Only botcore can reach the database. In Kubernetes the chart's NetworkPolicy says so for botcore's side. The database's own side is that of whoever runs it.
- Only the instances of an installation need to reach each other's port for the bus, 6222 by default. If they can't, readers get live text about a second later, and nothing is lost. Keep the port closed to everybody else, although the instances let nobody in without the installation key.
- Runners need outbound access to botcore, and no inbound port.
- [`security.md`](../architecture/security.md) has what the operator for Kubernetes may do and read.
