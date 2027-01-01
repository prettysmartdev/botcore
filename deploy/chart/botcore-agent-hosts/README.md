# botcore's agent hosts on Kubernetes

This chart runs machines for coding agents: each pod has a runner for botcore,
`botcore-awman`, and awman, which starts every agent in a microVM of its own. They need nodes
with `/dev/kvm`. [The guide](../../../docs/kubernetes-agent-hosts.md) goes through an
installation step by step, with the nodes, the images of the agents, upgrades and what to do
when something is wrong.

**Experimental, and not released yet.** awman's microVMs are experimental. The image has awman
0.16.0, and the runner works with no older one. The chart is released with botcore's first release.

It needs Kubernetes 1.33 or newer, Helm 3 or 4, and nodes with linux/amd64. It works without the
chart [`botcore`](../botcore/README.md), wherever botcore runs, and brings nothing that the
whole cluster shares.

```sh
kubectl create namespace agent-hosts
kubectl label namespace agent-hosts pod-security.kubernetes.io/enforce=privileged
kubectl -n agent-hosts create secret generic runner-token --from-literal=token='TOKEN'
helm install agent-hosts deploy/chart/botcore-agent-hosts -n agent-hosts -f values.yaml
```

The resources are called `<release>-botcore-agent-hosts`, here `agent-hosts-botcore-agent-hosts`,
and carry that name in the label `app.kubernetes.io/instance`. `fullnameOverride` gives them another.

The pods carry their configuration in annotations, so whoever may read pods can read
`awman.config` and `awman.agents`. Logins belong in Secrets, which `awman.env` names.

The least that `values.yaml` needs:

```yaml
image:
  # Until there is a release: your own registry, as below.
  repository: registry.example.com/botcore-agent-host
  tag: dev
botcore:
  url: http://botcore.botcore.svc:8080
  tokenSecret: {name: runner-token}
runtimes:
  - {name: claude, agent: claude, repos: ["https://github.com/acme/*"]}
kvm:
  gid: 992              # on a node: stat -c %g /dev/kvm
agentImages:
  registry: registry.example.com
nodeSelector: {example.com/kvm: "true"}
tolerations: [{key: example.com/kvm, operator: Exists}]
networkPolicy:
  botcore:
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: botcore}}
network:
  allow: [api.anthropic.com]
```

## Two kinds of images, pulled by two programs

**The image of the pods**, under `image`, has both containers' programs. The default,
`ghcr.io/prettysmartdev/botcore-agent-host`, isn't published yet. Build it with
`make agent-host-image`, push it to your registry, and set `image.repository` and `image.tag`.
The node pulls it. So the node's container runtime has to know a local registry, above all one
without TLS, and names of Services in the cluster don't work for it.

**The images of the agents**, under `agentImages`, have a repository's tools and an agent. They
are called `awman-REPOSITORY-AGENT:latest`, and `awman ready --build` makes them on a machine
with Docker. awman pulls them, from inside the pod. So for a registry in the cluster:

- `agentImages.insecure: true`, if it has no TLS
- an entry in `networkPolicy.extraEgress`, because private addresses are closed. It takes the
  port of the registry's pods, not that of its Service.

`agentImages.credentialsSecret` is a Secret as `kubectl create secret docker-registry` makes it.
awman reads the login itself, so a file that only names a credential helper doesn't work.

awman takes no path in the name of a registry. If yours has one, such as `ghcr.io/acme`, list the
repositories in `agentImages.repositories`, and the chart writes the name of each image into
awman's configuration. That list also finds two repositories whose folders awman would take for
one, such as `My.App` and `my.app`. An entry with `digests` pins the images. More of your own can
be in `awman.config`, under `runtime.builtin.images`, and win over the chart's.

Give the images a `USER` that isn't root.

## The device, and what the pods may do

| `kvm.mode` | awman's container | The namespace needs the level |
|---|---|---|
| `privileged` | is privileged, and mounts `/dev/kvm` from the node | `privileged` |
| `device-plugin` (better for production) | has no rights, and asks for `kvm.resourceName`. You install the plugin | `baseline` |

In both, awman runs as user 1000. An init container, `owners`, runs as root without the rights of a
privileged one, gives the new volumes to that user, and ends before awman starts. The runner's
container meets the level `restricted` by itself, and sees nothing of awman but its socket.

A privileged container can reach everything on its node. That is why `nodeSelector` and
`tolerations` are required: give the agent hosts nodes of their own, and a namespace of their own.
`onePerNode` keeps two of them from one node, also of different releases. A node that is to serve
two teams would need another answer.

If a pod doesn't start, `kubectl describe pod` says why. Without a device, the event is
`hostPath type check failed: /dev/kvm is not a character device`. With one that can't be used, the
container `kvm-check` fails and says what to change.

## One pod for each volume

awman leaves files behind when it is killed, which keep it from starting again in the new
container: awman #210 (stale awman.pid blocks restart). The chart removes them before each start.
They are also what keeps two awmans from
one directory, so **only one pod may ever use a volume**. The chart sees to it:

- Each pod gets a claim of its own from the StatefulSet. There is no value for a claim that is
  there already.
- `persistence.accessMode` is `ReadWriteOncePod`: Kubernetes refuses the volume to a second pod.
- awman's socket and the files beside it are in a directory that belongs to the pod.

`ReadWriteOnce` is only for storage that can't do `ReadWriteOncePod`. It lets a second pod on the
same node have the volume, and then it is only the StatefulSet that keeps to one. So never
delete a pod by force (`--force`) with it, and don't mount the claim in a pod of your own.

## A journal

Without a journal, a turn that is cut off fails, and the thread's next turn works. With one, it
goes on: the agent starts again, in a new microVM, and gets back what its finished calls gave. That
also holds in another pod. Only the agent `aw` can do that. The runner is the journal, and `aw`
asks it before each call of the model and of a tool, at `host.awman.internal:7071`. The chart opens
that port of the pod's loopback for the agents, and nobody else reaches it.

```yaml
runtimes:
  - name: coder
    agent: aw
    journal: true
    manifest: coder                      # the one below
    repos: ["https://github.com/acme/*"]
network:
  allow: [api.anthropic.com]             # and more, if tools need it. Not the journal
awman:
  config:
    agents: {auth: {mode: none}}
    overlays: ["env(ANTHROPIC_API_KEY)"]
  env:
    - name: ANTHROPIC_API_KEY
      valueFrom: {secretKeyRef: {name: agent-credentials, key: anthropic}}
  manifests:
    coder: |
      [aw]
      manifest = 1

      # The first hook, so that no other one changes a call after it.
      [[hook]]
      name = "journal"
      source = "aw:journal@0.3.0"
      sha256 = "d035142c681b419abbc561beff58258a9938daa0c756d3a0f0271fecc6d5a695"
      config = { url = "http://host.awman.internal:7071", plain_http_host = "host.awman.internal:7071", token = { env = "AW_JOURNAL_TOKEN" }, history = true }
      permissions = { http = ["host.awman.internal:7071"], schemes = ["http"] }

      [[hook]]
      name = "model"
      source = "aw:model-anthropic@0.3.0"
      sha256 = "6f17385c65435579355c923afd22050fcddcb2ad77dbef4fa57d2c7c1f7d7e39"
      config = { model = "MODEL", api_key = { env = "ANTHROPIC_API_KEY" } }
      permissions = { http = ["api.anthropic.com:443"] }

      [[hook]]
      name = "fs"
      source = "aw:tools-fs@0.3.0"
      sha256 = "c5d308c7878d814af7fe91f6d9ef07ad6289df70376ec51bf34d5b7f8a239ee6"
      permissions = { fs = [{ host = "{cwd}", mode = "rw" }, { host = "{add-dir}", mode = "rw" }] }

      [[hook]]
      name = "shell"
      source = "aw:tools-shell@0.3.0"
      sha256 = "97c1edc4cd73ef8d756ec257539216d4bcaf4e225ad827b5c6b63fcd85ca0ec8"
      permissions = { process = ["sh"], env = ["PATH", "HOME"], fs = [{ host = "{cwd}", mode = "rw" }] }
```

- `awman.env` needs the login for Git, too, as without a journal.
- Write the four settings of the hook `journal` as they are here. `plain_http_host` is a host and a
  port. The runner sets `AW_JOURNAL_TOKEN` for each command, and you set it nowhere. If the hook has
  a `timeout_ms`, it has to be above 20 seconds.
- The chart looks whether the manifest has these settings in it, and not whether it is right. The
  runner can't read it. It fails a turn whose agent doesn't ask the journal.
- One hook has to have `{add-dir}` in its `fs`, as the file tools have here: awman names
  directories of its own to aw with `--add-dir`, and aw ends at once if no hook takes them.
- Give each hook the `sha256` of its component, as here: these are the ones of aw 0.3.0, which the
  agent's image has. Without it aw asks the registry at each start, and a turn fails where
  `network.allow` doesn't have ghcr.io. A component in another version is downloaded in each
  microVM, and needs the registry too.
- `runtimes` can have others beside it, without a journal.

**Each tool call stores the files of the thread** in its Git repository, as a commit under
`refs/awman/snapshots/`, before the next call that changes something begins. So a turn that goes on in
another pod has the files that its stored calls left.

- The login for Git has to be allowed to push such refs. Whoever may read the repository can fetch
  them. They are removed when they aren't needed any more.
- That is a push for each tool call. Look at what your Git server allows in a minute, and how large
  a file may be. With `snapshot: turn` and `allowOlderFiles: true`, only a turn that ends without a
  push stores them, and a turn that goes on in another pod can find older files than its calls left.
- They take space on the volume, too, as objects in the thread's clone.
- **If a snapshot isn't stored within 20 seconds, the turn fails.**

## Memory

awman's container holds all microVMs of its pod. If it needs more than its limit, the system kills
all of them, and with the same slots it happens again. So the chart works the limit out, and
refuses a smaller one:

```text
slots * (guest.memory + memory.overheadPerSlot + memory.cachePerSlot) + memory.base
2 * (2048 + 64 + 128) + 256 = 4736 MiB, with the defaults
```

The request is the same, so that the node has it. The least that the chart takes is
`slots * (guest.memory + 15) + 100` MiB, which was measured, and leaves no room for the file cache.
A repository's own configuration of awman can't make a microVM larger.

## Stopping

A pod that is told to stop takes no new threads. Running turns get `drain.timeout` seconds. The
runner cancels the commands that then still run, waits until they are gone, and hands its threads
back. The grace period is 90 seconds longer than `drain.timeout`, and the chart refuses less:
otherwise Kubernetes would kill awman in the middle of a turn. A turn with a journal then goes on
in another pod, and any other one is lost. With the defaults it is 570 seconds. Many node
autoscalers wait for 600 at most, so look at theirs before you make it longer.

## The network

Nobody can reach the pods. They reach the cluster's DNS, botcore, and public addresses at
`networkPolicy.public.ports`. Private addresses are closed. What an agent reaches goes through the
pod, so this holds for agents, too, on top of `network.mode`. Keep that at `allowlist`, and don't
turn on awman's network listener.

- The cluster's network has to enforce NetworkPolicies. Some don't, and say nothing.
- **Nodes and an API server with public addresses are public to the policy.** Put them into
  `networkPolicy.public.except`. Kubernetes leaves it open whether a policy holds for the node that
  the pod itself is on. On k3s 1.33 it did. Try it on yours. A pod doesn't start on a node whose
  own address is a public one that isn't in that list: the init container `kvm-check` stops it
  and names the address to add. It knows the address that Kubernetes has for the node, and no
  other that the node may have.
- With a DNS cache on each node, or DNS pods with other labels, change `networkPolicy.dns`.
- Git over SSH doesn't work: the image has no SSH client.

## All values

Required are `botcore.url`, `botcore.tokenSecret.name`, `runtimes` with `repos` in each, `kvm.gid`,
`agentImages.registry`, `nodeSelector` and `tolerations`; `networkPolicy.botcore` unless
`networkPolicy.enabled` is false; `agentImages.repositories` if the registry has a path; and
`autoscaling.metrics` with `autoscaling.enabled`.

| Value | Default | What it does |
|---|---|---|
| `nameOverride` | `""` | In place of the chart's name in the names of resources |
| `fullnameOverride` | `""` | The whole name of the resources, 43 characters at most |
| `image.repository` | `"ghcr.io/prettysmartdev/botcore-agent-host"` | The image of the pods. Not published yet |
| `image.tag` | `""` | Its tag. Empty is the chart's version |
| `image.digest` | `""` | Its digest, `sha256:…`, which then decides |
| `image.pullPolicy` | `"IfNotPresent"` | When the node pulls it |
| `image.pullSecrets` | `[]` | Names of Secrets with a login for it |
| `replicas` | `1` | How many agent hosts, without autoscaling |
| `botcore.url` | `""` | **Required.** Where botcore is |
| `botcore.tokenSecret.name` | `""` | **Required.** A Secret with a runner token, in the release's namespace |
| `botcore.tokenSecret.key` | `"token"` | The key in it |
| `runtimes` | `[]` | **Required.** What the runner offers. See below |
| `slots` | `2` | How many threads an agent host holds at once |
| `guest.vcpus` | `1` | Processors of a microVM |
| `guest.memory` | `2048` | Memory of a microVM in MiB |
| `guest.rootDisk` | `"8GiB"` | A microVM's own disk |
| `guest.mountQuota` | `"4GiB"` | How much an agent may add to its clone |
| `kvm.mode` | `"privileged"` | How awman gets `/dev/kvm`: `privileged` or `device-plugin` |
| `kvm.gid` | `null` | **Required.** The group of `/dev/kvm` on the nodes: `stat -c %g /dev/kvm` |
| `kvm.resourceName` | `"devic.es/kvm"` | What the device plugin calls it |
| `network.mode` | `"allowlist"` | What agents reach: `allowlist`, `public` or `none`. Keep it at `allowlist` |
| `network.allow` | `[]` | The names for `allowlist`: `api.example.com`, or `*.example.com`. No addresses |
| `network.hostPorts` | `[]` | TCP ports on the pod's own loopback that an agent reaches at `host.awman.internal`. Something in the pod has to listen there. A journal needs no entry |
| `agentImages.registry` | `""` | **Required.** The registry of the agents' images, with a path if it has one |
| `agentImages.insecure` | `false` | It speaks plain HTTP |
| `agentImages.credentialsSecret` | `""` | A Secret of the type `kubernetes.io/dockerconfigjson` with the login |
| `agentImages.repositories` | `[]` | Folder names of the repositories, or entries with `name` and `digests` (agent: digest) |
| `awman.config` | `{}` | More of awman's `config.json`. The chart refuses what it sets itself |
| `awman.env` | `[]` | Variables for awman, as in a pod: the logins for the model and for Git |
| `awman.agents` | `{}` | Definitions of your own agents: name and TOML. The runner needs an `[automation]` table in them |
| `awman.manifests` | `{}` | Manifests of the agent `aw`: name and TOML. A runtime with a journal names one. See [above](#a-journal) |
| `awman.resources.requests.cpu` | `null` | `null` is `slots` times `guest.vcpus`. There is no limit |
| `awman.resources.limits.memory` | `null` | `null` is worked out. Less than the least is refused |
| `memory.overheadPerSlot` | `64` | MiB that a microVM takes on top of its memory |
| `memory.base` | `256` | MiB for awman itself |
| `memory.cachePerSlot` | `128` | MiB for the file cache of a microVM's disks |
| `runner.resources.requests.cpu` | `"100m"` | For the runner's container |
| `runner.resources.requests.memory` | `"64Mi"` | |
| `runner.resources.limits.memory` | `null` | `null` is 256Mi. If a runtime has a journal, it is 512Mi with two slots or fewer, and 128Mi more for each further one |
| `runner.env` | `[]` | Variables for the runner, as in a pod |
| `persistence.enabled` | `true` | A volume for each agent host. Otherwise its data goes with the pod |
| `persistence.storageClass` | `""` | Empty is the cluster's default |
| `persistence.size` | `"50Gi"` | Count `guest.rootDisk` and `guest.mountQuota` for each slot, the images, and the clones with their snapshots |
| `persistence.accessMode` | `"ReadWriteOncePod"` | Or `ReadWriteOnce`, see above |
| `persistence.retain` | `true` | Volumes stay when agent hosts go |
| `persistence.minFree` | `"5Gi"` | With less space the runner takes no new threads. Empty doesn't look |
| `drain.timeout` | `480` | Seconds that running turns get when a pod stops |
| `drain.terminationGracePeriodSeconds` | `null` | `null` is `drain.timeout` and 90. Less is refused |
| `nodeSelector` | `{}` | **Required.** The nodes with KVM |
| `tolerations` | `[]` | **Required.** Of the taint on those nodes |
| `onePerNode` | `true` | No two agent hosts on a node |
| `podDisruptionBudget.enabled` | `true` | Whether there is one |
| `podDisruptionBudget.maxUnavailable` | `1` | How many agent hosts may go at once when nodes are drained |
| `autoscaling.enabled` | `false` | A HorizontalPodAutoscaler |
| `autoscaling.minReplicas` | `1` | |
| `autoscaling.maxReplicas` | `4` | |
| `autoscaling.metrics` | `[]` | **Required with it.** As in `spec.metrics` of autoscaling/v2: the turns that wait in botcore |
| `autoscaling.behavior` | `{}` | As in `spec.behavior` |
| `networkPolicy.enabled` | `true` | Whether there is one |
| `networkPolicy.botcore` | `[]` | **Required with it.** Where botcore is, as in `spec.egress[].to` |
| `networkPolicy.botcorePorts` | `[8080]` | The ports of botcore's pods |
| `networkPolicy.dns` | `[{"namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":"kube-system"}},"podSelector":{"matchLabels":{"k8s-app":"kube-dns"}}}]` | Where the cluster's DNS is. Empty is any address |
| `networkPolicy.public.enabled` | `true` | Whether pods reach public addresses |
| `networkPolicy.public.ports` | `[443]` | At which ports |
| `networkPolicy.public.except` | `[]` | More addresses that they don't reach, such as those of the nodes |
| `networkPolicy.extraEgress` | `[]` | More that they reach, as in `spec.egress` |
| `podAnnotations` | `{}` | |
| `podLabels` | `{}` | |
| `priorityClassName` | `""` | |

An entry of `runtimes` has the keys of a `[[runtime]]` in the runner's file, written like this:

| Key | What it is |
|---|---|
| `name` | **Required.** What threads and bots call it |
| `agent` | **Required.** awman's name for the agent. The first entry's is awman's default |
| `model` | Empty leaves it to the agent |
| `repos` | The repositories that threads may name, with `*` for a part of a path. Required, and only those whose authors you trust |
| `turnTimeout` | Such as `2h`. Stops a turn that runs longer, whether it hangs or works |
| `onInterrupt` | What becomes of a turn that was cut off, without a journal: `stop`. There is nothing else yet |
| `journal` | `true` has a turn that was cut off go on where it was. Only with the agent `aw`, see [above](#a-journal) |
| `manifest` | **Required with a journal.** The name of one in `awman.manifests` |
| `effects` | With a journal: what repeating a tool's call does, by the tool's name: `pure`, `idempotent` or `once`. Without it, the tool says so |
| `snapshot` | When the files are stored: `call`, the default with a journal, or `turn` |
| `allowOlderFiles` | With a journal, `snapshot: turn` needs `true` here |

With runtimes for more than one agent, the chart turns awman's builder on. awman then gets the
image of another agent than the first when that one starts. It never builds one from a registry.
