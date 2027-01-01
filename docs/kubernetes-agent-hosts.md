# Agent hosts on Kubernetes

An **agent host** is a machine that runs coding agents in sandboxes: an [awman](https://github.com/prettysmartdev/awman) daemon, which starts each agent in a microVM, and `botcore-awman`, the runner that takes turns from botcore and gives them to awman. The Helm chart `botcore-agent-hosts` runs such hosts as pods, on nodes with KVM.

You need none of this if your nodes have no KVM. A runner dials out to botcore, so agent hosts can stay outside of the cluster and connect from there. [botcore itself](kubernetes.md) runs on any cluster.

**This is experimental**, for as long as awman gives its microVM runtime that label.

**The chart isn't released yet.** Its image has awman 0.16.0, and the runner works with no older one. The chart is released with botcore's first release. Until then it is for trying, from a checkout of this repository. What isn't there yet is in [What is left](#what-is-left).

These pages have the steps for one kind of cluster each:

| Cluster | Page | Tested |
|---|---|---|
| k3s | [k3s](agent-hosts/k3s.md). Begin here: it goes from an empty machine to a turn in a microVM | [In part](#tested) |
| GKE Standard | [GKE](agent-hosts/gke.md) | **Untested** |
| EKS | [EKS](agent-hosts/eks.md) | **Untested** |
| AKS Standard | [AKS](agent-hosts/aks.md) | **Untested** |

## What you need

| | |
|---|---|
| Kubernetes | 1.33 or newer. Native sidecar containers are stable from there on |
| Nodes | x86-64, with `/dev/kvm`. On a virtual machine that takes nested virtualization. Give them a pool of their own, with a label and a taint |
| A namespace | For the agent hosts and nothing else, with the Pod Security level `privileged`, or `baseline` in the mode `device-plugin` |
| A registry | With an image for each repository and agent, see [Agent images](#agent-images). It also has the hosts' own image, until there is a release |
| botcore | At an address that the pods reach |
| A runner token | In a Secret in the namespace of the agent hosts, see [The runner token](#the-runner-token) |

## Install

```sh
kubectl create namespace agent-hosts
kubectl label namespace agent-hosts pod-security.kubernetes.io/enforce=privileged
kubectl label node NODE pool=agent-hosts
kubectl taint node NODE pool=agent-hosts:NoSchedule
```

The image of the pods isn't published yet. Build it in a checkout, and push it to your registry:

```sh
make agent-host-image AGENT_HOST_IMAGE_TAG=registry.example.com/botcore-agent-host:dev
docker push registry.example.com/botcore-agent-host:dev
```

### With an awman that you build

The build above takes awman v0.16.0 from its release, and checks its checksum. For trying, it also takes an awman that you have built, for example from awman's `main`:

```sh
make agent-host-image AWMAN_BINARY=/path/to/awman AGENT_HOST_IMAGE_TAG=registry.example.com/botcore-agent-host:dev
```

It has to be for Linux on x86-64, with awman's microVMs in it (`--features builtin-runtime`), and has to work with glibc 2.39, which the image has. A binary that was built on a newer system may not start. The image's label `dev.prettysmart.awman.version` and `botcore-awman version` then say `local-` and the start of the binary's checksum, and not the version of a release.

### The values

These values, in a file `agent-hosts.yaml`, have what the chart can't know. It refuses an install in which a required one is missing, and says which. [Its README](../deploy/chart/botcore-agent-hosts/README.md#all-values) has all values:

```yaml
image: {repository: registry.example.com/botcore-agent-host, tag: dev}
botcore:
  url: http://botcore.botcore.svc:8080
  tokenSecret: {name: botcore-runner, key: token}
runtimes:
  - name: coder
    agent: claude
    repos: ["https://github.com/acme/*"]   # required: what threads may work on. With agent aw, see "A journal"
kvm:
  gid: 992                                 # stat -c %g /dev/kvm, on the node
agentImages:
  registry: registry.example.com
network:
  allow: [api.anthropic.com]               # what the sandboxes may reach
nodeSelector: {pool: agent-hosts}
tolerations:
  - {key: pool, value: agent-hosts, effect: NoSchedule}
networkPolicy:
  botcore:
    - namespaceSelector:
        matchLabels: {kubernetes.io/metadata.name: botcore}
```

```sh
helm install agent-hosts deploy/chart/botcore-agent-hosts -n agent-hosts -f agent-hosts.yaml
```

The resources are called `agent-hosts-botcore-agent-hosts`, after the release and the chart, and the first pod is `agent-hosts-botcore-agent-hosts-0`. `fullnameOverride` gives them a shorter name. All pods of the chart have the label `app.kubernetes.io/name=botcore-agent-hosts`, which the commands on these pages use:

```sh
kubectl -n agent-hosts get pods -l app.kubernetes.io/name=botcore-agent-hosts
```

Each entry of `runtimes` becomes one runtime of botcore, and the token has to name it. A thread says which repository it works on with the ref `repo`, and optionally `base`, from [its bot](../aspec/genai/agents.md). The chart works with botcore's operator and without it. For a second pool, install it again under another name.

## The pod

One pod is one agent host. It has two containers from one image, so the two programs that were tested together are those that run:

| Container | Runs | Holds | Privilege |
|---|---|---|---|
| `awman`, a native sidecar | `awman daemon start`. The microVMs are its child processes | The credentials for the model, Git and the registry | [KVM](#access-to-kvm) |
| `runner` | `botcore-awman run` | The token for botcore | None: no root, no added capabilities, a read-only file system |

Before them, three init containers run one after the other:

1. `owners` sets the owners of the volumes, because awman refuses directories that aren't its own. It is the only one that runs as root, with the capabilities `CHOWN`, `FOWNER` and `DAC_OVERRIDE` and no other, and it has ended before awman starts.
2. `kvm-check` looks whether awman will be able to use KVM, and says what is wrong if not.
3. `prepare` writes awman's configuration.

Both configurations are in annotations of the pod. So a change of the values replaces the pods by itself, and a pod keeps the configuration that it started with. **Whoever may read pods can read them**, so logins belong into Secrets, through `awman.env`, and not into `awman.config`.

awman starts before the runner and stops after it. The two talk over a socket in a small volume that only they have. There is no Service, no open port, no token of a service account, no Docker, and no socket from the node.

## Access to KVM

| `kvm.mode` | The container `awman` | |
|---|---|---|
| `privileged`, the default | Is privileged, and has `/dev/kvm` from the node. It can reach everything on the node | It needs nothing else in the cluster |
| `device-plugin` | Is unprivileged, without any capability. Of the node's devices it sees `/dev/kvm` alone | **Recommended for production.** It needs a device plugin in the cluster. The tests in CI run both modes |

awman needs nothing from "privileged" but the device, so the second mode gives up nothing.

On a node without `/dev/kvm` the pod doesn't start. In the mode `privileged` it stays in `Init`, and `kubectl describe pod` has the Event `MountVolume.SetUp failed for volume "kvm" : hostPath type check failed: /dev/kvm is not a character device`. In the mode `device-plugin` the pod stays `Pending`, because no node has the resource.

### The group of the device

`kvm.gid` has no default, because the number differs between distributions. Ask the node:

```sh
stat -c %g /dev/kvm
```

If it is wrong, the pod stops at the init container `kvm-check`, which names both numbers: `kvm.gid is 992 in the chart's values, and the node's /dev/kvm belongs to group 108: set kvm.gid to 108`. It also says so if the device is there and can't make a virtual machine.

```sh
kubectl -n agent-hosts logs POD -c kvm-check
```

All nodes of a pool need the same number. If they differ, make a pool for each.

### With a device plugin

The chart doesn't install one. [generic-device-plugin](https://github.com/squat/generic-device-plugin) is what was tried, with these arguments:

```yaml
args:
  - --device
  - |
    name: kvm
    groups:
      - count: 8
        paths:
          - path: /dev/kvm
```

- **The name of the resource is `devic.es/kvm`.** Older versions of the plugin, and many guides, have `squat.ai/kvm`. If the name isn't the one that the node offers, the pod stays `Pending`. `kubectl describe node NODE` shows what it offers, and `kvm.resourceName` changes what the chart asks for.
- `count` says how many pods on a node may have the device. It is no limit for microVMs.
- The plugin's own pods are privileged, and need a toleration for the taint of the pool. Give them a namespace of their own.
- `kvm.gid` is needed here too.

The namespace of the agent hosts can then have the level `baseline`.

## Nodes and security

**A pool is one trust domain.** A privileged pod can reach everything on its node, and all agents of a pool share its credentials. So:

- Nothing else runs on these nodes. The label and the taint see to that, and the chart refuses to install without `nodeSelector` and `tolerations`.
- One node has one agent host (`onePerNode`). That counts those of other releases and namespaces, too.
- Tenants who don't trust each other get separate pools, each with its own token, credentials, namespace and nodes. Give each token only its tenant and its runtimes.
- **Name the repositories in `repos`, and only those whose authors you trust.** The chart refuses a runtime without that list, and `*` in it stands for one part of a path, so no single pattern means every repository. A repository brings its own configuration for awman, and awman follows it: what it asks for of the host's variables, the agent gets. So assume that an agent can get at everything that its host has: the credentials in `awman.env`, and the clones of other threads. Give a pool credentials that can do no more than its work.
- **Keep `network.mode` at `allowlist`**, and name in `network.allow` only what the agents need.
- Don't turn on awman's network listener. The runner needs only the socket, and the chart refuses the setting.
- Give agent images a `USER`. Those from awman's Dockerfiles have one.
- Give the nodes no permissions in your cloud but to pull images.

## Agent images

awman can build images only with Docker beside it, and a pod has none. So agent images are always built elsewhere, and awman pulls them from a registry.

awman looks for `awman-<repo>-<agent>`. `<repo>` is the last part of the repository's address without `.git`, in lower case, with `-` for what a name of an image can't have. For `https://github.com/acme/Shop.git` and the agent `claude` that is `awman-shop-claude`.

**Two repositories with the same last part would share an image**, such as `acme/shop` and `other/shop`. List the last parts in `agentImages.repositories`, and the chart refuses two that do. Put such repositories into separate pools.

When two sessions first need the same image, awman may report that another process holds its import lock. The runner waits within its existing 30-second daemon budget, closes each failed setup under its owner lease and tries a fresh clone before submitting a command. A missing image or denied registry login still fails immediately; inspect the runner's log for the image and awman's message.

### Build them in CI

In the repository, `awman init --agent claude` writes `Dockerfile.dev`, for what the project needs, and `.awman/Dockerfile.claude`, which adds the agent. Commit both. If a repository doesn't have them, awman writes its own into each thread's clone, and they end up on the thread's branch with the first turn. Then CI builds them in this order, because the second begins with the first:

```sh
docker build --platform linux/amd64 -t awman-shop:latest -f Dockerfile.dev .
docker build --platform linux/amd64 -t registry.example.com/awman-shop-claude:latest -f .awman/Dockerfile.claude .
docker push registry.example.com/awman-shop-claude:latest
docker inspect --format '{{index .RepoDigests 0}}' registry.example.com/awman-shop-claude:latest
```

Only the second image is pushed. The last line prints its digest.

- Use Docker's own builder. One of Buildx with the driver `docker-container` doesn't find the first image.
- Layers have to be plain or packed with gzip. awman refuses zstd.
- The image needs `/bin/sh`, a `USER` and `ENV HOME`, all of which awman's Dockerfiles have.

### Pin them by digest

awman keeps an image that it has, for as long as its source is the same. **So a new image under the tag `latest` isn't fetched by a host that has the old one on its volume.** Name the digest instead. Then every host runs the same image, and a new digest is what brings the new image:

```yaml
agentImages:
  registry: registry.example.com
  repositories:
    - name: shop
      digests: {claude: "sha256:…"}      # agent: digest
    - docs                               # without a digest, it is the tag latest
```

### A registry with a path, or with a login

With a path, such as `ghcr.io/acme`, `agentImages.repositories` is required. awman itself takes no path there, so the chart writes the whole name of each image into its configuration. **A repository that isn't in the list then has no image.** Images with other names can be in `awman.config`, under `runtime.builtin.images`, and win over those of the chart.

The login is a Secret in the namespace of the agent hosts:

```sh
kubectl -n agent-hosts create secret docker-registry registry-login \
  --docker-server=ghcr.io --docker-username=USER --docker-password="$REGISTRY_TOKEN"
```

Name it in `agentImages.credentialsSecret`. awman reads the login from it, so the login itself has to be in it. A Docker configuration that only names a credential helper doesn't work. Pulling with a login hasn't been tried yet.

### Several agents, and your own

- awman fetches the image of the first runtime's agent together with the clone. If the runtimes have other agents too, it fetches theirs when such an agent starts for the first time. That hasn't been tried yet.
- An agent that awman doesn't know needs a definition, which goes into `awman.agents`. **It has to have an `[automation]` table with an adapter**, because the runner has awman run every agent in its automation mode. It can't have the name of an agent that awman brings.

### A registry in the cluster

It works, with two more settings. Plain HTTP has to be allowed, and so has the way there, because the NetworkPolicy closes private addresses:

```yaml
agentImages:
  registry: registry.registry.svc.cluster.local:5000
  insecure: true            # plain HTTP, for this registry only
networkPolicy:
  extraEgress:
    - to:
        - namespaceSelector:
            matchLabels: {kubernetes.io/metadata.name: registry}
      ports: [{port: 5000, protocol: TCP}]
```

awman pulls from it, and not the node. So the node's container runtime needs no set-up for agent images. It does if the agent host's own image is to come from there: `image.repository` is pulled by the node, like that of any pod, and by a name that the node can resolve. The [page for k3s](agent-hosts/k3s.md) has a whole example.

## Credentials

What awman needs comes from Secrets, through `awman.env`. This is a key for the model, and a login for Git:

```yaml
awman:
  config:
    agents: {auth: {mode: passthrough}}    # there is no keychain in a pod
    overlays: ["env(ANTHROPIC_API_KEY)"]   # the agent gets this variable
  env:
    - name: ANTHROPIC_API_KEY
      valueFrom: {secretKeyRef: {name: agent-credentials, key: anthropic}}
    - name: GIT_TOKEN
      valueFrom: {secretKeyRef: {name: agent-credentials, key: git}}
    - {name: GIT_CONFIG_COUNT, value: "1"}
    - {name: GIT_CONFIG_KEY_0, value: credential.https://github.com.helper}
    - name: GIT_CONFIG_VALUE_0
      value: '!f() { echo username=x-access-token; echo "password=$GIT_TOKEN"; }; f'
```

Git works over HTTPS only: the image has no SSH client. awman clones and pushes itself, in its container. The agent in the sandbox gets the files, and needs no login for Git.

## A journal

Without a journal, a turn that loses its runner, its awman or its microVM fails, and the thread's next turn works. **With one, the turn goes on**: the agent starts again in a new microVM, asks for the same calls, and gets back what the finished ones gave. That holds on the same host and on another one.

- Only the agent `aw` can do that. It asks the runner before each call of the model and of a tool, over HTTP at `host.awman.internal:7071`. That is a port on the pod's own loopback, which the chart opens for the microVMs with awman's `network.hostPorts`. It isn't reachable from outside of the pod.
- A runtime needs `agent: aw`, `journal: true` and the name of a manifest in `awman.manifests`. [The chart's README](../deploy/chart/botcore-agent-hosts/README.md#a-journal) has a whole one, and what has to be in it.
- **A call that was cut off isn't always repeated.** A call of the model is made again, and so is a tool that only reads. For one that may have taken effect, such as a shell command, the model is told that nobody knows. It is never run a second time by itself.
- `helm template` refuses what can't work: a journal for another agent, without a manifest or with `network.mode: none`.

### Snapshots of the files

With a journal, the files of a thread are stored after each tool call, as a commit in the thread's own repository, under `refs/awman/snapshots/`. A turn that goes on at another host starts from them.

- **The login for Git needs the right to push these refs.** Whoever may read the repository can fetch them, also files that the agent never committed. awman removes them when they aren't needed any more.
- Each tool call is a push, and there are more to clean up. An agent with many short calls can reach a limit of your Git server. GitHub, for one, recommends at most 6 pushes in a minute for a repository, and refuses files above 100 MB.
- If a snapshot isn't stored within 20 seconds, the turn fails. So Git that is slow or down ends turns with a journal.
- `snapshot: turn` pushes only when a turn ends without its work on the branch. A turn that goes on at another host can then have older files than its finished calls left, so it also needs `allowOlderFiles: true`.
- They are objects in the thread's clone, too, and take space on [the volume](#the-volume). awman makes none for a clone with more than 10 GiB of Git objects.

Without a journal, a turn that ends without a push also gets a snapshot, if its host lives. Then the thread's next turn has its files on any host.

## Size and storage

`slots` is how many turns a pod runs at once, and `guest` the size of a microVM. The rest follows from them.

### Memory

```
limit = slots × (guest.memory + memory.overheadPerSlot + memory.cachePerSlot) + memory.base
```

With the defaults, that is 2 × (2048 + 64 + 128) + 256 = 4736 MiB. The request is the same, so the node has that memory for sure.

The sandboxes are child processes of awman, in its container. **If the container goes over its limit, the kernel kills awman and every sandbox at once**, whichever of them grew last. With the same slots it then happens again. In the trial that was a loop. So the chart refuses a limit below what was measured: the guest and 15 MiB for each slot, and 100 MiB for awman.

- **A healthy pod shows its memory at the limit.** The rest is file cache from the disks of the guests, which the kernel gives back when somebody needs it. Alert on `OOMKilled`, and not on a full pod.
- awman doesn't know the limit. So the chart also sets the sizes under `guest` as variables of awman, which win over a repository's own `.awman/config.json`: no repository can ask for a larger guest than the sum has.

### The volume

Each pod has a volume of its own, with clones, imported images and the native conversations of agents such as Claude Code. What has to be right is in botcore and in Git. So a lost volume costs time, those conversations, and what an interrupted turn had left in its clone without a push or a snapshot.

- `persistence.enabled: false` puts all of that on the node's disk, and it goes with the pod.
- `guest.rootDisk` and `guest.mountQuota` limit what one sandbox can write. For each slot the volume needs both, and besides them room for the images and the clones. With [snapshots](#snapshots-of-the-files), a clone grows with what its agent changes.
- When less than `persistence.minFree` is left, the host takes no new threads, and running turns get `drain.timeout` to end. The runner looks every 10 seconds. The pod isn't ready meanwhile, and the log and `doctor` say why. It goes on by itself when there is a tenth more than `minFree`.
- **Nothing removes the clone of a thread that rests.** It stays until the thread is deleted in botcore, and the host hears of that only while it is connected. A host with too little space isn't, so deleting threads then frees nothing: it needs a larger volume. Watch the space, and count a clone for each thread that you keep.
- **`helm upgrade` can't change `persistence.size`** of hosts that are there: Kubernetes refuses it. If the storage class allows it, make each claim larger with `kubectl patch pvc`, then delete the StatefulSet with `--cascade=orphan`, which leaves its pods running, and upgrade with the new size.
- **Only one pod can ever use a volume.** awman leaves files behind when it is killed, with which it doesn't start again in the new container: awman #210 (stale awman.pid blocks restart). The chart deletes them before each start, and with them goes awman's own guard against two daemons on one volume. So the chart makes the claims itself, one for each pod, and takes no claim that is there already. With the access mode `ReadWriteOncePod`, Kubernetes refuses the volume to a second pod, which then stays `Pending` with an Event that names the claim. `ReadWriteOnce` is only for storage that can't do that. With it, never delete a pod with `--force`, and never mount the claim in a pod of your own.
- With `persistence.retain`, the volumes stay when the number of pods goes down or the chart is uninstalled. Delete the claims yourself when you don't need them any more.

## Drain, scaling and upgrades

### What a stop does

A pod is told to stop when its node is drained, on an upgrade, and when the number of pods goes down:

1. The runner takes no new turns, and gives up the threads that are idle.
2. Turns that run have `drain.timeout` to end, 480 seconds by default.
3. Those that are left are told to stop. A turn with [a journal](#a-journal) is handed over and goes on elsewhere. Any other one fails with `the turn lost its runner and its runtime can't replay`, and the thread's next turn works.
4. The runner cancels every command that still runs, and waits until it is gone. Without that, awman would wait for it until Kubernetes kills the pod.
5. The runner ends, and then awman, which has nothing left to do.

Steps 3 and 4 take 80 seconds at most. The chart sets the pod's grace period to `drain.timeout` and 90 seconds, 570 by default, and refuses a shorter one.

**A cloud can cut the grace period short.** Spot nodes have two minutes or less, and Cluster Autoscaler by default waits 10 minutes when it removes a node (`--max-graceful-termination-sec`). The chart's default fits into those 10 minutes, and a longer `drain.timeout` doesn't. If the time is too short, the pod is killed in the middle:

- The sandboxes die with awman, and none is left on the node.
- botcore gives the threads to other hosts when their leases have run out, 30 seconds later by default. A turn with a journal goes on there, and any other one fails.
- When awman starts again on that volume, it runs none of the old commands again.

So set `drain.timeout` to less than the time that your nodes really have, minus 90 seconds.

To drain a node, `kubectl` has to be told that the socket's volume may go, and to wait long enough:

```sh
kubectl drain NODE --ignore-daemonsets --delete-emptydir-data --timeout=15m
```

A PodDisruptionBudget lets one agent host go at a time. It counts for drains, and not when you lower the number of pods.

### When awman or the runner is killed

Both start again in the same pod. What becomes of a turn that ran:

| | With a journal | Without one |
|---|---|---|
| awman is killed, with its microVMs | The runner starts the agent again in a new microVM. After three starts it gives up, and the turn fails | The turn fails with `awman stopped the agent's command before it was done (daemon_restarted)`, or another code. The agent isn't started again |
| The runner is killed | awman stops the microVM, and the turn goes on at the next runner | The same, but the turn fails |

- **If awman is killed after an agent has ended and before its files are pushed, it can call the command done and push nothing**: awman #211 (restart marks unpushed work as done). So the runner looks for that itself. With a journal it starts the agent once more, which has nothing left to do, and awman pushes. Without one, the turn fails with `awman ended the agent's command without pushing its work`. The files are in the thread's clone on that host, and in a snapshot if one could be stored.
- In the tests with awman 0.15.3, one turn in some hundreds failed with `cleanup_timeout` though nothing was killed: awman could not confirm that it had put the agent's settings away. Whether awman 0.16 does that hasn't been measured.

### Leases

**Only one runner works for a thread at a time, also when one is dead, hangs or is cut off.** Two leases see to it. botcore's says which runner has the thread. awman's, which the runner takes for each turn, says who may work in the thread's session, and awman stops the microVM of an owner that doesn't renew it. awman's always ends first:

| After the last renewal of botcore's lease | With the default of 30 seconds |
|---|---|
| The runner no longer relies on it, and gives awman's back | 20 s |
| awman's lease is over at the latest, if the runner can't do even that | 26 s |
| The microVM is gone at the latest | 28 s |
| botcore gives the thread to another runner | 30 s |

- **`BOTCORE_LEASE_TTL` has to be 18 seconds or more.** With less there is no room for this, and the runner opens no thread.
- **Don't make it shorter than the default without a reason.** awman's lease is a third of it less 4 seconds, and awman writes each renewal to its disk. With 30 seconds the disk may be stuck for up to 4 seconds before a healthy turn loses its microVM, and with 20 for less than 2. On a slow disk, make it longer.
- It needs an awman that lives. If awman is dead, so are its microVMs, which are its child processes.
- What the agent has already sent to somebody else can't be taken back.
- They don't help against a microVM that hangs under a runner that lives. See [A time limit on turns](#a-time-limit-on-turns).

### Upgrades

`helm upgrade` replaces one pod after the other, and waits until each is ready. With four hosts and long turns, that can take 40 minutes with the defaults. A change of the values does the same, because the configuration is a part of the pod. A host with too little disk isn't ready, so an upgrade waits for it.

A turn that runs goes on in its pod until it ends or `drain.timeout` is over. A turn with a journal goes on in another pod, also across an upgrade, if the runner has the same `Version()`. The notes of the release say when it hasn't.

**Give each submit a key.** While botcore is upgraded or can't be reached, an app can't know whether a submit arrived. With the same key, a repeat adds nothing and returns the first turn. Without one, it makes a second turn, and the agent does its work twice. See [Turns that run in a downtime](kubernetes.md#turns-that-run-in-a-downtime).

### Readiness

A pod is ready when `botcore-awman doctor` finds nothing wrong. To see what it finds:

```sh
kubectl -n agent-hosts exec POD -c runner -- botcore-awman doctor -config /etc/botcore-awman/botcore-awman.toml
```

Each line begins with `ok`, `failed` or `skipped`. The checks are:

| | |
|---|---|
| `config` | The runner's configuration can be read |
| `token` | There is a token. Not whether botcore takes it |
| `awman` | awman answers |
| `features` | It has what the runner needs, and as many slots |
| `runtimes` | It can run what the runtimes ask for |
| `disk` | There is as much space as `persistence.minFree` says |

**It doesn't look whether botcore can be reached**, so a pod can be ready and get no work. The log of the container `runner` says that.

There is no liveness probe for awman, and you shouldn't add one: a restart of awman kills every sandbox.

### Scaling

The number of hosts is fixed by default (`replicas`). With `autoscaling.enabled`, a HorizontalPodAutoscaler goes by the queue of botcore. It needs an adapter that brings metrics from Prometheus, and [the metric `botcore_runtime_turns_wanted`](kubernetes.md#scaling-1), what waits and runs for a runtime:

```yaml
autoscaling:
  enabled: true
  minReplicas: 1
  maxReplicas: 4
  metrics:
    - type: External
      external:
        metric:
          name: botcore_runtime_turns_wanted
          selector: {matchLabels: {runtime_id: "…"}}
        target: {type: AverageValue, averageValue: "2"}   # slots
  behavior:
    scaleDown:
      stabilizationWindowSeconds: 600
      policies: [{type: Pods, value: 1, periodSeconds: 900}]
```

`botcore runtimes` says which `runtime_id` a runtime has. Another database has other ones, and a restored one can, so look again after a restore or a move. A pod that goes drains like in any other stop, and `behavior` keeps several from going at once.

`replicas` counts no more then. Turning autoscaling on keeps the hosts that there are. A tool that renders the chart without asking the cluster, such as Argo CD, can't do that: the number drops to one when autoscaling is turned on. Do it while no turn runs.

New nodes take minutes to come. Turns wait in the queue meanwhile, and nothing is lost. If that is too long, keep `minReplicas` at what you usually need.

## A time limit on turns

awman doesn't notice a microVM that hangs, for example after a cloud has moved the node's virtual machine while it ran. A guest whose agent has used up its memory can do the same: in a test, such a guest kept its processor busy for minutes and never ended. The turn then runs forever and keeps its slot. Leases don't help, because the runner is alive.

```yaml
runtimes:
  - name: coder
    agent: claude
    repos: ["https://github.com/acme/*"]
    turnTimeout: 4h
```

When a turn has run for that long, the runner cancels it, and it ends with the error `the turn was stopped because it ran for longer than turn_timeout = "4h" of the runtime "coder" allows`. The thread's next turn works. The time counts from when the runner begins with the turn. The first clone isn't in it, and waiting for an earlier turn's command is.

**It also stops real turns that take longer.** It can't tell a hung sandbox from an agent that works on something large. So it is off unless you set it. Set it well above the longest turn that you expect.

## Network policy

If the cluster's network enforces NetworkPolicies, nobody can connect to the pods, and they can connect only to:

| To | Values |
|---|---|
| The cluster's DNS | `networkPolicy.dns` |
| botcore | `networkPolicy.botcore`, `networkPolicy.botcorePorts` |
| Public addresses at port 443: Git, the registry and the model | `networkPolicy.public` |
| What you add | `networkPolicy.extraEgress` |

"Public" is everything but `0.0.0.0/8`, `10.0.0.0/8`, `100.64.0.0/10`, `127.0.0.0/8`, `169.254.0.0/16` with the cloud's metadata, `172.16.0.0/12`, `192.168.0.0/16`, `198.18.0.0/15`, `240.0.0.0/4`, `::1`, `fc00::/7` and `fe80::/10`.

- **What a sandbox sends leaves through the pod**, so the policy covers it too. awman's `allowlist` comes first and knows names. A NetworkPolicy knows only addresses, and is the second line.
- **List your nodes' addresses in `networkPolicy.public.except` when they are public addresses, and the API server's when it is one.** Else they count as public like any other. A pod doesn't start on a node whose own address is such a one: its init container `kvm-check` says which address to add. It sees the address that Kubernetes has for the node. Other addresses of a node, and the API server's, are yours to list.
- **It takes some seconds after a pod has started until its policy is in force**, also when the pod is ready already. In a test on k3s it was 7 seconds. Until then only awman's own rules hold.
- Kubernetes doesn't promise that a policy holds towards the node that the pod itself is on. On k3s it did. Try it on your network. It is one more reason to keep `allowlist`.
- If the cluster has a DNS cache on each node (NodeLocal DNSCache), put its address into `networkPolicy.dns`.

### Services in the cluster

awman refuses private addresses to sandboxes, in every mode, and no setting changes that. So:

| Service in the cluster | Works |
|---|---|
| A Git server | Yes. awman itself clones and pushes, from its container. Allow it in `extraEgress`. The agent can't reach it from the sandbox, for example with `git fetch` |
| A registry | Yes, for the same reason, see [above](#a-registry-in-the-cluster) |
| A gateway for models, or any other API that the agent calls | Not at its address in the cluster. It needs a name with a public address and TLS. Put the name into `network.allow` |

## The runner token

A pod can only read Secrets of its own namespace. The agent hosts have a namespace of their own, so the token has to be there.

### With botcore's operator

A [`BotcoreToken`](kubernetes.md#tokens) has to be in the namespace of its `Botcore`, and **the operator writes its Secret into that namespace and no other.** So make the token there, and copy it:

```yaml
apiVersion: botcore.prettysmart.dev/v1alpha1
kind: BotcoreToken
metadata:
  name: agent-hosts
  namespace: botcore
spec:
  botcore: {name: botcore}
  kind: runner
  runtimes: [coder]
  tenants: [acme]
  overlap: 24h
```

```sh
kubectl -n botcore wait --for=condition=Ready botcoretoken/agent-hosts
kubectl -n botcore get secret agent-hosts -o jsonpath='{.data.token}' | base64 -d |
  kubectl -n agent-hosts create secret generic botcore-runner --from-file=token=/dev/stdin --dry-run=client -o yaml |
  kubectl apply -f -
```

The operator doesn't know the copy. **When the token is rotated, you copy it again and restart the agent hosts, before the old one ends:**

1. Change `spec.rotation`, for example to the date, and wait for the new token:

   ```sh
   kubectl -n botcore patch botcoretoken agent-hosts --type merge -p '{"spec":{"rotation":"2027-01-15"}}'
   kubectl -n botcore wait --for=jsonpath='{.status.active.rotation}'=2027-01-15 botcoretoken/agent-hosts
   ```

2. Copy the Secret as above.
3. Restart the hosts, which read the token when they start: `kubectl -n agent-hosts rollout restart statefulset -l app.kubernetes.io/name=botcore-agent-hosts`.

The old token works for `spec.overlap`, 10 minutes by default. A restart that lets turns finish takes longer than that, up to the grace period for each host, so the example has 24 hours. A host that still has the old token after that is cut off, and its turns are lost. The rule that a token stays for as long as a pod has it is only for a `RunnerPool`.

The same happens if somebody changes what the token may do, or deletes the Secret in botcore's namespace: the operator makes a new token, and the copy has the old one.

### Without the operator

Make the token with the command line, straight into the Secret:

```sh
kubectl -n botcore exec deploy/botcore -c botcore -- /botcore token create runner --runtime coder --tenant acme |
  tr -d '\n' | kubectl -n agent-hosts create secret generic botcore-runner --from-file=token=/dev/stdin
```

It is valid until you revoke it. To replace it, make another one, change the Secret, restart the hosts, and then run `botcore token revoke ID` for the old one.

## When something goes wrong

| What happens | What it means |
|---|---|
| A node is lost, and its pod stays in `Terminating` | botcore gives the threads to other hosts when their leases have run out, whatever Kubernetes does. Kubernetes doesn't start the pod elsewhere, because it can't know that the old one has ended, so the volume is never used twice. Once you are sure that the node is off, delete its Node object |
| A pod stays `Pending` after its node is gone | Its volume may be bound to that node or zone. A volume on a node's own disk, as k3s makes them, comes back only with the node. If the node is gone for good, delete the claim and then the pod |
| The cloud moves a node's virtual machine while it runs | Guests can hang after it, and awman doesn't notice. A [time limit](#a-time-limit-on-turns) ends such a turn. If your cloud lets you switch that kind of maintenance off for a pool, do |
| The cluster's DNS answers differently in the sandbox than in the pod | A sandbox gets answers only for names in `network.allow`. If such a name has a private address inside your network, the sandbox is refused although the pod gets through. Use a name with a public address |
| The registry or Git is down | A host starts without them, and turns that need them fail. Images that are on the volume already are used |
| A spot node gets a short notice | The notice is shorter than the drain, so turns that run are lost as [above](#what-a-stop-does). Use spot nodes only if that is fine |
| Turns wait although there are hosts | All slots are taken, a host has too little disk, which `doctor` says, or the hosts don't reach botcore, which the runner's log says |
| awman says that a socket path is too long | That can't come from the chart: a system allows about 100 characters, and the path in the pod has 32 and is no value |
| An image is missing, or the login is refused | The turn fails with `awman could not get the agent's image`, and the error says which name it must have. The setting `imageSource` that it names is `agentImages.registry` of the chart. The runner doesn't try such a turn again. The log of the container `runner` has the image's whole name and awman's own message |

## Tested

Only what somebody ran is in this table. A cluster that isn't in it is untested, and not supported.

| Cluster | Date | Versions | What | Result |
|---|---|---|---|---|
| k3s, one node, a virtual machine with nested virtualization | 2026-12-28 | k3s v1.33.13+k3s2, awman 0.15.3, generic-device-plugin at cbb5433 | [The trial](../deploy/agent-hosts/trial/RESULTS.md): the pod by hand, in both KVM modes, with a script in place of the runner and of the agent | Passed |
| k3s, three nodes without KVM | 2026-12-28 | k3s v1.33.13, awman 0.15.3 | The chart with the real awman and the real runner. A node without `/dev/kvm`, a wrong `kvm.gid`, a second pod for a volume with `ReadWriteOncePod`, and the NetworkPolicy from inside a pod: the DNS, botcore and a public HTTPS address were open. The API's Service, another pod, the metadata address, and the kubelet's and the API's port on the nodes were closed | Passed. No microVM and no turn |
| k3s, one server and three workers in Docker containers, without KVM | 2026-12-28 | k3s v1.33.13+k3s2, a stand-in for awman | The suite `make e2e-agent-hosts`, with the chart, the runner and botcore: two pools, killed containers and pods, a stop in the middle of turns, a time limit on a turn, a node that is drained and one that is cut off, too little disk, no KVM and a wrong group, the NetworkPolicy without the way to a public address, and upgrades of the hosts and of botcore under load. Then 300 turns while pods, containers and nodes went away at random | Passed. Of the 300 turns, 293 were done, and 7 failed because they lost their host, as they do without a journal. No real awman and no microVM: the tests that need KVM were skipped |
| None: Docker on one machine | 2026-12-28 | awman 0.15.3 with its Docker runtime | The real runner beside the real awman, both as plain processes: turns that push files, a time limit on a turn, a stop with and without enough time, and awman killed in the middle | Passed. Not in a pod, and not with microVMs |
| k3s, one server and three workers in Docker containers on a GitHub runner with KVM | 2026-12-28 | k3s v1.33.13+k3s2, awman 0.15.3, generic-device-plugin | The CI job `agent-hosts` of `make e2e-agent-hosts`: turns from botcore in microVMs in pods of the chart, in both KVM modes, with the files of each turn on its thread's branch. A killed pod, awman and runner, a pod that is told to stop, the time limit on a turn with a microVM that hangs, and what a guest reaches. The agent is a script, and the runtime has no journal | Passed |
| k3s, one server and three workers in Docker containers, on a virtual machine with KVM | 2026-12-28 | k3s v1.33.13+k3s2, awman 0.15.3, generic-device-plugin at cbb5433 | The suite `make e2e-agent-hosts AGENT_HOSTS=kvm`, all of it: the same as two rows up with the real awman and a microVM for each turn, a script in place of the agent, and a Git server and a registry in the cluster. Besides, a look around from inside a microVM, a microVM that is stopped until its turn's time limit, the device plugin, and awman killed between an agent's end and the push. Then 1,000 turns while pods, containers and nodes went away at random | Passed, once the runner failed a turn that awman had ended without a push. Of the 1,000 turns, 926 were done, and 74 failed because they lost their host or their awman. Each ended once, no agent began twice, no microVM was left, and the file of each turn that was done was on its thread's branch |
| k3s, one node, on that machine | 2026-12-28 | k3s v1.33.13+k3s2, awman 0.15.3, Helm 3.19.4 | [The page for k3s](agent-hosts/k3s.md) by hand, from the install of k3s to its removal, with a scripted agent in place of Claude Code and a Git server in the cluster in place of GitHub. `awman init` and the two builds of Claude Code's image were run as the page has them | Passed. The turn ran in a microVM, and its file was on the thread's branch. No real agent, no model, no GitHub |
| None: one machine, a virtual machine with KVM | 2027-01-01 | awman 0.16.0, botcore at b1467a9 | `make chaos-demo MODE=kvm`: botcore, the runner and awman as plain processes, a microVM for each turn, with and without the journal. The sandbox, the runner, awman and botcore killed in the middle of a call | Passed. Not in a pod |
| k3s, one node, on that machine | 2027-01-01 | k3s v1.33.13+k3s2, awman 0.16.0, Helm 3.19.4, botcore at b1467a9 | `make chaos-demo` in the cluster: botcore with the bus `nats` and one replica and the agent hosts from their charts, a microVM for each turn, leases and the journal in a pod. The microVM, the agent host's pod, awman's container and botcore's pod killed in the middle of a call | Passed. No action twice, every turn with the journal done. One botcore pod, so no bus between pods |
| GKE Standard | | | | **Untested** |
| EKS | | | | **Untested** |
| AKS Standard | | | | **Untested** |

**Snapshots aren't in the table yet.** awman 0.16, leases and a journal in a pod are in the rows of 2027-01-01. The older rows are from awman 0.15.3, which has none of them.

A real agent with a model isn't in it either, nor is a cloud, nor a push to GitHub with a token. A drained and a lost node with microVMs are in the row of the virtual machine alone: in CI those two ran with the stand-in, and run with microVMs at night. arm64 can't work yet: awman's microVM runtime doesn't have it on Linux.

### Measured

On the machine of the last two rows, a cloud virtual machine with 4 vCPUs (Haswell class), 7.6 GB of memory and nested virtualization. The agent is a script that writes one file, so these are the times of the hosts alone. Another machine has other numbers.

| | |
|---|---|
| Start of a microVM, until awman says that it runs | 0.76 s with 512 MiB (0.68 to 1.02, 20 turns), 0.91 s with 2048 MiB (0.84 to 1.06, 21 turns). With two starting at once, 0.91 s with 512 MiB |
| From the submit to the first event of the agent | 2.5 s on a thread that has its clone (2.3 to 2.7, 15 turns). 3.0 s on a new thread, with the clone. 5.0 s for the first turn of a host, with the image from a registry in the cluster |
| From the submit to the end of such a turn | 3.3 s. Of that, 0.03 s pass until botcore has started the turn, and 0.8 s from the agent's end until its file is pushed |
| Memory of a microVM whose guest has used all of its 512 MiB | 510 MiB of its own, and 47 MiB of files that the kernel can give back |
| Memory of awman's container with two such microVMs | 1119 MiB that can't be given back: the two microVMs, about 40 of awman itself, and 12 of the kernel's. The rest up to the limit of 1664 MiB, which the formula gives, was file cache. Nothing was killed. The least that the chart takes, 1154 MiB, is 35 MiB more than that |
| A pod that was deleted by force, until its successor is ready | 8.2 s without a turn, 10.7 s with one. Its microVMs were gone within 4 s |
| A killed container of awman or of the runner, until the pod is ready again | 3 to 5 s. More after several kills in a row, up to 92 s, because Kubernetes then waits before it starts a container again |
| A turn whose host was deleted, until it has failed | 26 s, with botcore's lease of 30 seconds |
| A new agent host, from `helm install` to ready | 13 s, with the image on the node |

## What is left

- **A release of awman v0.16.0.** The chart and its image are published only with it.
- **An interrupted turn without a journal stops.** `onInterrupt` has only `stop`. That the agent goes on in its conversation (`continue`) or does the prompt again (`rerun`) is planned.
- **awman #210 (stale awman.pid blocks restart).** Until it is fixed, the chart deletes awman's old files before each start.
- **awman #211 (restart marks unpushed work as done).** Until it is fixed, the runner looks for unpushed work itself.
- **A microVM that hangs** isn't noticed. Only a [time limit](#a-time-limit-on-turns) ends such a turn.
