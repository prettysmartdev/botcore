# Trial: awman's microVMs in a Kubernetes pod

The trial that #28 asks for under "First, a trial", run by hand on one k3s node on 2026-12-28.

**Result: it works.** All eight questions pass, in both KVM modes. Nothing in the design of "The pod" or "Access to KVM" has to change. Four things came up that the image and chart have to deal with; they are under [Open problems](#open-problems).

Everything below was run. What was not run is listed under [Not tested](#not-tested).

## Versions

| | |
|---|---|
| Machine | A cloud virtual machine: 4 vCPUs (Intel, Haswell class, VT-x), 7.6 GB memory, 50 GB disk, nested virtualization on. Debian 13, kernel 6.12.100, cgroup v2 |
| Kubernetes | k3s v1.33.13+k3s2, one node, containerd 2.2.5-k3s1.33. Installed without traefik, servicelb and metrics-server |
| awman | v0.15.3 (commit ca6564a0), the released `awman-linux-amd64`, checked against the release's `SHA256SUMS`. Not checked against its attestation |
| Pod image | Ubuntu 22.04 (glibc 2.35), `image/Dockerfile` |
| Guest | Alpine 3.20 with curl and dig, pulled by awman from a plain-HTTP registry in the cluster. Guest kernel 6.12.111, 1 vCPU, 512 MiB |
| Device plugin | `ghcr.io/squat/generic-device-plugin@sha256:80bb979734d44e73c1a1905c93c9d84a41dcfd1713b71de16650c66188ae6d55` (revision cbb5433) |

Neither awman's main nor awman PR #208 was needed, and neither was built.

**All results are from awman v0.15.3.** The scripts and manifests beside this file are for awman v0.16.0, with `network.hostPorts` and `host.awman.internal`, and have not been run with it. `AWMAN_VERSION=v0.15.3 scripts/00-build.sh` builds the older one, which knows the port only as `runtime.builtin.network.hostPorts` and the host as `host.builtin.internal`.

## The pod that was tested

`manifests/30-pod.yaml`. One pod, two containers from one image, both as uid 1000:

- `awman`: a native sidecar (`initContainers` with `restartPolicy: Always`), `awman daemon start` in the foreground as PID 1, runtime `builtin`, privileged, `/dev/kvm` as a `hostPath` of type `CharDevice`.
- `runner`: a Python script with three listeners in the runner's place. No root, no capabilities, no privilege escalation, read-only root file system, default seccomp profile.
- They share one `emptyDir` with awman's socket. awman's state is on a volume claim.
- No service account token, no Docker, no socket from the node.

The agent is not a real one: a custom agent definition whose command is `/bin/sh -s`, so the "prompt" is a shell script that runs in the guest. No credentials were on the machine. Everything was asked of awman from the `runner` container, over the socket, with `image/trialctl.py`.

## The questions

### 1. A guest boots from the `awman` container, privileged and not as root: yes

awman ran as uid 1000 with no effective capabilities (`CapEff: 0`). The guest booted in under a second and ran the script as its own uid 1000:

```
uid=1000(agent) gid=1000(agent) groups=1000(agent)
6.12.111
MemTotal:         529224 kB
```

On the node the guest is one process, a child of awman: `/usr/local/bin/awman machine --name aw… --sandbox-id 1 --parent-watch-fd 97 …`.

Two things were needed that the issue does not mention:

- **The group of `/dev/kvm` on the node.** The device arrives in the container as `root:<the node's kvm group> 0660`, so the pod needs that group id in `supplementalGroups` (992 here; it differs between distributions). Without it awman still starts. The failure comes only with the first session: `the builtin runtime is unavailable: cannot access /dev/kvm: Permission denied (os error 13)`.
- **An init container that fixes the volumes' owners.** awman refuses a state directory that isn't `0700`, owned by its user and under trusted parents, and wants the same of the socket's directory. New volumes belong to root. Without the init container: `awman: invalid configuration: builtin state directory requires private ownership (0700) and trusted parents`. The init container runs as root with `CHOWN`, `FOWNER` and `DAC_OVERRIDE` only.

### 2. The guest reaches the listener in the other container and nothing else: yes, in `allowlist` mode

`scripts/02-network.sh`, with `network.mode: allowlist`, `allow: ["example.com"]`, `hostPorts: [8765]`. The guest calls `host.builtin.internal:8765`; awman connects to `127.0.0.1:8765` in the pod, where the *other* container listens. Its log shows the requests arriving from 127.0.0.1.

| From inside the guest | Result |
|---|---|
| `host.builtin.internal:8765`, the listed port | **200** |
| `example.com`, the one allowed name | **200** |
| Port 8766 on the pod's loopback, not listed | refused |
| The pod's own address, ports 8765 and 8767 | refused |
| The API server: by service address, by name, and on the node's port 6443 | refused, name does not resolve |
| The kubelet on the node, port 10250 | refused |
| Another pod: by its address, its service address, its service name, and its NodePort on the node | refused, name does not resolve |
| `169.254.169.254` and `metadata.google.internal` | refused, name does not resolve |
| A public host and a public address off the list | name does not resolve, refused |
| Cluster DNS and a public resolver, asked directly | no answer |
| Cluster names through the guest's resolver | no answer |
| Ping to the pod and to the node | no answer |

The guest's only route is a /30 link to awman's user-space gateway (172.16.0.5), which is also its resolver. The unlisted listeners saw no request at all.

`allowlist` is the mode the chart sets by default. `public` mode was probed as well; that comparison went to Connor directly.

No NetworkPolicy was in place. These results are awman's rule alone.

### 3. The second container can use awman's socket: yes

The `runner` container sees `api.sock` (`0600`, uid 1000) in the shared volume and has no `/dev/kvm`. From there, over the socket only: status, creating sessions (which makes awman pull the guest image), starting commands, reading their state and output, cancelling. awman accepts the connection because the uid is the same.

The directory holds more than the socket: `awman.pid` and `server.json` are in it too.

One thing did not work as expected: `GET /v1/worker/commands/{id}/events` gave the trial's client nothing while a command was still running, and everything once it had ended. Not looked into further.

### 4. Killing awman, and killing the container, leave no guest on the node: yes

`scripts/04-kill.sh`, with a guest in the middle of `sleep 900`. Guests were counted on the node with `pgrep`, every half second at first.

| | Guest gone | Then |
|---|---|---|
| SIGKILL to the awman process, from the node | within 0.5 s | The container restarts, pod Ready again in about 3 s |
| SIGKILL to the awman container | within 0.5 s | The same |
| Graceful stop of the container (SIGTERM, 20 s) | after the 20 s, when SIGKILL comes | The same |
| Deleting the pod (grace period 30 s) | after the 30 s | The pod is gone after 34 s |

After all four: no awman process, no guest process and no open `/dev/kvm` on the node. The `runner` container was never restarted.

awman is PID 1 of its container, so its death ends the container's PID namespace, and the kernel kills the guests with it. That is why they go at once.

Three findings:

- **awman cannot start again after it was killed** (awman bug, [open problem 1](#open-problems)). The trial's manifest works around it.
- **awman does not stop on SIGTERM while a command runs.** It waits for the command, without a limit, until Kubernetes kills it. The guests live exactly as long as the grace period.
- **awman 0.15.3 runs an interrupted command again** after every restart (`attempt` went from 1 to 4 in this test), with a new guest. awman PR #208 changes that; not tested here.

### 5. Two guests at once and the pod's memory limit

`scripts/05-memory.sh`. Two guests of 512 MiB, each holding 400 MiB. The limit is on the `awman` container, since the guests are its child processes.

**Within the limit (1536Mi): fine.** Each VMM process grew to 527 MiB when its guest had touched all its memory, so about 15 MiB on top of the guest's size. awman itself took about 60 to 100 MiB. Both commands ended normally. Two more observations:

- A VMM gives memory back: when a guest freed its memory, the VMM fell from 527 to 163 MiB within seconds.
- The container's memory use sat at the limit the whole time (1535 of 1536 MiB) without a kill. The rest is file cache from the guests' disk images, which the kernel reclaims. A dashboard will show a full pod that is healthy.

**Over the limit (900Mi): everything in the container dies at once.** Kubernetes sets `memory.oom.group` to 1 for the container, so the kernel killed awman and both VMMs together, whichever guest grew last:

```
Memory cgroup out of memory: Killed process 934983 (awman) …
Memory cgroup out of memory: Killed process 935036 (VM:agent-host) … anon-rss:436612kB
Memory cgroup out of memory: Killed process 935054 (fc_vcpu 0) …
```

The container's last state was `OOMKilled`. No guest was left on the node, and the `runner` container kept running. awman then started again, ran both commands again, and was killed again about 10 s later, in a loop, until the pod was deleted.

awman does not look at the limit. A guest still reports its full 529 MB, and nothing refuses a second guest that cannot fit.

### 6. awman starts again on the volume of the last pod: yes

`scripts/06-restart-volume.sh`. The first pod was deleted with one command finished and one running. The second pod, on the same claim, was Ready in 6 s:

- The session was restored (`Restored session …`).
- The finished command still had its record and its output.
- The running command was queued and run again (`Recovered stale running commands back to queued count=1`, `attempt=2`) in a new guest, and could be cancelled.
- A new session was ready in 2 s, without pulling the image again, and ran a command.

The socket's directory was a new `emptyDir` each time. A socket and pid file left on a kept volume were not tested, and [open problem 1](#open-problems) says what would happen to the pid file.

### 7. awman does not notice a guest that hangs

`scripts/07-hang.sh`. The guest's VMM process was stopped with SIGSTOP from the node. For 184 s, checked every 15 s, the command stayed `running`. awman's log had no line about it, and the command's record has no field that says so. The test was ended there, so the answer to "after how long" is: not within three minutes, and nothing in the behaviour suggests it would be later.

A cancel still works. With the VMM still stopped, `POST …/cancel` ended the command as `cancelled` within 6 s, and the VMM process was gone. awman logged `Failed to stop builtin agent; keeping its prompt files error=builtin runtime remove failed` and `code="runtime_wait_failed"`.

This is the bug that #28 says to file in awman if the trial shows it. Not filed: this session files nothing.

### 8. The same with generic-device-plugin and an unprivileged container: yes, all of it

`manifests/31-pod-device-plugin.yaml` and `40-device-plugin.yaml`, with `MANIFEST=31-pod-device-plugin.yaml` for the scripts. The `awman` container had `privileged: false`, no capabilities at all (`CapBnd: 0`), no privilege escalation and the default seccomp profile, and asked for `devic.es/kvm: 1`.

| Question | With the device plugin |
|---|---|
| 1 | The guest boots. `/dev` in the container holds `kvm` and the usual few, nothing else of the node |
| 2 | Same table, same results |
| 3 | Same |
| 4 | Same four tests, same times, nothing left on the node |
| 5 | 900Mi: awman and both VMMs killed together, `OOMKilled`, same loop |
| 6 | Second pod Ready in 6 s, same behaviour |
| 7 | Not noticed in 71 s. Cancel removed the guest in 5 s |

So awman's runtime needs nothing from "privileged" except the device. Notes for the chart:

- The plugin's resource is now `devic.es/kvm`. Older versions and most guides say `squat.ai/kvm`, and with that name the pod stays `Pending`. The name has to be a value, as the issue says.
- The node's kvm group in `supplementalGroups` is needed here too.
- The plugin's own DaemonSet is privileged and mounts the node's `/dev`.
- The count of devices (8 here) is how many pods on a node may have KVM. It is no limit on guests.

## Open problems

1. **awman 0.15.3 refuses to start in a restarted container.** When awman is killed, `awman.pid` stays in the socket's directory with the content `1`. The new container's awman is PID 1 again, reads the file, finds a live process called awman with that number, which is itself, and exits: `awman: the awman daemon is already running (PID 1); stop it with 'awman daemon stop'`. The sidecar then crash-loops for as long as the pod lives, because the `emptyDir` survives container restarts. It happened after every kill in question 4 and after every out-of-memory kill. Removing the file is enough. The trial's manifest starts awman with `sh -c "rm -f …/awman.pid; exec awman daemon start"`, which keeps awman as PID 1. A separate init process would not help: awman would get the same low PID each time. The real fix belongs in awman, which should tell its own PID from a stale file: awman #210 (stale awman.pid blocks restart). Until then the image needs this wrapper.
2. **awman does not notice a hung guest** (question 7). Nothing ends such a command except a cancel or the runner's lease.
3. **A memory limit that is too low becomes a loop** with awman 0.15.3: killed, restarted, same commands again, killed. The chart's rule that the schema refuses such a limit is the right one. Measured for its formula: 512 MiB guest plus about 15 MiB for each slot, plus about 100 MiB for awman, plus room for file cache.
4. **awman ignores SIGTERM while commands run.** Whatever the runner's drain does, the `awman` container itself only ends when the grace period is over. Since a sidecar gets its SIGTERM after the runner has stopped, that costs time at the end of every pod with a running guest, unless the runner cancels its commands before it exits.
5. **The node's kvm group id** has to reach the pod as a value or be found out per node (question 1).
6. **The volumes' owners** need an init container that runs as root with three capabilities, or an `fsGroup` set-up that awman accepts. Only the init container was tried.
7. **Output of a running command** did not come over `/events` in the trial's client (question 3). Worth one check against what the runner of #27 does.
8. A privileged container sees the node's whole cgroup tree and every device of the node. That is what "the pool is one trust domain" in #28 already says, and it is the argument for the device plugin, which passed everything here.

## Not tested

- awman's main (c7a297b9 or later) and awman PR #208: restart recovery, leases, `on_restart`, `host.awman.internal`.
- The real `botcore-awman` runner, a real agent, a model, Git pushes, credentials of any kind.
- NetworkPolicy, and whether k3s enforces one for traffic that a guest sends through the pod.
- A node without KVM, and so the event that `CharDevice` is meant to give. A machine without nested virtualization.
- A real live migration. SIGSTOP stands in for it.
- awman killed while it is *not* PID 1. Then only its watch pipe would end the guests.
- A kept socket directory, a full volume, `rootDisk` and `mountQuota` limits, a socket path that is too long.
- More than one node, more than two guests, long runs, load.
- GKE, EKS, AKS, and any Kubernetes version other than 1.33.
- awman's release attestation.

## Repeating it

On an x86-64 Linux machine with a working `/dev/kvm`, Docker and passwordless sudo. Needs about 3 GB of free memory and 4 GB of disk.

```sh
curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION='v1.33.13+k3s2' sh -s - \
  --disable traefik --disable servicelb --disable metrics-server --write-kubeconfig-mode 644

cd deploy/agent-hosts/trial
k3s kubectl apply -f manifests/00-namespace.yaml -f manifests/10-registry.yaml
k3s kubectl -n agent-hosts-trial rollout status deploy/registry
scripts/00-build.sh             # both images; checks awman against SHA256SUMS
scripts/01-deploy.sh            # config and the pod, kvm.mode privileged
scripts/02-network.sh           # questions 1 to 3
scripts/04-kill.sh              # question 4, ends with the pod deleted
scripts/05-memory.sh 1536Mi 400 # question 5, within the limit
scripts/05-memory.sh 900Mi 400  # question 5, over it
scripts/06-restart-volume.sh    # question 6
scripts/07-hang.sh 180          # question 7

# question 8: the same scripts against the unprivileged pod
k3s kubectl apply -f manifests/40-device-plugin.yaml
export MANIFEST=31-pod-device-plugin.yaml
scripts/01-deploy.sh && scripts/02-network.sh   # and so on

scripts/99-stop.sh              # stops every pod, keeps the namespace and k3s
```

Scripts 05 and 06 start from an empty volume and delete the pod and its claim first. To see open problem 1, change the `awman` container's command in `30-pod.yaml` back to `["awman", "daemon", "start"]` and run `04-kill.sh`.

To remove everything: `k3s kubectl delete namespace agent-hosts-trial`, `/usr/local/bin/k3s-uninstall.sh`, and `docker rmi botcore-agent-host-trial:dev localhost:30500/awman-trial-scripted localhost:30500/awman-trial2-scripted`.

## After the trial

Written on 2026-12-28, when the image, the chart and the runner's new settings were built. Everything above is as it was on the day of the trial. These of its open points were looked at since:

| Point | Tried with | Result |
|---|---|---|
| The real `botcore-awman` runner | awman 0.15.3 with its Docker runtime, as plain processes on one machine | Turns run and push their files. A time limit on a turn stops it, and the next turn works. A stop lets a turn end if there is time, and otherwise ends it and leaves no sandbox |
| Question 4, "runs an interrupted command again" | The same, with `kill -9` on awman | That is so for a plain command, the kind that the trial used. The runner's own commands aren't run again once their agent has started: the turn fails. One that had not got that far is started again, and the runner then stops it |
| Open problem 1 | The real awman 0.15.3 in the chart's pod | It also holds for `startup.lock`. The chart removes both files, and the old socket, before each start |
| Open problem 7, no output while a command runs | The real runner | awman passes events on as they happen only to a client that was there before the first one. The trial's client came later. The runner now opens the stream when the command begins to run |
| NetworkPolicy | The chart on k3s v1.33.13 with three nodes, from inside the pod | The DNS, botcore and a public HTTPS address were open. The API's Service, another pod, `169.254.169.254`, and the kubelet's and the API's port on the nodes were closed. Nothing was sent from a guest |
| A node without KVM | The same | The pod stays in `Init`, with the Event `MountVolume.SetUp failed for volume "kvm" : hostPath type check failed: /dev/kvm is not a character device` |
| The wrong group of `/dev/kvm` | The same | The init container `kvm-check` stops the pod and names both numbers |

The machine with the three nodes had no KVM, so no microVM and no turn ran there.

There is a suite for a whole cluster since, `make e2e-agent-hosts`, see [`e2e/agenthosts`](../../../e2e/agenthosts/doc.go). It passed on the same day on a machine without KVM, with a stand-in for awman: turns from botcore on three nodes, with killed pods, a drained and a lost node, upgrades, and 300 turns while pods and nodes went away. Its tests that need microVMs were skipped there. The CI job `agent-hosts` ran them later that day with the real awman 0.15.3, in the chart's pods on a runner with KVM, and they passed: turns in microVMs in both KVM modes, kills, a stop, the time limit on a hung microVM, and what a guest reaches. After that the whole suite ran with microVMs on the trial's machine, with 1,000 turns at its end: [the guide's table](../../../docs/kubernetes-agent-hosts.md#tested) has the result and what was measured. What else is under [Not tested](#not-tested) is still not tested.
