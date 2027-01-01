# The chaos demo

One command that shows botcore's main promise: a job's outside actions happen once at most, although the sandbox, the runner, awman and botcore are killed while it works.

```sh
make chaos-demo
```

It needs Go and takes under a minute. It ends by itself, with the exit code 0 if the promise held and 1 if it did not.

## What it does

The demo starts a **ledger**: a small server of its own that stands for the outside world, such as a payment provider or a mail server. Every action is one call to it, and it writes each call down when it arrives, before it answers. Nothing else can change what it wrote, so it is the judge at the end.

Two things then do the same list of actions:

- **The job**: turns on a botcore thread. The agent in the sandbox calls the ledger once for each action.
- **A plain retry loop**: a process that does the actions in order, writes down each one that was answered, and starts again from there when it is restarted. It is what people write without botcore.

There is one turn where nothing is killed, then one turn for each victim, then one more turn where nothing is killed. In a victim's turn the ledger holds back the answer to the second action, so the kill lands on a call that has arrived and has no answer yet: the worst moment. The retry loop is killed at the same moment and started again.

The job does all of that twice, on two threads:

- **Without the journal.** The agent is a plain one, which can't go on where it was. A turn that is cut off fails, and the next turn of the thread works.
- **With the journal.** The agent is `aw`, and the runner keeps [the journal](../deploy/chart/botcore-agent-hosts/README.md#a-journal) of its calls. A turn that is cut off goes on: `aw` starts again in a new sandbox, gets back what its finished calls gave, hears that one call was cut off, and does the actions after it. The names of these turns and actions begin with `aw-`.

The demo prints each kill and each action as it happens, and a table at the end with how often each action reached the ledger from the job and from the retry loop, and what the job says about it.

It ends with an error if

- an action of the job reached the ledger twice,
- a turn ended more than once, or not at all,
- a turn with the journal is not done, whatever was killed,
- a sandbox is still running at the end,
- the job calls an action done that never reached the ledger, or a turn did something other than the beginning of its list,
- with the journal, a call whose answer was lost counts as done, or an action of a turn that is done was never asked for,
- a turn failed in which nothing was killed, or in which only botcore was, or the last turn of a thread is not done,
- a process that the demo wants to kill had ended by itself,
- or the retry loop did not repeat the action that a kill cut off, because then the kill did not land where it should.

Without the journal, a turn that is cut off fails, and botcore does not run it again by itself: its actions that did not arrive are missing, and the table calls every action of it without a logged result **unknown**, never done. With the journal the turn is done, and only the call that was cut off is unknown: nobody makes it again, because it may have arrived. That is the promise: once at most, and an honest answer about the rest.

## Where it runs

| Where | Command | What is real |
|---|---|---|
| Any Linux or Mac | `make chaos-demo MODE=standin` | botcore and the runner's packages. awman, `aw` and the sandbox are stand-ins: processes that behave as they do |
| Linux on x86-64 with `/dev/kvm` and Docker | `make chaos-demo MODE=kvm` | botcore, `botcore-awman`, awman from its release, `aw`, and a microVM for each turn |
| A cluster | `make chaos-demo KUBE_CONTEXT=… NAMESPACE=… KVM_GID=…` | botcore and the agent hosts from their charts, Postgres, awman, `aw` and microVMs on the nodes |

Without `MODE`, the machine decides: real microVMs where they can run and Docker is there, the stand-ins elsewhere. The first line of the output says which it is, and says why if it is the stand-ins. CI runs it with the stand-ins.

Nothing here costs anything. The plain agent is a script that does the actions it is told. The model of `aw` is a small server in the ledger's process, which speaks the API of OpenAI's Chat Completions and names one action of the prompt after the other.

With microVMs, the demo builds two images for the guests with Docker, one for each agent. That of `aw` fetches the release of `aw` and its components once, each checked against its checksum.

### In a cluster

The nodes need `/dev/kvm`, as [the agent hosts](kubernetes-agent-hosts.md) do, and the two images of the demo. You need kubectl, Helm and Docker where you run it.

```sh
make chaos-demo-images
# k3s on this machine:
docker save botcore-chaos-demo:dev botcore-chaos-demo-host:dev | sudo k3s ctr images import -
make chaos-demo KUBE_CONTEXT=default NAMESPACE=chaos-demo KVM_GID="$(stat -c %g /dev/kvm)"
```

For a cluster elsewhere, give the images names in a registry that its nodes pull from, and push them yourself:

```sh
make chaos-demo-images CHAOS_DEMO_BOTCORE_IMAGE=registry.example/chaos-demo:1 CHAOS_DEMO_HOST_IMAGE=registry.example/chaos-demo-host:1
docker push registry.example/chaos-demo:1
docker push registry.example/chaos-demo-host:1
make chaos-demo KUBE_CONTEXT=my-cluster NAMESPACE=chaos-demo KVM_GID=NUMBER \
  CHAOS_DEMO_BOTCORE_IMAGE=registry.example/chaos-demo:1 CHAOS_DEMO_HOST_IMAGE=registry.example/chaos-demo-host:1
```

`KVM_GID` is the group that owns `/dev/kvm` on the nodes. [The guide for k3s](agent-hosts/k3s.md) says how to set up such a machine, and how to close its ports first.

The demo touches only the namespace it is given. The namespace must not exist: the demo makes it, marks it as its own, and removes it at the end. It refuses a namespace that is there without its mark, and removes one that an earlier run of the demo left before it starts. In the namespace it installs the two charts, the chart's example Postgres, the ledger, a Git server and a registry for the guests' image, and it reaches them through `kubectl port-forward`. The namespace allows privileged pods, because an agent host with the node's `/dev/kvm` is one. It takes several minutes.

It deletes pods in place of processes. Kubernetes has no SIGKILL for a pod: it sends SIGTERM, and SIGKILL when the grace period is over, which the demo sets to one second. The demo waits until the pod is gone before the ledger answers, so the kill still lands on a call without an answer.

- **The sandbox**: the microVM's process is killed inside awman's container.
- **The runner**: the agent host's pod is deleted. awman is a container of the same pod, so awman and the microVM die with it.
- **awman**: only awman's container dies, and the microVM with it. The runner beside it goes on. The API of Kubernetes can't kill one container of a pod, and in its own container nobody can kill awman, because it is the first process there. So the demo starts a small pod on the same node, which sees the node's processes and sends SIGKILL to that one. The pod is privileged, as the agent host is. Kubernetes starts awman's container again, and waits up to some seconds longer each time.
- **botcore**: its pods are deleted.

`CHAOS_DEMO_ARGS=-keep` leaves the namespace for a look. After a failure it is left in any case, and the output names it.

### Options

`CHAOS_DEMO_ARGS` passes flags to the program in `awman/killtest/cmd/chaosdemo`:

| Flag | What it does |
|---|---|
| `-kill-awman auto\|yes\|no` | Whether awman is killed alone, too. `auto`, the default, is `yes` |
| `-kill-machine` | On one machine: one more turn in which botcore, the runner, awman and the sandbox die at the same instant, as if the machine lost power. Only the demo's own processes die |
| `-keep` | In a cluster: leave the namespace at the end |

## What it shows, and what it does not

- **With the stand-ins, awman, `aw` and the sandbox are not real.** That run shows botcore and the runner, and that the demo itself works. It says so in its first line. The stand-in for awman also only plays its death: it stops answering and forgets what awman has in its memory, but its process goes on, because it keeps no disk.
- **Without the journal, a killed turn fails; it is not finished later.** The runner can't replay a turn whose runtime it lost, so the turns of the killed sandbox, runner and awman end as failed, and their remaining actions never happen. The turn in which botcore dies has to be done, because the runner and the sandbox keep working and report when botcore is back: the demo fails if it isn't. That can also happen if botcore is away for longer than its lease, which is 3 seconds with the stand-ins and 30 seconds elsewhere.
- **After the runner dies, its sandbox runs on** until a new runner stops it, or on one machine until the lease is over. It can do one more action in that time. It is done once, and the table shows it. With the journal it can't: the runner that knew its token is gone, and it gets no answer to its next question. The scripted agent ends by itself soon after, so the demo finds a sandbox that never ends, and not one that nobody stopped in time. The kill tests look at that.
- **awman has a known fault that can show here, and had a second one in 0.15.3.** If awman is killed after the agent has ended and before the work is pushed, awman calls the work done, and botcore fails the turn: awman #211 (restart marks unpushed work as done). And with awman 0.15.3, about one finished turn in some hundreds failed with `cleanup_timeout` although nothing was killed. That hasn't been measured with 0.16. If a turn without the journal meets one of them, the demo says which, and reports the turn as failed, never as done. After the last turn it then asks for one more, three at most. A turn with the journal has to be done all the same, or the demo fails.
- **A call that was cut off is unknown.** The demo can see in the ledger that it arrived. The job can't, and the demo does not pretend it can.
- **It is one turn and one kill at a time.** No load, no random kills over hours, no network cuts, no charts and no TUI: those belong to the test suite of v0.1.0. The kill tests in [`awman/killtest`](../awman/killtest/README.md) and `example/chaos_test.go` go deeper at single points.
- **In a cluster, no node is killed.** The kill of everything at once is `-kill-machine` on one machine. A node that loses power is left for the test suite.
- **Ctrl-C stops it and removes what it started**, in a cluster the namespace too, which takes a moment. A second Ctrl-C ends it at once and leaves the rest.
- **If the demo itself is killed with SIGKILL**, it can't clean up: on one machine botcore, the runner and awman stay as processes, and in a cluster the namespace stays.
