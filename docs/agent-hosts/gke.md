# Agent hosts on GKE Standard

**Untested.** Nobody has run this chart on GKE. This page has what is known of GKE, and what to check. If you try it, tell us in an issue what happened.

[The guide](../kubernetes-agent-hosts.md) explains the parts, and the [page for k3s](k3s.md) has all steps in order. Only the nodes are different here. Autopilot can't be used: it takes no privileged pods, and the nodes aren't yours to set up.

## The node pool

[Google's page on nested virtualization](https://docs.cloud.google.com/kubernetes-engine/docs/how-to/nested-virtualization) says which versions, machine types and node images have it. Read it first, because not every machine type does.

```sh
gcloud container node-pools create agent-hosts \
  --cluster CLUSTER --location LOCATION \
  --machine-type MACHINE_TYPE \
  --enable-nested-virtualization \
  --node-labels pool=agent-hosts \
  --node-taints pool=agent-hosts:NoSchedule \
  --service-account NODE_ACCOUNT \
  --num-nodes 1
```

- `NODE_ACCOUNT` is a service account for these nodes alone. It may write logs and metrics and pull images, and nothing else. Without the option, the nodes get the project's default account, which often may do much more.
- The cluster has to enforce NetworkPolicies. GKE does with Dataplane V2.

## What to check

On a node of the pool, for example over SSH:

```sh
ls -l /dev/kvm
stat -c %g /dev/kvm
```

The second number is `kvm.gid`. It can differ between node images, and an upgrade of the nodes could change it. After the install, look at the output of the init check:

```sh
kubectl -n agent-hosts logs POD -c kvm-check
```

If the pod stays in `Init` and has an Event `hostPath type check failed`, there is no device: nested virtualization is off, or the machine type doesn't have it.

## What is different

- **Google moves virtual machines while they run**, for its maintenance. Whether a guest inside goes on after it hasn't been tried. awman doesn't notice a guest that hangs, so set a [time limit on turns](../kubernetes-agent-hosts.md#a-time-limit-on-turns).
- **The grace period can be cut short.** The autoscaler of the cluster gives a pod 10 minutes at most when it removes a node, and an upgrade of the nodes an hour. The chart's default is 570 seconds, which fits. With autoscaling of nodes, don't make `drain.timeout` longer than 480. Spot nodes have 30 seconds or less.
- Volumes of the usual storage classes belong to one zone. A pod can only start again in that zone.
