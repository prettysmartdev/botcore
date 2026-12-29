# Agent hosts on AKS Standard

**Untested.** Nobody has run this chart on AKS, and it will be tried only after [GKE](gke.md) and [EKS](eks.md) have passed. This page has what is known of AKS, and what to check. If you try it, tell us in an issue what happened.

[The guide](../kubernetes-agent-hosts.md) explains the parts, and the [page for k3s](k3s.md) has all steps in order. Only the nodes are different here.

## The node pool

Nested virtualization depends on the size of the virtual machine. [Azure's list of sizes](https://learn.microsoft.com/azure/virtual-machines/sizes/overview) has a page for each series, which says whether it has nested virtualization. Take an x86-64 size that does.

```sh
az aks nodepool add \
  --resource-group GROUP --cluster-name CLUSTER \
  --name agenthosts \
  --node-vm-size VM_SIZE \
  --node-count 1 \
  --labels pool=agent-hosts \
  --node-taints pool=agent-hosts:NoSchedule
```

- The identity of the nodes needs the right to pull images, and nothing else.
- The cluster has to enforce NetworkPolicies, which needs a network policy engine. Check that yours has one.

## What to check

On a node of the pool:

```sh
ls -l /dev/kvm
stat -c %g /dev/kvm
```

The second number is `kvm.gid`. It can differ between node images, and an upgrade of the nodes could change it. After the install, look at the output of the init check:

```sh
kubectl -n agent-hosts logs POD -c kvm-check
```

If the pod stays in `Init` and has an Event `hostPath type check failed`, there is no device: the size doesn't have nested virtualization, or something in the set-up of the machine excludes it.

## What is different

- **Azure can pause or move a virtual machine while it runs**, for its maintenance. Whether a guest inside goes on after it hasn't been tried. awman doesn't notice a guest that hangs, so set a [time limit on turns](../kubernetes-agent-hosts.md#a-time-limit-on-turns).
- Spot nodes get a notice of 30 seconds at best. See [what a stop does](../kubernetes-agent-hosts.md#what-a-stop-does).
- The autoscaler of the cluster can give a pod less time than the chart's default of 570 seconds when it removes a node. Look at its settings, and set `drain.timeout` to fit.
- A disk can belong to one zone. A pod can then only start again in that zone.
