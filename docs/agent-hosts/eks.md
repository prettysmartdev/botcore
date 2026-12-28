# Agent hosts on EKS

**Untested.** Nobody has run this chart on EKS. This page has what is known of EKS, and what to check. If you try it, tell us in an issue what happened.

[The guide](../kubernetes-agent-hosts.md) explains the parts, and the [page for k3s](k3s.md) has all steps in order. Only the nodes are different here. The nodes have to be EC2 instances: Fargate takes no privileged pods and has no KVM.

## Which instances

| | |
|---|---|
| Bare metal | The known way: types with `.metal` in their name have `/dev/kvm` without any setting. They are large, so give a host many `slots` |
| Virtual, with nested virtualization | [AWS's page](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/amazon-ec2-nested-virtualization.html) says which Intel types have it and how to switch it on. **It documents that for EC2, and not for EKS.** So check first that a managed node group can switch it on, for example through a launch template. If it can't, use nodes that you manage yourself, or bare metal |

## The node group

With bare metal:

```sh
aws eks create-nodegroup \
  --cluster-name CLUSTER --nodegroup-name agent-hosts \
  --subnets SUBNET --node-role NODE_ROLE_ARN \
  --instance-types INSTANCE_TYPE \
  --scaling-config minSize=1,maxSize=1,desiredSize=1 \
  --labels pool=agent-hosts \
  --taints key=pool,value=agent-hosts,effect=NO_SCHEDULE
```

- `NODE_ROLE_ARN` is a role for these nodes alone, with what a node of EKS needs and the right to pull images, and nothing else.
- The volumes need the EBS CSI driver, which is an add-on of EKS, and a storage class that uses it.
- The cluster has to enforce NetworkPolicies. With the VPC CNI that is a setting of the add-on, and it is off by default.

## What to check

On a node of the group:

```sh
ls -l /dev/kvm
stat -c %g /dev/kvm
```

The second number is `kvm.gid`. It can differ between node images, and an upgrade of the nodes could change it. After the install, look at the output of the init check:

```sh
kubectl -n agent-hosts logs POD -c kvm-check
```

If the pod stays in `Init` and has an Event `hostPath type check failed`, there is no device: nested virtualization is off, or the type doesn't have it.

## What is different

- Spot instances get a notice of two minutes. That is less than the chart's default drain. See [what a stop does](../kubernetes-agent-hosts.md#what-a-stop-does).
- Cluster Autoscaler by default gives a pod 10 minutes when it removes a node, and the chart's default of 570 seconds fits. For a `drain.timeout` of more than 480, raise its `--max-graceful-termination-sec`.
- A volume of EBS belongs to one zone. A pod can only start again in that zone.
- Bare metal takes long to start, up to many minutes. Turns wait in the queue meanwhile.
