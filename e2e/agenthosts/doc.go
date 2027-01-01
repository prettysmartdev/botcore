// Package agenthosts is the end-to-end suite for agent hosts on Kubernetes. It makes a
// cluster of k3s in Docker containers, installs botcore and the chart botcore-agent-hosts of
// the working tree, submits turns as an app does, and does to the hosts what happens to
// them: a killed container, a deleted pod, a node that is drained or cut off, an upgrade.
//
// `make e2e-agent-hosts` builds the images and runs it. The tests skip without
// BOTCORE_TEST_AGENT_HOSTS=1, which that sets. They run one after the other, because an
// agent host wants a node of its own.
//
// # The two modes
//
// AGENT_HOSTS says what runs in the pods. Without it, a machine with /dev/kvm gets "kvm",
// and any other "standin".
//
// "kvm" is the real thing: the image as a release has it, awman from its release, and a
// microVM for each turn. The agent is a script, guest/scripted, which runs its prompt as a
// shell script in the guest and reports as Claude Code does. No model is called. awman gets
// the image of its guests from a registry in the cluster, clones from a Git server there,
// and pushes each thread's branch to it.
//
// "standin" needs no KVM. The chart, its init containers but one, the runner, botcore and
// the cluster are the same. These parts are played:
//
//   - awman is a small server in front of the stand-in of awman/killtest, see
//     cmd/hostkit/standin.go. It keeps awman's rules for leases, clones and pushes nothing,
//     has no snapshots, and forgets everything when it ends. What awman itself does when it
//     is killed or started again isn't tried with it.
//   - A sandbox is a process, fakeagent, in awman's container. What a microVM keeps an
//     agent from isn't tried either.
//   - /dev/kvm on the nodes is a file of the right kind that nothing can open to any use, and
//     kvm-check always agrees. TestNoKVM has the real kvm-check.
//
// So "standin" shows that the chart and the runner do their part up to awman's socket, and
// only "kvm" shows that the whole works.
//
// # What is checked
//
// Every turn must end exactly once, by botcore's log. No turn's agent may begin twice, by the
// tool call that its script starts with, by what awman says of its commands, and with
// "standin" also by a ledger outside of the hosts, in which each agent writes what it does.
// No sandbox may be left on a node, by the node's list of processes. And with "kvm", the
// files of each turn that ended well must be on its thread's branch in Git.
//
// The runtime is a plain one, without a journal. So a turn that loses its host or its awman
// fails, and its thread goes on with the next one.
//
// Not tried are a real cloud with its disks and its network, and a journal, with which such a
// turn goes on. The chaos demo in awman/killtest/cmd/chaosdemo shows that in a cluster.
package agenthosts
