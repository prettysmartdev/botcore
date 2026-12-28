package agenthosts

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// TestInstall has the agent hosts beside botcore in a namespace of their own, twice for two
// pools. Each pool gets the turns of its own runtime.
func TestInstall(t *testing.T) {
	one := install(t, "one", 1)
	two := install(t, "two", 1)
	first := one.works(nil)
	other := two.works(nil)
	one.works(first) // the thread goes on
	if mode == real {
		// The guest has a kernel of its own.
		turn := one.submit(nil, "echo NAME > NAME.txt; uname -r")
		if one.ends(turn, answered) != "done" {
			t.Fatalf("%+v", *turn)
		}
		node, err := onNode(t.Context(), workers[0], "uname -r")
		must(t, err)
		if len(turn.Said) == 0 || turn.Said[0] == "" || strings.Contains(strings.Join(turn.Said, "\n"), node) {
			t.Errorf("the turn has the kernel %q, and the node %q: did it run in a microVM?", turn.Said, node)
		}
		note(t, "the guest's kernel is %q, the node's %q", turn.Said, node)
	}
	for _, p := range []*pool{one, two} {
		hosts, err := p.hosts()
		must(t, err)
		all, err := p.commands(hosts[0].name())
		must(t, err)
		turn := map[*pool]string{one: first.Turn, two: other.Turn}[p]
		found := false
		for _, c := range all {
			found = found || c.Labels["botcore/turn"] == turn
		}
		if !found {
			t.Errorf("the hosts of %s didn't run the turn of their runtime", p.name)
		}
		p.settled()
	}
}

// TestNoKVM has nodes that can't run a microVM, and wants to be told so. It runs the image
// as a release has it, whatever the mode.
func TestNoKVM(t *testing.T) {
	needCluster(t)
	node := workers[2]
	// The others stay out of it.
	onIt := func(p *pool) {
		p.values = p.values.with("image.tag", "real").with("nodeSelector", object{"e2e/agent-hosts": "true", "kubernetes.io/hostname": node})
	}
	says := func(p *pool, what string, check func() (string, error)) {
		until(p.t, what, started, func() (bool, error) {
			out, err := check()
			for _, want := range strings.Split(what, " … ") {
				if !strings.Contains(out, want) {
					return false, errors.Join(err, errors.New(out))
				}
			}
			return true, nil
		})
	}
	stays := func(p *pool) {
		hosts, err := p.hosts()
		must(p.t, err)
		for _, h := range hosts {
			if h.container("runner").at("state", "running") != nil || h.isReady() {
				p.t.Errorf("%s runs without KVM", h.name())
			}
		}
	}
	t.Run("device", func(t *testing.T) {
		p := prepare(t, "nokvm")
		onIt(p)
		_, err := onNode(t.Context(), node, "rm /dev/kvm")
		must(t, err)
		t.Cleanup(func() { must(t, giveKVM(context.WithoutCancel(t.Context()), node)) })
		p.upgrade()
		says(p, "/dev/kvm is not a character device", func() (string, error) {
			return kubectl(t.Context(), "get", "events", "-n", p.ns, "-o", "jsonpath={range .items[*]}{.reason} {.message}{\"\\n\"}{end}")
		})
		stays(p)
	})
	t.Run("group", func(t *testing.T) {
		p := prepare(t, "wronggroup")
		onIt(p)
		wrong := kvmGroup + 1
		p.values = p.values.with("kvm.gid", wrong)
		p.upgrade()
		says(p, fmt.Sprintf("%d … %d", kvmGroup, wrong), func() (string, error) {
			return kubectl(t.Context(), "logs", "-n", p.ns, p.name+"-botcore-agent-hosts-0", "-c", "kvm-check")
		})
		stays(p)
	})
}

// TestDisk has a volume with less room than the hosts want. They take no work and say why,
// and do take it once that is put right.
func TestDisk(t *testing.T) {
	p := prepare(t, "disk")
	p.values = p.values.with("persistence", object{"size": "2000Ti", "minFree": "1000Ti"})
	p.upgrade()
	turn := p.submit(nil, quick())
	name := p.name + "-botcore-agent-hosts-0"
	until(t, "doctor says that the disk is full", started, func() (bool, error) {
		// The same command as that of the readiness probe. It fails, so the error has the output.
		out, err := kubectl(t.Context(), "exec", "-n", p.ns, name, "-c", "runner", "--", "botcore-awman", "doctor", "-config", "/etc/botcore-awman/botcore-awman.toml")
		for line := range strings.Lines(out) {
			if err != nil && strings.HasPrefix(line, "failed") && strings.Contains(line, "free") {
				note(t, "%s", strings.TrimSpace(line))
				return true, nil
			}
		}
		return false, errors.Join(err, errors.New(out))
	})
	until(t, "Kubernetes has asked it, too", started, func() (bool, error) {
		out, err := kubectl(t.Context(), "get", "events", "-n", p.ns, "--field-selector=reason=Unhealthy", "-o", "jsonpath={.items[*].message}")
		return strings.Contains(out, "free"), errors.Join(err, errors.New(out))
	})
	h, err := p.host(name)
	must(t, err)
	must(t, p.look(turn))
	if h.isReady() || turn.Starts != 0 {
		t.Errorf("a host without room is ready (%v) or took a turn: %+v", h.isReady(), *turn)
	}
	p.values = p.values.with("persistence.minFree", "1Gi")
	p.upgrade()
	p.ready()
	if p.ends(turn, answered) != "done" {
		t.Errorf("%+v", *turn)
	}
	p.settled()
}

// TestDevicePlugin has /dev/kvm from a device plugin and not from the node's files. No
// container of the hosts is privileged then, and their namespace doesn't allow it.
func TestDevicePlugin(t *testing.T) {
	only(t, real, "without KVM, the pods get no device that works")
	ctx := t.Context()
	const ns = "e2e-device-plugin"
	labels := object{"app": "generic-device-plugin"}
	path := func(name, where string) object { return object{"name": name, "hostPath": object{"path": where}} }
	must(t, apply(ctx, "default", namespace(ns, "privileged")))
	t.Cleanup(func() {
		if t.Failed() {
			explain(context.WithoutCancel(ctx), t, ns)
		}
		kubectl(context.WithoutCancel(ctx), "delete", "namespace", ns, "--timeout=120s")
	})
	// As the plugin's authors ship it.
	must(t, apply(ctx, ns, object{"apiVersion": "apps/v1", "kind": "DaemonSet", "metadata": object{"name": "generic-device-plugin"}, "spec": object{
		"selector": object{"matchLabels": labels}, "template": object{"metadata": object{"labels": labels}, "spec": object{
			"automountServiceAccountToken": false, "nodeSelector": object{"e2e/agent-hosts": "true"}, "tolerations": []object{{"operator": "Exists"}},
			"containers": []object{{"name": "plugin", "image": pluginImage, "securityContext": object{"privileged": true},
				"args":         []string{"--device", "name: kvm\ngroups:\n  - count: 8\n    paths:\n      - path: /dev/kvm\n"},
				"volumeMounts": []object{{"name": "device-plugin", "mountPath": "/var/lib/kubelet/device-plugins"}, {"name": "dev", "mountPath": "/dev"}}}},
			"volumes": []object{path("device-plugin", "/var/lib/kubelet/device-plugins"), path("dev", "/dev")}}}}}))
	until(t, "the nodes offer the device", started, func() (bool, error) {
		out, err := kubectl(ctx, "get", "nodes", "-l", "e2e/agent-hosts=true", "-o", `jsonpath={.items[*].status.allocatable.devic\.es/kvm}`)
		return strings.Count(out, "8") == len(workers), errors.Join(err, errors.New(out))
	})
	p := prepare(t, "plugin")
	must(t, p.namespace("baseline"))
	p.values = p.values.with("kvm.mode", "device-plugin")
	p.upgrade()
	p.ready()
	p.works(nil)
	turn := p.submit(nil, long(endless))
	h := p.runs(turn)
	p.killed(h, "awman")
	p.interrupted(turn)
	p.settled()
}
