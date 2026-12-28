package agenthosts

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// endless is a turn that is still running whenever the test looks: it goes on for longer
// than any wait here.
const endless = 1800

// TestKill ends each part of an agent host in the middle of a turn. The turn then has failed
// and hasn't run again, no sandbox outlives it, and its thread goes on.
func TestKill(t *testing.T) {
	p := install(t, "kill", 1)
	for _, how := range []struct {
		name string
		do   func(*testing.T, host)
	}{
		{"pod", func(t *testing.T, h host) {
			_, err := kubectl(t.Context(), "delete", "pod", "-n", p.ns, h.name(), "--grace-period=0", "--force")
			must(t, err)
		}},
		{"awman", func(t *testing.T, h host) { p.killed(h, "awman") }},
		{"runner", func(t *testing.T, h host) { p.killed(h, "runner") }},
	} {
		if !t.Run(how.name, func(t *testing.T) {
			p.t = t
			turn := p.submit(nil, long(endless))
			h := p.runs(turn)
			how.do(t, h)
			p.interrupted(turn)
			gone(t, h.node(), answered)
		}) {
			break
		}
	}
	p.t = t
	p.settled()
}

// killed kills a container's process, as the kernel does without memory, and waits until
// Kubernetes has started it again.
func (p *pool) killed(h host, container string) {
	p.t.Helper()
	before := h.restarts(container)
	h.signal(p.t, container, "KILL")
	until(p.t, container+" is back", 2*started, // Kubernetes waits for up to 5 minutes if it was often killed
		func() (bool, error) {
			now, err := p.host(h.name())
			if err != nil {
				return false, err
			}
			if now.uid() != h.uid() {
				p.t.Fatal("the pod is another one")
			}
			return now.restarts(container) == before+1 && now.isReady(), fmt.Errorf("%v", now.container(container))
		})
	// The other container is still the one from before.
	now, err := p.host(h.name())
	must(p.t, err)
	other := map[string]string{"awman": "runner", "runner": "awman"}[container]
	if a, b := h.restarts(other), now.restarts(other); a != b {
		note(p.t, "%s was started again, too: it had %d restarts and has %d", other, a, b)
	}
}

// TestDrainNode drains the node of a running turn, as before an update of the node. The
// thread goes on at another host, and the first one comes back with the node.
func TestDrainNode(t *testing.T) {
	p := install(t, "drainnode", 2)
	short, endlessly := p.submit(nil, long(8)), p.submit(nil, long(endless))
	h := p.runs(endlessly)
	// The API refuses an eviction while another host isn't ready, and drain asks again.
	began := time.Now()
	_, err := kubectl(t.Context(), "drain", h.node(), "--ignore-daemonsets", "--delete-emptydir-data", "--force",
		"--pod-selector=app.kubernetes.io/name=botcore-agent-hosts", "--timeout=300s")
	must(t, err)
	note(t, "the node is drained, after %v", time.Since(began).Round(time.Second))
	if took := time.Since(began); took > stopsIn+time.Minute {
		t.Errorf("the pod took %v to go, and may take %v", took, stopsIn)
	}
	gone(t, h.node(), time.Minute)
	if status := p.ends(short, answered); status != "done" {
		t.Errorf("a turn that ends within drain.timeout must not be lost: %+v", *short)
	}
	p.interrupted(endlessly) // and its thread goes on, at the other host
	_, err = kubectl(t.Context(), "uncordon", h.node())
	must(t, err)
	p.ready()
	p.settled()
}

// TestLostNode cuts a node off for longer than botcore's lease, and joins it again. Nobody
// can tell the host there to stop, and it must stop by itself.
func TestLostNode(t *testing.T) {
	p := install(t, "lostnode", 2)
	turn := p.submit(nil, long(endless))
	h := p.runs(turn)
	claim := "state-" + h.name()
	before, err := get(t.Context(), p.ns, "pvc", claim)
	must(t, err)

	cut(t, h.node())
	p.expects[turn.Name] = true
	if status := p.ends(turn, answered); status != "failed" {
		t.Errorf("the turn of a lost host must fail: %+v", *turn)
	}
	// botcore gives the thread to the other host. The one that is cut off has seen its lease
	// end, too, and stopped the turn.
	gone(t, h.node(), 2*time.Minute)
	next := p.submit(turn, long(5))
	if other := p.runs(next); other.node() == h.node() {
		t.Errorf("the thread's next turn runs on %s, which is cut off", other.node())
	}
	if status := p.ends(next, answered); status != "done" {
		t.Errorf("the thread doesn't go on: %+v", *next)
	}
	// Kubernetes can't know whether the pod still runs. So it starts no other in its place,
	// which would write to the same volume.
	until(t, "the lost pod is told to go", 3*time.Minute, func() (bool, error) {
		now, err := p.host(h.name())
		return err == nil && now.str("metadata", "deletionTimestamp") != "", err
	})
	hosts, err := p.hosts()
	must(t, err)
	for _, now := range hosts {
		uses := slices.ContainsFunc(now.list("spec", "volumes"), func(v object) bool { return v.str("persistentVolumeClaim", "claimName") == claim })
		if uses && now.uid() != h.uid() {
			t.Errorf("%s uses the volume of the lost pod, which may still run", now.name())
		}
	}
	if now, err := p.host(h.name()); err != nil || now.uid() != h.uid() {
		t.Errorf("another pod took the place of the lost one: %v", err)
	}

	join(t, h.node())
	until(t, "a new pod is in the place of the lost one", started, func() (bool, error) {
		now, err := p.host(h.name())
		return err == nil && now.uid() != h.uid() && now.isReady(), err
	})
	after, err := get(t.Context(), p.ns, "pvc", claim)
	must(t, err)
	if a, b := before.str("spec", "volumeName"), after.str("spec", "volumeName"); a != b {
		t.Errorf("the pod had the volume %s and now has %s", a, b)
	}
	p.ready()
	p.works(turn)
	p.settled()
}

// The rules that cut a node off: nothing leaves it or comes in, in the node's own network and
// so for its pods, too. The container stays in Docker's network. Without that, it would lose
// its address and what the cluster's network has built on it, which no lost node does.
var cuts = []string{"-t raw %s PREROUTING -i eth0 -j DROP", "-t mangle %s POSTROUTING -o eth0 -j DROP"}

func cut(t *testing.T, node string) {
	t.Helper()
	for _, rule := range cuts {
		_, err := onNode(t.Context(), node, "iptables -w "+fmt.Sprintf(rule, "-I"))
		must(t, err)
	}
	note(t, "%s is cut off", node)
	t.Cleanup(func() { mend(node) })
}

func join(t *testing.T, node string) {
	t.Helper()
	must(t, mend(node))
	note(t, "%s is back", node)
	until(t, node+" is ready", 3*time.Minute, func() (bool, error) {
		out, err := kubectl(t.Context(), "get", "node", node, "--no-headers")
		return strings.Contains(out, " Ready "), errors.Join(err, errors.New(out))
	})
}

// TestDrain tells a host to stop in the middle of turns: one that ends in time, and one that
// doesn't.
func TestDrain(t *testing.T) {
	p := install(t, "drain", 1)
	stop := func(h host) time.Duration {
		began := time.Now()
		// This waits until the pod is gone.
		_, err := kubectl(t.Context(), "delete", "pod", "-n", p.ns, h.name(), "--timeout=300s")
		must(t, err)
		took := time.Since(began)
		note(t, "the pod took %v to stop", took.Round(time.Second))
		return took
	}

	turn := p.submit(nil, long(12))
	h := p.runs(turn)
	codes := watchEnd(t, p, h)
	took := stop(h)
	if status := p.ends(turn, time.Minute); status != "done" {
		t.Errorf("a turn that ends within drain.timeout must not be lost: %+v", *turn)
	}
	if took > drainFor*time.Second+30*time.Second {
		t.Errorf("the pod's turn was over in time, and it took %v to stop", took)
	}
	codes(t)
	p.ready()

	turn = p.submit(turn, long(endless))
	h = p.runs(turn)
	codes = watchEnd(t, p, h)
	if took = stop(h); took > stopsIn {
		t.Errorf("the pod took %v to stop, and may take %v", took, stopsIn)
	}
	codes(t)
	gone(t, h.node(), 10*time.Second) // it was before the runner ended
	p.ready()
	p.interrupted(turn)
	p.settled()
}

// watchEnd follows how the containers of a host end, from its node, because the pod's status
// goes with the pod. The function that it returns checks it: an awman or a runner that was
// killed ends with 137.
func watchEnd(t *testing.T, p *pool, h host) func(*testing.T) {
	t.Helper()
	ctx := t.Context()
	// A finalizer keeps the pod until its end was read.
	const hold = "e2e.botcore.prettysmart.dev/hold"
	_, err := kubectl(ctx, "patch", "pod", "-n", p.ns, h.name(), "--type=merge", "-p", `{"metadata":{"finalizers":["`+hold+`"]}}`)
	must(t, err)
	ended := make(chan map[string]string, 1)
	go func() {
		codes := map[string]string{}
		for range 600 {
			now, err := p.host(h.name())
			if err == nil && now.uid() == h.uid() {
				for _, c := range []string{"awman", "runner"} {
					if state := now.container(c); state.at("state", "terminated") != nil {
						codes[c] = fmt.Sprint(state.at("state", "terminated", "exitCode"))
					}
				}
			}
			if len(codes) == 2 {
				break
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
		if _, err := kubectl(ctx, "patch", "pod", "-n", p.ns, h.name(), "--type=merge", "-p", `{"metadata":{"finalizers":null}}`); err != nil {
			codes["finalizer"] = err.Error()
		}
		ended <- codes
	}()
	return func(t *testing.T) {
		t.Helper()
		codes := <-ended
		note(t, "the containers ended with %v", codes)
		for _, c := range []string{"awman", "runner"} {
			if codes[c] == "" || codes[c] == "137" {
				t.Errorf("%s must end by itself: %v", c, codes)
			}
		}
	}
}

// TestTurnTimeout has a turn that hangs. It ends at the limit of its runtime, and gives its
// slot and its sandbox back.
func TestTurnTimeout(t *testing.T) {
	limit := "20s"
	p := install(t, "limit", 1, func(p *pool) {
		p.values = p.values.with("runtimes", []object{{"name": p.name, "agent": "scripted", "onInterrupt": "stop", "turnTimeout": limit}}).with("slots", 1)
	})
	hangs := func(t *testing.T, do func(host)) {
		p.t = t
		turn := p.submit(nil, long(endless))
		h := p.runs(turn)
		do(h)
		p.expects[turn.Name] = true
		if status := p.ends(turn, answered); status != "failed" || !strings.Contains(turn.Error, "turn_timeout") || !strings.Contains(turn.Error, limit) {
			t.Errorf("the turn must fail with an error that names the limit: %+v", *turn)
		}
		gone(t, h.node(), time.Minute)
		p.works(turn)
	}
	t.Run("agent", func(t *testing.T) { hangs(t, func(host) {}) })
	t.Run("microVM", func(t *testing.T) {
		if mode == standin {
			t.Skip("only with AGENT_HOSTS=kvm: it stops the microVM's process from the node")
		}
		hangs(t, func(h host) {
			// Without a process to stop, this would try nothing, and neither would any check
			// that no sandbox is left.
			var pids []string
			var first string
			until(t, "the microVM's process is on "+h.node(), 30*time.Second, func() (bool, error) {
				var err error
				if pids, err = sandboxes(t.Context(), h.node()); err != nil || len(pids) > 0 {
					return err == nil, err
				}
				// The first list is from the time when the agent surely worked.
				if first == "" {
					first, err = onNode(t.Context(), h.node(), "ps -o pid,args; ls -l /proc/[0-9]*/fd 2>/dev/null | grep -B30 kvm")
				}
				return false, errors.Join(err, fmt.Errorf("the node's processes:\n%s", first))
			})
			_, err := onNode(t.Context(), h.node(), "kill -STOP "+strings.Join(pids, " "))
			must(t, err)
			note(t, "the microVM's processes %v are stopped", pids)
		})
	})
	p.t = t
	p.settled()
}
