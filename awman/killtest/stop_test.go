//go:build unix

package killtest

import (
	"testing"
	"time"
)

// A client cancels a turn while calls are on their way. When botcore says that
// the turn has ended, its agent is dead.
func TestCancelDuringParallelCalls(t *testing.T) {
	t.Parallel()
	e := newEnv(t, lease)
	e.addMachine("http://" + e.addr)
	th, s := e.newThread(), parallel("one")
	e.ledger.hold(nil, s.together...) // the agent never ends by itself
	asked := make(chan error, 1)
	e.ledger.on("act", s.together[2], func() {
		asked <- e.cancel(e.waitTurn(s.name))
		<-e.ledger.over
	})
	turn := e.submit(th, s)
	select {
	case err := <-asked:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(bound):
		t.Fatal("the calls didn't begin")
	}
	e.wantEnd(turn, "cancelled", "")
	if left := e.aliveOf(s.prompt); len(left) != 0 {
		t.Errorf("the turn has ended, and its agent is alive: %+v", left)
	}
	if e.ledger.arrived(s.acts[len(s.acts)-1]) {
		t.Error("the agent went on after the cancel")
	}
	e.finish(th)
}

// waitTurn returns a turn once submit has its id. The agent can be faster.
func (e *env) waitTurn(name string) (found *turn) {
	e.waited(func() bool {
		e.mu.Lock()
		defer e.mu.Unlock()
		for _, tn := range e.turns {
			if tn.name == name {
				found = tn
			}
		}
		return found != nil
	})
	return found
}

// The network between a runner and botcore is cut for longer than the lease,
// in the middle of parallel calls. Nobody can tell the runner, so it has to stop
// its command by itself, before botcore gives the thread to someone else.
func TestCutNetwork(t *testing.T) {
	const (
		// It is longer here, so that a third of it is a lot more than what a busy
		// machine adds.
		lease = 4 * time.Second
		// The SDK ends a turn when the lease was last extended two thirds of its
		// length ago. Extending it is tried until the cut, so the turn ends that
		// long after the cut at the latest. The tolerance is for what comes after:
		// a cancel request, the time that awman needs to stop a sandbox, and a
		// machine that runs many tests. It is half of the third that is left of the
		// lease.
		tolerance = lease / 6
		latest    = lease*2/3 + tolerance
	)
	for name, tc := range map[string]struct {
		cut network
		// other says that a runner on another machine takes the thread over, while
		// the first one is still cut off. It knows nothing of the first one's
		// daemon, so nothing but the first runner can stop the old agent.
		other bool
	}{
		"refused":                     {cut: refused},
		"silent":                      {cut: silent},
		"refused and another machine": {cut: refused, other: true},
		"silent and another machine":  {cut: silent, other: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, lease)
			net := newProxy(t, e.addr)
			m := e.addMachine(net.url())
			th, s := e.newThread(), parallel("one")
			// The agent never ends by itself.
			e.ledger.hold(nil, s.together...)
			cut := make(chan struct{})
			var at time.Time
			e.ledger.on("act", s.together[2], func() {
				net.set(tc.cut)
				at = time.Now()
				close(cut)
				<-e.ledger.over
			})
			cutOff := e.submit(th, s)
			e.recv("the cut", cut)

			old := e.ledger.started(s.prompt)[0]
			e.until("the old agent to die", func() bool { return !old.alive() })
			died := time.Now()
			t.Logf("the agent died %v after the cut", died.Sub(at))
			if died.Sub(at) > latest {
				t.Errorf("the agent died %v after the cut, want %v at the latest", died.Sub(at), latest)
			}
			if !m.runner.running() {
				t.Error("the runner is gone, so it didn't stop the agent as it should")
			}
			if tc.other {
				e.addMachine("http://" + e.addr)
				next := e.submit(th, after("elsewhere"))
				// This is when botcore gives the thread away. Both times are of the
				// same clock, so no tolerance is needed.
				end := e.wantEnd(cutOff, "failed", lost)
				if !died.Before(end.at) {
					t.Errorf("the agent died %v after botcore took the thread away", died.Sub(end.at))
				}
				e.wantEnd(next, "done", "")
			} else {
				// While no runner is connected, botcore leaves the turn as it is, so
				// there is nothing to see until the network is back.
				time.Sleep(time.Until(at.Add(lease * 4 / 3)))
			}
			net.set(works)
			e.wantEnd(cutOff, "failed", lost)
			e.finish(th)
		})
	}
}

// A runner that is told to stop leaves no agent behind when its process is gone,
// also if awman takes longer to stop one than the runner waits for at the end of a
// turn. The turn gives its lease up then, so awman kills the agent, and the runner is
// there until that is done.
func TestRunnerStopsWhatRuns(t *testing.T) {
	t.Parallel()
	e := newEnv(t, lease)
	e.stopTakes = 20 * time.Second // the runner waits for less than a second at the end of a turn
	e.killTakes = 1500 * time.Millisecond
	m := e.addMachine("http://" + e.addr)
	th, s := e.newThread(), parallel("one")
	e.ledger.hold(nil, s.together...) // the agent never ends by itself
	turn := e.submit(th, s)
	e.until("the parallel calls", func() bool { return e.ledger.arrived(s.together[4]) })
	began := time.Now()
	m.runner.quit()
	e.until("the runner to exit", func() bool { return !m.runner.running() })
	if left := e.aliveOf(s.prompt); len(left) != 0 {
		t.Errorf("the runner is gone, and an agent is alive: %+v", left)
	}
	if took := time.Since(began); took < e.killTakes || took > e.stopTakes {
		t.Errorf("the runner was gone after %v, and awman takes %v to kill an agent, or %v to stop one", took, e.killTakes, e.stopTakes)
	}
	if !m.runner.said("stopping a command before the runner exits") {
		t.Error("the turn stopped the command by itself, so this shows nothing")
	}
	e.start(m.runner)
	e.wantEnd(turn, "failed", lost)
	e.finish(th)
}

// With finish_timeout, a running turn may end by itself after the runner was told to
// stop. The runner takes no other turn meanwhile.
func TestRunnerLetsATurnEnd(t *testing.T) {
	t.Parallel()
	e := newEnv(t, lease)
	e.settings = "finish_timeout = \"1m\"\n"
	m := e.addMachine("http://" + e.addr)
	th, s := e.newThread(), parallel("one")
	release := make(chan struct{})
	e.ledger.hold(release, s.together...)
	turn := e.submit(th, s)
	e.until("the parallel calls", func() bool { return e.ledger.arrived(s.together[4]) })
	m.runner.quit()
	next := e.submit(th, after("two"))
	time.Sleep(2 * lease) // it goes on for longer than its lease, which the runner still renews
	if !m.runner.running() {
		t.Fatal("the runner didn't wait for the turn")
	}
	close(release)
	e.wantEnd(turn, "done", "")
	e.until("the runner to exit", func() bool { return !m.runner.running() })
	if len(e.ledger.started(next.prompt)) != 0 {
		t.Error("the runner took another turn after it was told to stop")
	}
	e.start(m.runner)
	e.wantEnd(next, "done", "")
	e.finish(th)
}

// After finish_timeout the runner stops the turn, and is gone soon after.
func TestRunnerStopsAfterFinishTimeout(t *testing.T) {
	t.Parallel()
	e := newEnv(t, lease)
	e.settings = "finish_timeout = \"2s\"\n"
	m := e.addMachine("http://" + e.addr)
	th, s := e.newThread(), parallel("one")
	e.ledger.hold(nil, s.together...)
	turn := e.submit(th, s)
	e.until("the parallel calls", func() bool { return e.ledger.arrived(s.together[4]) })
	began := time.Now()
	m.runner.quit()
	e.until("the runner to exit", func() bool { return !m.runner.running() })
	if took := time.Since(began); took < 2*time.Second {
		t.Errorf("the runner was gone after %v, and the turn had 2s", took)
	}
	if left := e.aliveOf(s.prompt); len(left) != 0 {
		t.Errorf("the runner is gone, and an agent is alive: %+v", left)
	}
	e.start(m.runner)
	e.wantEnd(turn, "failed", lost)
	e.finish(th)
}
