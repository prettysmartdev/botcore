//go:build unix

package killtest

import (
	"strings"
	"testing"
)

// hung starts a turn whose agent has parallel calls on their way that are never
// answered, so it doesn't end by itself.
func hung(t *testing.T) (*env, *turn, agent) {
	t.Helper()
	e := newEnv(t, lease)
	e.addMachine("http://" + e.addr)
	s := parallel("one")
	e.ledger.hold(nil, s.together...)
	turn := e.submit(e.newThread(), s)
	e.until("the parallel calls", func() bool {
		for _, id := range s.together {
			if !e.ledger.arrived(id) {
				return false
			}
		}
		return true
	})
	return e, turn, e.ledger.started(s.prompt)[0]
}

// Another runner process takes over from one that was killed and never comes
// back. Before the first command of any thread starts, the old agent is dead.
func TestNextRunner(t *testing.T) {
	t.Parallel()
	e, turn, old := hung(t)
	m := e.machines[0]
	m.runner.kill()
	if !old.alive() {
		t.Fatal("the agent died with its runner, so this test shows nothing")
	}
	// The other thread's turn doesn't have to wait for the dead runner's lease,
	// and its Open looks at its own session only.
	other, same := after("other"), after("same")
	for _, s := range []script{other, same} {
		e.ledger.on("start", s.prompt, func() {
			if old.alive() {
				t.Errorf("the old agent was alive when the turn %s started", s.name)
			}
		})
	}
	first, second := e.submit(e.newThread(), other), e.submit(turn.thread, same)
	m.runner = m.newRunner("runner-next")
	e.start(m.runner)
	e.wantEnd(first, "done", "")
	e.wantEnd(turn, "failed", lost)
	e.wantEnd(second, "done", "")
	e.finish(turn.thread)
}

// A runner that starts stops what the last one left, before it takes work and
// also if the thread never gets another turn.
func TestRunnerCleansUp(t *testing.T) {
	t.Parallel()
	e, turn, old := hung(t)
	m := e.machines[0]
	m.runner.kill()
	known := map[string]bool{}
	for _, id := range e.runners() {
		known[id] = true
	}
	if !old.alive() {
		t.Fatal("the agent died with its runner, so this test shows nothing")
	}
	m.runner = m.newRunner("runner-next")
	e.start(m.runner)
	e.until("the new runner to connect", func() bool {
		for _, id := range e.runners() {
			if !known[id] {
				return true
			}
		}
		return false
	})
	// Only a runner that is connected gets work.
	if old.alive() {
		t.Error("the new runner is connected, and the old agent is alive")
	}
	e.wantEnd(turn, "failed", lost)
	e.check()
}

// runners lists the ids of the runners that are connected to botcore, or were
// a moment ago.
func (e *env) runners() (ids []string) {
	e.t.Helper()
	for r, err := range e.c.AllRunners(e.ctx) {
		if err != nil {
			e.t.Fatal(err)
		}
		ids = append(ids, r.ID)
	}
	return ids
}

// A second runner beside the same daemon doesn't start while the first lives,
// and stops nothing of the first.
func TestSecondRunnerIsRefused(t *testing.T) {
	t.Parallel()
	e := newEnv(t, lease)
	m := e.addMachine("http://" + e.addr)
	th, s := e.newThread(), parallel("one")
	release := make(chan struct{})
	e.ledger.hold(release, s.together...)
	turn := e.submit(th, s)
	e.until("a parallel call", func() bool { return e.ledger.arrived(s.together[0]) })

	second := m.newRunner("runner-second")
	e.start(second)
	defer second.kill()
	e.until("the second runner to end", func() bool { return !second.running() })
	if code := second.cmd.ProcessState.ExitCode(); code != 1 || !second.said("another botcore-awman") {
		t.Errorf("the second runner ended with status %d and said:\n%s", code, second.logged())
	}
	if old := e.ledger.started(s.prompt); len(old) != 1 || !old[0].alive() {
		t.Errorf("the first runner's agent is gone: %+v", old)
	}
	if !m.runner.running() || strings.Contains(m.runner.logged(), "stopping a command") {
		t.Error("the first runner is gone, or stopped its command")
	}
	close(release)
	e.wantEnd(turn, "done", "")
	e.finish(th)
}
