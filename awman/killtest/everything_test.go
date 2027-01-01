//go:build unix

package killtest

import (
	"net/http"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/awman/killtest/internal/times"
)

// all is the runner, awman, botcore and the sandbox at once, as when the power fails
// and everything is back a moment later.
const all = "everything"

// killedAll is killed for all.
func (s *snaps) killedAll(h *host, prompt string) (back func()) {
	h.runner.kill()
	h.d.Kill()
	s.botcore.kill()
	s.kill(sandbox, prompt)
	return func() {
		s.start(s.botcore)
		h.d.Restart()
		s.start(h.runner)
	}
}

// moment is one in a turn at which something can be killed. at has fn run there, once.
// If fn returns false, the request that is on its way there goes no further.
type moment struct {
	name string
	at   func(s *snaps, h *host, name string, fn func() bool)
	// empty says that no sandbox runs.
	empty bool
}

// aside is fn for a place that has no request to end.
func aside(fn func() bool) func() { return func() { fn() } }

// The moments that are the same for an agent with a journal and for one without.
var (
	inClone  = moment{"in the clone", func(s *snaps, _ *host, _ string, fn func() bool) { s.ledger.on("clone", "", aside(fn)) }, true}
	atStart  = moment{"as the agent starts", func(s *snaps, _ *host, _ string, fn func() bool) { s.ledger.on("start", "", aside(fn)) }, false}
	afterEnd = moment{"between the agent's end and the push", func(_ *snaps, h *host, _ string, fn func() bool) {
		h.d.BeforePush(func(string) { fn() })
	}, true}
	pushedOnly = moment{"after the push, before the end is stored", func(_ *snaps, h *host, _ string, fn func() bool) {
		h.botcore.on(arrives, commit+stepEnd, func(*http.Request) bool { return fn() })
	}, true}
	overAll = moment{"after the end is stored", func(_ *snaps, h *host, _ string, fn func() bool) {
		h.botcore.on(answered, commit+stepEnd, func(*http.Request) bool { return fn() })
	}, true}
)

// interrupt runs a turn, kills the victim at the moment, and brings it back. It returns
// once everything runs again.
func (s *snaps) interrupt(h *host, m moment, victim string, one script) *turn {
	s.t.Helper()
	killed := make(chan struct{})
	var back func()
	var once sync.Once
	m.at(s, h, one.name, func() bool {
		once.Do(func() {
			back = s.killed(h, victim, one.prompt)
			close(killed)
		})
		return victim != runner && victim != all
	})
	tn := s.submit(s.newThread(), one)
	s.recv("the kill", killed)
	h.d.BeforePush(nil)
	back()
	return tn
}

// A journaled turn ends as done, whatever was killed and wherever. No action happens
// twice, the turn ends once, and no sandbox is left. TestKillAroundAStoredCall has the
// way of a call into its step.
func TestKillJournaledTurnAtAPoint(t *testing.T) {
	inAct := moment{"during an action", func(s *snaps, _ *host, name string, fn func() bool) { s.ledger.on("act", name+"-1", aside(fn)) }, false}
	for _, m := range []moment{inClone, atStart, inAct, afterEnd, pushedOnly, overAll} {
		for _, victim := range []string{runner, sandbox, awman, botcore, all} {
			if m.empty && victim == sandbox {
				continue
			}
			t.Run(m.name+"/"+victim, func(t *testing.T) {
				t.Parallel()
				s := newJournaled(t)
				h := s.addHost()
				tn := s.interrupt(h, m, victim, inTurns("one"))
				s.wantEnd(tn, "done", "")
				for _, id := range s.goesOn(tn) {
					if m.name != inAct.name || id != "one-1" {
						t.Errorf("the call %s counts as cut off", id)
					}
				}
				for _, act := range []string{"one-0", "one-1", "one-2"} {
					if !s.ledger.arrived(act) {
						t.Errorf("the action %s never happened", act)
					}
				}
			})
		}
	}
}

// Without a journal nobody knows how far the agent got, so a turn whose command was cut
// off fails, and says why. Nothing is started again, and what the agent left is there
// for the next turn. TestKillAtPoint and TestKillAroundSnapshot have more moments.
func TestKillPlainTurnAtAPoint(t *testing.T) {
	const (
		undone    = "(execution_lost)"
		notPushed = "without pushing its work"
		done      = ""
	)
	inAct := moment{"during an action", func(s *snaps, _ *host, name string, fn func() bool) { s.ledger.on("act", name+"/act", aside(fn)) }, false}
	for _, tc := range []struct {
		moment
		// ends has the error of the turn for each victim, or done.
		ends map[string]string
	}{
		{atStart, map[string]string{awman: undone, all: lost}},
		{inAct, map[string]string{awman: undone, all: lost}},
		{afterEnd, map[string]string{runner: lost, awman: notPushed, all: lost}},
		{pushedOnly, map[string]string{awman: done, all: lost}},
		// The turn itself ends one request later.
		{overAll, map[string]string{awman: done, all: lost}},
	} {
		for victim, want := range tc.ends {
			t.Run(tc.name+"/"+victim, func(t *testing.T) {
				t.Parallel()
				s := newSnaps(t, lease)
				h := s.addHost()
				tn := s.interrupt(h, tc.moment, victim, work("one", good))
				var need []string
				if tc.name != atStart.name {
					need = []string{"one"}
				}
				if want == done {
					s.wantEnd(tn, "done", "")
				} else {
					s.wantEnd(tn, "failed", want)
				}
				if want == notPushed {
					// Only the clone has the work, so the turn left a snapshot of it.
					s.wantKept(tn, s.left(tn))
				}
				s.wantDone(s.submit(tn.thread, work("next", good, need...)))
				s.check()
			})
		}
	}
}

// Everything goes while awman stores the snapshot of a failed turn. The next turn finds
// the files all the same.
func TestKillEverythingDuringASnapshot(t *testing.T) {
	for _, victim := range []string{awman, all} {
		t.Run(victim, func(t *testing.T) {
			t.Parallel()
			s := newSnaps(t, lease)
			h := s.addHost()
			one, _ := s.failed(s.newThread(), "one")
			h.d.HoldSnapshots(true)
			two := s.submit(one.thread, work("two", fails, "one"))
			s.until("a pending snapshot", func() bool {
				l := h.d.Snapshots(repo, string(two.thread))
				return l[len(l)-1].State == "pending"
			})
			back := s.killed(h, victim, two.prompt)
			h.d.HoldSnapshots(false)
			back()
			if victim == all {
				s.wantEnd(two, "failed", lost)
			} else {
				// The runner is there, and has awman take another one.
				s.wantEnd(two, "failed", "(agent_turn_failed)")
				s.wantKept(two, s.left(two))
			}
			s.wantDone(s.submit(two.thread, work("next", good, "one", "two")))
			s.check()
		})
	}
}

// goneAfter is how long after the last word of a runner to awman and to botcore its
// sandbox is gone at the latest. slack is for a machine that runs many tests.
func goneAfter(t *testing.T, lease time.Duration) time.Duration {
	t.Helper()
	at, err := times.Rule.For(lease)
	if err != nil {
		t.Fatal(err)
	}
	const slack = 150 * time.Millisecond
	return at.Awman + times.Rule.Stopping + slack
}

// A runner hangs in the middle of a turn, for longer than its lease, and a runner on
// another machine takes the thread. Nobody but awman can end the old sandbox, and it is
// gone before the new one starts. When the first runner wakes up, it changes nothing.
func TestHungRunnerLosesItsSandbox(t *testing.T) {
	for _, kept := range []bool{false, true} {
		name := "plain"
		if kept {
			name = "journaled"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const lease = 4 * time.Second
			s := newSnaps(t, lease)
			one, act := work("one", good), "one/act"
			if kept {
				s.journaled, s.ledger.journaled = true, true
				one, act = inTurns("one"), "one-1"
			}
			h := s.addHost()
			hung := make(chan struct{})
			var at time.Time
			s.ledger.on("act", act, func() {
				h.runner.signal(syscall.SIGSTOP)
				at = time.Now()
				close(hung)
				<-s.ledger.over // the agent never ends by itself
			})
			tn := s.submit(s.newThread(), one)
			s.recv("the runner to hang", hung)
			old := s.ledger.started(one.prompt)[0]
			s.until("the old agent to die", func() bool { return !old.alive() })
			died := time.Now()
			t.Logf("the agent died %v after its runner hung", died.Sub(at))
			if latest := goneAfter(t, lease); died.Sub(at) > latest {
				t.Errorf("the agent died %v after its runner hung, want %v at the latest", died.Sub(at), latest)
			}
			other := s.addHost()
			if kept {
				s.wantEnd(tn, "done", "")
				if b, _ := s.ran(tn); b.h != other {
					t.Error("the turn ended on the machine whose runner hangs")
				}
				if !died.Before(s.ledger.started(one.prompt)[1].at) {
					t.Error("the second agent started before the first one was gone")
				}
			} else {
				end := s.wantEnd(tn, "failed", lost)
				if !died.Before(end.at) {
					t.Errorf("the agent died %v after botcore took the thread away", died.Sub(end.at))
				}
			}
			after := work("next", good)
			if kept {
				after = asks("next", "act:0")
			}
			s.wantDone(s.submit(tn.thread, after))
			ref, _ := s.ref(tn.thread)
			events, stored := len(s.events(tn.thread)), len(s.stored(tn.thread))
			h.runner.signal(syscall.SIGCONT)
			s.until("the first runner to notice", func() bool {
				// Both of its leases have run out, and either one can be the first that it sees.
				return h.runner.said("ran out before the runner renewed it") || h.runner.said("the lease could not be renewed in time")
			})
			time.Sleep(lease / 2) // whatever it still does, it does now
			s.wantRef(tn.thread, ref)
			if n := len(s.events(tn.thread)); n != events {
				t.Errorf("the thread's log has %d events, and had %d before the first runner woke up", n, events)
			}
			if n := len(s.stored(tn.thread)); n != stored {
				t.Errorf("the thread has %d snapshots, and had %d", n, stored)
			}
			s.check()
		})
	}
}

// botcore, or the network to it, is away for longer than the lease. A healthy runner
// stops its agent then, since it can't know who has the thread. With a journal the turn
// goes on when botcore is back, and ends well.
func TestJournaledTurnOutlastsBotcore(t *testing.T) {
	for _, how := range []string{"killed", "cut off"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			s := newJournaled(t)
			h := s.addHost()
			away := make(chan struct{})
			var at time.Time
			s.ledger.on("act", "one-1", func() {
				if how == "killed" {
					s.botcore.kill()
				} else {
					h.net.set(silent)
				}
				at = time.Now()
				close(away)
				<-s.ledger.over
			})
			one := inTurns("one")
			tn := s.submit(s.newThread(), one)
			s.recv("botcore to go", away)
			old := s.ledger.started(one.prompt)[0]
			s.until("the agent to die", func() bool { return !old.alive() })
			if died := time.Since(at); died > lease {
				t.Errorf("the agent died %v after botcore went away, and the lease is %v", died, lease)
			}
			if !h.runner.running() {
				t.Error("the runner is gone, so it didn't stop the agent as it should")
			}
			time.Sleep(time.Until(at.Add(lease * 4 / 3)))
			if how == "killed" {
				s.start(s.botcore)
			} else {
				h.net.set(works)
			}
			s.wantEnd(tn, "done", "")
			unknown := s.goesOn(tn)
			if len(unknown) != 1 || unknown[0] != "one-1" {
				t.Errorf("the calls %q count as cut off, want one-1", unknown)
			}
		})
	}
}
