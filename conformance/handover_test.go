package conformance

import (
	"sync/atomic"
	"testing"
	"time"
)

// bare is a runtime that can't replay: a turn that a runner has begun and lost
// fails. So a turn that is done shows that nothing was counted or dropped.
var bare = runtimeSpec{Kind: "script", Name: "script", Capabilities: capabilities{Steer: true}}

// wantOnce checks that the turn is done, was started once, as its first attempt,
// and that the work of its step was done once.
func (th *thread) wantOnce(turn, key string) {
	th.w.t.Helper()
	th.end(turn, "done")
	evs := th.events()
	started, back := len(find(evs, turn, "turn.started")), len(find(evs, turn, "turn.requeued"))
	if started != 1 || back != 0 {
		th.w.t.Errorf("the turn was started %d times and given back %d times, want once and never", started, back)
	}
	if runs := th.w.runs(turn, key); len(runs) != 1 || runs[0].Attempt != 1 {
		th.w.t.Errorf("the work was done as %+v, want once, in the first attempt", runs)
	}
}

// A turn that no runner has accepted is neither counted nor failed, whoever dies.
// Once a runner has accepted it, a dead runner costs the turn, also if it had not
// begun: nobody can tell.
func TestConformanceNotAccepted(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		for _, tc := range []struct {
			name  string
			net   network
			fails int // the turn that fails, counted from 1
		}{
			{"the runner dies before it accepts", network{killAt: "before AcceptTurn root (turn 1, #1)"}, 0},
			{"the runner dies before it accepts on a warm thread", network{killAt: "before AcceptTurn root (turn 2, #1)"}, 0},
			{"botcore dies before the runner accepts", network{restartAt: "before AcceptTurn root (turn 1, #1)"}, 0},
			{"botcore dies before the runner accepts on a warm thread", network{restartAt: "before AcceptTurn root (turn 2, #1)"}, 0},
			{"botcore dies with its answer", network{restartAt: "after AcceptTurn root (turn 1, #1)"}, 0},
			{"botcore dies with its answer on a warm thread", network{restartAt: "after AcceptTurn root (turn 2, #1)"}, 0},
			{"the runner dies after it has accepted", network{killAt: "after AcceptTurn root (turn 1, #1)"}, 1},
			{"the runner dies after it has accepted on a warm thread", network{killAt: "after AcceptTurn root (turn 2, #1)"}, 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w := d.world(t)
				th := w.thread("root", "script")
				turns := []string{th.run(work("one")), th.run(work("two"))}
				o := options{runtimes: []runtimeSpec{bare}, net: tc.net}
				a := w.start(s, "a", o)
				if tc.net.killAt != "" {
					w.until("the runner to die", func() bool {
						select {
						case <-a.dead:
							return true
						default:
							return false
						}
					})
					w.start(s, "b", options{runtimes: []runtimeSpec{bare}})
				}
				for i, key := range []string{"one", "two"} {
					if i+1 == tc.fails {
						th.end(turns[i], "failed")
						if n := len(w.runs(turns[i], key)); n != 0 {
							t.Errorf("the work was done %d times, want 0", n)
						}
						continue
					}
					th.wantOnce(turns[i], key)
				}
			})
		}
	})
}

// The end of a turn can't be stored for longer than a lease lasts, while the
// runner's other calls work. The runner keeps the thread and the result, and
// stores it when it can.
func TestConformanceEndTurnLate(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		var tries, saves atomic.Int32
		var away atomic.Bool
		away.Store(true)
		w.start(s, "a", options{runtimes: []runtimeSpec{bare}, net: network{away: func(method string) bool {
			if method == "SaveRefs" && away.Load() {
				saves.Add(1)
			}
			if method != "EndTurn" || !away.Load() {
				return false
			}
			tries.Add(1)
			return true
		}}})
		th := w.thread("root", "script")
		turn := th.run(work("one"))
		w.until("the first try to end the turn", func() bool { return tries.Load() > 0 })
		w.start(s, "b", options{runtimes: []runtimeSpec{bare}})
		time.Sleep(2 * shortLease)
		if owner, idle := th.holder(); owner != "a" || idle || saves.Load() != 0 {
			t.Errorf("%q holds the thread, idle: %v, after %d calls of SaveRefs; want a, at work, and no call", owner, idle, saves.Load())
		}
		away.Store(false)
		th.wantOnce(turn, "one")
	})
}

// botcore is gone for longer than a lease when a turn ends, and another runner
// waits for work. The first one still stores its result.
func TestConformanceEndTurnOutage(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{runtimes: []runtimeSpec{bare}})
		th := w.thread("root", "script")
		turn := th.run(work("one"), op{"op": "gate", "gate": "end"})
		w.awaitRun(turn, "one", 1)
		th.await(turn, "worked", 1)
		w.start(s, "b", options{runtimes: []runtimeSpec{bare}})
		other := w.thread("other", "script")
		other.end(other.run(work("other")), "done")
		d.process().kill()
		w.open("end")
		time.Sleep(2 * shortLease)
		d.start()
		th.wantOnce(turn, "one")
	})
}
