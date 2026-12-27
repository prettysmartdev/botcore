package conformance

import (
	"syscall"
	"testing"
	"time"
)

// Runners are asked to stop, one after the other, while they run the same turn. Each
// gives it back at once, so the next has it long before a lease runs out. A step that
// was done is not done again. None of the stops counts as an attempt, however many
// there are.
func TestConformanceHandedBack(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{attempts: 2}) // a lease is longer than the test
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		th := w.thread("root", "script")
		r := w.start(s, "a", options{})
		pay := op{"op": "step", "key": "pay", "effect": "once", "value": "paid", "as": "pay"}
		turn := th.run(pay, hold("wait"), work("after"))
		names := []string{"b", "c", "d", "e"}
		for i, name := range names {
			w.awaitRun(turn, "wait", i+1)
			next := w.start(s, name, options{})
			w.until("the next runner to connect", func() bool { return next.streams() > 0 })
			r.Signal(syscall.SIGTERM)
			if code := r.exit(); code != 0 {
				t.Errorf("runner %s ended with code %d, want 0", r.id, code)
			}
			asked := time.Now()
			th.await(turn, "turn.started", i+2)
			if took := time.Since(asked); took > 5*time.Second {
				t.Errorf("the next runner had the turn after %v", took)
			}
			r = next
		}
		w.awaitRun(turn, "wait", len(names)+1)
		w.open("wait")
		th.end(turn, "done")
		if n := len(w.runs(turn, "pay")); n != 1 {
			t.Errorf("the work of the step that was done before was done %d times, want once", n)
		}
		if n := len(w.runs(turn, "after")); n != 1 {
			t.Errorf("the work after the last stop was done %d times, want once", n)
		}
	})
}

// A runner that has time to finish lets a turn end that could not go on elsewhere. It
// takes no other meanwhile: those go to the next runner.
func TestConformanceFinish(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		o := options{runtimes: []runtimeSpec{bare}, finish: time.Minute}
		a := w.start(s, "a", o)
		idle, busy, other := w.thread("idle", "script"), w.thread("busy", "script"), w.thread("other", "script")
		idle.end(idle.run(work("one")), "done")
		idle.idleOn(a)
		running := busy.run(hold("wait"), work("last"))
		queued := busy.run(work("next"))
		w.awaitRun(running, "wait", 1)
		a.Signal(syscall.SIGTERM)
		idle.released()

		b := w.start(s, "b", o)
		elsewhere := other.run(work("other"))
		other.wantOnce(elsewhere, "other")
		if by := w.runs(elsewhere, "other")[0].runner; by != b.id {
			t.Errorf("a turn that came after the stop ran on %s", by)
		}
		if owner, _ := busy.holder(); owner != a.id {
			t.Errorf("the thread that is still at work is held by %q", owner)
		}
		w.open("wait")
		if code := a.exit(); code != 0 {
			t.Errorf("the runner ended with code %d, want 0", code)
		}
		busy.wantOnce(running, "last")
		busy.wantOnce(queued, "next")
		if by := w.runs(running, "last")[0].runner; by != a.id {
			t.Errorf("the turn ended on %s", by)
		}
		if by := w.runs(queued, "next")[0].runner; by != b.id {
			t.Errorf("the turn behind it ran on %s", by)
		}
	})
}
