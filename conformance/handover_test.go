package conformance

import (
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

// bare is a runtime that can't replay: a turn that a runner has begun and lost
// fails. So a turn that is done shows that nothing was counted or dropped.
var bare = runtimeSpec{Kind: "script", Name: "script", Capabilities: capabilities{Steer: true}}

var errAway = coded(connect.CodeUnavailable, botcorev1.ErrorCode_ERROR_CODE_UNAVAILABLE)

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
						case <-a.Dead():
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

// botcore stores that a runner has accepted a turn, and is gone with its answer for
// longer than the offer and the lease last. The runner asks until it has the turn,
// and runs it.
func TestConformanceAcceptOutage(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		th := w.thread("root", "script")
		turn := th.run(work("one"))
		w.start(s, "a", options{runtimes: []runtimeSpec{bare}, net: network{lose: func(point string) bool {
			if point != "after AcceptTurn root (turn 1, #1)" {
				return false
			}
			d.Crash()
			d.lapse()
			d.Start()
			return true
		}}})
		th.await(turn, "turn.started", 1)
		w.start(s, "b", options{runtimes: []runtimeSpec{bare}})
		th.wantOnce(turn, "one")
	})
}

// A runner is told to stop while it waits for the answer to its accept, which
// botcore has stored. It gives the turn back as one that never began, also if that
// fails for a while inside botcore, and another runner has it.
func TestConformanceStopWhileAccepting(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: 3 * shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		var lost, saves atomic.Int32
		var broken atomic.Bool
		broken.Store(true)
		a := w.start(s, "a", options{runtimes: []runtimeSpec{bare}, net: network{
			lose: func(point string) bool {
				if !strings.HasPrefix(point, "after AcceptTurn ") {
					return false
				}
				lost.Add(1)
				return true
			},
			fail: func(method string) error {
				if method != "SaveRefs" || !broken.Load() {
					return nil
				}
				saves.Add(1)
				return coded(connect.CodeInternal, botcorev1.ErrorCode_ERROR_CODE_INTERNAL)
			},
		}})
		th := w.thread("root", "script")
		turn := th.run(work("one"))
		w.until("two lost answers", func() bool { return lost.Load() > 1 })
		a.Signal(syscall.SIGTERM)
		w.until("some tries to give the turn back", func() bool { return saves.Load() > 3 })
		broken.Store(false)
		if code := a.exit(); code != 0 {
			t.Errorf("the runner ended with code %d", code)
		}
		th.await(turn, "turn.requeued", 1)
		w.start(s, "b", options{runtimes: []runtimeSpec{bare}})
		th.end(turn, "done")
		if runs := w.runs(turn, "one"); len(runs) != 1 || runs[0].runner != "b" {
			t.Errorf("the work was done as %+v; want once, on b", runs)
		}
		if n := len(find(th.events(), turn, "turn.requeued")); n != 1 {
			t.Errorf("the turn was given back %d times, want once", n)
		}
	})
}

// The notice of a cancel overtakes the answer to the accept. The runtime never
// hears of the turn.
func TestConformanceCancelWhileAccepting(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		accepted := make(chan struct{})
		a := w.start(s, "a", options{net: network{lose: func(point string) bool {
			if point == "after AcceptTurn root (turn 1, #1)" {
				close(accepted)
				select {
				case <-w.gate("answer"):
				case <-w.ctx.Done():
				}
			}
			return false
		}}})
		th, other := w.thread("root", "script"), w.thread("other", "script")
		turn := th.run(work("one"))
		select {
		case <-accepted:
		case <-w.ctx.Done():
			t.Fatal("the turn wasn't accepted")
		}
		w.cancel(turn)
		w.until("the cancel on the stream", func() bool {
			a.wiring.mu.Lock()
			defer a.wiring.mu.Unlock()
			return len(a.cancelled) > 0 && a.cancelled[0] == turn
		})
		// The runner reads its stream in order. So when it handles this, it knows of
		// the cancel.
		must(call(w.ctx, w.api.Delete, &botcorev1.DeleteRequest{ThreadId: other.id}))(t)
		w.awaitNote(other, "deleted", 1)
		w.open("answer")
		th.end(turn, "cancelled")
		if notes := w.noted(th, ""); len(notes) != 0 {
			t.Errorf("the runtime was called for a cancelled turn: %+v", notes)
		}
	})
}

// A runner has one slot, and its turn parks. botcore gives it another turn at
// once, before the runner knows that the slot is free. It takes that.
func TestConformanceOfferBeforeTheSlotIsFree(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.limit(time.Minute) // before the lease could run out and help
		var held atomic.Bool
		a := w.start(s, "a", options{slots: 1, net: network{lose: func(point string) bool {
			if strings.HasPrefix(point, "after BeginStep root q ") {
				held.Store(true)
				select {
				case <-w.gate("answer"):
				case <-w.ctx.Done():
				}
			}
			return false
		}}})
		parks, other := w.thread("root", "script"), w.thread("other", "script")
		turn := parks.run(ask("q"))
		parks.await(turn, "turn.parked", 1)
		w.until("the answer to be held back", held.Load)
		next := other.run(work("one"))
		other.end(next, "done")
		w.open("answer")
		parks.answer(turn, "q", "1")
		parks.end(turn, "done")
		for _, p := range a.repeatable() {
			if strings.HasPrefix(p, "before AcceptTurn other ") {
				break
			}
			if strings.HasPrefix(p, "before SaveRefs other ") {
				t.Error("the runner gave the turn back first")
			}
		}
	})
}

// The end of a turn can't be stored for longer than a lease lasts, while the
// runner's other calls work, heartbeats too: without them, botcore would give the
// thread to the other runner that waits here after a lease. The runner keeps the
// thread and the result, and stores it when it can.
func TestConformanceEndTurnLate(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		var tries, saves atomic.Int32
		var away atomic.Bool
		away.Store(true)
		w.start(s, "a", options{runtimes: []runtimeSpec{bare}, net: network{fail: func(method string) error {
			if method == "SaveRefs" && away.Load() {
				saves.Add(1)
			}
			if method != "EndTurn" || !away.Load() {
				return nil
			}
			tries.Add(1)
			return errAway
		}}})
		th := w.thread("root", "script")
		turn := th.run(work("one"))
		w.until("the first try to end the turn", func() bool { return tries.Load() > 0 })
		// b also serves a runtime of its own.
		own := bare
		own.Name = "own"
		w.start(s, "b", options{runtimes: []runtimeSpec{bare, own}})
		d.lapse()
		// botcore has offered b this turn since then, so it would have offered it the
		// thread as well.
		other := w.thread("other", "own")
		other.end(other.run(work("other")), "done")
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
		d.Crash()
		w.open("end")
		d.lapse()
		d.Start()
		th.wantOnce(turn, "one")
	})
}

// A runner is told to stop while it can't store the end of a turn. It doesn't give
// the thread up before botcore has the result.
func TestConformanceStopWhileEnding(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		var tries, saves atomic.Int32
		var away atomic.Bool
		away.Store(true)
		a := w.start(s, "a", options{runtimes: []runtimeSpec{bare}, net: network{fail: func(method string) error {
			if !away.Load() {
				return nil
			}
			switch method {
			case "SaveRefs":
				saves.Add(1)
			case "EndTurn":
				tries.Add(1)
				return errAway
			}
			return nil
		}}})
		th := w.thread("root", "script")
		turn := th.run(work("one"))
		w.until("the first try to end the turn", func() bool { return tries.Load() > 0 })
		a.Signal(syscall.SIGTERM)
		time.Sleep(shortLease + shortLease/2)
		n := tries.Load()
		w.until("two more tries", func() bool { return tries.Load() >= n+2 })
		if saves.Load() != 0 {
			t.Errorf("%d calls of SaveRefs before the end is stored", saves.Load())
		}
		away.Store(false)
		if code := a.exit(); code != 0 {
			t.Errorf("the runner ended with code %d", code)
		}
		th.wantOnce(turn, "one")
	})
}

// A runner loses its connection just before a turn ends. The end is stored, and
// from then on the runner can't count on the thread: it closes the instance
// without a pause before another runner opens the thread.
func TestConformanceCutOffAfterATurn(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{runtimes: []runtimeSpec{pausing}})
		th := w.thread("root", "script")
		turn := th.run(work("one"), op{"op": "gate", "gate": "end"})
		th.await(turn, "worked", 1)
		a.isolate(cutOff)
		w.open("end")
		th.end(turn, "done")
		w.start(s, "b", options{runtimes: []runtimeSpec{pausing}})
		th.end(th.run(work("two")), "done")
		if got := w.whats(th); got != "open close open" {
			t.Errorf("the calls were %q; want the first instance closed without a pause, and then the second opened", got)
		}
	})
}

// A runner that is alone can't end its turn and can't renew its lease for two
// leases, or can't reach botcore at all. Nobody else could run the turn, so
// botcore leaves the thread with it, and the result is stored when the runner is
// back.
func TestConformanceCutOffAlone(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	for name, all := range map[string]bool{"stream open": false, "nothing gets through": true} {
		t.Run(name, func(t *testing.T) {
			eachSDK(t, func(t *testing.T, s sdk) {
				w := d.world(t)
				var tries atomic.Int32
				var away atomic.Bool
				away.Store(true)
				w.start(s, "a", options{runtimes: []runtimeSpec{bare}, net: network{fail: func(method string) error {
					if method == "EndTurn" {
						tries.Add(1)
					}
					if !away.Load() || tries.Load() == 0 {
						return nil
					}
					if all || method == "EndTurn" || method == "Heartbeat" {
						return errAway
					}
					return nil
				}}})
				th := w.thread("root", "script")
				turn := th.run(work("one"))
				w.until("the first try to end the turn", func() bool { return tries.Load() > 0 })
				d.lapse()
				if owner, idle := th.holder(); owner != "a" || idle {
					t.Errorf("%q holds the thread, idle: %v; want a, at work", owner, idle)
				}
				away.Store(false)
				th.wantOnce(turn, "one")
			})
		})
	}
}
