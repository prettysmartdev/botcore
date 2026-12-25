package conformance

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A cancel of a thread that stays locked for longer than the client tries is
// unavailable, and not a botcore that can't be reached. It has cancelled nothing,
// and the same call works afterwards.
func TestConformanceCancelLocked(t *testing.T) {
	t.Parallel()
	needsRowLocks(t)
	d := deploy(t, settings{})
	eachClient(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script") // which nobody runs
		turn := read[submitted](t, c.do("submit", op{"thread": th.id, "text": "[]"})).Turn
		unlock := d.lock(t, th)
		if got := c.ask(nil, "cancel", op{"turn": turn}); got.Error == nil || *got.Error != (failure{Code: "unavailable", Retryable: true}) {
			t.Errorf("a cancel on a locked thread gave %s, want unavailable from botcore", encode(got))
		}
		unlock()
		if log, err := os.ReadFile(filepath.Join(d.dir, "botcore.log")); err != nil || strings.Contains(string(log), "the database is not available") {
			t.Errorf("botcore's log says that the database was away (%v)", err)
		}
		if n := len(d.query(w.ctx, "CAST(id AS text) FROM turns", "thread_id", th.id, "AND cancel_requested")); n != 0 {
			t.Errorf("the cancel that was unavailable has cancelled %d turns", n)
		}
		c.do("cancel", op{"turn": turn})
		th.end(turn, "cancelled")
	})
}

// A runner whose thread is locked while a step commits, and again while the turn
// ends, stores both once the thread is free. The work of the step runs once.
func TestConformanceRunnerLocked(t *testing.T) {
	t.Parallel()
	needsRowLocks(t)
	// A write gives up after a third of a lease, which is 5 seconds, and a runner
	// stops its turn after two thirds.
	d := deploy(t, settings{lease: 15 * time.Second})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		th := w.thread("root", "script")
		held := make(chan struct{}, 2)
		var a *runner
		started := make(chan struct{})
		a = w.start(s, "a", options{net: network{lose: func(point string) bool {
			switch point {
			case "before CommitStep root one (turn 1, #1)":
			case "before EndTurn root (turn 1, #1)":
				// The lease was not renewed while the thread was locked. Once it is,
				// the runner has the time again that the scenario needs.
				<-started
				before := a.answeredBeats()
				w.until("a heartbeat", func() bool { return a.answeredBeats() > before+1 })
			default:
				return false
			}
			unlock := d.lock(t, th)
			time.AfterFunc(6500*time.Millisecond, unlock)
			held <- struct{}{}
			return false
		}}})
		close(started)
		turn := th.run(work("one"))
		same(t, "the result", th.end(turn, "done").Result, op{"one": "one"})
		if n := len(held); n != 2 {
			t.Errorf("the thread was locked %d times, want twice", n)
		}
		if runs := w.runs(turn, "one"); len(runs) != 1 {
			t.Errorf("the work ran %d times, want once", len(runs))
		}
		for _, typ := range []string{"turn.started", "worked", "turn.ended"} {
			if n := len(find(th.events(), turn, typ)); n != 1 {
				t.Errorf("the log has %d events %s, want one", n, typ)
			}
		}
	})
}

// A spawn takes effect once, whatever becomes of its answers: the last child that
// there is room for isn't refused when the runner asks again, and a refused one
// isn't let in when there is room by then.
func TestConformanceSpawnLostAnswer(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{env: []string{"BOTCORE_TREE_CHILDREN=1"}})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		th := w.thread("root", "script")
		w.start(s, "a", options{net: network{lose: func(point string) bool {
			switch point {
			case "after BeginStep root one (turn 1, #1)":
				return true
			case "after BeginStep root two (turn 1, #1)":
				w.open("go") // the first child ends, and there is room
				w.until("the first child to end", func() bool {
					return len(d.query(w.ctx, "CAST(id AS text) FROM threads", "parent_id", th.id,
						"AND EXISTS (SELECT 1 FROM turns WHERE thread_id = threads.id AND status = 'done')")) == 1
				})
				return true
			}
			return false
		}}})
		one, two := spawn("one", hold("go")), spawn("two")
		one["as"], one["catch"] = "one", true
		two["as"], two["catch"] = "two", true
		result := read[map[string]any](t, th.end(th.run(one, two), "done").Result)
		if id, ok := result["one"].(string); !ok || id == "" {
			t.Errorf("the only child that there is room for: %v, want its thread", result["one"])
		}
		same(t, "the refused child", encode(result["two"]), op{"error": "limit_exceeded"})
		if n := len(w.children(th)); n != 1 {
			t.Errorf("there are %d children, want 1", n)
		}
	})
}

// A turn that was refused a child, and went on without it, does the same when it
// runs again after a park, although there is room by then. A new spawn gets it.
func TestConformanceRefusedSpawnReplay(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{env: []string{"BOTCORE_TREE_CHILDREN=1"}})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		th := w.thread("root", "script")
		refused, later := spawn("two"), spawn("three", op{"op": "result", "value": 3})
		refused["as"], refused["catch"] = "two", true
		turn := th.run(spawn("one", op{"op": "result", "value": 1}, hold("go")), refused,
			op{"op": "join", "keys": []string{"one"}, "as": "first"}, later,
			op{"op": "join", "keys": []string{"three"}, "as": "second"})
		th.await(turn, "turn.parked", 1)
		w.open("go")
		same(t, "the result", th.end(turn, "done").Result, op{
			"two": op{"error": "limit_exceeded"}, "first": []op{{"result": 1}}, "second": []op{{"result": 3}}})
		if n := len(w.children(th)); n != 2 {
			t.Errorf("there are %d children, want those of the two spawns that were let in", n)
		}
	})
}

// answeredBeats is how many heartbeats of the runner botcore has answered.
func (r *runner) answeredBeats() int {
	r.wiring.mu.Lock()
	defer r.wiring.mu.Unlock()
	return r.beats
}

// children are the threads that the thread has spawned.
func (w *world) children(th *thread) [][]string {
	w.t.Helper()
	return w.d.query(w.ctx, "CAST(id AS text) FROM threads", "parent_id", th.id, "")
}
