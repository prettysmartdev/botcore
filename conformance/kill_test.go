package conformance

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// order is a turn with every kind of step. The children run after it has parked,
// because its runner has one slot, so the points come in the same order each
// time.
func order() []op {
	child := func(name string) []op {
		return []op{
			{"op": "step", "key": "work-" + name, "effect": "idempotent", "value": name, "as": "work", "events": []op{{"type": "worked", "data": name}},
				"jobs": []op{{"queue": "work", "data": name}}},
		}
	}
	return []op{
		{"op": "step", "key": "plan", "effect": "pure", "value": op{"n": 1}, "as": "plan", "text": []string{"thinking"},
			"events": []op{{"type": "message", "id": "m-1", "data": op{"text": "a plan"}}}, "refs": op{"box": "b-1"}, "jobs": []op{{"queue": "log", "kind": "planned", "data": op{"n": 1}}}},
		{"op": "send", "queue": "mail", "kind": "bye", "data": "all done"},
		{"op": "steer", "key": "steer", "as": "steer"},
		{"op": "ask", "key": "approve", "question": "Pay?", "as": "approve"},
		{"op": "step", "key": "pay", "effect": "once", "value": "paid", "catch": true, "as": "pay", "events": []op{{"type": "payment", "data": 42}},
			"jobs": []op{{"queue": "mail", "kind": "receipt", "data": op{"paid": 42}}, {"queue": "ledger"}}},
		{"op": "spawn", "key": "left", "runtime": "script", "script": child("left")},
		{"op": "spawn", "key": "right", "runtime": "script", "script": child("right")},
		{"op": "join", "as": "kids"},
		{"op": "step", "key": "sum", "effect": "pure", "value": 2, "as": "sum", "refs": op{"box": "b-2"}},
	}
}

// playOrder runs the turn on a runner, and on one of the next SDK if it dies.
func playOrder(w *world, s, next sdk, n network) *runner {
	w.t.Helper()
	first := w.start(s, "a", options{slots: 1, net: n})
	th := w.thread("root", "script")
	turn := th.run(order()...)
	var once sync.Once
	successor := func() bool {
		select {
		case <-first.dead:
			once.Do(func() { w.start(next, "b", options{slots: 1}) })
			return true
		default:
			return false
		}
	}
	answered := false
	w.until("the turn to end", func() bool {
		successor()
		evs := th.events()
		// Only a parked turn is answered, so that it always parks.
		if parked := find(evs, turn, "turn.parked"); !answered && len(parked) > 0 {
			answered = th.answer(turn, "approve", `{"yes":true}`)
		}
		return len(find(evs, turn, "turn.ended")) > 0
	})
	th.end(turn, "done")
	if n.killAt != "" {
		w.until("the runner to die "+n.killAt, successor) // maybe only after the end
	}
	return first
}

// orderPoints runs the turn without a kill and returns the points in it. The
// parent is woken once or twice while its children end, so how often it is
// replayed isn't fixed: a third call and later ones, which are the same as the
// second, are left out.
func orderPoints(t *testing.T, d *deployment, s sdk) []string {
	t.Helper()
	w := d.world(t)
	first := playOrder(w, s, s, network{})
	th := w.threads[0]
	th.released()
	w.check("order", outcome)
	points := slices.DeleteFunc(first.repeatable(), func(p string) bool {
		return !strings.HasSuffix(p, "#1)") && !strings.HasSuffix(p, "#2)")
	})
	for _, p := range []string{ // a trace without these would test nothing
		"before AcceptTurn root (turn 1, #1)", "after AcceptTurn root (turn 1, #1)", "after AcceptTurn child (turn 1, #1)",
		"before StreamText root plan (turn 1, #1)", "after CommitStep root plan (turn 1, #1)", "after BeginStep root steer (turn 1, #1)",
		"after BeginStep root approve (turn 1, #2)", "after BeginStep root pay (turn 1, #1)", "before CommitStep root pay (turn 1, #1)",
		"after BeginStep root left (turn 1, #2)", "after BeginStep root join (turn 1, #1)", "before CommitStep child work-right (turn 1, #1)",
		"after EndTurn root (turn 1, #1)", "before SaveRefs root (#1)",
	} {
		if !slices.Contains(points, p) {
			t.Fatalf("there is no point %q in\n%s", p, strings.Join(points, "\n"))
		}
	}
	return points
}

// The runner is killed at every boundary between it and botcore, once per run,
// and another one takes over. What is stored is the same as without a kill, a
// finished step isn't done again, and a once step never is.
func TestConformanceKilledAtEveryBoundary(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: 3 * time.Second})
	eachSDK(t, func(t *testing.T, s sdk) {
		points := orderPoints(t, d, s)
		t.Logf("%d points", len(points))
		parallel(t, points, func(t *testing.T, i int) {
			w := d.world(t)
			playOrder(w, s, s, network{killAt: points[i]})
			point := strings.Fields(points[i]) // when, method, thread, key
			paying := strings.Contains(points[i], "Step root pay (turn 1, #1)") &&
				(points[i][:6] == "before") == (point[1] == "CommitStep")
			for _, key := range []string{"plan", "pay", "work-left", "work-right", "sum"} {
				want := 1
				switch {
				case key == "pay" && paying && point[0] == "after":
					want = 0 // told to do it, and dead before it could
				case key != "pay" && point[3] == key && (point[1] == "StreamText" || point[0]+point[1] == "beforeCommitStep"):
					want = 2 // done, and not stored
				}
				if n := len(w.runs("", key)); n != want {
					t.Errorf("the work of step %q was done %d times, want %d", key, n, want)
				}
			}
			switch {
			case paying && point[0] == "after":
				w.check("order-unknown", outcome)
			case paying && !*update:
				w.compare("order-unknown", outcome)
			case !paying:
				w.compare("order", outcome)
			}
		})
	})
}

// botcore itself is killed and started again. The runner stays, tries its call
// again and nothing is lost or done twice.
func TestConformanceBotcoreKilled(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: 20 * time.Second})
	eachSDK(t, func(t *testing.T, s sdk) {
		for _, point := range []string{
			"after BeginStep root plan (turn 1, #1)", "before CommitStep root pay (turn 1, #1)", "after CommitStep root pay (turn 1, #1)",
			"after BeginStep root pay (turn 1, #1)", "after BeginStep root left (turn 1, #1)", "after BeginStep root approve (turn 1, #1)",
			"before EndTurn root (turn 1, #1)", "after EndTurn root (turn 1, #1)",
		} {
			t.Run(point, func(t *testing.T) {
				restarted(t, d, s, network{restartAt: point})
			})
		}
		t.Run("told to stop", func(t *testing.T) {
			restarted(t, d, s, network{restartAt: "before CommitStep root pay (turn 1, #1)", asked: true})
		})
	})
}

func restarted(t *testing.T, d *deployment, s sdk, n network) {
	t.Helper()
	w := d.world(t)
	playOrder(w, s, s, n)
	if n := len(w.runs("", "pay")); n != 1 {
		t.Errorf("the once step's work was done %d times", n)
	}
	w.compare("order", outcome)
}

// Every first answer of botcore gets lost on the way, so each call is made twice.
func TestConformanceLostAnswers(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		playOrder(w, s, s, network{loseAnswers: true})
		for _, key := range []string{"plan", "pay", "work-left", "work-right", "sum"} {
			if n := len(w.runs("", key)); n != 1 {
				t.Errorf("the work of step %q was done %d times, want 1", key, n)
			}
		}
		w.compare("order", outcome)
	})
}

// A once step whose runner died says "outcome unknown" on every later run, and
// its work is never done again.
func TestConformanceOutcomeUnknown(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{})
		th := w.thread("root", "script")
		turn := th.run(
			op{"op": "step", "key": "pay", "effect": "once", "gate": "never", "catch": true, "as": "pay"},
			op{"op": "step", "key": "hold", "effect": "pure", "gate": "hold"},
		)
		failing := w.thread("failing", "script")
		failed := failing.run(op{"op": "step", "key": "pay", "effect": "once", "gate": "never"})
		w.awaitRun(turn, "pay", 1)
		w.awaitRun(failed, "pay", 1)
		a.kill()
		b := w.start(s, "b", options{})
		w.awaitRun(turn, "hold", 1)
		b.kill()
		w.start(s, "c", options{})
		w.awaitRun(turn, "hold", 2)
		w.open("hold")
		th.end(turn, "done")
		failing.end(failed, "failed")
		if n := len(w.runs("", "pay")); n != 2 {
			t.Errorf("the work of the two once steps was done %d times", n)
		}
		w.check("unknown", outcome)
	})
}

// Runners of all languages share the work and are killed at random, by the clock
// and right between a step's work and its commit. No once step's work is ever
// done twice, no finished step's work is done again, every turn ends well, and a
// step has sent its job exactly if it is done.
// CONFORMANCE_ROUNDS says how many turns there are per run.
func TestConformanceRandomKills(t *testing.T) {
	t.Parallel()
	rounds := 20
	if v := os.Getenv("CONFORMANCE_ROUNDS"); v != "" {
		var err error
		if rounds, err = strconv.Atoi(v); err != nil || rounds < 1 {
			t.Fatalf("CONFORMANCE_ROUNDS is %q", v)
		}
	}
	d := deploy(t, settings{lease: 1500 * time.Millisecond, attempts: 1000})
	w := d.world(t)
	w.limit(time.Minute + time.Duration(rounds)*10*time.Second)
	sdks := build(t).sdks

	var stopped atomic.Bool
	var kills, starts atomic.Int64
	var keepers sync.WaitGroup
	// By turn and key: whether botcore has stored the step's result.
	var mu sync.Mutex
	for i := range max(3, 2*len(sdks)) {
		s := sdks[i%len(sdks)]
		keepers.Go(func() {
			for n := 0; !stopped.Load(); n++ {
				r, err := w.launch(s, fmt.Sprintf("%s-%d-%d", s.name, i, n), options{net: network{at: func(point string) bool {
					if !strings.HasPrefix(point, "before CommitStep") && !strings.HasPrefix(point, "after CommitStep") {
						return false
					}
					mu.Lock()
					defer mu.Unlock()
					if !stopped.Load() && rand.IntN(12) == 0 {
						kills.Add(1)
						return true
					}
					return false
				}}})
				if err != nil {
					w.complain("%v", err)
					return
				}
				starts.Add(1)
				select {
				case <-r.dead:
				case <-time.After(time.Duration(300+rand.IntN(2500)) * time.Millisecond):
					kills.Add(1)
					r.kill()
				case <-w.ctx.Done():
					return
				}
				_ = r.server.Close()
			}
		})
	}

	unknown := atomic.Int64{}
	turns := make(chan struct{}, 8)
	var work sync.WaitGroup
	for i := range rounds {
		turns <- struct{}{}
		th := w.thread(fmt.Sprintf("round-%d", i), "script")
		work.Go(func() {
			defer func() { <-turns }()
			var ops []op
			for j := range 3 {
				once, pure := fmt.Sprintf("once-%d", j), fmt.Sprintf("pure-%d", j)
				ops = append(ops,
					op{"op": "step", "key": once, "effect": "once", "value": j, "catch": true, "as": once, "jobs": []op{{"queue": once}}},
					op{"op": "step", "key": pure, "effect": "pure", "value": j, "jobs": []op{{"queue": pure}}})
			}
			kid := []op{{"op": "step", "key": "kid-once", "effect": "once", "value": 1, "catch": true, "as": "once", "jobs": []op{{"queue": "kid-once"}}}}
			ops = append(ops, op{"op": "send", "queue": "end"}, op{"op": "ask", "key": "q", "question": "Go on?"},
				op{"op": "spawn", "key": "one", "runtime": "script", "script": kid}, op{"op": "spawn", "key": "two", "runtime": "script", "script": kid},
				op{"op": "join", "as": "kids"})
			turn := th.run(ops...)
			// Not with until and end: they may stop only the test's own goroutine.
			for w.ctx.Err() == nil {
				evs := th.events()
				if len(find(evs, turn, "question")) > 0 && len(find(evs, turn, "answer")) == 0 {
					th.answer(turn, "q", "true")
				}
				if len(find(evs, turn, "turn.ended")) > 0 {
					unknown.Add(int64(len(find(evs, turn, "step.unknown"))))
					return
				}
				time.Sleep(50 * time.Millisecond)
			}
		})
	}
	work.Wait()
	stopped.Store(true)
	keepers.Wait()
	if w.ctx.Err() != nil {
		t.Fatal("the turns did not all end in time")
	}

	for _, row := range w.record().Threads {
		// Each job is on the queue that is called like the step that sent it.
		jobs := map[string]int{}
		for _, j := range row.Jobs {
			jobs[j.Queue]++
		}
		if strings.HasPrefix(row.Name, "round-") && !strings.Contains(row.Name, "/") && jobs["end"] != 1 {
			t.Errorf("%s: the turn's end sent %d jobs, want 1", row.Name, jobs["end"])
		}
		for i, turn := range row.Turns {
			if turn.Status != "done" {
				t.Errorf("turn %d of %s ended as %s: %s", i+1, row.Name, turn.Status, turn.Error)
			}
			for _, step := range turn.Steps {
				if step.State != "done" && step.State != "unknown" {
					t.Errorf("%s: step %q is %s", row.Name, step.Key, step.State)
				}
				want := 0
				if step.Kind == "step" && step.State == "done" {
					want = 1
				}
				if n := jobs[step.Key]; n != want {
					t.Errorf("%s: step %q is %s and sent %d jobs, want %d", row.Name, step.Key, step.State, n, want)
				}
			}
		}
	}
	done := map[string]int{}
	for _, r := range w.rans {
		if strings.Contains(r.Key, "once") {
			done[r.Turn+" "+r.Key]++
		}
	}
	for step, n := range done {
		if n > 1 {
			t.Errorf("the work of the once step %s was done %d times", step, n)
		}
	}
	t.Logf("%d turns, %d runners, %d kills, %d once steps done, %d of unknown outcome", rounds, starts.Load(), kills.Load(), len(done), unknown.Load())
	if kills.Load() == 0 {
		t.Error("nothing was killed")
	}
}
