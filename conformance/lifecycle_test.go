package conformance

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
	"github.com/prettysmartdev/botcore/testkit"
)

// pausing is the scripted runtime with a ref from its pause, which names the
// runner and says how many turns the instance ran.
var pausing = func() runtimeSpec { rt := scripted; rt.Pause = true; return rt }()

// whats is the kinds of a thread's notes in order, without the turns' own.
func (w *world) whats(th *thread) string {
	var out []string
	for _, n := range w.noted(th, "") {
		if n.What != "run" {
			out = append(out, n.What)
		}
	}
	return strings.Join(out, " ")
}

func (n note) refs(w *world) map[string]string {
	out := map[string]string{}
	for k, r := range n.Refs {
		out[k] = w.unscoped(r.Value)
	}
	return out
}

func wantRefs(t *testing.T, what string, got, want map[string]string) {
	t.Helper()
	if !maps.Equal(got, want) {
		t.Errorf("%s: the refs are %v, want %v", what, got, want)
	}
}

func box(name string) op {
	return op{"op": "step", "key": "box", "effect": "idempotent", "value": name, "refs": op{"box": name}}
}

// Turns of a thread share an instance. When the thread has been idle, the
// instance is paused and the thread given up, and another runner opens it again
// from the refs, those of the pause included.
func TestConformancePauseAndRestore(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{runtimes: []runtimeSpec{pausing}, idle: 3 * time.Second})
		th := w.thread("root", "script")
		th.end(th.run(box("b-1")), "done")
		th.end(th.run(work("warm")), "done")
		th.released()
		a.terminate()
		if got, want := w.whats(th), "open pause close"; got != want {
			t.Errorf("the runtime was called with %q, want %q", got, want)
		}
		w.start(s, "b", options{runtimes: []runtimeSpec{pausing}})
		th.end(th.run(work("restored")), "done")
		opened := w.awaitNote(th, "open", 2)
		wantRefs(t, "opened by "+opened.runner, opened.refs(w), map[string]string{"box": "b-1", "snap": "a after 2"})
		if first := w.noted(th, "open")[0]; opened.runner != "b" || opened.Epoch <= first.Epoch || opened.LastSeq <= first.LastSeq ||
			fmt.Sprint(opened.Scope) != "[acme eng]" {
			t.Errorf("opened with %+v after %+v", opened, first)
		}
		// The pause's ref is newer than the step's: it says where the log was.
		if box, snap := opened.Refs["box"].Seq, opened.Refs["snap"].Seq; box >= snap || snap > opened.LastSeq {
			t.Errorf("the step's ref is at %d and the pause's at %d, with the log at %d", box, snap, opened.LastSeq)
		}
		w.check("pause-restore", whole)
	})
}

// A runner that dies with an idle instance leaves the refs of its last commit.
func TestConformanceCrashWhileIdle(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{runtimes: []runtimeSpec{pausing}})
		th := w.thread("root", "script")
		th.end(th.run(box("b-1")), "done")
		th.idleOn(a)
		a.Kill()
		w.start(s, "b", options{runtimes: []runtimeSpec{pausing}})
		th.end(th.run(work("restored")), "done")
		wantRefs(t, "opened", w.awaitNote(th, "open", 2).refs(w), map[string]string{"box": "b-1"})
		w.check("crash-idle", whole)
	})
}

// A runner that is asked to stop lets its turns end, for a while, then pauses
// its instances and gives the threads up, so that others go on at once: the
// lease is far longer than the test.
func TestConformanceShutdown(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{runtimes: []runtimeSpec{pausing}})
		idle, busy := w.thread("idle", "script"), w.thread("busy", "script")
		idle.end(idle.run(work("one")), "done")
		idle.idleOn(a)
		running := busy.run(work("before"), op{"op": "drain"})
		queued := busy.run(work("next"))
		w.awaitRun(running, "before", 1)
		cut := w.thread("cut", "script")
		interrupted := cut.run(work("before"), hold("hold"))
		w.awaitRun(interrupted, "hold", 1)
		a.terminate()
		for _, th := range []*thread{idle, busy, cut} {
			if owner, _ := th.holder(); owner != "" {
				t.Errorf("%s is still held by %q", th.name, owner)
			}
			if got := w.whats(th); !strings.HasSuffix(got, "pause close") {
				t.Errorf("the calls about %s were %q, want a pause and a close at the end", th.name, got)
			}
		}
		w.open("hold")
		w.start(s, "b", options{runtimes: []runtimeSpec{pausing}})
		busy.end(running, "done")
		busy.end(queued, "done")
		cut.end(interrupted, "done")
		idle.end(idle.run(work("two")), "done")
		w.check("shutdown", outcome)
	})
}

// A runner with one slot gives an idle thread up when another one waits, so many
// threads share it.
func TestConformanceOneSlot(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{slots: 1})
		var threads []*thread
		var turns []string
		for i := range 8 {
			th := w.thread(fmt.Sprint("t", i), "script")
			th.run(work("one"))
			threads, turns = append(threads, th), append(turns, th.run(work("two")))
		}
		for i, th := range threads {
			th.end(turns[i], "done")
			if n := len(find(th.events(), "", "worked")); n != 2 {
				t.Errorf("%s has the events of %d turns, want 2", th.name, n)
			}
		}
	})
}

// An instance that can't be opened fails the turn, and not the thread.
func TestConformanceCannotOpen(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{idle: -1})
		th := w.thread("root", "script")
		w.refuse("open", "the box is gone")
		th.end(th.run(work("never")), "failed")
		w.refuse("open", "")
		th.end(th.run(work("again")), "done")
		w.check("cannot-open", whole)
	})
}

// A thread of a bot starts from the refs of the bot's version when the thread
// was made, and its own refs win.
func TestConformanceBots(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{idle: -1})
		put := func(box string) {
			must(call(w.ctx, w.api.PutBot, &botcorev1.PutBotRequest{Name: w.runtime("helper"), Runtime: w.runtime("script"),
				Refs: map[string]string{"box": box, "prompt": "p"}}))(t)
		}
		put("v1")
		th := w.create("root", &botcorev1.CreateThreadRequest{Scope: []string{"acme"}, Agent: &botcorev1.CreateThreadRequest_Bot{Bot: w.runtime("helper")}})
		put("v2")
		th.end(th.run(box("mine")), "done")
		th.released()
		th.end(th.run(), "done")
		first := w.awaitNote(th, "open", 1)
		wantRefs(t, "opened first", first.refs(w), map[string]string{"box": "v1", "prompt": "p"})
		if seq := first.Refs["box"].Seq; seq != 0 {
			t.Errorf("a ref of the bot is at %d in the log, want 0", seq)
		}
		wantRefs(t, "opened again", w.awaitNote(th, "open", 2).refs(w), map[string]string{"box": "mine", "prompt": "p"})
	})
}

// A runner that no longer has the lease can't change anything, whether it knows
// that or not, and closes its instance without a pause that would store refs.
func TestConformanceStaleRunner(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	for _, tc := range []struct {
		name string
		how  isolation
	}{{"it stops itself", cutOff}, {"botcore refuses", deceived}} {
		t.Run(tc.name, func(t *testing.T) {
			eachSDK(t, func(t *testing.T, s sdk) {
				w := d.world(t)
				a := w.start(s, "a", options{runtimes: []runtimeSpec{pausing}})
				th := w.thread("root", "script")
				turn := th.run(op{"op": "step", "key": "work", "effect": "pure", "gate": "late", "deaf": true, "value": 1,
					"refs": op{"box": "b-1"}, "events": []op{{"type": "worked"}}})
				w.awaitRun(turn, "work", 1)
				a.isolate(tc.how)
				b := w.start(s, "b", options{runtimes: []runtimeSpec{pausing}})
				if r := w.awaitRun(turn, "work", 2); r.runner != "b" {
					t.Fatalf("the turn went on on %s", r.runner)
				}
				w.open("late")
				th.end(turn, "done")
				w.until("a to close its instance", func() bool { return strings.Contains(w.whats(th), "close") })
				if n := w.awaitNote(th, "stopped", 1); n.runner != "a" || n.Code != "lease_lost" {
					t.Errorf("the turn on %s was stopped with %q, want lease_lost on a", n.runner, n.Code)
				}
				if n := a.refusals("CommitStep"); tc.how == deceived && n != 1 {
					t.Errorf("botcore refused %d commits, want 1", n)
				}
				b.terminate()
				w.check("stale-runner", whole)
			})
		})
	}
}

// A runner that stood still for longer than its lease has lost its turns, whatever
// they were doing. On waking, every call that was on its way has run out of time at
// once. That is no failure of a turn: each runs again, and ends as it would have. Only
// the outcome of a once step is unknown then, and its work isn't done twice.
func TestConformanceSuspendedRunner(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		// What the first run of each turn waits for when its runner is stopped.
		waits := []struct{ name, point string }{
			{"beginning", "before BeginStep beginning-%d second (turn 1, #1)"},
			{"committing", "before CommitStep committing-%d second (turn 1, #1)"},
			{"storing-text", "before StreamText storing-text-%d second (turn 1, #1)"},
			{"working", ""}, // in the function of the step
			{"paying", ""},  // the same in a once step
			{"losing", ""},  // and in one whose function fails after that
			{"paid", "before CommitStep paid-%d second (turn 1, #1)"},
		}
		const each = 5
		stuck := map[string]bool{}
		for _, wait := range waits {
			for i := range each {
				if wait.point != "" {
					stuck[fmt.Sprintf(wait.point, i)] = true
				}
			}
		}
		var reached atomic.Int64
		over := w.gate("over")
		defer w.open("over")
		a := w.start(s, "a", options{slots: len(waits) * each, net: network{lose: func(point string) bool {
			if !stuck[point] {
				return false
			}
			reached.Add(1)
			<-over
			return true
		}}})

		type run struct {
			th   *thread
			turn string
		}
		var runs []run
		for _, wait := range waits {
			for i := range each {
				second := op{"op": "step", "key": "second", "effect": "idempotent", "value": 2, "as": "second"}
				switch wait.name {
				case "storing-text":
					second["text"] = []string{"some text"}
				case "working":
					second["gate"] = "work"
				case "paying":
					second["gate"], second["effect"], second["catch"] = "work", "once", true
				case "losing":
					second["gate"], second["effect"], second["catch"] = "work", "once", true
					second["fail"] = "the connection broke"
				case "paid":
					second["effect"], second["catch"] = "once", true
				}
				th := w.thread(fmt.Sprintf("%s-%d", wait.name, i), "script")
				runs = append(runs, run{th, th.run(work("first"), second, work("third"))})
			}
		}
		w.until("every call to be on its way", func() bool { return int(reached.Load()) == len(stuck) })
		for _, r := range runs {
			if group, _, _ := strings.Cut(r.th.name, "-"); slices.Contains([]string{"working", "paying", "losing"}, group) {
				w.awaitRun(r.turn, "second", 1)
			}
		}

		a.Signal(syscall.SIGSTOP)
		time.Sleep(d.lease * 3 / 2)
		a.Signal(syscall.SIGCONT)
		w.open("work")

		for _, r := range runs {
			ended := read[ending](t, r.th.await(r.turn, "turn.ended", 1).GetData())
			if ended.Status != "done" {
				t.Errorf("%s ended as %s: %s", r.th.name, ended.Status, ended.Error)
				continue
			}
			var got struct {
				First, Third string
				Second       any
			}
			err := json.Unmarshal(ended.Result, &got)
			group, _, _ := strings.Cut(r.th.name, "-")
			unknown := fmt.Sprint(got.Second) == "map[error:outcome_unknown]"
			once, second := true, got.Second == 2.0 || unknown
			switch group {
			case "losing":
				second = unknown // it has no value, and its failure says nothing
			case "paying", "paid":
			default:
				once, second = false, got.Second == 2.0
			}
			if err != nil || got.First != "first" || got.Third != "third" || !second {
				t.Errorf("the result of %s is %s", r.th.name, ended.Result)
			}
			if n := len(w.runs(r.turn, "first")); n != 1 {
				t.Errorf("the step of %s that was stored before the stop was done %d times, want once", r.th.name, n)
			}
			if once {
				// Whether the first run was stopped or went on, nobody pays twice.
				if n := len(w.runs(r.turn, "second")); n != 1 {
					t.Errorf("the once step of %s was done %d times", r.th.name, n)
				}
				continue
			}
			if n := len(find(r.th.events(), r.turn, "turn.started")); n < 2 {
				t.Errorf("%s was started %d times, so the stop cost it nothing", r.th.name, n)
			}
		}
	})
}

// Text of a runner that no longer has the lease reaches nobody, also what is sent
// ahead of being stored.
func TestConformanceStaleText(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{net: network{work: "stale"}})
		c := w.client(s, "c", clientOptions{})
		th := w.thread("root", "script")
		c.follow("all", nil, op{"selector": op{"tree": th.id}, "start": "beginning"})
		say := slow("say", "late", 40)
		say["deaf"] = true
		turn := th.run(say)
		w.awaitRun(turn, "say", 1)
		a.isolate(deceived)
		w.start(s, "b", options{net: network{work: "fresh"}})
		if r := w.awaitRun(turn, "say", 2); r.runner != "b" {
			t.Fatalf("the turn went on on %s", r.runner)
		}
		// Only now does a write its first words, which always go ahead. It says all,
		// before b says anything.
		w.open("stale")
		w.open("late")
		w.until("botcore to refuse the words", func() bool { return a.refusals("early text") > 0 })
		if n := w.awaitNote(th, "stopped", 1); n.runner != "a" || n.Code != "lease_lost" {
			t.Errorf("the turn on %s was stopped with %q, want lease_lost on a", n.runner, n.Code)
		}
		for _, f := range c.said("all") {
			if f.Update != nil && (f.Update.Text != nil || f.Update.Step != nil) {
				t.Errorf("a reader got text of the runner that has lost the thread: %s", encode(f))
			}
		}
		w.open("fresh")
		th.end(turn, "done")
		n := c.awaitUpdate("all", "the end", endOfTurn)
		mine := w.seen("the subscription")
		mine.updates(c.said("all")[:n])
		mine.whole(th, turn, "say")
	})
}

// An idle instance whose thread went elsewhere can't store the refs of its pause.
func TestConformanceStalePause(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{runtimes: []runtimeSpec{pausing}})
		th := w.thread("root", "script")
		th.end(th.run(box("old")), "done")
		th.idleOn(a)
		a.isolate(deceived)
		b := w.start(s, "b", options{runtimes: []runtimeSpec{pausing}})
		th.end(th.run(box("new")), "done")
		a.Signal(syscall.SIGTERM)
		a.exit()
		if n := a.refusals("SaveRefs"); n != 1 {
			t.Errorf("botcore refused %d pauses, want 1", n)
		}
		b.terminate()
		w.check("stale-pause", whole)
	})
}

// The runtime of a deleted thread is told, with the last refs, until it has
// cleaned up. The runner that has the thread lets go of it first.
func TestConformanceDeleted(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease, env: []string{"BOTCORE_DELETION_REDELIVERY=1s"}})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{runtimes: []runtimeSpec{pausing}})
		idle, busy := w.thread("idle", "script"), w.thread("busy", "script")
		idle.end(idle.run(box("b-1")), "done")
		idle.idleOn(a)
		w.awaitRun(busy.run(hold("never")), "never", 1)
		w.refuse("deleted", "the box doesn't answer")
		for _, th := range []*thread{idle, busy} {
			must(call(w.ctx, w.api.Delete, &botcorev1.DeleteRequest{ThreadId: th.id}))(t)
		}
		w.awaitNote(idle, "deleted", 2)
		w.awaitNote(busy, "deleted", 1)
		pending := func(th *thread) bool {
			return d.query(w.ctx, "count(*) FROM deletions", "thread_id", th.id, "")[0][0] != "0"
		}
		if !pending(idle) {
			t.Error("the clean-up failed, and nothing waits for another try")
		}
		w.refuse("deleted", "")
		w.until("the clean-ups to be confirmed", func() bool { return !pending(idle) && !pending(busy) })
		if n := w.awaitNote(busy, "stopped", 1); n.Code != "lease_lost" {
			t.Errorf("the running turn was stopped with %q, want lease_lost", n.Code)
		}
		if got := w.whats(idle); !strings.HasPrefix(got, "open close deleted deleted") {
			t.Errorf("the calls were %q, want no pause, and the instance closed first", got)
		}
		for _, n := range w.noted(idle, "deleted") {
			wantRefs(t, "deleted", n.refs(w), map[string]string{"box": "b-1"})
			if fmt.Sprint(n.Scope) != "[acme eng]" {
				t.Errorf("the clean-up got the scope %v", n.Scope)
			}
		}
	})
}

// A clean-up can take longer than botcore waits for it. Then the notice comes
// again with another take, and only that one counts. The runner that is still at
// it doesn't clean up twice, and confirms the last take it got.
func TestConformanceSlowCleanUp(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease, env: []string{"BOTCORE_DELETION_REDELIVERY=1h"}})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{runtimes: []runtimeSpec{pausing}})
		th := w.thread("slow", "script")
		th.end(th.run(box("b-1")), "done")
		th.idleOn(a)
		w.hold("deleted", "cleaned")
		must(call(w.ctx, w.api.Delete, &botcorev1.DeleteRequest{ThreadId: th.id}))(t)
		w.awaitNote(th, "deleted", 1)
		// An hour goes by in the database, so the second notice comes. There is no third
		// one before the next hour is over.
		if _, err := testkit.Writer(t, d.database).ExecContext(w.ctx, `UPDATE deletions SET sent_until = NULL WHERE thread_id = $1`, th.id); err != nil {
			t.Fatal(err)
		}
		w.until("the second notice", func() bool { noticed, _ := a.deletions(th); return len(noticed) >= 2 })
		// The runner reads its stream in order, so it has read the notice when it runs a
		// turn that it was offered after that.
		other := w.thread("other", "script")
		other.end(other.run(work("one")), "done")
		w.open("cleaned")
		w.until("the clean-up to be confirmed", func() bool {
			return d.query(w.ctx, "count(*) FROM deletions", "thread_id", th.id, "")[0][0] == "0"
		})
		noticed, confirmed := a.deletions(th)
		if len(noticed) != 2 || noticed[0] == noticed[1] || !slices.Equal(confirmed, noticed[1:]) {
			t.Errorf("the runner was sent the takes %q and confirmed %q, want two that differ and the last confirmed", noticed, confirmed)
		}
		if n := len(w.noted(th, "deleted")); n != 1 {
			t.Errorf("the runtime cleaned up %d times, want once", n)
		}
	})
}
