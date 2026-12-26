package conformance

import (
	"testing"

	botcorev1 "github.com/prettysmartdev/botcore/proto/gen/botcore/v1"
)

// ask, spawn, join and work are the ops that most scripts have.
func ask(key string) op { return op{"op": "ask", "key": key, "question": "Go on?", "as": key} }

func spawn(key string, script ...op) op {
	return op{"op": "spawn", "key": key, "runtime": "script", "script": script}
}

func join(keys ...string) op {
	o := op{"op": "join", "as": "kids", "catch": true}
	if len(keys) > 0 {
		o["keys"] = keys
	}
	return o
}

func work(key string) op {
	return op{"op": "step", "key": key, "effect": "pure", "value": key, "as": key, "events": []op{{"type": "worked", "data": key}}}
}

// hold is a step that waits for a gate.
func hold(gate string) op { return op{"op": "step", "key": gate, "effect": "pure", "gate": gate} }

// A question parks the turn, however long nobody answers. The first answer
// stands, and any runner goes on with the turn.
func TestConformanceAskParks(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{slots: 1})
		th, dropped := w.thread("root", "script"), w.thread("cancelled", "script")
		turn := th.run(work("before"), ask("q"), ask("r"))
		th.await(turn, "turn.parked", 1)
		// The parked turn has no slot: the other thread runs on the only one.
		other := dropped.run(ask("q"))
		dropped.await(other, "turn.parked", 1)
		th.released()
		a.terminate()

		if !th.answer(turn, "q", `{"yes":true}`) {
			t.Error("the first answer was not accepted")
		}
		if got := th.tryAnswer(turn, "q", `{"yes":false}`); got.GetAccepted() || got.GetRefusal() != botcorev1.AnswerRefusal_ANSWER_REFUSAL_ANSWERED {
			t.Errorf("a second answer: %v", got)
		}
		b := w.start(s, "b", options{slots: 1})
		th.await(turn, "turn.parked", 2)
		th.answer(turn, "r", `null`)
		th.end(turn, "done")
		w.cancel(other)
		dropped.end(other, "cancelled")
		if n := len(w.runs(turn, "before")); n != 1 {
			t.Errorf("the finished step was done %d times", n)
		}
		b.terminate()
		w.check("ask-parks", whole)
	})
}

// A runtime that can't park waits for the answer with its turn running, until it
// comes, the turn is cancelled, or nobody has answered for too long.
func TestConformanceAskHeld(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{env: []string{"BOTCORE_ASK_HOLD_LIMIT=3s"}})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		held := scripted
		held.Capabilities.Park = false
		w.start(s, "a", options{runtimes: []runtimeSpec{held}})
		answered, cancelled, old := w.thread("answered", "script"), w.thread("cancelled", "script"), w.thread("old", "script")
		a, c, o := answered.run(ask("q"), work("after")), cancelled.run(ask("q")), old.run(ask("q"), work("never"))
		answered.await(a, "question", 1)
		cancelled.await(c, "question", 1)
		if !answered.answer(a, "q", `"yes"`) {
			t.Error("the answer was not accepted")
		}
		w.cancel(c)
		answered.end(a, "done")
		cancelled.end(c, "cancelled")
		if n := w.awaitNote(cancelled, "stopped", 1); n.Code != "cancelled" {
			t.Errorf("the turn was stopped with %q", n.Code)
		}
		old.end(o, "failed")
		// Readers see that the question is closed, and so does a late answer.
		old.await(o, "question.expired", 1)
		if got := old.tryAnswer(o, "q", `"late"`); got.GetAccepted() || got.GetRefusal() != botcorev1.AnswerRefusal_ANSWER_REFUSAL_EXPIRED {
			t.Errorf("an answer after the limit: %v", got)
		}
		if got := cancelled.tryAnswer(c, "q", `"late"`); got.GetAccepted() || got.GetRefusal() != botcorev1.AnswerRefusal_ANSWER_REFUSAL_TURN_ENDED {
			t.Errorf("an answer to a cancelled turn: %v", got)
		}
		old.end(old.run(work("next")), "done")
		w.check("ask-held", whole)
	})
}

// Children run on their own threads, and a join gives the parent how each one
// ended, in the order it asked for.
func TestConformanceChildren(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{})
		must(call(w.ctx, w.api.PutBot, &botcorev1.PutBotRequest{Name: w.runtime("helper"), Runtime: w.runtime("script"), Refs: map[string]string{"box": "of the bot", "prompt": "p"}}))(t)
		th := w.thread("root", "script")
		turn := th.run(
			spawn("good", work("a"), spawn("grandchild", work("b")), join()),
			spawn("bad", op{"op": "fail", "fail": "no luck"}),
			spawn("empty"),
			op{"op": "spawn", "key": "bot", "bot": w.runtime("helper"), "script": []op{work("c")}, "refs": op{"box": "of the parent"}},
			spawn("stopped", hold("never")),
			op{"op": "join", "keys": []string{"bad", "good"}, "as": "two"},
			join(),
		)
		th.await(turn, "child.joined", 1)
		run := w.awaitRun("", "never", 1)
		w.cancel(run.Turn)
		th.end(turn, "done")
		w.check("children", outcome)
	})
}

// Children don't outlive a parent that parks and ends without them, and a tree
// is cancelled as a whole.
func TestConformanceChildrenCancelled(t *testing.T) {
	t.Parallel()
	// The runner of a child learns of the cancel with a heartbeat, of which there
	// are three per lease.
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		w.start(s, "a", options{slots: 8})
		early, tree := w.thread("early", "script"), w.thread("tree", "script")
		done := early.run(spawn("kid", hold("never")), op{"op": "gate", "gate": "end"}, op{"op": "result", "value": "without it"})
		w.awaitRun("", "never", 1)
		w.open("end")
		early.end(done, "done")
		all := tree.run(spawn("kid", spawn("grandchild", hold("never")), join()), join())
		w.awaitRun("", "never", 2)
		tree.await(all, "turn.parked", 1)
		must(call(w.ctx, w.api.Cancel, &botcorev1.CancelRequest{Target: &botcorev1.CancelRequest_TreeId{TreeId: tree.id}}))(t)
		tree.end(all, "cancelled")
		w.check("children-cancelled", outcome)
	})
}

// A parent that can't park can't join. Each child's result is a turn of its own.
func TestConformanceChildResultsAsTurns(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		held := scripted
		held.Name, held.Capabilities.Park = "held", false
		w.start(s, "a", options{runtimes: []runtimeSpec{held, scripted}})
		th := w.thread("root", "held")
		turn := th.run(
			spawn("one", hold("one"), op{"op": "result", "value": op{"n": 1.5, "s": "é <&>"}}),
			spawn("two", hold("two"), op{"op": "fail", "fail": "no luck"}),
			join())
		th.end(turn, "done")
		w.open("one")
		th.await("", "turn.ended", 2)
		w.open("two")
		th.await("", "turn.ended", 3)
		w.check("child-results-as-turns", whole)
	})
}

// A running turn is stopped by a cancel, and the thread stays where it is.
func TestConformanceCancelRunning(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		a := w.start(s, "a", options{})
		th := w.thread("root", "script")
		first := th.run(work("before"), hold("never"), work("after"))
		second := th.run(work("next"))
		w.awaitRun(first, "never", 1)
		w.cancel(first)
		th.end(first, "cancelled")
		if n := w.awaitNote(th, "stopped", 1); n.Code != "cancelled" {
			t.Errorf("the turn was stopped with %q", n.Code)
		}
		th.end(second, "done")
		th.idleOn(a)
		if n := len(w.noted(th, "open")); n != 1 {
			t.Errorf("%d instances were opened, want one: the thread went cold", n)
		}
		w.check("cancel-running", whole)
	})
}

// Input for the running turn is there for the turn's next steer step, once. A
// replay sees the same input at the same step. What no step took is a turn.
func TestConformanceSteer(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		deafTo := scripted
		deafTo.Name, deafTo.Capabilities.Steer = "nosteer", false
		both := options{runtimes: []runtimeSpec{scripted, deafTo}}
		a := w.start(s, "a", both)
		th := w.thread("root", "script")
		steer := func(key string) op { return op{"op": "steer", "key": key, "as": key} }
		turn := th.run(steer("s0"), hold("one"), steer("s1"), hold("two"), steer("s2"), steer("s3"), hold("three"))
		w.awaitRun(turn, "one", 1)
		for _, text := range []string{"left", "right"} {
			if res := th.steer(text); !res.GetSteered() || res.GetTurnId() != turn {
				t.Errorf("the input was not steered into the running turn: %v", res)
			}
		}
		w.open("one")
		w.awaitRun(turn, "two", 1)
		th.steer("up")
		a.Kill()
		w.start(s, "b", both)
		w.awaitRun(turn, "two", 2)
		w.open("two")
		w.awaitRun(turn, "three", 1)
		th.steer(string(encode([]op{work("leftover")})))
		w.open("three")
		th.end(turn, "done")
		th.await("", "turn.ended", 2)

		// A runtime that can't be steered gets the input as the next turn.
		plain := w.thread("nosteer", "nosteer")
		running := plain.run(hold("four"))
		w.awaitRun(running, "four", 1)
		if res := plain.steer("[]"); res.GetSteered() || !res.GetCreated() {
			t.Errorf("the input was not queued: %v", res)
		}
		w.open("four")
		plain.end(running, "done")
		plain.await("", "turn.ended", 2)
		w.check("steer", outcome)
	})
}

// A turn that has lost its runner fails if its runtime can't replay. The queued
// turn runs.
func TestConformanceNoReplay(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		rt := scripted
		rt.Capabilities = capabilities{Steer: true} // a turn that parks has to replay
		a := w.start(s, "a", options{runtimes: []runtimeSpec{rt}})
		th := w.thread("root", "script")
		first := th.run(work("before"), hold("never"))
		second := th.run(work("next"))
		w.awaitRun(first, "never", 1)
		a.Kill()
		w.start(s, "b", options{runtimes: []runtimeSpec{rt}})
		th.end(first, "failed")
		th.end(second, "done")
		if n := len(w.runs(first, "never")); n != 1 {
			t.Errorf("the turn was run %d times", n)
		}
		w.check("no-replay", whole)
	})
}

// A turn that was interrupted goes on only on the version of the runtime that
// started it. Others run on any version.
func TestConformanceVersions(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: shortLease})
	eachSDK(t, func(t *testing.T, s sdk) {
		w := d.world(t)
		on := func(version string) options {
			rt := scripted
			rt.Version = version
			return options{runtimes: []runtimeSpec{rt}}
		}
		a := w.start(s, "a", on("v1"))
		crashed, parked := w.thread("crashed", "script"), w.thread("parked", "script")
		c := crashed.run(work("before"), hold("hold"))
		p := parked.run(ask("q"), work("after"))
		w.awaitRun(c, "hold", 1)
		parked.await(p, "turn.parked", 1)
		a.Kill()

		w.start(s, "b", on("v2"))
		parked.answer(p, "q", "1")
		// No runner here can take the crashed turn, so it stays with the one that
		// had it, past the end of its lease.
		d.lapse()
		// These turns show that botcore has looked for work since then.
		other := w.thread("other", "script")
		for range 3 {
			other.end(other.run(work("on v2")), "done")
		}
		if owner, _ := crashed.holder(); owner == "" {
			t.Error("the crashed thread was taken from its runner, and nobody here can run it")
		}
		for _, th := range []*thread{crashed, parked} {
			if n := len(w.noted(th, "run")); n != 1 {
				t.Errorf("%s ran %d times before its version was back", th.name, n)
			}
		}
		w.open("hold")
		w.start(s, "c", on("v1"))
		crashed.end(c, "done")
		parked.end(p, "done")
		w.check("versions", whole)
	})
}
