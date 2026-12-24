package conformance

import (
	"testing"
	"time"
)

// Two languages work on the same threads. With one language in CONFORMANCE_SDKS
// these scenarios run too, with that one twice.

// A parent in one language joins children in another, which has a child in the
// first again.
func TestConformanceMixedTree(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	eachPair(t, func(t *testing.T, a, b sdk) {
		w := d.world(t)
		other := scripted
		other.Name = "other"
		w.start(a, "a", options{})
		w.start(b, "b", options{runtimes: []runtimeSpec{other}})
		on := func(key, runtime string, script ...op) op {
			return op{"op": "spawn", "key": key, "runtime": runtime, "script": script}
		}
		value := op{"n": raw("12345678901234567890"), "s": "é <&> \u2028", "none": nil, "list": []any{1.5, raw("1e21")}}
		th := w.thread("root", "script")
		th.end(th.run(
			on("good", "other", work("b"), on("back", "script", op{"op": "result", "value": value}), join()),
			on("bad", "other", op{"op": "fail", "fail": "no luck"}),
			join()), "done")
		w.check("mixed-tree", outcome)
	})
}

// A runner of one language dies in a turn, and one of another goes on with it:
// the step keys and the stored results have to mean the same to both.
func TestConformanceMixedReplay(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{lease: 2 * time.Second})
	eachPair(t, func(t *testing.T, a, b sdk) {
		for _, point := range []string{
			"after CommitStep root plan (turn 1, #1)", "after BeginStep root approve (turn 1, #1)", "after CommitStep root pay (turn 1, #1)",
			"after BeginStep root join (turn 1, #1)", "before CommitStep root sum (turn 1, #1)",
		} {
			t.Run(point, func(t *testing.T) {
				t.Parallel()
				w := d.world(t)
				playOrder(w, a, b, network{killAt: point})
				w.compare("order", outcome)
			})
		}
		for _, point := range []string{
			"after CommitStep root model/0 (turn 1, #1)", "after CommitStep root tool/0/1/read-1 (turn 1, #1)", "after EndTurn root (turn 1, #1)",
		} {
			t.Run(point, func(t *testing.T) {
				t.Parallel()
				w := d.world(t)
				w.shop()
				playAgent(w, a, b, agent(true), network{killAt: point})
				w.compare("agent", outcome)
			})
		}
	})
}

// An ACP session that one language began is resumed, or told from the log, by
// another.
func TestConformanceMixedACP(t *testing.T) {
	t.Parallel()
	d := deploy(t, settings{})
	for _, name := range []string{"resume", "seeded"} {
		t.Run(name, func(t *testing.T) {
			eachPair(t, func(t *testing.T, a, b sdk) {
				w := d.world(t)
				one := newMachine(t)
				first := w.start(a, "a", w.coder(one, "-resume"))
				th := w.thread("root", "coder")
				th.end(th.submit(lines("remember blue", "tool build", "say noted")), "done")
				first.terminate()
				two := one
				if name == "seeded" {
					two = newMachine(t)
				}
				w.start(b, "b", w.coder(two, "-resume"))
				th.end(th.submit("recall"), "done")
				w.check("mixed-coder-"+name, outcome)
			})
		})
	}
}
