package storetest

import (
	"encoding/json"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// A turn has the trace context of the input that it comes from, whichever way that
// took. What it says is nothing to the store.
func testTrace(t *suite) {
	// At once, through the inbox, and none.
	thread := t.thread("acme")
	for _, trace := range []string{"00-a", "00-b x=1", ""} {
		sent := t.send(thread, store.Submission{Trace: trace}).Turn
		t.equal([]string{sent.Trace, t.find(sent.ID).Turn.Trace}, []string{trace, trace})
		joined := t.submitIn(thread, store.Submission{Trace: trace}, nil).Turn
		t.equal([]any{joined.Trace, joined.Status, t.find(joined.ID).Turn.Trace}, []any{trace, model.TurnPending, trace})
		t.equal(t.move(thread)[0].Turn.Trace, trace)
		t.equal(t.find(joined.ID).Turn.Trace, trace)
	}
	// A repeat changes nothing.
	t.send(thread, store.Submission{Key: "k", Trace: "00-first"})
	t.equal(t.send(thread, store.Submission{Key: "k", Trace: "00-second"}).Turn.Trace, "00-first")

	// Whoever works on it has it.
	l := t.claim(thread, "w1", long)
	head := t.head(l)
	t.equal(head.Trace, "00-a")
	t.start(l, head.ID)
	t.equal(t.turn(l, head.ID).Trace, "00-a")

	// So has whoever sends it something: a cancel says it for each turn that a runner
	// has, and an answer for the turn that asked.
	want := []store.RunningTurn{{Thread: l.Thread, Turn: head.ID, Owner: "w1", Trace: "00-a"}}
	running, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: head.ID})
	t.ok(err)
	t.equal(running, want)
	running, err = t.s.CancelledOf(t.ctx, []string{"w1"})
	t.ok(err)
	t.equal(running, want)
	asks := t.thread("acme")
	asked := t.send(asks, store.Submission{Trace: "00-asks x=1"}).Turn.ID
	la := t.claim(asks, "w1", long)
	t.start(la, asked)
	t.fenced(la, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: asked, Key: "q", Kind: model.KindAsk, State: model.StepBegun}))
	})
	for _, tc := range []struct {
		refused model.AnswerRefusal
		trace   string
	}{{"", "00-asks x=1"}, {model.AnswerAnswered, ""}} {
		refused, trace, err := t.s.Answer(t.ctx, asks, asked, "q", json.RawMessage(`1`))
		t.ok(err)
		t.equal([]any{refused, trace}, []any{tc.refused, tc.trace})
	}

	// Steer leaves the running turn's alone, and becomes a turn with its own.
	steered, turn := t.running("acme", "w1")
	t.equal(t.send(steered.Thread, store.Submission{Mode: model.SubmitSteer, Trace: "00-steer"}).Turn.Trace, "")
	t.fenced(steered, func(f store.Fenced) {
		t.ok(f.EndTurn(t.ctx, turn, model.TurnDone, nil, ""))
		t.ok(f.RequeueSteer(t.ctx, turn))
	})
	t.equal(t.head(steered).Trace, "00-steer")

	// A child has what its spawn says, and its news go on in the child's trace, also
	// if it was deleted.
	parent, turn, _ := t.bareParent()
	for _, how := range []string{"ends", "is deleted"} {
		var child model.Thread
		t.fenced(parent, func(f store.Fenced) {
			var err error
			child, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: how, Runtime: "r1", Trace: "00-" + how})
			t.ok(err)
		})
		if how == "ends" {
			of := t.claim(child.ID, "w2", long)
			t.equal(t.head(of).Trace, "00-ends")
			first := t.head(of).ID
			t.start(of, first)
			t.fencedTree(of, func(f store.Fenced) {
				t.ok(f.EndTurn(t.ctx, first, model.TurnDone, nil, ""))
				t.ok(f.NotifyParent(t.ctx, first))
			})
		} else {
			t.ok(t.s.Delete(t.ctx, child.ID, false))
		}
	}
	t.end(parent, turn, model.TurnDone)
	for _, want := range []string{"00-ends", "00-is deleted"} {
		news := t.head(parent)
		t.equal(news.Trace, want)
		t.end(parent, news.ID, model.TurnDone)
	}
}
