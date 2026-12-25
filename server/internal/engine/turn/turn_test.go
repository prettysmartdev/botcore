package turn_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

func TestNewChecksOptions(t *testing.T) {
	for _, o := range []turn.Options{{}, {LeaseTTL: time.Second}, {MaxAttempts: 1}, {LeaseTTL: -1, MaxAttempts: 1}} {
		if _, err := turn.New(nil, o); err == nil {
			t.Errorf("New accepted %+v", o)
		}
	}
}

func TestCommitStoresEverythingOnce(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "k", effect(model.EffectPure))
	commit := func(value string) int64 {
		t.Helper()
		last, err := r.turns.Commit(r.ctx, l, id, "k", json.RawMessage(value), nil,
			[]model.NewEvent{{Type: "message", ID: "m1", Data: json.RawMessage(`{"a":1}`)}, {Type: "note"}},
			map[string]string{"snap": "s1"},
			[]model.OutboxJob{{Queue: "mail", Kind: "send", Data: json.RawMessage(`{"to":"x"}`)}})
		r.ok(err)
		return last
	}
	r.equal(commit(`"first"`), int64(3))
	r.equal(commit(`"second"`), int64(3)) // the repeat stores nothing

	evs := r.log(l.Thread, model.EventTurnStarted, "message", "note")
	r.equal(evs[1].ID, "m1")
	r.equal(evs[1].StepKey, "k")
	r.equal(evs[1].TurnID, id)
	r.sameJSON(evs[1].Data, `{"a":1}`)
	r.equal(r.count(`SELECT count(*) FROM outbox`), 1)
	r.equal(r.count(`SELECT count(*) FROM outbox WHERE turn_id = $1 AND queue = 'mail' AND kind = 'send'`, id), 1)
	// The ref's position is after the step's events.
	r.equal(r.count(`SELECT count(*) FROM refs WHERE key = 'snap' AND value = 's1' AND seq = 3`), 1)
	r.sameJSON(r.begin(l, id, "k", effect(model.EffectPure)).Done.Value, `"first"`)
}

// A turn that ends stores its jobs, whatever its status, and a repeat adds
// none.
func TestEndStoresJobsOnce(t *testing.T) {
	for _, status := range []model.TurnStatus{model.TurnDone, model.TurnFailed} {
		t.Run(string(status), func(t *testing.T) {
			r := newRig(t)
			l, id := r.running(full)
			jobs := []model.OutboxJob{{Queue: "mail", Kind: "send", Data: json.RawMessage(`{"to":"x"}`)}, {Queue: "log"}}
			for range 2 {
				_, err := r.turns.End(r.ctx, l, id, status, nil, "", jobs)
				r.ok(err)
			}
			r.equal(r.count(`SELECT count(*) FROM outbox WHERE turn_id = $1`, id), 2)
		})
	}
}

func TestJobsAreChecked(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "k", effect(model.EffectPure))
	for _, bad := range []model.OutboxJob{{}, {Kind: "k"}, {Queue: "q", Data: json.RawMessage(`{`)}} {
		jobs := []model.OutboxJob{{Queue: "q"}, bad}
		_, err := r.turns.Commit(r.ctx, l, id, "k", json.RawMessage(`1`), nil, nil, nil, jobs)
		r.is(err, model.ErrInvalid)
		_, err = r.turns.End(r.ctx, l, id, model.TurnDone, nil, "", jobs)
		r.is(err, model.ErrInvalid)
	}
	r.equal(r.turnState(id).Status, model.TurnRunning)
	r.equal(r.count(`SELECT count(*) FROM outbox`), 0)
}

func TestCommitIsAllOrNothing(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "k", effect(model.EffectPure))
	_, err := r.turns.Commit(r.ctx, l, id, "k", json.RawMessage(`1`), nil, []model.NewEvent{{Type: "x"}},
		map[string]string{"big": strings.Repeat("x", model.MaxRefBytes+1)}, nil)
	r.is(err, model.ErrInvalid)
	r.log(l.Thread, model.EventTurnStarted)
	r.equal(r.begin(l, id, "k", effect(model.EffectPure)), turn.Outcome{Run: 1})
}

func TestCommitRefusesBadInput(t *testing.T) {
	r := newRig(t)
	l, id := r.running(&turn.Runtime{Version: "v1"})
	r.begin(l, id, "k", effect(model.EffectPure))
	r.begin(l, id, "q", ask(`"?"`))
	refuse := func(what, key, value string, events ...model.NewEvent) {
		t.Helper()
		if _, err := r.turns.Commit(r.ctx, l, id, key, json.RawMessage(value), nil, events, nil, nil); !errors.Is(err, model.ErrInvalid) {
			t.Errorf("%s: got %v; want ErrInvalid", what, err)
		}
	}
	for _, typ := range []string{"", "turn.started", "turn.mine", "step.text", "step.x", "child.spawned", "child.x", "question", "question.x", "answer"} {
		refuse("event type "+typ, "k", `1`, model.NewEvent{Type: "fine"}, model.NewEvent{Type: typ})
	}
	refuse("event data", "k", `1`, model.NewEvent{Type: "x", Data: json.RawMessage(`{`)})
	refuse("no value", "k", ``)
	refuse("broken value", "k", `{`)
	refuse("a step that never began", "never", `1`)
	refuse("a value for a question", "q", `"my own answer"`)
	r.log(l.Thread, model.EventTurnStarted, model.EventQuestion)
	r.equal(r.begin(l, id, "k", effect(model.EffectPure)), turn.Outcome{Run: 1})

	// Names that only look like botcore's own are the runtime's.
	_, err := r.turns.Commit(r.ctx, l, id, "k", json.RawMessage(`1`), nil, []model.NewEvent{{Type: "turning"}, {Type: "questions"}}, nil, nil)
	r.ok(err)
}

// The thread moved on to its next turn under the same lease. A late write
// for the turn before it must not land after that turn's turn.ended.
func TestLateWritesToAnEndedTurn(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second := r.submit(l.Thread)
	r.begin(l, first, "open", effect(model.EffectPure))
	r.begin(l, first, "finished", effect(model.EffectPure))
	r.commit(l, first, "finished", `1`)
	next, err := r.turns.End(r.ctx, l, first, model.TurnDone, nil, "", nil)
	r.ok(err)
	r.equal(next.Turn.ID, second)

	_, err = r.turns.Commit(r.ctx, l, first, "open", json.RawMessage(`1`), nil, []model.NewEvent{{Type: "x"}}, nil, nil)
	r.is(err, model.ErrInvalid)
	_, err = r.turns.Text(r.ctx, l, first, "open", 0, "late")
	r.is(err, model.ErrInvalid)
	r.commit(l, first, "finished", `1`) // a repeat is still a no-op
	r.log(l.Thread, model.EventTurnStarted, model.EventTurnEnded, model.EventTurnStarted)
}

func TestText(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	_, err := r.turns.Text(r.ctx, l, id, "k", 0, "early") // not begun
	r.is(err, model.ErrInvalid)
	r.begin(l, id, "k", effect(model.EffectPure))
	last, err := r.turns.Text(r.ctx, l, id, "k", 0, "héllo")
	r.ok(err)
	r.equal(last, int64(2))
	last, err = r.turns.Text(r.ctx, l, id, "k", 6, " you")
	r.ok(err)
	r.equal(last, int64(3))
	// A repeat stores nothing, and one that overlaps stores what is new.
	last, err = r.turns.Text(r.ctx, l, id, "k", 0, "héllo")
	r.ok(err)
	r.equal(last, int64(3))
	last, err = r.turns.Text(r.ctx, l, id, "k", 6, " you there")
	r.ok(err)
	r.equal(last, int64(4))
	for _, offset := range []int64{-1, 17} { // a gap
		_, err = r.turns.Text(r.ctx, l, id, "k", offset, "x")
		r.is(err, model.ErrInvalid)
	}
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventStepText, model.EventStepText, model.EventStepText)
	r.sameJSON(evs[1].Data, `{"attempt":1,"offset":0,"text":"héllo"}`)
	r.sameJSON(evs[2].Data, `{"attempt":1,"offset":6,"text":" you"}`)
	r.sameJSON(evs[3].Data, `{"attempt":1,"offset":10,"text":" there"}`)
	r.equal(evs[1].StepKey, "k")

	// The runner runs the step again: its text starts over, and says so.
	again := effect(model.EffectPure)
	again.Rerun = true
	r.equal(r.begin(l, id, "k", again), turn.Outcome{Run: 2})
	_, err = r.turns.Text(r.ctx, l, id, "k", 0, "hi")
	r.ok(err)
	evs = r.log(l.Thread, model.EventTurnStarted, model.EventStepText, model.EventStepText, model.EventStepText,
		model.EventStepRetried, model.EventStepText)
	r.sameJSON(evs[4].Data, `{"attempt":2}`)
	r.sameJSON(evs[5].Data, `{"attempt":2,"offset":0,"text":"hi"}`)

	_, other := r.running(full)
	_, err = r.turns.Text(r.ctx, l, other, "k", 0, "x")
	r.is(err, model.ErrNotFound)
}

func TestEarlyText(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	_, _, err := r.turns.Early(r.ctx, l, id, "k", 0, "x") // not begun
	r.is(err, model.ErrInvalid)
	r.begin(l, id, "k", effect(model.EffectPure))
	before := len(r.events(l.Thread))
	for i := range int64(3) {
		text, th, err := r.turns.Early(r.ctx, l, id, "k", i, "x")
		r.ok(err)
		r.equal(text, model.EarlyText{Thread: l.Thread, Turn: id, Step: "k", Attempt: 1, Offset: i, Text: "x"})
		r.equal(th.Scope.Path(), "acme/")
	}
	r.equal(len(r.events(l.Thread)), before)
	stale := l
	stale.Epoch--
	_, _, err = r.turns.Early(r.ctx, stale, id, "k", 0, "x")
	r.is(err, model.ErrLeaseLost)

	// A run after a failed one has the new attempt at once.
	again := effect(model.EffectPure)
	again.Rerun = true
	r.begin(l, id, "k", again)
	text, _, err := r.turns.Early(r.ctx, l, id, "k", 0, "x")
	r.ok(err)
	r.equal(text.Attempt, 2)

	// So it has through another instance, which has seen the run before.
	other, err := turn.New(r.db.Store, turn.Options{LeaseTTL: time.Minute, MaxAttempts: maxAttempts, Tree: model.DefaultTreeLimits, WaitRetry: waitRetry, HoldLimit: holdLimit})
	r.ok(err)
	early := func(offset int64, text string, want int) {
		t.Helper()
		got, _, err := other.Early(r.ctx, l, id, "k", offset, text)
		r.ok(err)
		r.equal(got.Attempt, want)
	}
	early(0, "abc", 2)
	early(3, "d", 2)
	r.begin(l, id, "k", again)
	early(0, "ab", 3)
	// Its first pieces can go elsewhere, and then it takes a moment.
	r.begin(l, id, "k", again)
	time.Sleep(1100 * time.Millisecond)
	early(20, "x", 4)
}

func TestSaveRefs(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	last, err := r.turns.SaveRefs(r.ctx, l, map[string]string{"a": "1", "b": "2"}, false, "")
	r.ok(err)
	r.equal(last, int64(1))
	_, err = r.turns.SaveRefs(r.ctx, l, map[string]string{"a": "3"}, false, "")
	r.ok(err)
	_, err = r.turns.SaveRefs(r.ctx, l, map[string]string{"c": "ok", "big": strings.Repeat("x", model.MaxRefBytes+1)}, false, "")
	r.is(err, model.ErrInvalid)

	l = r.lose(l.Thread, "r2")
	r.equal(r.run(l, full, id).Refs, map[string]model.Ref{"a": {Value: "3", Seq: 1}, "b": {Value: "2", Seq: 1}})
}

func TestAdvanceStartsTheOldestTurn(t *testing.T) {
	r := newRig(t)
	th := r.thread()
	first := r.submit(th)
	r.submit(th)
	l := r.claim(th, "r1")
	a := r.run(l, full, first)
	r.equal(a.Attempt, 1)
	r.equal(a.Lease, l)
	r.equal(a.TTL, time.Minute)
	r.equal(a.Thread.LastSeq, int64(1))
	r.equal(a.Turn.Input, []model.Message{{Role: "user", Text: "hi"}})
	evs := r.log(th, model.EventTurnStarted)
	r.sameJSON(evs[0].Data, `{"attempt":1,"input":[{"role":"user","text":"hi"}]}`)
	r.equal(evs[0].TurnID, first)
	r.equal(r.turnState(first).Status, model.TurnRunning)
}

func TestAdvanceWithNothingToDo(t *testing.T) {
	r := newRig(t)
	th := r.thread()
	r.db.Exec(r, `UPDATE threads SET ready_at = created_at WHERE id = $1`, th)
	r.settle(r.claim(th, "r1"), full)
	r.free(th, false)
	r.log(th)
}

func TestAttemptLimit(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second := r.submit(l.Thread)
	for n := 2; n <= maxAttempts; n++ {
		l = r.lose(l.Thread, "r")
		r.equal(r.run(l, full, first).Attempt, n)
	}
	l = r.lose(l.Thread, "r")
	r.equal(r.run(l, full, second).Attempt, 1)
	s := r.turnState(first)
	if s.Status != model.TurnFailed || s.Attempts != maxAttempts || s.Error == "" {
		t.Fatalf("the turn at its limit is %+v; want failed with an error", s)
	}
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventTurnStarted, model.EventTurnStarted,
		model.EventTurnEnded, model.EventTurnStarted)
	r.equal(evs[3].TurnID, first)
	var data map[string]string
	r.ok(json.Unmarshal(evs[3].Data, &data))
	r.equal(data, map[string]string{"status": "failed", "error": s.Error})
}

func TestAttemptLimitWithoutARunner(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second := r.submit(l.Thread)
	for range maxAttempts - 1 {
		l = r.lose(l.Thread, "r")
		r.run(l, full, first)
	}
	r.settle(r.lose(l.Thread, "engine"), nil)
	r.equal(r.turnState(first).Status, model.TurnFailed)
	r.equal(r.turnState(second).Status, model.TurnQueued)
	r.free(l.Thread, true)
}

func TestLostRunnerWithoutReplay(t *testing.T) {
	r := newRig(t)
	rt := &turn.Runtime{Version: "v1", Caps: model.Capabilities{Park: true}}
	l, first := r.running(rt)
	second := r.submit(l.Thread)
	l = r.lose(l.Thread, "r2")
	r.run(l, rt, second)
	r.equal(r.turnState(first).Status, model.TurnFailed)

	// A parked turn did not lose its runner, so it goes on.
	r.begin(l, second, "q", ask(`"?"`))
	r.answer(l.Thread, second, "q", `1`)
	r.run(r.claim(l.Thread, "r3"), rt, second)
}

func TestVersionMismatch(t *testing.T) {
	r := newRig(t)
	v2 := &turn.Runtime{Version: "v2", Caps: full.Caps}
	l, id := r.running(full)
	r.settle(r.lose(l.Thread, "r2"), v2)
	r.free(l.Thread, true)
	r.equal(r.turnState(id), turnState{Status: model.TurnRunning, Attempts: 1})
	r.log(l.Thread, model.EventTurnStarted)

	r.equal(r.run(r.claim(l.Thread, "r3"), full, id).Attempt, 2)
}

func TestAdvanceWithoutARuntimeSettlesCancels(t *testing.T) {
	r := newRig(t)
	th := r.thread()
	first, second, third := r.submit(th), r.submit(th), r.submit(th)
	r.cancel(first)
	r.cancel(second)
	r.settle(r.claim(th, "engine"), nil)
	r.equal(r.turnState(first), cancelled)
	r.equal(r.turnState(second), cancelled)
	r.equal(r.turnState(third).Status, model.TurnQueued)
	r.equal(r.state(th), threadState{Ready: true}) // the third needs a runner
	evs := r.log(th, model.EventTurnEnded, model.EventTurnEnded)
	r.equal(evs[0].TurnID, first)
	r.sameJSON(evs[0].Data, `{"status":"cancelled","error":"cancelled"}`)
}

func TestAdvanceSkipsCancelledTurns(t *testing.T) {
	r := newRig(t)
	th := r.thread()
	first, second := r.submit(th), r.submit(th)
	r.cancel(first)
	r.run(r.claim(th, "r1"), full, second)
	r.equal(r.turnState(first), cancelled)
	r.log(th, model.EventTurnEnded, model.EventTurnStarted)
}

func TestCancelAParkedTurn(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "q", ask(`"?"`))
	r.cancel(id)
	r.settle(r.claim(l.Thread, "r2"), full)
	r.equal(r.turnState(id).Status, model.TurnCancelled)
	r.free(l.Thread, false)
	r.log(l.Thread, model.EventTurnStarted, model.EventQuestion, model.EventTurnParked, model.EventTurnEnded)
}

// A question may stay open for days. A turn cancelled behind it ends now.
func TestCancelBehindAParkedTurn(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second, third := r.submit(l.Thread), r.submit(l.Thread)
	r.begin(l, first, "q", ask(`"?"`))
	r.cancel(second)
	r.settle(r.claim(l.Thread, "engine"), nil)
	r.equal(r.turnState(second), cancelled)
	r.equal(r.turnState(first).Status, model.TurnParked)
	r.equal(r.turnState(third).Status, model.TurnQueued)
	r.equal(r.state(l.Thread).Owned, false)
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventQuestion, model.EventTurnParked, model.EventTurnEnded)
	r.equal(evs[3].TurnID, second)

	// The parked turn still wakes and finishes.
	r.answer(l.Thread, first, "q", `1`)
	l = r.claim(l.Thread, "r2")
	r.run(l, full, first)
	next, err := r.turns.End(r.ctx, l, first, model.TurnDone, nil, "", nil)
	r.ok(err)
	r.equal(next.Turn.ID, third)
}

func TestCancelledTurnThatLostItsRunner(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.cancel(id)
	r.settle(r.lose(l.Thread, "r2"), full)
	r.equal(r.turnState(id).Status, model.TurnCancelled)
	r.free(l.Thread, false)
}

func TestEndCancelsChildrenAndWakesParent(t *testing.T) {
	r := newRig(t)
	root, rootTurn := r.running(full)
	mid := r.spawn(root, rootTurn, "mid")
	r.begin(root, rootTurn, "j", join(mid))
	r.free(root.Thread, false)

	ml, midTurn := r.start(mid, "m")
	queued, running, ended := r.spawn(ml, midTurn, "a"), r.spawn(ml, midTurn, "b"), r.spawn(ml, midTurn, "c")
	r.finish(ended, model.TurnDone, `1`, "")
	leaf, leafTurn := r.start(running, "leaf")

	_, err := r.turns.End(r.ctx, ml, midTurn, model.TurnFailed, nil, "gave up", nil)
	r.ok(err)
	r.free(root.Thread, true) // its child ended
	r.equal(r.state(queued), threadState{Ready: true, Settle: true})
	r.equal(r.state(ended), threadState{Owned: true, Idle: true}) // its runner keeps it
	r.equal(r.turnState(leafTurn), turnState{Status: model.TurnRunning, Attempts: 1, Cancel: true})
	states, err := r.turns.Renew(r.ctx, []model.Lease{leaf}) // how the leaf's runner hears it
	r.ok(err)
	r.equal(states, []store.LeaseState{{Thread: running, CancelledTurn: leafTurn, RunningTurn: leafTurn}})

	r.settle(r.claim(queued, "engine"), nil)
	r.log(queued, model.EventTurnEnded)
	r.equal(r.count(`SELECT count(*) FROM signals WHERE thread_id = $1 AND kind = 'child_done'`, root.Thread), 1)
}

// Only the children that the ended turn spawned are cancelled.
func TestEndLeavesOtherTurnsChildren(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second := r.submit(l.Thread)
	one := r.spawn(l, first, "a")
	_, err := r.turns.End(r.ctx, l, first, model.TurnDone, nil, "", nil)
	r.ok(err)
	two := r.spawn(l, second, "a") // the same key in another turn is another child
	if one == two {
		t.Fatal("two turns share a child")
	}
	r.equal(r.state(one).Settle, true)
	r.equal(r.state(two).Settle, false)
	_, err = r.turns.End(r.ctx, l, first, model.TurnDone, nil, "", nil) // a repeat for the first turn
	r.ok(err)
	r.equal(r.state(two).Settle, false)
}

func TestEndHandsOverTheNextTurn(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	second, third := r.submit(l.Thread), r.submit(l.Thread)
	r.cancel(second)
	for range 2 { // the answer to the first call was lost
		a, err := r.turns.End(r.ctx, l, first, model.TurnDone, json.RawMessage(`{"r":1}`), "", nil)
		r.ok(err)
		if a == nil {
			t.Fatal("End handed over nothing")
		}
		r.equal(a.Turn.ID, third)
		r.equal(a.Lease, l)
		r.equal(a.Attempt, 1)
		r.equal(a.Thread.LastSeq, int64(4))
	}
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventTurnEnded, model.EventTurnEnded, model.EventTurnStarted)
	r.equal(evs[1].TurnID, first)
	r.sameJSON(evs[1].Data, `{"status":"done","result":{"r":1}}`)
	r.equal(evs[2].TurnID, second)
	r.equal(evs[3].TurnID, third)
	r.equal(r.turnState(second), cancelled)

	// The runtime's abilities carried over: the next turn can park.
	r.equal(r.begin(l, third, "q", ask(`"?"`)), turn.Outcome{Parked: true})
}

func TestEndHoldsTheThread(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	for range 2 { // the answer to the first call was lost
		r.end(l, id, model.TurnDone)
		r.held(l)
	}
	r.equal(r.turnState(id).Status, model.TurnDone)
	r.log(l.Thread, model.EventTurnStarted, model.EventTurnEnded)
}

func TestEndRefusesBadInput(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	queued := r.submit(l.Thread)
	for _, s := range []model.TurnStatus{"", model.TurnQueued, model.TurnRunning, model.TurnParked, "finished"} {
		_, err := r.turns.End(r.ctx, l, id, s, nil, "", nil)
		r.is(err, model.ErrInvalid)
	}
	_, err := r.turns.End(r.ctx, l, id, model.TurnDone, json.RawMessage(`{`), "", nil)
	r.is(err, model.ErrInvalid)
	_, err = r.turns.End(r.ctx, l, queued, model.TurnDone, nil, "", nil)
	r.is(err, model.ErrInvalid)
	r.equal(r.turnState(id).Status, model.TurnRunning)
	r.log(l.Thread, model.EventTurnStarted)
}
