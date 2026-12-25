package turn_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

var steerStep = turn.Spec{Steer: &turn.Steer{}}

func (r *rig) steer(thread, text, key string) store.Submitted {
	r.Helper()
	sent, err := r.st.Submit(r.ctx, thread, store.Submission{Steer: true, Key: key,
		Input: []model.Message{{Role: "user", Text: text}}})
	r.ok(err)
	return sent
}

func (r *rig) release(l model.Lease, refs map[string]string) {
	r.Helper()
	_, err := r.turns.SaveRefs(r.ctx, l, refs, true, "")
	r.ok(err)
}

func TestNext(t *testing.T) {
	r := newRig(t)
	l, last := r.idle(full)
	if a := r.next(l, last, full); a != nil {
		t.Fatalf("got %+v; want nothing to run", a)
	}
	r.held(l)

	first, second := r.submit(l.Thread), r.submit(l.Thread)
	r.equal(r.state(l.Thread), threadState{Owned: true, Idle: true, Ready: true})
	for range 2 { // the answer to the first call was lost
		a := r.next(l, last, bare)
		if a == nil {
			t.Fatal("got nothing; want the first turn")
		}
		r.equal([]any{a.Turn.ID, a.Attempt, a.Lease, a.Thread.LastSeq}, []any{first, 1, l, int64(3)})
		r.equal(a.Turn.Input, []model.Message{{Role: "user", Text: "hi"}})
	}
	r.equal(r.state(l.Thread), threadState{Owned: true, Ready: true})
	r.equal(r.turnState(second).Status, model.TurnQueued)
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventTurnEnded, model.EventTurnStarted)
	r.sameJSON(evs[2].Data, `{"attempt":1,"input":[{"role":"user","text":"hi"}]}`)
	// It runs with the capabilities the call named.
	r.equal(r.begin(l, first, "q", ask(`"?"`)), turn.Outcome{Wait: waitRetry})
}

// Next starts only queued turns. One that already ran resumes through a
// claim, on the version that started it.
func TestNextLeavesStartedTurnsAlone(t *testing.T) {
	r := newRig(t)
	v2 := &turn.Runtime{Version: "v2", Caps: full.Caps}
	none := func(l model.Lease, last string, rt *turn.Runtime) {
		t.Helper()
		if a := r.next(l, last, rt); a != nil {
			t.Fatalf("got %+v; want nothing", a)
		}
	}
	l, id := r.running(full)
	none(l, "", v2)            // running on another version
	none(l, id, full)          // the runner knows it already
	l = r.lose(l.Thread, "r2") // claimed, and not started under this lease
	none(l, "", full)
	none(l, id, full)
	r.release(l, nil)
	r.settle(r.claim(l.Thread, "r3"), v2)
	l = r.claim(l.Thread, "r4")
	r.equal(r.run(l, full, id).Attempt, 2)

	r.begin(l, id, "q", ask(`"?"`)) // parked
	r.answer(l.Thread, id, "q", `1`)
	l = r.claim(l.Thread, "r5")
	none(l, "", full)
	none(l, id, full)
	r.equal(r.turnState(id).Status, model.TurnParked)
}

// A repeated EndTurn that arrives late must not start a turn, because its
// runner no longer listens to the answer.
func TestLateEndStartsNothing(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	r.end(l, first, model.TurnDone)
	second := r.submit(l.Thread)
	r.end(l, first, model.TurnDone)
	r.equal(r.turnState(second).Status, model.TurnQueued)
	r.equal(r.state(l.Thread), threadState{Owned: true, Idle: true, Ready: true}) // the owner is still told
	r.equal(r.next(l, first, full).Turn.ID, second)
}

// A NextTurn that arrives after the runner has moved on starts nothing, and
// neither does one that doesn't know the thread's last turn.
func TestLateNextStartsNothing(t *testing.T) {
	r := newRig(t)
	l, first := r.idle(full)
	second := r.submit(l.Thread)
	r.equal(r.next(l, first, full).Turn.ID, second)
	r.end(l, second, model.TurnDone)

	third, dropped := r.submit(l.Thread), r.submit(l.Thread)
	r.cancel(dropped)
	for _, last := range []string{first, "", third, "nonsense"} {
		if a := r.next(l, last, full); a != nil {
			t.Fatalf("last turn %q: got %+v; want nothing", last, a)
		}
		r.equal(r.turnState(third), turnState{Status: model.TurnQueued})
		r.equal(r.turnState(dropped), cancelled)
		states, err := r.turns.Renew(r.ctx, []model.Lease{l}) // the owner is still told
		r.ok(err)
		r.equal(states, []store.LeaseState{{Thread: l.Thread, Waiting: true}})
	}
	// The turn that ended without a start is not the newest one.
	r.equal(r.next(l, second, full).Turn.ID, third)
	// Now that it runs, whoever doesn't know it has missed an answer.
	r.equal(r.next(l, first, full).Turn.ID, third)
	r.equal(r.turnState(third).Attempts, 1)
}

// A turn can be started by a NextTurn whose answer never arrived. The
// heartbeat names it, and the next NextTurn returns it.
func TestHeartbeatNamesALostTurn(t *testing.T) {
	recover := func(r *rig, l model.Lease, last, lost string) {
		r.Helper()
		states, err := r.turns.Renew(r.ctx, []model.Lease{l})
		r.ok(err)
		r.equal(states, []store.LeaseState{{Thread: l.Thread, RunningTurn: lost}})
		a := r.next(l, last, bare)
		if a == nil || a.Turn.ID != lost || a.Attempt != 1 {
			r.Fatalf("got %+v; want the first attempt of turn %s", a, lost)
		}
		r.end(l, lost, model.TurnDone)
		r.held(l)
	}
	t.Run("the answer was lost", func(t *testing.T) {
		r := newRig(t)
		l, a := r.idle(bare)
		b := r.submit(l.Thread)
		r.next(l, a, bare)
		recover(r, l, a, b)
	})
	t.Run("a late duplicate", func(t *testing.T) {
		r := newRig(t)
		l, a := r.idle(bare)
		b := r.submit(l.Thread)
		r.cancel(b)
		if got := r.next(l, a, bare); got != nil {
			t.Fatalf("got %+v; want nothing, for the turn was cancelled", got)
		}
		c := r.submit(l.Thread)
		r.next(l, a, bare) // the duplicate, whose answer nobody reads
		recover(r, l, a, c)
	})
}

func TestNextEndsCancelledTurns(t *testing.T) {
	r := newRig(t)
	l, last := r.idle(full)
	id := r.submit(l.Thread)
	r.cancel(id)
	states, err := r.turns.Renew(r.ctx, []model.Lease{l})
	r.ok(err)
	r.equal(states, []store.LeaseState{{Thread: l.Thread, Waiting: true}})
	if a := r.next(l, last, full); a != nil {
		t.Fatalf("got %+v; want nothing to run", a)
	}
	r.equal(r.turnState(id), cancelled)
	r.held(l)
}

// The same with an owner that died while it held the thread.
func TestCancelWhenTheIdleOwnerDied(t *testing.T) {
	r := newRig(t)
	l, _ := r.idle(full)
	id := r.submit(l.Thread)
	r.cancel(id)
	r.settle(r.lose(l.Thread, "engine"), nil)
	r.equal(r.turnState(id), cancelled)
	r.free(l.Thread, false)
}

func TestReleaseAnIdleThread(t *testing.T) {
	r := newRig(t)
	l, _ := r.idle(full)
	last, err := r.turns.SaveRefs(r.ctx, l, map[string]string{"snap": "s1"}, true, "")
	r.ok(err)
	r.equal(last, int64(2))
	r.free(l.Thread, false)
	_, err = r.turns.SaveRefs(r.ctx, l, map[string]string{"snap": "late"}, true, "")
	r.is(err, model.ErrLeaseLost)

	// With a turn waiting, anybody can have it, with the refs.
	id := r.submit(l.Thread)
	l = r.claim(l.Thread, "r2")
	a := r.run(l, full, id)
	r.equal(a.Refs, map[string]model.Ref{"snap": {Value: "s1", Seq: 2}})
	r.equal(a.Lease.Epoch, l.Epoch)
	r.end(l, id, model.TurnDone)
	r.submit(l.Thread)
	r.release(l, nil)
	r.free(l.Thread, true)

	// A bad ref keeps the thread.
	l = r.claim(l.Thread, "r3")
	_, err = r.turns.SaveRefs(r.ctx, l, map[string]string{"big": strings.Repeat("x", model.MaxRefBytes+1)}, true, "")
	r.is(err, model.ErrInvalid)
	r.equal(r.state(l.Thread).Owned, true)
}

// A runner that stops in the middle of a turn gives the thread up. The turn
// is one that lost its runner.
func TestReleaseARunningTurn(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.release(l, map[string]string{"snap": "s1"})
	r.free(l.Thread, true)
	r.equal(r.run(r.claim(l.Thread, "r2"), full, id).Attempt, 2)

	l, id = r.running(bare)
	r.release(l, nil)
	next := r.submit(l.Thread)
	r.run(r.claim(l.Thread, "r2"), bare, next)
	r.equal(r.turnState(id).Status, model.TurnFailed)
	r.equal(r.turnState(id).Attempts, 1) // it was not started again
}

// A runner that was given a turn while it was stopping hands it back. The
// turn never ran, so it runs elsewhere, whatever its runtime can do.
func TestReleaseAnUnstartedTurn(t *testing.T) {
	r := newRig(t)
	handBack := func(l model.Lease, id string) {
		t.Helper()
		_, err := r.turns.SaveRefs(r.ctx, l, map[string]string{"snap": "s1"}, true, id)
		r.ok(err)
		r.free(l.Thread, true)
	}
	l, id := r.running(bare)
	later := r.submit(l.Thread)
	handBack(l, id)
	r.equal(r.turnState(id), turnState{Status: model.TurnQueued})
	other := &turn.Runtime{Version: "v2"} // no code of v1 has seen it
	now := r.claim(l.Thread, "r2")
	a := r.run(now, other, id)
	r.equal([]any{a.Attempt, a.Refs["snap"].Value}, []any{1, "s1"})
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventTurnRequeued, model.EventTurnStarted)
	r.equal(evs[1].TurnID, id)
	r.sameJSON(evs[1].Data, `{"attempt":1}`)
	next, err := r.turns.End(r.ctx, now, id, model.TurnDone, nil, "", nil)
	r.ok(err)
	r.equal(next.Turn.ID, later)

	// With a step, it did run.
	l, id = r.running(bare)
	r.begin(l, id, "k", effect(model.EffectPure))
	handBack(l, id)
	r.equal(r.turnState(id).Status, model.TurnRunning)
	r.log(l.Thread, model.EventTurnStarted)
	if a := r.advance(r.claim(l.Thread, "r2"), bare); a != nil {
		t.Fatalf("got %+v; want nothing to run", a)
	}
	r.equal(r.turnState(id).Status, model.TurnFailed)

	// So did a turn the runner didn't name, or named wrong.
	l, id = r.running(full)
	handBack(l, "nonsense")
	r.equal(r.run(r.claim(l.Thread, "r2"), full, id).Attempt, 2)

	// A cancel that came first still counts.
	l, id = r.running(bare)
	r.cancel(id)
	handBack(l, id)
	r.settle(r.claim(l.Thread, "engine"), nil)
	r.equal(r.turnState(id), cancelled)
}

// A crash skips Pause, so the refs that were there stand.
func TestCrashLeavesTheLastCommittedRefs(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.begin(l, id, "k", effect(model.EffectPure))
	_, err := r.turns.Commit(r.ctx, l, id, "k", json.RawMessage(`1`), nil, []model.NewEvent{{Type: "x"}},
		map[string]string{"snap": "committed"}, nil)
	r.ok(err)
	r.end(l, id, model.TurnDone)
	r.expire(l.Thread) // while idle

	id = r.submit(l.Thread)
	now := r.claim(l.Thread, "r2")
	r.equal(r.run(now, full, id).Refs, map[string]model.Ref{"snap": {Value: "committed", Seq: 2}})
	r.begin(now, id, "k", effect(model.EffectPure))
	_, err = r.turns.SaveRefs(r.ctx, l, map[string]string{"snap": "late"}, true, "")
	r.is(err, model.ErrLeaseLost)
	_, err = r.turns.Commit(r.ctx, l, id, "k", json.RawMessage(`1`), nil, nil, map[string]string{"snap": "late"}, nil)
	r.is(err, model.ErrLeaseLost)
	r.equal(r.count(`SELECT count(*) FROM refs WHERE value = 'committed'`), 1)
}

func TestBotRefs(t *testing.T) {
	r := newRig(t)
	put := func(refs map[string]string) {
		_, _, err := r.st.PutBot(r.ctx, "helper", runtimeName, refs)
		r.ok(err)
	}
	put(map[string]string{"model": "old", "skills": "s1"})
	th, err := r.st.CreateThread(r.ctx, store.NewThread{Scope: model.Scope{"acme"}, Bot: "helper"})
	r.ok(err)
	put(map[string]string{"model": "new", "skills": "s2"})
	id := r.submit(th.ID)
	l := r.claim(th.ID, "r1")
	r.equal(r.run(l, full, id).Refs, map[string]model.Ref{"model": {Value: "old"}, "skills": {Value: "s1"}})
	r.release(l, map[string]string{"model": "mine"})
	want := map[string]model.Ref{"model": {Value: "mine", Seq: 1}, "skills": {Value: "s1"}}
	l = r.claim(th.ID, "r2")
	r.equal(r.run(l, full, id).Refs, want)

	// A child of a bot has its newest version.
	child := r.spawned(r.begin(l, id, "s", turn.Spec{Spawn: &turn.Spawn{Bot: "helper", Refs: map[string]string{"doc": "d"}}}))
	r.equal(r.advance(r.claim(child, "c"), full).Refs,
		map[string]model.Ref{"model": {Value: "new"}, "skills": {Value: "s2"}, "doc": {Value: "d"}})
	_, err = r.turns.Begin(r.ctx, l, id, "s2", turn.Spec{Spawn: &turn.Spawn{Bot: "nobody"}})
	r.is(err, model.ErrNotFound)
}

// A cancelled turn that waits behind a running one ends without it.
func TestCancelBehindARunningTurn(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	behind := r.submit(l.Thread)
	r.cancel(behind)
	r.ok(r.turns.Settle(r.ctx, l))
	r.equal(r.turnState(behind), cancelled)
	r.equal(r.state(l.Thread), threadState{Owned: true, Ready: true})
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventTurnEnded)
	r.equal(evs[1].TurnID, behind)
	r.begin(l, id, "k", effect(model.EffectPure)) // the runner goes on
	r.commit(l, id, "k", `1`)

	// The turn that runs is its runner's to end.
	r.cancel(id)
	r.ok(r.turns.Settle(r.ctx, l))
	r.equal(r.turnState(id).Status, model.TurnRunning)
	r.equal(r.state(l.Thread).Settle, true)
	r.is(r.turns.Settle(r.ctx, model.Lease{Thread: l.Thread, Owner: l.Owner, Epoch: l.Epoch - 1}), model.ErrLeaseLost)
}

func TestAskFailsAtTheHoldLimit(t *testing.T) {
	r := newRig(t)
	l, id := r.running(&turn.Runtime{Version: "v1", Caps: model.Capabilities{Replay: true}})
	later := func(key string) {
		r.db.Exec(r, `UPDATE steps SET created_at = $2 WHERE key = $1`, key, r.db.Time(time.Now().Add(-holdLimit-time.Minute)))
	}
	r.equal(r.begin(l, id, "q", ask(`"?"`)), turn.Outcome{Wait: waitRetry})
	r.equal(r.begin(l, id, "answered", ask(`"?"`)), turn.Outcome{Wait: waitRetry})
	later("q")
	later("answered")
	r.answer(l.Thread, id, "answered", `1`)
	if out := r.begin(l, id, "answered", ask(`"?"`)); out.Done == nil || out.Done.State != model.StepDone {
		t.Fatalf("got %+v; an answer that is there wins over the limit", out)
	}

	check := func() {
		t.Helper()
		out := r.begin(l, id, "q", ask(`"?"`))
		if out.Done == nil || out.Done.State != model.StepFailed || !strings.Contains(out.Done.Error, "nobody answered within the limit") {
			t.Fatalf("got %+v; want a failed step", out)
		}
	}
	check()
	refused, err := r.st.Answer(r.ctx, l.Thread, id, "q", json.RawMessage(`1`)) // nobody would read it
	r.ok(err)
	r.equal(refused, model.AnswerExpired)
	check()
	r.equal(r.turnState(id).Status, model.TurnRunning) // the runtime decides what to do now
	l = r.lose(l.Thread, "r2")
	r.run(l, full, id)
	check()

	// The log says so, once.
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventQuestion, model.EventQuestion, model.EventAnswer,
		model.EventExpired, model.EventTurnStarted)
	r.equal([]string{evs[4].TurnID, evs[4].StepKey}, []string{id, "q"})
	r.sameJSON(evs[4].Data, `{"key":"q","error":"nobody answered within the limit of 1h0m0s"}`)
}

// A runtime that can park waits for as long as it takes.
func TestParkedAskHasNoLimit(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	child := r.spawn(l, id, "c")
	r.begin(l, id, "q", ask(`"?"`))
	r.db.Exec(r, `UPDATE steps SET created_at = $1`, r.db.Time(time.Now().Add(-30*24*time.Hour)))
	r.finish(child, model.TurnDone, `1`, "") // wakes it
	l = r.claim(l.Thread, "r2")
	r.run(l, full, id)
	r.equal(r.begin(l, id, "q", ask(`"?"`)), turn.Outcome{Parked: true})
}

func TestCancelWhileAnAskHoldsTheRunner(t *testing.T) {
	r := newRig(t)
	l, id := r.running(bare)
	r.begin(l, id, "q", ask(`"?"`))
	r.cancel(id)
	states, err := r.turns.Renew(r.ctx, []model.Lease{l}) // how the runner hears it
	r.ok(err)
	r.equal(states, []store.LeaseState{{Thread: l.Thread, CancelledTurn: id, RunningTurn: id}})
	r.end(l, id, model.TurnCancelled)
	r.held(l)
	refused, err := r.st.Answer(r.ctx, l.Thread, id, "q", json.RawMessage(`1`))
	r.ok(err)
	r.equal(refused, model.AnswerTurnEnded)
	_, err = r.turns.Begin(r.ctx, l, id, "q", ask(`"?"`))
	r.is(err, model.ErrInvalid)
	r.log(l.Thread, model.EventTurnStarted, model.EventQuestion, model.EventTurnEnded)
}

func TestSteer(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	take := func(key, want string) {
		t.Helper()
		out := r.begin(l, id, key, steerStep)
		if out.Done == nil || out.Done.State != model.StepDone {
			t.Fatalf("got %+v; want the input", out)
		}
		r.sameJSON(out.Done.Value, want)
	}
	const both = `[{"role":"user","text":"one"},{"role":"user","text":"two"}]`
	take("s1", `[]`)
	r.equal(r.steer(l.Thread, "one", "k").Steered, true)
	r.steer(l.Thread, "two", "")
	take("s2", both)
	r.steer(l.Thread, "three", "")
	take("s2", both) // stored
	take("s1", `[]`)
	evs := r.log(l.Thread, model.EventTurnStarted, model.EventTurnSteered)
	r.sameJSON(evs[1].Data, `{"key":"s2","input":`+both+`}`)
	r.equal([]string{evs[1].StepKey, evs[1].TurnID}, []string{"s2", id})

	// A replay gets the same input, and then what is new.
	l = r.lose(l.Thread, "r2")
	r.run(l, full, id)
	take("s1", `[]`)
	take("s2", both)
	take("s3", `[{"role":"user","text":"three"}]`)
}

// What no step took comes back as turns, however the turn ended.
func TestSteerThatNobodyTook(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	waiting := r.submit(l.Thread)
	r.steer(l.Thread, "one", "k1")
	r.steer(l.Thread, "two", "k2")
	a, err := r.turns.End(r.ctx, l, id, model.TurnFailed, nil, "it broke", nil)
	r.ok(err)
	r.equal(a.Turn.ID, waiting)
	for _, key := range []string{"k1", "k2"} {
		a, err = r.turns.End(r.ctx, l, a.Turn.ID, model.TurnDone, nil, "", nil)
		r.ok(err)
		r.equal(a.Turn.Key, key)
		again := r.steer(l.Thread, "x", key)
		r.equal([]any{again.Turn.ID, again.Created, again.Steered}, []any{a.Turn.ID, false, false})
	}
	r.end(l, a.Turn.ID, model.TurnDone)

	// A turn that lost its last runner, too.
	noReplay := &turn.Runtime{Version: "v1", Caps: model.Capabilities{Steer: true}}
	l, _ = r.running(noReplay)
	r.steer(l.Thread, "one", "k1")
	r.equal(r.advance(r.lose(l.Thread, "r2"), noReplay).Turn.Key, "k1")
}

// The cancel of the thread ends the steer input with the rest. The cancel
// of the one turn doesn't.
func TestCancelAndSteer(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	r.steer(l.Thread, "one", "k")
	_, err := r.st.Cancel(r.ctx, store.CancelTarget{Thread: l.Thread})
	r.ok(err)
	r.end(l, id, model.TurnCancelled)
	r.held(l)
	r.equal(r.count(`SELECT count(*) FROM turns WHERE key = 'k' AND status = 'cancelled'`), 1)

	l, id = r.running(full)
	r.steer(l.Thread, "one", "k")
	r.cancel(id)
	a, err := r.turns.End(r.ctx, l, id, model.TurnCancelled, nil, "", nil)
	r.ok(err)
	r.equal(a.Turn.Key, "k")
}

// The id of a submit whose input went to a running turn cancels the input and
// not the turn.
func TestCancelASteerSubmit(t *testing.T) {
	r := newRig(t)
	l, id := r.running(full)
	submit := func(text string) (steer string) {
		t.Helper()
		r.ok(r.db.InTx(r.ctx, func(tx driver.Tx) error {
			sent, err := r.st.SubmitIn(r.ctx, tx, l.Thread, store.Submission{Steer: true,
				Input: []model.Message{{Role: "user", Text: text}}})
			steer = sent.Turn.ID
			return err
		}))
		_, err := r.st.MoveInbox(r.ctx, l.Thread, 10)
		r.ok(err)
		return steer
	}
	taken := submit("one")
	r.sameJSON(r.begin(l, id, "s1", steerStep).Done.Value, `[{"role":"user","text":"one"}]`)
	waiting := submit("two")
	r.cancel(waiting)
	r.sameJSON(r.begin(l, id, "s2", steerStep).Done.Value, `[]`)
	_, err := r.st.Cancel(r.ctx, store.CancelTarget{Turn: taken})
	r.is(err, model.ErrInvalid)

	states, err := r.turns.Renew(r.ctx, []model.Lease{l})
	r.ok(err)
	r.equal(states, []store.LeaseState{{Thread: l.Thread, RunningTurn: id}})
	r.end(l, id, model.TurnDone)
	r.equal(r.turnState(id).Status, model.TurnDone)
	r.equal(r.turnState(waiting), cancelled)
}

func TestChildResultsArriveAsATurn(t *testing.T) {
	r := newRig(t)
	l, id := r.running(bare)
	child, slow := r.spawn(l, id, "a"), r.spawn(l, id, "b")
	r.finish(child, model.TurnDone, `{"n":1}`, "") // while the parent's turn runs
	a, err := r.turns.End(r.ctx, l, id, model.TurnDone, nil, "", nil)
	r.ok(err)
	expect := func(a *turn.Assignment, child, want string) {
		t.Helper()
		if a == nil {
			t.Fatal("the parent has no turn")
		}
		r.equal(a.Turn.Key, "child/"+child)
		r.equal([]any{len(a.Turn.Input), a.Turn.Input[0].Role}, []any{1, "child"})
		r.sameJSON(json.RawMessage(a.Turn.Input[0].Text), want)
	}
	expect(a, child, fmt.Sprintf(`{"thread_id":%q,"status":"done","result":{"n":1}}`, child))
	r.end(l, a.Turn.ID, model.TurnDone)
	r.held(l)

	// The other child was not cancelled, and reports later.
	r.equal(r.state(slow), threadState{Ready: true})
	r.finish(slow, model.TurnFailed, "", "it broke")
	expect(r.next(l, a.Turn.ID, bare), slow, fmt.Sprintf(`{"thread_id":%q,"status":"failed","error":"it broke"}`, slow))
	r.equal(r.count(`SELECT count(*) FROM signals WHERE kind = 'child_done'`), 0)
}

// A child's later turn, which a client sent, is not its result, even if it
// ends before the first one does.
func TestCancelledLaterTurnOfAChild(t *testing.T) {
	r := newRig(t)
	l, id := r.running(bare)
	child := r.spawn(l, id, "a")
	r.end(l, id, model.TurnDone)
	_, first := r.start(child, "c1")
	second := r.submit(child)
	r.cancel(second)
	cl := r.lose(child, "c2") // whose claim ends the cancelled turn first
	r.run(cl, full, first)
	r.equal(r.turnState(second), cancelled)
	r.held(l)
	r.end(cl, first, model.TurnDone)
	if a := r.next(l, id, bare); a == nil || !strings.Contains(a.Turn.Input[0].Text, `"done"`) {
		t.Fatalf("got %+v; want the result of the child's first turn", a)
	}
}

// A turn that failed or was cancelled stops its children, and they don't
// start the parent again.
func TestChildrenOfAStoppedTurn(t *testing.T) {
	for _, status := range []model.TurnStatus{model.TurnFailed, model.TurnCancelled} {
		t.Run(string(status), func(t *testing.T) {
			r := newRig(t)
			l, id := r.running(bare)
			child := r.spawn(l, id, "a")
			r.end(l, id, status)
			r.equal(r.state(child), threadState{Ready: true, Settle: true})
			r.settle(r.claim(child, "engine"), nil)
			r.held(l)
			r.equal(r.count(`SELECT count(*) FROM turns WHERE thread_id = $1`, l.Thread), 1)
		})
	}
}

// A turn can join a child that an earlier turn spawned on a runtime that can't
// park. The end or the delete of that child wakes it, also if the earlier turn
// failed, which cancelled the child.
func TestJoinOfAnOlderChild(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status model.TurnStatus // of the turn that spawned it
		remove bool
	}{
		{"end", model.TurnDone, false},
		{"delete", model.TurnDone, true},
		{"end after a cancel", model.TurnFailed, false},
		{"delete after a cancel", model.TurnFailed, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			l, first := r.running(bare)
			c := r.spawn(l, first, "c")
			r.end(l, first, tc.status)
			r.release(l, nil)
			second := r.submit(l.Thread)
			l = r.claim(l.Thread, "r2")
			able := &turn.Runtime{Version: "v2", Caps: full.Caps}
			r.run(l, able, second)
			join := turn.Spec{Join: &turn.Join{Threads: []string{c}}}
			r.equal(r.begin(l, second, "j", join).Parked, true)
			r.free(l.Thread, false)
			if tc.remove {
				r.ok(r.st.Delete(r.ctx, c, false))
			} else {
				cl := r.claim(c, "r3")
				if a := r.advance(cl, full); a != nil { // a cancelled one has ended
					r.end(cl, a.Turn.ID, model.TurnDone)
				}
			}
			l = r.claim(l.Thread, "r2")
			r.run(l, able, second)
			if out := r.begin(l, second, "j", join); out.Done == nil {
				r.Fatalf("the join is %+v; want it done", out)
			}
		})
	}
}

// A queued turn is cancelled, and the running one parks before anybody has
// settled that. The cancelled turn must not wait for the question.
func TestCancelBehindATurnThatParks(t *testing.T) {
	r := newRig(t)
	l, first := r.running(full)
	behind := r.submit(l.Thread)
	r.cancel(behind)
	r.equal(r.begin(l, first, "q", ask(`"?"`)).Parked, true)
	r.free(l.Thread, true)
	r.settle(r.claim(l.Thread, "engine"), nil)
	r.equal(r.turnState(behind).Status, model.TurnCancelled)
	r.equal(r.turnState(first).Status, model.TurnParked)
	r.free(l.Thread, false)
}
