package storetest

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// announceNothing are the methods that others have no reason to hear of. Every other
// one has a row in testCommitted.
var announceNothing = map[string]string{
	"Store": `SetAnnouncer SetLease SetLimits CatchUps Notifier
		CreateThread PutBot GetBot CreateToken Token Tokens RevokeToken GoodTokens Locate
		SubmitIn InboxThreads Decisions Withdraw PurgeInbox FindTurn
		TakeDeletions DeletionDone TakeOutbox OutboxDone OutboxRetry OutboxReturn
		Events EventsHeld Threads TextSteps Tail Feed RaiseGeneration History NoteHistory
		Ready Peek Claim Renew Held HeldBy CancelledOf
		Now KeyCheck ReplaceKeyCheck ListThreads ListTurns KnownNames NameIDs Depths
		PutRunners RemoveRunners ConnectedRunners PurgeRunners Beat Leave Instances`,
	"Fenced": `Thread HeadTurn Turn CancelledTurns UnstartTurn UncountTurn
		Step PutStep StepAge SaveRefs Refs TakeAnswer TakeSteer TreeSize Children
		Settled Idle KeepIdle Extend Changes`,
}

// What the store announces after each commit: all that others have to hear of, once
// for each transaction, and nothing for one that changed nothing for them.
func testCommitted(t *suite) {
	h := t.listen()
	t.s.SetLimits(100)
	seen := map[string]bool{}
	// The first word of what is the method.
	did := func(what string, want store.Committed, do func()) {
		t.Helper()
		name, _, _ := strings.Cut(what, " ")
		seen[name] = true
		h.all()
		do()
		got := h.all()
		for _, c := range got { // of the thread, the id is enough here, and times differ
			for i, turn := range c.Turns {
				c.Turns[i].Thread = model.Thread{ID: turn.Thread.ID}
				c.Turns[i].Start = store.Start{Attempt: turn.Start.Attempt, First: turn.Start.First}
				c.Turns[i].Took = 0
			}
		}
		if want.Nothing() {
			if len(got) != 0 {
				t.Fatalf("%s announced %+v; want nothing", what, got)
			}
			return
		}
		if len(got) != 1 || !reflect.DeepEqual(got[0], want) {
			t.Fatalf("%s announced %+v; want %+v", what, got, want)
		}
	}
	nothing := store.Committed{}
	wakes := func(threads ...string) (w []driver.Wake) {
		for _, id := range threads {
			w = append(w, driver.Wake{Thread: id, Tenant: "acme"})
		}
		return w
	}
	woke := func(threads ...string) store.Committed { return store.Committed{Wakes: wakes(threads...)} }

	// Input. The row of the call itself was never one that somebody waits for
	// elsewhere.
	a := t.thread("acme")
	did("Submit", woke(a), func() { t.send(a, store.Submission{Key: "k"}) })
	did("Submit of a repeat", nothing, func() { t.send(a, store.Submission{Key: "k"}) })
	did("Submit that is refused", nothing, func() {
		_, _, err := t.s.Submit(t.ctx, a, store.Submission{MaxQueued: 1})
		t.is(err, model.ErrBusy)
	})
	did("MoveInbox without rows", nothing, func() { t.move(a) })
	t.row(a, 1, "", model.SubmitQueue, store.OriginApp)
	did("MoveInbox of an app's row", woke(a), func() { t.move(a) })
	decided := t.row(a, 2, "", model.SubmitQueue, store.OriginAPI)
	did("MoveInbox of an API row", store.Committed{Wakes: wakes(a), Decided: []string{decided}}, func() { t.move(a) })
	decided = t.row(a, 3, "k", model.SubmitQueue, store.OriginAPI)
	did("MoveInbox of a repeat", store.Committed{Decided: []string{decided}}, func() { t.move(a) })
	decided = t.row(a, 4, "", model.SubmitQueue, store.OriginAPI)
	did("Submit behind an API row", store.Committed{Wakes: wakes(a), Decided: []string{decided}}, func() { t.submit(a) })
	gone := t.thread("acme")
	decided = t.row(gone, 1, "", model.SubmitQueue, store.OriginAPI)
	did("Delete", store.Committed{Deleted: true}, func() { t.ok(t.s.Delete(t.ctx, gone, false)) })
	did("MoveInbox of a thread that is gone", store.Committed{Decided: []string{decided}}, func() { t.move(gone) })
	did("MoveInbox once more", nothing, func() { t.move(gone) })

	// One transaction of a runner.
	l, turn := t.running("acme", "w1")
	event := model.NewEvent{Type: "e"}
	did("Fenced that does nothing", nothing, func() { t.fenced(l, func(store.Fenced) {}) })
	did("Append", store.Committed{Events: true, Tenants: []string{"acme"}}, func() {
		t.fenced(l, func(f store.Fenced) {
			for range 2 {
				_, err := f.Append(t.ctx, turn, "", event)
				t.ok(err)
			}
		})
	})
	did("Append of no events", nothing, func() {
		t.fenced(l, func(f store.Fenced) {
			_, err := f.Append(t.ctx, turn, "")
			t.ok(err)
		})
	})
	did("Outbox", store.Committed{Jobs: []string{"mail", "log"}}, func() {
		t.store(l, turn, model.OutboxJob{Queue: "mail"}, model.OutboxJob{Queue: "log"}, model.OutboxJob{Queue: "mail"})
	})
	did("Outbox without jobs", nothing, func() { t.store(l, turn) })
	h.all()
	queued := t.spawn(l, turn, "queued").ID
	seen["Spawn"] = true
	t.equal(h.all(), []store.Committed{woke(queued)}) // the id is only known now
	did("Fenced that rolls back", nothing, func() {
		t.is(t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
			_, err := f.Append(t.ctx, turn, "", event)
			t.ok(err)
			t.ok(f.Outbox(t.ctx, turn, []model.OutboxJob{{Queue: "mail"}}))
			_, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "undone", Runtime: "r1"})
			t.ok(err)
			t.ok(f.Release(t.ctx, true))
			return errRollback
		}), errRollback)
	})
	did("Fenced under a lost lease", nothing, func() {
		t.is(t.s.Fenced(t.ctx, model.Lease{Thread: l.Thread, Owner: "w1", Epoch: 7}, nil), model.ErrLeaseLost)
	})

	// What became of a turn.
	turned := func(l model.Lease, c store.TurnChange) []store.TurnChange {
		c.Thread.ID = l.Thread
		return []store.TurnChange{c}
	}
	tl := t.claim(func() string { id := t.thread("acme"); t.submit(id); return id }(), "w1", long)
	first := t.head(tl).ID
	did("StartTurn", store.Committed{Turns: turned(tl, store.TurnChange{Turn: first, Start: store.Start{Attempt: 1, First: true}, Status: model.TurnRunning})}, func() { t.start(tl, first) })
	did("StartTurn that rolls back", nothing, func() {
		t.is(t.s.Fenced(t.ctx, tl, func(f store.Fenced) error {
			_, err := f.StartTurn(t.ctx, first, "v1", full)
			t.ok(err)
			return errRollback
		}), errRollback)
	})
	did("ParkTurn", store.Committed{Turns: turned(tl, store.TurnChange{Turn: first, Status: model.TurnParked})}, func() {
		t.fenced(tl, func(f store.Fenced) { t.ok(f.ParkTurn(t.ctx, first)) })
	})
	did("EndTurn", store.Committed{Turns: turned(tl, store.TurnChange{Turn: first, Status: model.TurnFailed, ErrorBytes: 8, Ran: true})}, func() {
		t.fenced(tl, func(f store.Fenced) { t.ok(f.EndTurn(t.ctx, first, model.TurnFailed, nil, "no model")) })
	})
	did("EndTurn that is refused", nothing, func() {
		t.fenced(tl, func(f store.Fenced) { t.is(f.EndTurn(t.ctx, first, model.TurnDone, nil, ""), model.ErrInvalid) })
	})

	// Questions.
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun}))
	})
	for _, want := range []store.Committed{woke(l.Thread), nothing} { // the second changes nothing
		did("Answer", want, func() {
			_, _, err := t.s.Answer(t.ctx, l.Thread, turn, "q", json.RawMessage(`1`))
			t.ok(err)
		})
	}

	// Trees.
	runs := t.spawn(l, turn, "runs").ID
	rl := t.claim(runs, "w2", long)
	runsTurn := t.head(rl).ID
	t.start(rl, runsTurn)
	both := []string{queued, runs}
	slices.Sort(both)
	running := []store.RunningTurn{{Thread: runs, Turn: runsTurn, Owner: "w2"}}
	did("CancelChildren", store.Committed{Wakes: wakes(both...), Running: running}, func() {
		t.fencedTree(l, func(f store.Fenced) {
			t.ok(f.CancelChildren(t.ctx, turn))
			t.ok(f.CancelChildren(t.ctx, turn)) // each is told of once
		})
	})
	did("CancelChildren that rolls back", nothing, func() {
		t.is(t.s.FencedTree(t.ctx, l, func(f store.Fenced) error {
			t.ok(f.CancelChildren(t.ctx, turn))
			return errRollback
		}), errRollback)
	})
	did("NotifyParent", store.Committed{Wakes: wakes(l.Thread), Turns: turned(rl, store.TurnChange{Turn: runsTurn, Status: model.TurnDone, Ran: true})}, func() {
		t.fencedTree(rl, func(f store.Fenced) {
			t.ok(f.EndTurn(t.ctx, runsTurn, model.TurnDone, nil, ""))
			t.ok(f.NotifyParent(t.ctx, runsTurn))
		})
	})
	did("FencedTree that does nothing", nothing, func() { t.fencedTree(l, func(store.Fenced) {}) })
	did("Delete of a child", store.Committed{Wakes: wakes(l.Thread), Deleted: true}, func() { t.ok(t.s.Delete(t.ctx, runs, false)) })
	did("Delete that is refused", nothing, func() { t.is(t.s.Delete(t.ctx, l.Thread, false), model.ErrHasChildren) })

	// Cancels.
	did("Cancel of a queued turn", woke(a), func() {
		_, err := t.s.Cancel(t.ctx, model.CancelTarget{Thread: a})
		t.ok(err)
	})
	mine := []store.RunningTurn{{Thread: l.Thread, Turn: turn, Owner: "w1"}}
	for range 2 { // a repeat tells again: the first may have got lost
		did("Cancel of a running turn", store.Committed{Wakes: wakes(l.Thread), Running: mine}, func() {
			_, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: turn})
			t.ok(err)
		})
	}
	did("Cancel of an unknown turn", nothing, func() {
		_, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: unknownID})
		t.is(err, model.ErrNotFound)
	})

	// The end of a turn that leaves steer behind, and of the lease.
	s, steered := t.running("acme", "w1")
	did("Submit of steer", nothing, func() { t.send(s.Thread, store.Submission{Mode: model.SubmitSteer}) })
	did("RequeueSteer", store.Committed{Wakes: wakes(s.Thread), Turns: turned(s, store.TurnChange{Turn: steered, Status: model.TurnDone, Ran: true}), Steered: 1}, func() {
		t.fenced(s, func(f store.Fenced) {
			t.ok(f.EndTurn(t.ctx, steered, model.TurnDone, nil, ""))
			t.ok(f.RequeueSteer(t.ctx, steered))
		})
	})
	did("Release with work", woke(s.Thread), func() { t.release(s, true) })
	idle := t.idle("w1")
	did("Release without work", nothing, func() { t.release(idle, false) })

	// Other writes, which nobody has to hear of.
	h.all()
	t.submitIn(t.thread("acme"), store.Submission{}, nil)
	t.bot("b", "r1", nil)
	t.renew(t.claim(s.Thread, "w1", long))
	for _, e := range t.takeOutbox(long, 10, "mail", "log") {
		t.ok(t.s.OutboxRetry(t.ctx, e, 0))
	}
	_, err := t.s.Withdraw(t.ctx, unknownID)
	t.ok(err)
	t.ok(t.s.PurgeInbox(t.ctx, 0, 0))
	_, err = t.s.TakeDeletions(t.ctx, offers("r1"), long, 10)
	t.ok(err)
	t.equal(len(h.all()), 0)

	for _, of := range []reflect.Type{reflect.TypeFor[store.Store](), reflect.TypeFor[store.Fenced]()} {
		silent := map[string]bool{}
		for _, name := range strings.Fields(announceNothing[of.Name()]) {
			if _, ok := of.MethodByName(name); !ok || seen[name] {
				t.Errorf("%s.%s is listed as one that announces nothing, and it is none, or has a row", of.Name(), name)
			}
			silent[name] = true
		}
		for i := range of.NumMethod() {
			if name := of.Method(i).Name; !seen[name] && !silent[name] {
				t.Errorf("nothing says what %s.%s announces", of.Name(), name)
			}
		}
	}
}
