package storetest

import (
	"context"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// row puts a row into the inbox as if it had been submitted while the thread was
// locked, and returns its id.
func (t *suite) row(thread string, n int, key string, mode model.SubmitMode, origin string) string {
	t.Helper()
	id := fmt.Sprintf("00000000-0000-4000-8000-%s%04x", thread[len(thread)-8:], n)
	var k any
	if key != "" {
		k = key
	}
	t.db.Exec(t, `INSERT INTO inbox (id, thread_id, tenant, scope, key, input, mode, origin, created_at)
		VALUES ($1, $2, 'acme', 'acme/', $3, '[]', $4, $5, $6)`, id, thread, k, string(mode), origin, t.db.Time(time.Now()))
	return id
}

// locked runs fn while a transaction that isn't the store's has the threads locked.
// On SQLite that is one that writes, and nothing is stored until it ends.
func (t *suite) locked(threads []string, fn func()) {
	t.Helper()
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
		for _, id := range threads {
			t.ok(dbtest.ExecTx(t.ctx, tx, `UPDATE threads SET epoch = epoch WHERE id = $1`, id))
		}
		fn()
		return nil
	}))
}

// Whoever is refused, or repeats a submit, hears it at once, also if others have all
// of the threads locked.
func testRefusalNeedsNoLock(t *suite) {
	a, b, quiet := t.thread("acme"), t.thread("acme"), t.thread("acme")
	first := t.send(a, store.Submission{Key: "k"}).Turn
	t.submit(b)
	t.locked([]string{a, b, quiet}, func() {
		// Far less than anything here would wait for a lock, and enough for a slow
		// machine.
		ctx, cancel := context.WithTimeout(t.ctx, 5*time.Second)
		defer cancel()
		for _, thread := range []string{a, b, quiet} {
			_, _, err := t.s.Submit(ctx, thread, store.Submission{Room: dbtest.Room(2)})
			t.is(err, model.ErrBusy)
		}
		_, _, err := t.s.Submit(ctx, a, store.Submission{MaxQueued: 1})
		t.is(err, model.ErrBusy)
		_, _, err = t.s.Submit(ctx, a, store.Submission{Within: model.Scope{"other"}})
		t.is(err, model.ErrNotFound)
		_, _, err = t.s.Submit(ctx, unknownID, store.Submission{})
		t.is(err, model.ErrNotFound)
		again, _, err := t.s.Submit(ctx, a, store.Submission{Key: "k", MaxQueued: 1, Room: dbtest.Room(1)})
		t.ok(err)
		t.equal(again, store.Submitted{Turn: first})
	})
	t.equal(t.inbox(), []string{})
}

// A submit to a thread that somebody has locked is not decided, and doesn't wait.
// It is decided once somebody can have the thread.
func testSubmitPending(t *suite) {
	if !t.concurrent() {
		t.Skip("nothing is stored while a transaction is open")
	}
	thread := t.thread("acme")
	input := []model.Message{{Role: "user", Text: "hi"}}
	var own store.Submitted
	t.locked([]string{thread}, func() {
		ctx, cancel := context.WithTimeout(t.ctx, 5*time.Second)
		defer cancel()
		var others []store.Submitted
		var err error
		own, others, err = t.s.Submit(ctx, thread, store.Submission{Input: input, Key: "k"})
		t.ok(err)
		t.equal(len(others), 0)
		t.equal(own, store.Submitted{ID: own.ID, Origin: store.OriginAPI, Created: true,
			Turn: model.Turn{ID: own.ID, ThreadID: thread, Key: "k", Input: input, Status: model.TurnPending}})
		t.equal(len(t.decisions(own.ID)), 0)
		_, err = t.s.MoveInbox(ctx, thread, 10)
		t.is(err, store.ErrLocked)
		// The same key again isn't the same submit: the first can still be taken back.
		again, _, err := t.s.Submit(ctx, thread, store.Submission{Key: "k", MaxQueued: 1})
		t.ok(err)
		t.equal([]any{again.Turn.Status, again.ID != own.ID}, []any{model.TurnPending, true})
	})
	t.equal(t.inbox(), []string{thread})
	moved := t.move(thread)
	t.equal(len(moved), 2)
	t.equal([]any{moved[0].ID, moved[0].Turn.ID, moved[0].Turn.Status, moved[0].Created}, []any{own.ID, own.ID, model.TurnQueued, true})
	t.equal([]any{moved[1].Turn.ID, moved[1].Created}, []any{own.ID, false})
	got := t.decisions(moved[0].ID, moved[1].ID)
	for _, m := range moved {
		t.equal([]string{m.Origin, m.Tenant}, []string{store.OriginAPI, "acme"})
		m.Origin, m.Tenant = "", "" // Decisions doesn't say
		t.equal(got[m.ID], m)
	}

	// A thread that is deleted meanwhile.
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
		t.ok(dbtest.ExecTx(t.ctx, tx, `DELETE FROM threads WHERE id = $1`, thread))
		var err error
		own, _, err = t.s.Submit(t.ctx, thread, store.Submission{})
		t.ok(err)
		return nil
	}))
	moved = t.move(thread)
	t.equal([]any{len(moved), moved[0].ID}, []any{1, own.ID})
	t.is(moved[0].Refused, model.ErrNotFound)
	t.is(t.decisions(own.ID)[own.ID].Refused, model.ErrNotFound)
}

// A submit that waits can be taken back. Then there is never a turn of it. One that
// is decided can't.
func testWithdraw(t *suite) {
	thread := t.thread("acme")
	t.backlog(thread, store.MoveRows)
	own, _, err := t.s.Submit(t.ctx, thread, store.Submission{Key: "k"})
	t.ok(err)
	t.equal(own.Turn.Status, model.TurnPending)
	withdraw := func(id string, want bool) {
		t.Helper()
		got, err := t.s.Withdraw(t.ctx, id)
		t.ok(err)
		t.equal(got, want)
	}
	withdraw(own.ID, true)
	withdraw(own.ID, false)
	t.move(thread)
	t.equal(t.turns(thread), store.MoveRows)
	t.is(t.decisions(own.ID)[own.ID].Refused, model.ErrNotFound)

	// Its key is free again, and whoever is behind it in the inbox isn't lost.
	next := t.send(thread, store.Submission{Key: "k"})
	t.equal([]any{next.Created, next.Turn.Status}, []any{true, model.TurnQueued})
	withdraw(next.ID, false)
	t.equal(t.turns(thread), store.MoveRows+1)

	// Whoever withdraws and whoever moves agree on what happened.
	ids := make([]string, 30)
	for i := range ids {
		ids[i] = t.row(thread, i, "", model.SubmitQueue, store.OriginAPI)
	}
	gone := make([]bool, len(ids))
	t.parallel(3, func(w int) error {
		if w == 0 {
			for range len(ids) {
				if _, err := t.s.MoveInbox(t.ctx, thread, 1); err != nil {
					return err
				}
			}
			return nil
		}
		for i := len(ids) - w; i >= 0; i -= 2 {
			var err error
			if gone[i], err = t.s.Withdraw(t.ctx, ids[i]); err != nil {
				return err
			}
		}
		return nil
	})
	t.move(thread)
	for i, d := range ids {
		t.equal(t.decisions(d)[d].Refused == nil, !gone[i])
	}
}

// Submits of apps and those over the API have one order.
func testOneOrder(t *suite) {
	thread := t.thread("acme")
	ids := t.backlog(thread, 4*store.MoveRows)
	for i := range 6 {
		if i%2 == 0 {
			own, _, err := t.s.Submit(t.ctx, thread, store.Submission{})
			t.ok(err)
			ids = append(ids, own.ID)
		} else {
			ids = append(ids, t.submitIn(thread, store.Submission{}, nil).Turn.ID)
		}
	}
	t.equal(len(t.inbox()), 1)
	if t.concurrent() {
		// Behind a lock, where every one of them waits.
		t.locked([]string{thread}, func() {
			own, _, err := t.s.Submit(t.ctx, thread, store.Submission{})
			t.ok(err)
			ids = append(ids, own.ID, t.submitIn(thread, store.Submission{}, nil).Turn.ID)
			own, _, err = t.s.Submit(t.ctx, thread, store.Submission{})
			t.ok(err)
			ids = append(ids, own.ID)
		})
	}
	ids = append(ids, t.send(thread, store.Submission{}).ID)
	for i, id := range ids {
		t.equal(t.find(id).Turn.N, int64(i+1))
	}
}

// Those who passed admission together don't all get in: the mover refuses submits
// over the API that are past the limit on the thread. What an app has committed is
// never refused.
func testMoverRefuses(t *suite) {
	t.s.SetLimits(3)
	l, turn := t.running("acme", "w1") // takes one place
	add := func(n int, key string, mode model.SubmitMode, origin string) string {
		return t.row(l.Thread, n, key, mode, origin)
	}
	steer := add(1, "", model.SubmitSteer, store.OriginAPI)
	last := add(2, "k", model.SubmitQueue, store.OriginAPI)
	over := add(3, "over", model.SubmitQueue, store.OriginAPI)
	repeat := add(4, "k", model.SubmitQueue, store.OriginAPI)
	app := add(5, "over", model.SubmitQueue, store.OriginApp)
	again := add(6, "over", model.SubmitQueue, store.OriginAPI)
	overSteer := add(7, "", model.SubmitSteer, store.OriginAPI)
	got := t.move(l.Thread)
	want := []store.Submitted{
		{ID: steer, Turn: model.Turn{ID: turn}, Created: true, Steered: true},
		{ID: last, Turn: model.Turn{ID: last}, Created: true},
		{ID: over, Turn: model.Turn{ID: over, Refused: true}, Created: true},
		{ID: repeat, Turn: model.Turn{ID: last}}, // never busy
		{ID: app, Turn: model.Turn{ID: app}, Created: true},
		{ID: again, Turn: model.Turn{ID: app}},                                    // the refused one didn't use the key
		{ID: overSteer, Turn: model.Turn{ID: turn}, Created: true, Steered: true}, // it needs no place in the queue
	}
	t.equal(len(got), len(want))
	decided := t.decisions(steer, last, over, repeat, app, again, overSteer)
	for i, g := range got {
		same := decided[g.ID]
		t.equal(fmt.Sprint(same.Refused), fmt.Sprint(g.Refused))
		same.Refused = g.Refused
		origin := store.OriginAPI
		if g.ID == app {
			origin = store.OriginApp
		}
		t.equal([]string{g.Origin, g.Tenant}, []string{origin, "acme"})
		g.Origin, g.Tenant = "", ""
		t.equal(same, g)
		if g.ID == over {
			t.is(g.Refused, model.ErrBusy)
		} else {
			t.is(g.Refused, nil)
		}
		t.equal(store.Submitted{ID: g.ID, Turn: model.Turn{ID: g.Turn.ID, Refused: g.Turn.Refused}, Created: g.Created, Steered: g.Steered}, want[i])
	}
	// The refused ones are kept for a while, and take no place.
	t.equal(t.find(over).Turn.Status, model.TurnFailed)
	t.end(l, turn, model.TurnDone)
	t.equal(t.turns(l.Thread), 3)

	// Submit returns the refusal of its own row as its error.
	full := t.thread("acme")
	for i := range 3 {
		t.row(full, i, "", model.SubmitQueue, store.OriginApp)
	}
	_, others, err := t.s.Submit(t.ctx, full, store.Submission{Key: "k"})
	t.is(err, model.ErrBusy)
	t.equal(len(others), 3)
	t.equal([]any{t.turns(full), len(t.inbox())}, []any{3, 0})
}

// A row of the API can be withdrawn or refused, so an app that uses its key gets a
// row of its own, and there is one turn whatever becomes of the other.
func testSubmitInDoesNotTrustAPIRows(t *suite) {
	for _, withdrawn := range []bool{true, false} {
		thread := t.thread("acme")
		api := t.row(thread, 1, "k", model.SubmitQueue, store.OriginAPI)
		app := t.submitIn(thread, store.Submission{Key: "k", MaxQueued: 1}, nil)
		t.equal([]any{app.Created, app.Turn.ID != api}, []any{true, true})
		// The app's own row is final, so a repeat gets that.
		t.equal(t.submitIn(thread, store.Submission{Key: "k"}, nil), store.Submitted{Turn: app.Turn})
		first := api
		if withdrawn {
			ok, err := t.s.Withdraw(t.ctx, api)
			t.ok(err)
			t.equal(ok, true)
			first = app.Turn.ID
		}
		t.move(thread)
		t.equal([]any{t.turns(thread), t.find(app.Turn.ID).Turn.ID}, []any{1, first})
	}
}

// A cancel covers all that waits in the inbox, however much it is, without moving
// it, and nothing that comes later.
func testCancelInInbox(t *suite) {
	const rows = 100
	thread := t.thread("acme")
	ids := t.backlog(thread, rows)
	_, err := t.s.Cancel(t.ctx, model.CancelTarget{Thread: thread})
	t.ok(err)
	t.equal([]any{t.turns(thread), t.find(ids[0]).Turn.Status}, []any{0, model.TurnPending})
	later := t.submitIn(thread, store.Submission{}, nil).Turn.ID
	for len(t.move(thread)) > 0 {
	}
	t.equal(t.peek(thread).Settle, true)
	l := t.claim(thread, "engine", long)
	t.fenced(l, func(f store.Fenced) {
		cancelled, err := f.CancelledTurns(t.ctx)
		t.ok(err)
		t.equal(len(cancelled), rows)
		for i, turn := range cancelled {
			t.equal(turn.ID, ids[i])
		}
	})
	t.equal(t.find(later).Turn.CancelRequested, false)
	var signals int
	t.db.Row(t, []any{&signals}, `SELECT count(*) FROM signals WHERE thread_id = $1 AND kind = 'cancel'`, thread)
	t.equal(signals, rows)

	// A single one, by its id.
	one := t.thread("acme")
	ids = t.backlog(one, 3)
	for range 2 { // a repeat changes nothing
		running, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: ids[1]})
		t.ok(err)
		t.equal(len(running), 0)
	}
	t.move(one)
	for i, id := range ids {
		t.equal(t.find(id).Turn.CancelRequested, i == 1)
	}

	// Behind a parked turn, which gets no reason to go on by it.
	parked := t.park("acme", "v1")
	id := t.submitIn(parked, store.Submission{}, nil).Turn.ID
	_, err = t.s.Cancel(t.ctx, model.CancelTarget{Turn: id})
	t.ok(err)
	t.move(parked)
	t.equal([]any{t.find(id).Turn.CancelRequested, t.peek(parked).Settle, t.peek(parked).Cancelled}, []any{true, true, false})

	// Steer that is cancelled before it got to the running turn never gets there.
	l, turn := t.running("acme", "w1")
	id = t.submitIn(l.Thread, store.Submission{Mode: model.SubmitSteer}, nil).Turn.ID
	_, err = t.s.Cancel(t.ctx, model.CancelTarget{Turn: id})
	t.ok(err)
	moved := t.move(l.Thread)
	t.equal([]any{moved[0].Steered, moved[0].Turn.ID, moved[0].Turn.CancelRequested}, []any{false, id, true})
	t.equal(t.turn(l, turn).CancelRequested, false)

	// In a tree, below the thread that is named, where a thread has nothing else to do.
	l, turn = t.running("acme", "w1")
	child := t.spawn(l, turn, "c").ID
	lc := t.claim(child, "w1", long)
	t.start(lc, t.peek(child).Head)
	t.end(lc, t.peek(child).Head, model.TurnDone)
	t.release(lc, true)
	id = t.submitIn(child, store.Submission{}, nil).Turn.ID
	_, err = t.s.Cancel(t.ctx, model.CancelTarget{Tree: l.Thread})
	t.ok(err)
	t.move(child)
	t.equal(t.find(id).Turn.CancelRequested, true)
}

// The cancel of a repeat that waits cancels the first input with its key, as it does
// for a repeat that was decided. It never cancels the turn that input went to.
func testCancelledRepeat(t *suite) {
	cancel := func(thread, id string) store.Submitted {
		t.Helper()
		_, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: id})
		t.ok(err)
		moved := t.move(thread)
		t.equal([]any{len(moved), moved[0].ID, moved[0].Created}, []any{1, id, false})
		return moved[0]
	}
	// Steer that nobody took, and that a step has taken.
	for _, taken := range []bool{false, true} {
		l, turn := t.running("acme", "w1")
		first := t.send(l.Thread, store.Submission{Key: "k", Mode: model.SubmitSteer, Input: []model.Message{{Text: "a"}}})
		t.equal(first.Steered, true)
		if taken {
			t.fenced(l, func(f store.Fenced) { _, err := f.TakeSteer(t.ctx, turn); t.ok(err) })
		}
		got := cancel(l.Thread, t.row(l.Thread, 1, "k", model.SubmitQueue, store.OriginAPI))
		t.equal([]any{got.Steered, got.Turn.ID, got.Running == nil}, []any{true, turn, true})
		t.equal(t.turn(l, turn).CancelRequested, false)
		t.fenced(l, func(f store.Fenced) {
			left, err := f.TakeSteer(t.ctx, turn)
			t.ok(err)
			t.equal(len(left), 0)
		})
	}
	// A turn of its own that a runner has, which has to be told.
	thread := t.thread("acme")
	turn := t.send(thread, store.Submission{Key: "k"}).ID
	l := t.claim(thread, "w1", long)
	t.start(l, turn)
	got := cancel(thread, t.row(thread, 1, "k", model.SubmitQueue, store.OriginApp))
	t.equal(*got.Running, store.RunningTurn{Thread: thread, Turn: turn, Owner: "w1"})
	t.equal([]any{got.Turn.ID, got.Turn.CancelRequested, t.turn(l, turn).CancelRequested}, []any{turn, true, true})

	// The place of steer that is cancelled this way is free for the next row.
	t.s.SetLimits(2)
	l, _ = t.running("acme", "w1")
	t.send(l.Thread, store.Submission{Key: "k", Mode: model.SubmitSteer})
	repeat := t.row(l.Thread, 1, "k", model.SubmitQueue, store.OriginAPI)
	next := t.row(l.Thread, 2, "", model.SubmitQueue, store.OriginAPI)
	_, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: repeat})
	t.ok(err)
	t.is(t.move(l.Thread)[1].Refused, nil)
	t.equal(t.find(next).Turn.Status, model.TurnQueued)
}

// What becomes of input for a running turn depends on what runs when it is decided.
func testSteerRow(t *suite) {
	for _, tc := range []struct {
		head    string
		steered bool
	}{{"offered", false}, {"accepted", true}, {"lost", true}, {"parked", false}, {"idle", false}} {
		var thread, turn string
		var l model.Lease
		switch tc.head {
		case "offered":
			thread = t.thread("acme")
			turn = t.submit(thread)
			l = t.claim(thread, "w1", long)
		case "accepted", "lost":
			l, turn = t.running("acme", "w1")
			thread = l.Thread
			if tc.head == "lost" {
				t.db.Exec(t, `UPDATE threads SET lease_until = $2 WHERE id = $1`, thread, t.db.Time(time.Now().Add(-long)))
			}
		case "parked":
			thread = t.park("acme", "v1")
			turn = t.peek(thread).Head
		case "idle":
			thread = t.idle("w1").Thread
		}
		before := t.peek(thread)
		id := t.submitIn(thread, store.Submission{Mode: model.SubmitSteer}, nil).Turn.ID
		moved := t.move(thread)
		want := id
		if tc.steered {
			want = turn
		}
		t.equal([]any{tc.head, moved[0].Steered, moved[0].Turn.ID}, []any{tc.head, tc.steered, want})
		after := t.peek(thread)
		if tc.head != "idle" { // nothing passes the turn that is there
			t.equal([]any{tc.head, after.Head}, []any{tc.head, turn})
			t.equal([]any{tc.head, after.Ready}, []any{tc.head, before.Ready})
		}
		if tc.head == "lost" {
			// If the turn ends without having taken it, it is a turn with its own id.
			t.fenced(l, func(f store.Fenced) {
				t.ok(f.EndTurn(t.ctx, turn, model.TurnFailed, nil, ""))
				t.ok(f.RequeueSteer(t.ctx, turn))
			})
			t.equal(t.find(id).Turn.ID, id)
		}
	}
}
