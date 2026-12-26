package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

var errRollback = errors.New("the caller changed its mind")

// A thread with a time in the future is not ready until then, for anyone.
func testReadyLater(t *suite) {
	thread := t.thread("acme")
	t.submit(thread)
	t.db.Exec(t, `UPDATE threads SET ready_at = $2 WHERE id = $1`, thread, t.db.Time(time.Now().Add(time.Hour)))
	t.equal(t.isReady(thread, "r1"), false)
	t.equal(t.peek(thread).Ready, false)
	t.notClaimable(thread)
	t.db.Exec(t, `UPDATE threads SET ready_at = $2 WHERE id = $1`, thread, t.db.Time(time.Now().Add(-time.Second)))
	t.equal(t.isReady(thread, "r1"), true)
	t.equal(t.peek(thread).Ready, true)
}

func (t *suite) turns(thread string) (n int) {
	t.Helper()
	t.db.Row(t, []any{&n}, `SELECT count(*) FROM turns WHERE thread_id = $1`, thread)
	return n
}

// submitIn submits in a transaction of the program's own, which ends with
// end.
func (t *suite) submitIn(thread string, in store.Submission, end error) store.Submitted {
	t.Helper()
	var out store.Submitted
	err := t.db.InTx(t.ctx, func(tx driver.Tx) (err error) {
		if out, err = t.s.SubmitIn(t.ctx, tx, thread, in); err != nil {
			return err
		}
		return end
	})
	t.is(err, end)
	return out
}

// move moves what is in the thread's inbox, and returns what became of it.
func (t *suite) move(thread string) []store.Submitted {
	t.Helper()
	out, err := t.s.MoveInbox(t.ctx, thread, 100)
	t.ok(err)
	return out
}

func (t *suite) find(id string) store.Found {
	t.Helper()
	var out store.Found
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) (err error) {
		out, err = t.s.FindTurn(t.ctx, tx, id)
		return err
	}))
	return out
}

func (t *suite) inbox() []string {
	t.Helper()
	out, err := t.s.InboxThreads(t.ctx, 1000)
	t.ok(err)
	slices.Sort(out)
	return out
}

func testSubmitIn(t *suite) {
	t.db.Exec(t, `CREATE TABLE orders (id text)`)
	thread := t.thread("acme")
	input := []model.Message{{Role: "user", Text: "hi"}}

	// Rolled back, there is no turn and nothing to move.
	gone := t.submitIn(thread, store.Submission{Input: input, Key: "a"}, errRollback)
	t.equal(t.inbox(), []string{})
	t.equal(len(t.move(thread)), 0)
	t.is(t.db.InTx(t.ctx, func(tx driver.Tx) error { _, err := t.s.FindTurn(t.ctx, tx, gone.Turn.ID); return err }), model.ErrNotFound)

	// Committed, both writes are there, and the turn is pending.
	var sent store.Submitted
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) (err error) {
		if err := dbtest.ExecTx(t.ctx, tx, `INSERT INTO orders VALUES ('o1')`); err != nil {
			return err
		}
		if sent, err = t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Input: input, Key: "a"}); err != nil {
			return err
		}
		found, err := t.s.FindTurn(t.ctx, tx, sent.Turn.ID)
		t.equal(found, store.Found{Submitted: sent, Scope: model.Scope{"acme"}})
		return err
	}))
	a := sent.Turn
	t.equal(sent, store.Submitted{Turn: a, Created: true})
	t.equal(a, model.Turn{ID: a.ID, ThreadID: thread, Key: "a", Input: input, Status: model.TurnPending})
	t.equal(t.find(a.ID), store.Found{Submitted: sent, Scope: model.Scope{"acme"}})
	place, err := t.s.Locate(t.ctx, "", a.ID)
	t.ok(err)
	t.equal(place, store.Place{Scope: model.Scope{"acme"}, Runtime: "r1"})
	t.equal([]int{t.turns(thread), int(t.logEnd(thread))}, []int{0, 0})
	t.notClaimable(thread)
	// A repeat finds it in the inbox.
	t.equal(t.submitIn(thread, store.Submission{Key: "a"}, nil), store.Submitted{Turn: a})

	// Moved, it is an ordinary turn, with the same id.
	t.equal(t.inbox(), []string{thread})
	a.N, a.Status = 1, model.TurnQueued
	t.equal(t.move(thread), []store.Submitted{{ID: a.ID, Origin: store.OriginApp, Tenant: "acme", Turn: a, Created: true}})
	t.equal(t.inbox(), []string{})
	t.equal(t.find(a.ID).Submitted, store.Submitted{Turn: a, Created: true})
	t.equal(t.isReady(thread, "r1"), true)

	// The key works across both ways to submit.
	t.equal(t.submitIn(thread, store.Submission{Key: "a"}, nil), store.Submitted{Turn: a})
	t.equal(t.send(thread, store.Submission{Key: "a"}), store.Submitted{Turn: a})
	t.submitIn(thread, store.Submission{Key: "a2"}, nil)
	t.equal(t.send(thread, store.Submission{Key: "a2"}).Created, false)
	// And inside one transaction.
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
		first, err := t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Key: "b"})
		t.ok(err)
		again, err := t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Key: "b"})
		t.ok(err)
		t.equal([]any{first.Created, again.Created, again.Turn.ID}, []any{true, false, first.Turn.ID})
		return nil
	}))
	t.move(thread)
	t.equal(t.turns(thread), 3)

	// Steer goes to the turn that is running then, and its id leads there.
	l := t.claim(thread, "w1", long)
	t.start(l, a.ID)
	steer := t.submitIn(thread, store.Submission{Input: input, Key: "s", Mode: model.SubmitSteer}, nil)
	t.equal([]any{steer.Steered, steer.Created, steer.Turn.Status}, []any{false, true, model.TurnPending})
	moved := t.move(thread)
	t.equal([]any{moved[0].Steered, moved[0].Created, moved[0].Turn.ID}, []any{true, true, a.ID})
	found := t.find(steer.Turn.ID)
	t.equal([]any{found.Steered, found.Created, found.Turn.ID}, []any{true, true, a.ID})
	again := t.submitIn(thread, store.Submission{Input: input, Key: "s", Mode: model.SubmitSteer}, nil)
	t.equal([]any{again.Steered, again.Created, again.Turn.ID}, []any{true, false, a.ID})
	t.fenced(l, func(f store.Fenced) {
		got, err := f.TakeSteer(t.ctx, a.ID)
		t.ok(err)
		t.equal(got, input)
	})
	// If the turn ends without taking it, it is a turn with the id that the
	// submit returned.
	late := t.submitIn(thread, store.Submission{Input: input, Key: "late", Mode: model.SubmitSteer}, nil)
	t.move(thread)
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.EndTurn(t.ctx, a.ID, model.TurnDone, nil, ""))
		t.ok(f.RequeueSteer(t.ctx, a.ID))
	})
	found = t.find(late.Turn.ID)
	t.equal([]any{found.Turn.ID, found.Turn.Status, found.Created, found.Steered}, []any{late.Turn.ID, model.TurnQueued, true, false})
}

// What is in the inbox comes before what is submitted later, and is cancelled by a
// cancel that comes later.
func testInboxComesFirst(t *suite) {
	thread := t.thread("acme")
	var ids []string
	add := func(s store.Submitted) { ids = append(ids, s.Turn.ID) }
	add(t.submitIn(thread, store.Submission{Key: "1"}, nil))
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
		for range 3 {
			s, err := t.s.SubmitIn(t.ctx, tx, thread, store.Submission{})
			t.ok(err)
			add(s)
		}
		return nil
	}))
	add(t.send(thread, store.Submission{}))
	add(t.submitIn(thread, store.Submission{}, nil))
	t.move(thread)
	for i, id := range ids {
		t.equal(t.find(id).Turn.N, int64(i+1))
	}

	// A cancel of a pending turn, of a thread and of a tree gets what is there.
	cancelled := func(target model.CancelTarget, id string) {
		t.Helper()
		_, err := t.s.Cancel(t.ctx, target)
		t.ok(err)
		t.move(thread)
		t.equal(t.find(id).Turn.CancelRequested, true)
	}
	id := t.submitIn(thread, store.Submission{}, nil).Turn.ID
	cancelled(model.CancelTarget{Turn: id}, id)
	id = t.submitIn(thread, store.Submission{}, nil).Turn.ID
	cancelled(model.CancelTarget{Thread: thread}, id)
	id = t.submitIn(thread, store.Submission{}, nil).Turn.ID
	cancelled(model.CancelTarget{Tree: thread}, id)
}

// A submit decides only so many rows before its own, because the thread is locked
// meanwhile. If there are more, its own waits like them, and nothing gets out of
// order.
func testInboxBacklog(t *suite) {
	const rows = 250
	thread := t.thread("acme")
	ids := t.backlog(thread, rows)
	own, others, err := t.s.Submit(t.ctx, thread, store.Submission{Key: "last"})
	t.ok(err)
	t.equal(own, store.Submitted{ID: own.ID, Origin: store.OriginAPI, Created: true, Turn: model.Turn{ID: own.ID, ThreadID: thread, Key: "last",
		Input: []model.Message{}, Status: model.TurnPending}})
	t.equal(len(others), store.MoveRows)
	for i, o := range others {
		t.equal([]any{o.ID, o.Turn.N}, []any{ids[i], int64(i + 1)})
	}
	t.equal(len(t.decisions(own.ID)), 0)
	t.equal(t.find(own.ID).Turn, own.Turn)
	for len(t.move(thread)) > 0 {
	}
	for i, id := range append(ids, own.ID) {
		t.equal(t.find(id).Turn.N, int64(i+1))
	}
	t.equal(t.decisions(own.ID)[own.ID].Turn.Status, model.TurnQueued)
}

// backlog submits n times in one transaction of an app.
func (t *suite) backlog(thread string, n int) (ids []string) {
	t.Helper()
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
		for range n {
			s, err := t.s.SubmitIn(t.ctx, tx, thread, store.Submission{})
			if err != nil {
				return err
			}
			ids = append(ids, s.Turn.ID)
		}
		return nil
	}))
	return ids
}

func (t *suite) decisions(ids ...string) map[string]store.Submitted {
	t.Helper()
	out, err := t.s.Decisions(t.ctx, ids)
	t.ok(err)
	return out
}

// An app has submitted to a thread that a runner works on, and doesn't commit.
// Nothing waits for it.
func testSubmitInHoldsNothing(t *suite) {
	if !t.concurrent() {
		t.Skip("nothing is stored while a transaction is open")
	}
	l, turn := t.running("acme", "w1")
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun, Attempts: 1, Epoch: l.Epoch}))
	})
	in := store.Submission{Key: "k", MaxQueued: 100, Room: dbtest.Room(100)}
	thread := t.thread("acme")
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
		for _, id := range []string{l.Thread, thread} {
			if _, err := t.s.SubmitIn(t.ctx, tx, id, in); err != nil {
				return err
			}
		}
		// Far less than anything here would wait for a lock, and enough for a
		// slow machine.
		ctx, cancel := context.WithTimeout(t.ctx, 8*time.Second)
		defer cancel()
		t.ok(t.s.Fenced(ctx, l, func(f store.Fenced) error {
			_, err := f.Append(ctx, turn, "", model.NewEvent{Type: "e"})
			return err
		}))
		states, err := t.s.Renew(ctx, []model.Lease{l}, long)
		t.ok(err)
		t.equal([]bool{states[0].Lost, states[0].NotRenewed}, []bool{false, false})
		refused, _, err := t.s.Answer(ctx, l.Thread, turn, "q", json.RawMessage(`1`))
		t.ok(err)
		t.equal(refused, model.AnswerRefusal(""))
		for _, id := range []string{l.Thread, thread, t.thread("acme")} {
			sent, _, err := t.s.Submit(ctx, id, store.Submission{MaxQueued: 100, Room: dbtest.Room(100)})
			t.ok(err)
			t.equal(sent.Created, true)
		}
		t.ok(t.db.InTx(ctx, func(tx driver.Tx) error {
			_, err := t.s.SubmitIn(ctx, tx, thread, store.Submission{Key: "k", MaxQueued: 100, Room: dbtest.Room(100)}) // the same key
			return err
		}))
		t.equal(len(t.move(thread)), 1)
		_, err = t.s.Cancel(ctx, model.CancelTarget{Thread: l.Thread})
		t.ok(err)
		t.ok(t.s.Delete(ctx, thread, false))
		return nil
	}))
	// Then it counts.
	t.equal(t.move(l.Thread)[0].Turn.Status, model.TurnQueued)
	t.equal(t.move(thread)[0].Turn.Refused, true)
}

// A submit that was let in gets its turn, also if the thread or the tenant is
// full by the time it is committed. Those over the API are busy until there is
// room again.
func testCommitIsFinal(t *suite) {
	if !t.concurrent() {
		t.Skip("nothing is stored while a transaction is open")
	}
	t.s.SetLimits(2)
	for i, in := range []store.Submission{{MaxQueued: 2}, {Room: dbtest.Room(2)}, {Room: dbtest.Room(20)}} {
		most := []int{2, 2, 20}[i]
		if i == 2 {
			t.s.SetLimits(0)
		}
		tenant := fmt.Sprint("acme", i)
		thread := t.thread(tenant)
		busy := func() {
			t.Helper()
			_, _, err := t.s.Submit(t.ctx, thread, in)
			t.is(err, model.ErrBusy)
			t.is(t.db.InTx(t.ctx, func(tx driver.Tx) error {
				_, err := t.s.SubmitIn(t.ctx, tx, thread, in)
				return err
			}), model.ErrBusy)
		}
		var late []string
		t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
			for range 2 {
				sent, err := t.s.SubmitIn(t.ctx, tx, thread, in)
				if err != nil {
					return err
				}
				late = append(late, sent.Turn.ID)
			}
			for range most {
				t.send(thread, in)
			}
			busy()
			return nil
		}))
		busy()
		for _, m := range t.move(thread) {
			t.equal(m.Turn.Status, model.TurnQueued)
		}
		t.equal(t.turns(thread), most+2)
		// It is two past the limit now, so there is room after three have ended.
		l := t.claim(thread, "w1", long)
		for n := range most + 2 {
			if n < 3 {
				busy()
			}
			t.fenced(l, func(f store.Fenced) {
				head, err := f.HeadTurn(t.ctx)
				t.ok(err)
				if n >= most {
					t.equal(head.ID, late[n-most])
				}
				_, err = f.StartTurn(t.ctx, head.ID, "v1", full)
				t.ok(err)
				t.ok(f.EndTurn(t.ctx, head.ID, model.TurnDone, nil, ""))
			})
		}
		t.send(thread, in)
	}
}

// A submit is busy at once if the thread or the tenant is full, counting what is
// committed and not moved yet, and what the transaction itself has submitted.
func testSubmitInBusy(t *suite) {
	for i, in := range []store.Submission{{MaxQueued: 2}, {Room: dbtest.Room(2)}} {
		tenant := in.Room != nil // or it is the thread that is full
		thread := t.thread(fmt.Sprint("acme", i))
		other := thread
		if tenant {
			other = t.thread(fmt.Sprint("acme", i))
		}
		t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
			for _, want := range []error{nil, nil, model.ErrBusy} {
				_, err := t.s.SubmitIn(t.ctx, tx, thread, in)
				t.is(err, want)
			}
			return nil
		}))
		if tenant {
			// A submit that is refused moves nothing.
			_, _, err := t.s.Submit(t.ctx, other, in)
			t.is(err, model.ErrBusy)
			t.equal(t.inbox(), []string{thread})
		}
		t.is(t.db.InTx(t.ctx, func(tx driver.Tx) error {
			_, err := t.s.SubmitIn(t.ctx, tx, other, in)
			return err
		}), model.ErrBusy)
		t.move(thread)
	}
	// Steer needs a place too, unless a turn is running that can take it.
	l, turn := t.running("steered", "w1")
	quiet := t.thread("steered")
	in := store.Submission{Mode: model.SubmitSteer, Room: dbtest.Room(1)}
	t.is(t.db.InTx(t.ctx, func(tx driver.Tx) error { _, err := t.s.SubmitIn(t.ctx, tx, quiet, in); return err }), model.ErrBusy)
	id := t.submitIn(l.Thread, in, nil).Turn.ID
	// If that turn ends first, the input has a turn of its own.
	t.fenced(l, func(f store.Fenced) { t.ok(f.EndTurn(t.ctx, turn, model.TurnDone, nil, "")) })
	t.move(l.Thread)
	found := t.find(id)
	t.equal([]any{found.Turn.ID, found.Turn.Status, found.Steered}, []any{id, model.TurnQueued, false})
}

// The id of a submit to a deleted thread says what happened, for a while.
func testDeletedInbox(t *suite) {
	thread := t.thread("acme")
	// A thread that is deleted before its inbox is moved.
	gone := t.submitIn(thread, store.Submission{Key: "gone"}, nil).Turn.ID
	t.ok(t.s.Delete(t.ctx, thread, false))
	_, err := t.s.Locate(t.ctx, "", gone)
	t.is(err, model.ErrNotFound)
	t.move(thread)
	r := t.find(gone)
	t.equal([]any{r.Turn.ID, r.Turn.Status, r.Turn.Refused, r.Scope}, []any{gone, model.TurnFailed, true, model.Scope{"acme"}})
	t.equal(t.inbox(), []string{})
	t.ok(t.s.PurgeInbox(t.ctx, long, long))
	t.find(gone)
	t.ok(t.s.PurgeInbox(t.ctx, -long, -long))
	t.is(t.db.InTx(t.ctx, func(tx driver.Tx) error { _, err := t.s.FindTurn(t.ctx, tx, gone); return err }), model.ErrNotFound)
}

// What became no turn of its own is forgotten after a while, also on a thread
// that lives on. That while is shorter for the API. What waits is not forgotten.
func testPurgeInbox(t *suite) {
	thread := t.thread("acme")
	turn := t.submit(thread)
	// As if each had come with the key of that turn.
	uuid, now := "$1 || (100000000000 + i)", t.db.Time(time.Now())
	if t.db.Pool() != nil {
		uuid = "($1::text || (100000000000 + i))::uuid"
	}
	const repeats = 2*store.PurgeBatch + 5
	t.db.Exec(t, `WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < `+fmt.Sprint(repeats)+`)
		INSERT INTO inbox (id, thread_id, tenant, scope, input, mode, origin, created_at, decided_at, turn_id)
		SELECT `+uuid+`, $2, 'acme', 'acme/', '[]', 'queue', CASE WHEN i % 2 = 0 THEN 'api' ELSE 'app' END, $3, $3, $4 FROM n`,
		"00000000-0000-4000-8000-", thread, now, turn)
	waiting := t.submitIn(thread, store.Submission{}, nil).Turn.ID
	const repeat = "00000000-0000-4000-8000-100000000001"
	left := func() (n int) {
		t.db.Row(t, []any{&n}, `SELECT count(*) FROM inbox`)
		return n
	}
	t.ok(t.s.PurgeInbox(t.ctx, long, long))
	t.equal([]any{t.find(repeat).Turn.ID, left()}, []any{turn, repeats + 1})
	t.ok(t.s.PurgeInbox(t.ctx, long, -long))
	t.equal([]any{t.find(repeat).Turn.ID, left()}, []any{turn, (repeats+1)/2 + 1})
	t.ok(t.s.PurgeInbox(t.ctx, -long, -long))
	t.equal(left(), 1)
	t.is(t.db.InTx(t.ctx, func(tx driver.Tx) error { _, err := t.s.FindTurn(t.ctx, tx, repeat); return err }), model.ErrNotFound)
	t.equal(t.find(waiting).Turn.ID, waiting)
}

// The longest key that the inbox takes fits the turn that it becomes. If it didn't,
// the row could never be moved, and those behind it would wait forever.
func testLongKeyInInbox(t *suite) {
	in := store.Submission{Key: incompressible()[:2600], Mode: model.SubmitSteer}
	idle := t.thread("acme")
	id := t.submitIn(idle, in, nil).Turn.ID
	t.move(idle)
	t.equal(t.find(id).Turn.Status, model.TurnQueued)

	l, _ := t.running("acme", "w1")
	t.submitIn(l.Thread, in, nil)
	t.equal(t.move(l.Thread)[0].Steered, true)
}

// The id of a row in the inbox tells what became of it once it is decided, and one
// that still waits can be taken back.
func testDecisions(t *suite) {
	thread := t.thread("acme")
	a := t.submitIn(thread, store.Submission{Key: "a"}, nil).Turn.ID
	b := t.submitIn(thread, store.Submission{}, nil).Turn.ID
	withdraw := func(id string, want bool) {
		t.Helper()
		got, err := t.s.Withdraw(t.ctx, id)
		t.ok(err)
		t.equal(got, want)
	}
	withdraw(b, true)
	withdraw(b, false)
	withdraw("nonsense", false)
	// A repeat that didn't see the first, as in testRepeatedSteer.
	const repeat = "00000000-0000-4000-8000-00000000000b"
	t.db.Exec(t, `INSERT INTO inbox (id, thread_id, tenant, scope, key, input, mode, origin, created_at)
		SELECT $1, thread_id, tenant, scope, key, input, mode, origin, created_at FROM inbox WHERE id = $2`, repeat, a)
	deleted := t.thread("acme")
	gone := t.submitIn(deleted, store.Submission{}, nil).Turn.ID
	t.ok(t.s.Delete(t.ctx, deleted, false))

	ask := t.decisions
	t.equal(ask(), map[string]store.Submitted{})
	got := ask(a, b, repeat, gone, "nonsense")
	t.equal(len(got), 2)
	t.is(got[b].Refused, model.ErrNotFound)
	t.is(got["nonsense"].Refused, model.ErrNotFound)

	moved := append(t.move(thread), t.move(deleted)...)
	t.equal([]string{moved[0].ID, moved[1].ID, moved[2].ID}, []string{a, repeat, gone})
	t.is(moved[2].Refused, model.ErrNotFound)
	withdraw(a, false)
	withdraw(repeat, false)
	got = ask(a, b, repeat, gone)
	t.equal(len(got), 4)
	t.equal([]any{got[a].ID, got[a].Turn.ID, got[a].Created, got[a].Refused}, []any{a, a, true, nil})
	t.equal([]any{got[repeat].ID, got[repeat].Turn.ID, got[repeat].Created, got[repeat].Refused}, []any{repeat, a, false, nil})
	t.is(got[gone].Refused, model.ErrNotFound)
	t.equal(got[gone].Refused.Error(), moved[2].Refused.Error())

	// A row that a limit refused says so.
	t.db.Exec(t, `UPDATE inbox SET refused = 'busy', error = 'full' WHERE id = $1`, gone)
	refused := ask(gone)[gone].Refused
	t.is(refused, model.ErrBusy)
	t.equal(refused.Error(), "full")
}

// A key that somebody used between the submit and the move adds nothing, and
// the id leads to the first.
func testRepeatInInbox(t *suite) {
	if !t.concurrent() {
		t.Skip("nothing is stored while a transaction is open")
	}
	thread := t.thread("acme")
	var sent store.Submitted
	var first string
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) (err error) {
		sent, err = t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Key: "k"})
		first = t.send(thread, store.Submission{Key: "k"}).Turn.ID
		return err
	}))
	t.equal(sent.Created, true)
	moved := t.move(thread)
	t.equal([]any{moved[0].Created, moved[0].Turn.ID, t.turns(thread)}, []any{false, first, 1})
	found := t.find(sent.Turn.ID)
	t.equal([]any{found.Created, found.Turn.ID, found.Scope}, []any{false, first, model.Scope{"acme"}})
	// The same with two transactions of apps, neither of which waits.
	var one, two store.Submitted
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) (err error) {
		if one, err = t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Key: "k2"}); err != nil {
			return err
		}
		return t.db.InTx(t.ctx, func(tx driver.Tx) (err error) {
			two, err = t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Key: "k2"})
			return err
		})
	}))
	t.equal([]bool{one.Created, two.Created}, []bool{true, true})
	t.move(thread)
	t.equal([]any{t.turns(thread), t.find(two.Turn.ID).Turn.ID}, []any{2, one.Turn.ID})
	t.equal([]bool{t.find(one.Turn.ID).Created, t.find(two.Turn.ID).Created}, []bool{true, false})
	_, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: sent.Turn.ID})
	t.ok(err)
	var asked bool
	t.db.Row(t, []any{&asked}, `SELECT cancel_requested FROM turns WHERE id = $1`, first)
	t.equal(asked, true)
	t.ok(t.s.Delete(t.ctx, thread, false))
	var left int
	t.db.Row(t, []any{&left}, `SELECT count(*) FROM inbox`)
	t.equal(left, 0)
}

// A key can have both a turn and a row that waits, of an app that didn't see the
// turn. Whoever submits it again gets the turn, and adds no row.
func testRepeatBesideRow(t *suite) {
	thread := t.thread("acme")
	in := store.Submission{Key: "k"}
	first := t.send(thread, in).Turn.ID
	// SQLite can't have two transactions open at once, so the row is put there.
	row := "00000000-0000-4000-8000-00000000000c"
	t.db.Exec(t, `INSERT INTO inbox (id, thread_id, tenant, scope, key, input, mode, origin, created_at)
		SELECT $1, id, tenant, scope, 'k', '[]', 'queue', 'app', created_at FROM threads WHERE id = $2`, row, thread)
	for _, got := range []store.Submitted{t.send(thread, in), t.submitIn(thread, in, nil)} {
		t.equal([]any{got.ID, got.Created, got.Steered, got.Turn.ID}, []any{"", false, false, first})
	}
	moved := t.move(thread)
	t.equal(len(moved), 1)
	t.equal([]any{moved[0].ID, moved[0].Created, moved[0].Turn.ID, t.turns(thread)}, []any{row, false, first, 1})
}

// The id of a repeat of steer input leads to the input, also after that became a
// turn of its own because the running turn didn't take it.
func testRepeatedSteer(t *suite) {
	l, turn := t.running("acme", "w1")
	in := store.Submission{Key: "k", Mode: model.SubmitSteer}
	a := t.submitIn(l.Thread, in, nil).Turn.ID
	// The repeat didn't see the first, because both were open at once. SQLite
	// can't do that, so here the row is put there.
	b := "00000000-0000-4000-8000-00000000000b"
	t.db.Exec(t, `INSERT INTO inbox (id, thread_id, tenant, scope, key, input, mode, origin, created_at)
		SELECT $1, thread_id, tenant, scope, key, input, mode, origin, created_at FROM inbox WHERE id = $2`, b, a)
	t.move(l.Thread)
	leads := func(id, to string, created, steered bool) {
		t.Helper()
		f := t.find(id)
		t.equal([]any{f.Turn.ID, f.Created, f.Steered}, []any{to, created, steered})
	}
	leads(a, turn, true, true)
	leads(b, turn, false, true)
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.EndTurn(t.ctx, turn, model.TurnDone, nil, ""))
		t.ok(f.RequeueSteer(t.ctx, turn))
	})
	leads(a, a, true, false)
	leads(b, a, false, false)
	_, err := t.s.Cancel(t.ctx, model.CancelTarget{Turn: b})
	t.ok(err)
	var asked bool
	t.db.Row(t, []any{&asked}, `SELECT cancel_requested FROM turns WHERE id = $1`, a)
	t.equal(asked, true)
}

// Several instances decide each row once, and in the order of the commits, whether
// it comes from an app or over the API.
func testMoveRace(t *suite) {
	const threads, each = 4, 25
	ids := make([][]string, threads)
	names := make([]string, threads)
	for i := range names {
		names[i] = t.thread("acme")
	}
	var submitting, decided atomic.Int64
	submitting.Store(threads)
	in := store.Submission{Room: dbtest.Room(1000), MaxQueued: 1000}
	t.parallel(2*threads, func(i int) error {
		if i < threads {
			defer submitting.Add(-1)
			for n := range each {
				if n%2 == 0 {
					own, others, err := t.s.Submit(t.ctx, names[i], in)
					if err != nil {
						return err
					}
					ids[i] = append(ids[i], own.ID)
					if decided.Add(int64(len(others))); own.Turn.Status != model.TurnPending {
						decided.Add(1)
					}
					continue
				}
				err := t.db.InTx(t.ctx, func(tx driver.Tx) error {
					s, err := t.s.SubmitIn(t.ctx, tx, names[i], in)
					ids[i] = append(ids[i], s.Turn.ID)
					return err
				})
				if err != nil {
					return err
				}
			}
			return nil
		}
		for {
			last := submitting.Load() == 0
			waiting, err := t.s.InboxThreads(t.ctx, 2)
			if err != nil {
				return err
			}
			if last && len(waiting) == 0 {
				return nil
			}
			for _, thread := range waiting {
				out, err := t.s.MoveInbox(t.ctx, thread, 3)
				if err != nil && !errors.Is(err, store.ErrLocked) {
					return err
				}
				decided.Add(int64(len(out)))
			}
		}
	})
	t.equal(decided.Load(), int64(threads*each))
	for i, thread := range names {
		t.equal([]int{t.turns(thread), len(ids[i])}, []int{each, each})
		for n, id := range ids[i] {
			t.equal(t.find(id).Turn.N, int64(n+1))
		}
	}
}

// A submit that fails leaves the caller's transaction as it was, and what it
// does before and after still commits.
func testSubmitInFails(t *suite) {
	t.db.Exec(t, `CREATE TABLE orders (id text)`)
	thread := t.thread("acme")
	t.submit(thread)
	unknown := "00000000-0000-4000-8000-000000000000"
	for i, tc := range []struct {
		thread string
		in     store.Submission
		want   error
	}{
		{unknown, store.Submission{}, model.ErrNotFound},
		{"nonsense", store.Submission{}, model.ErrNotFound},
		{thread, store.Submission{MaxQueued: 1}, model.ErrBusy},
		{thread, store.Submission{Key: "zero\x00"}, model.ErrInvalid},
		{thread, store.Submission{Input: []model.Message{{Text: "zero\x00"}}}, model.ErrInvalid},
		{thread, store.Submission{Key: strings.Repeat("k", 1<<20)}, model.ErrInvalid},
		{thread, store.Submission{Key: incompressible()[:2601]}, model.ErrInvalid},
	} {
		t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
			t.ok(dbtest.ExecTx(t.ctx, tx, `INSERT INTO orders VALUES ('before')`))
			_, err := t.s.SubmitIn(t.ctx, tx, tc.thread, tc.in)
			t.is(err, tc.want)
			return dbtest.ExecTx(t.ctx, tx, `INSERT INTO orders VALUES ('after')`)
		}))
		var orders int
		t.db.Row(t, []any{&orders}, `SELECT count(*) FROM orders`)
		t.equal(orders, 2*(i+1))
	}
	t.equal(t.turns(thread), 1)
	_, err := t.s.SubmitIn(t.ctx, notATx{}, thread, store.Submission{})
	t.is(err, model.ErrInvalid)
	// Those that failed used up no number.
	t.submitIn(thread, store.Submission{}, nil)
	t.equal(t.move(thread)[0].Turn.N, int64(2))
}

type notATx struct{}

func (notATx) Driver() any { return nil }

// The same key from many transactions at once gives one turn, and the id of each
// that was committed leads to it. Some of them roll back.
func testSubmitInRace(t *suite) {
	thread := t.thread("acme")
	ids := make([]string, 12)
	t.parallel(len(ids), func(i int) error {
		var id string
		err := t.db.InTx(t.ctx, func(tx driver.Tx) error {
			sent, err := t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Key: "k"})
			if id = sent.Turn.ID; err == nil && i%3 == 0 {
				return errRollback
			}
			return err
		})
		if errors.Is(err, errRollback) {
			return nil
		}
		ids[i] = id
		return err
	})
	t.move(thread)
	t.equal(t.turns(thread), 1)
	var turn string
	t.db.Row(t, []any{&turn}, `SELECT id FROM turns WHERE thread_id = $1`, thread)
	for i, id := range ids {
		if i%3 != 0 {
			t.equal(t.find(id).Turn.ID, turn)
		}
	}
}

// The queue is woken when the turn is moved to it, and never by the submit.
func testSubmitInWakes(t *suite) {
	thread := t.thread("acme")
	q := t.listen()
	t.submitIn(thread, store.Submission{}, nil)
	t.equal(len(q.take()), 0)
	t.move(thread)
	t.equal(len(q.take()), 1)
}

func (t *suite) takeOutbox(redelivery time.Duration, limit int, queues ...string) []model.OutboxEntry {
	t.Helper()
	out, err := t.s.TakeOutbox(t.ctx, queues, redelivery, limit)
	t.ok(err)
	return out
}

func (t *suite) store(l model.Lease, turn string, jobs ...model.OutboxJob) {
	t.Helper()
	t.fenced(l, func(f store.Fenced) { t.ok(f.Outbox(t.ctx, turn, jobs)) })
}

func testOutbox(t *suite) {
	l, turn := t.running("acme", "w1")
	t.is(t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		t.ok(f.Outbox(t.ctx, turn, []model.OutboxJob{{Queue: "mail"}}))
		return errRollback
	}), errRollback)
	t.store(l, turn, model.OutboxJob{Queue: "mail", Kind: "send", Data: json.RawMessage(`{"n":1}`)},
		model.OutboxJob{Queue: "other"}, model.OutboxJob{Queue: "mail"}, model.OutboxJob{Queue: "log"})

	t.equal(len(t.takeOutbox(long, 10)), 0) // no queues, no jobs
	first := t.takeOutbox(long, 1, "mail", "log")
	t.equal(len(first), 1)
	e := first[0]
	t.sameJSON(e.Data, `{"n":1}`)
	e.Data = nil
	t.equal(e, model.OutboxEntry{ID: e.ID, Thread: l.Thread, Turn: turn, Attempts: 1, OutboxJob: model.OutboxJob{Queue: "mail", Kind: "send"}})
	rest := t.takeOutbox(long, 10, "mail", "log")
	t.equal(len(rest), 2)
	t.equal([]string{rest[0].Queue, rest[1].Queue}, []string{"mail", "log"}) // in the order they were stored
	t.equal(rest[0].Data, json.RawMessage(nil))
	if len(e.ID) < 32 || e.ID == rest[0].ID || rest[0].ID == rest[1].ID {
		t.Fatalf("ids %q, %q and %q; want three different ones that are long enough to be unique", e.ID, rest[0].ID, rest[1].ID)
	}
	t.equal(len(t.takeOutbox(long, 10, "mail", "log")), 0) // all are taken

	// One that failed is due again after its wait, with the same id.
	t.ok(t.s.OutboxRetry(t.ctx, e, long))
	t.equal(len(t.takeOutbox(long, 10, "mail")), 0)
	t.ok(t.s.OutboxRetry(t.ctx, e, 0))
	time.Sleep(2 * time.Millisecond)
	again := t.takeOutbox(short, 10, "mail")
	t.equal([]any{len(again), again[0].ID, again[0].Attempts}, []any{1, e.ID, 2})
	// So is one that its taker says nothing more about.
	time.Sleep(10 * short)
	again = t.takeOutbox(long, 10, "mail")
	t.equal([]any{len(again), again[0].ID, again[0].Attempts}, []any{1, e.ID, 3})

	// One that is given back unsent is due at once, and wasn't tried. Only who
	// took it last can do that.
	t.ok(t.s.OutboxReturn(t.ctx, model.OutboxEntry{ID: e.ID, Attempts: 2}))
	t.equal(len(t.takeOutbox(long, 10, "mail")), 0)
	t.ok(t.s.OutboxReturn(t.ctx, again[0]))
	again = t.takeOutbox(long, 10, "mail")
	t.equal([]any{len(again), again[0].ID, again[0].Attempts}, []any{1, e.ID, 3})
	t.ok(t.s.OutboxReturn(t.ctx, model.OutboxEntry{ID: "nonsense", Attempts: 1}))

	// One that was accepted is gone. A repeat is no error, nor is nonsense.
	for _, id := range []string{e.ID, e.ID, "nonsense", ""} {
		done := model.OutboxEntry{ID: id, Attempts: 3}
		t.ok(t.s.OutboxDone(t.ctx, done))
		t.ok(t.s.OutboxRetry(t.ctx, done, 0))
	}
	time.Sleep(2 * time.Millisecond)
	t.equal(len(t.takeOutbox(long, 10, "mail")), 0)
	var left int
	t.db.Row(t, []any{&left}, `SELECT count(*) FROM outbox`)
	t.equal(left, 3)
}

// Whoever had an entry and lost it to the next one can't remove it or
// say when it is due.
func testOutboxTakes(t *suite) {
	l, turn := t.running("acme", "w1")
	t.store(l, turn, model.OutboxJob{Queue: "mail"})
	first := t.takeOutbox(short, 1, "mail")[0]
	time.Sleep(10 * short)
	second := t.takeOutbox(long, 1, "mail")[0]
	left := func() (n int) {
		t.db.Row(t, []any{&n}, `SELECT count(*) FROM outbox`)
		return n
	}
	t.ok(t.s.OutboxDone(t.ctx, first))
	t.equal(left(), 1)
	t.ok(t.s.OutboxRetry(t.ctx, first, 0))
	time.Sleep(2 * time.Millisecond)
	t.equal(len(t.takeOutbox(long, 1, "mail")), 0)
	t.ok(t.s.OutboxDone(t.ctx, second))
	t.equal(left(), 0)
}

// A job that was committed is sent, although its thread is gone.
func testOutboxOutlives(t *suite) {
	l, turn := t.running("acme", "w1")
	t.store(l, turn, model.OutboxJob{Queue: "mail"})
	t.ok(t.s.Delete(t.ctx, l.Thread, false))
	got := t.takeOutbox(long, 10, "mail")
	t.equal([]any{len(got), got[0].Thread}, []any{1, l.Thread})
}

// Several instances take from one outbox. Each job goes to one of them.
func testOutboxTakers(t *suite) {
	const takers, jobs = 6, 60
	l, turn := t.running("acme", "w1")
	for i := range jobs {
		t.store(l, turn, model.OutboxJob{Queue: "q", Kind: fmt.Sprint(i)})
	}
	var mu sync.Mutex
	var got []string
	t.parallel(takers, func(int) error {
		// A taker that finds nothing may have met only rows that others were
		// just taking, so it asks until all are gone.
		for {
			taken, err := t.s.TakeOutbox(t.ctx, []string{"q"}, long, 7)
			mu.Lock()
			for _, e := range taken {
				got = append(got, e.ID)
			}
			n := len(got)
			mu.Unlock()
			if err != nil || n >= jobs {
				return err
			}
			if err := context.Cause(t.ctx); err != nil {
				return err
			}
		}
	})
	slices.Sort(got)
	t.equal(len(got), jobs)
	t.equal(len(slices.Compact(got)), jobs)
}
