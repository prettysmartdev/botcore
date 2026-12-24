package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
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

func testSubmitIn(t *suite) {
	t.db.Exec(t, `CREATE TABLE orders (id text)`)
	thread := t.thread("acme")
	input := []model.Message{{Role: "user", Text: "hi"}}

	// Rolled back, there is no turn and nothing to run.
	t.submitIn(thread, store.Submission{Input: input, Key: "a"}, errRollback)
	t.equal(t.turns(thread), 0)
	t.notClaimable(thread)

	// Committed, both writes are there.
	var sent store.Submitted
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) (err error) {
		if err := dbtest.ExecTx(t.ctx, tx, `INSERT INTO orders VALUES ('o1')`); err != nil {
			return err
		}
		sent, err = t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Input: input, Key: "a"})
		return err
	}))
	a := sent.Turn
	t.equal(sent, store.Submitted{Turn: a, Created: true})
	t.equal(a, model.Turn{ID: a.ID, ThreadID: thread, N: 1, Key: "a", Input: input, Status: model.TurnQueued})
	t.equal(t.isReady(thread, "r1"), true)

	// The key works across both ways to submit.
	t.equal(t.submitIn(thread, store.Submission{Key: "a"}, nil), store.Submitted{Turn: a})
	t.equal(t.send(thread, store.Submission{Key: "a"}), store.Submitted{Turn: a})
	// And inside one transaction.
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
		first, err := t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Key: "b"})
		t.ok(err)
		again, err := t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Key: "b"})
		t.ok(err)
		t.equal([]any{first.Created, again.Created, again.Turn.ID}, []any{true, false, first.Turn.ID})
		return nil
	}))
	t.equal(t.turns(thread), 2)

	// Steer goes to the running turn.
	l := t.claim(thread, "w1", long)
	t.start(l, a.ID)
	steer := t.submitIn(thread, store.Submission{Input: input, Key: "s", Steer: true}, nil)
	t.equal([]any{steer.Steered, steer.Created, steer.Turn.ID}, []any{true, true, a.ID})
	t.equal(t.submitIn(thread, store.Submission{Input: input, Key: "s", Steer: true}, nil).Created, false)
	t.fenced(l, func(f store.Fenced) {
		got, err := f.TakeSteer(t.ctx, a.ID)
		t.ok(err)
		t.equal(got, input)
	})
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
	// The number of the turn that failed wasn't used up.
	t.equal(t.submitIn(thread, store.Submission{}, nil).Turn.N, int64(2))
}

type notATx struct{}

func (notATx) Driver() any { return nil }

// The same key from many transactions at once gives one turn. Some of them
// roll back.
func testSubmitInRace(t *suite) {
	thread := t.thread("acme")
	var mu sync.Mutex
	created := 0
	t.parallel(12, func(i int) error {
		var sent store.Submitted
		err := t.db.InTx(t.ctx, func(tx driver.Tx) (err error) {
			if sent, err = t.s.SubmitIn(t.ctx, tx, thread, store.Submission{Key: "k"}); err == nil && i%3 == 0 {
				return errRollback
			}
			return err
		})
		if errors.Is(err, errRollback) {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if sent.Created {
			created++
		}
		return err
	})
	t.equal([]int{created, t.turns(thread)}, []int{1, 1})
}

// A queue that shares the transaction is woken in the caller's. Another isn't
// woken at all, because nobody here sees the commit.
func testSubmitInWakes(t *suite) {
	t.db.Exec(t, `CREATE TABLE woken (thread text)`)
	thread := t.thread("acme")
	lossy := &lossyQueue{}
	t.s.SetQueue(lossy)
	t.submitIn(thread, store.Submission{}, nil)
	t.equal(len(lossy.take()), 0)

	q := &sharingQueue{}
	t.s.SetQueue(q)
	wakes := func() (n int) {
		t.db.Row(t, []any{&n}, `SELECT count(*) FROM woken WHERE thread = $1`, thread)
		return n
	}
	t.submitIn(thread, store.Submission{}, errRollback)
	t.equal(wakes(), 0)
	t.submitIn(thread, store.Submission{}, nil)
	t.equal(wakes(), 1)
	q.fail = true
	t.ok(t.db.InTx(t.ctx, func(tx driver.Tx) error {
		if _, err := t.s.SubmitIn(t.ctx, tx, thread, store.Submission{}); err == nil {
			t.Fatal("a failed wake in the transaction must fail the submit")
		}
		return nil
	}))
	t.equal(t.turns(thread), 2)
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
	t.ok(t.s.OutboxRetry(t.ctx, e.ID, long))
	t.equal(len(t.takeOutbox(long, 10, "mail")), 0)
	t.ok(t.s.OutboxRetry(t.ctx, e.ID, 0))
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
		t.ok(t.s.OutboxDone(t.ctx, id, nil))
		t.ok(t.s.OutboxRetry(t.ctx, id, 0))
	}
	time.Sleep(2 * time.Millisecond)
	t.equal(len(t.takeOutbox(long, 10, "mail")), 0)
	var left int
	t.db.Row(t, []any{&left}, `SELECT count(*) FROM outbox`)
	t.equal(left, 3)
}

// A job that was committed is sent, although its thread is gone.
func testOutboxOutlives(t *suite) {
	l, turn := t.running("acme", "w1")
	t.store(l, turn, model.OutboxJob{Queue: "mail"})
	t.ok(t.s.Delete(t.ctx, l.Thread, false))
	got := t.takeOutbox(long, 10, "mail")
	t.equal([]any{len(got), got[0].Thread}, []any{1, l.Thread})
}

// The removal of an entry and the send are one transaction.
func testOutboxInTx(t *suite) {
	t.db.Exec(t, `CREATE TABLE jobs (id text)`)
	l, turn := t.running("acme", "w1")
	t.store(l, turn, model.OutboxJob{Queue: "mail"})
	id := t.takeOutbox(long, 1, "mail")[0].ID
	calls := 0
	send := func(end error) func(driver.Tx) error {
		return func(tx driver.Tx) error {
			calls++
			if err := dbtest.ExecTx(t.ctx, tx, `INSERT INTO jobs VALUES ($1)`, id); err != nil {
				return err
			}
			return end
		}
	}
	count := func() (sent, left int) {
		t.db.Row(t, []any{&sent, &left}, `SELECT (SELECT count(*) FROM jobs), (SELECT count(*) FROM outbox)`)
		return sent, left
	}
	t.is(t.s.OutboxDone(t.ctx, id, send(errRollback)), errRollback)
	if sent, left := count(); sent != 0 || left != 1 {
		t.Fatalf("after a failed send there are %d jobs and %d entries; want 0 and 1", sent, left)
	}
	for range 2 { // the second finds it gone
		t.ok(t.s.OutboxDone(t.ctx, id, send(nil)))
	}
	if sent, left := count(); sent != 1 || left != 0 || calls != 2 {
		t.Fatalf("there are %d jobs and %d entries after %d sends; want 1, 0 and 2", sent, left, calls)
	}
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
