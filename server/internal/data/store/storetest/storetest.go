// Package storetest is the store suite: what every implementation of
// store.Store must do. It knows nothing about the database underneath.
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// BotWriter is what the store under test must also implement. Nothing in
// Store writes a bot yet, so the suite needs a way to put one there.
type BotWriter interface {
	PutBot(ctx context.Context, name string, version int, runtime string, refs map[string]string) error
}

// Run runs the suite. open returns a store with nothing in it, which is
// also a BotWriter, and cleans up after the test it is given.
func Run(t *testing.T, open func(t *testing.T) store.Store) {
	for _, tc := range []struct {
		name string
		fn   func(*suite)
	}{
		{"CreateThread", testCreateThread},
		{"SubmitKeyAndOrder", testSubmit},
		{"SubmitBusy", testSubmitBusy},
		{"UnknownIDs", testUnknownIDs},
		{"BadValues", testBadValues},
		{"StaleOwnerCannotWrite", testStaleOwner},
		{"FencedRollsBack", testRollback},
		{"Claim", testClaim},
		{"Ready", testReady},
		{"ReadyIsFair", testReadyFair},
		{"Renew", testRenew},
		{"TurnLifecycle", testTurnLifecycle},
		{"Journal", testJournal},
		{"EventPages", testEventPages},
		{"Answer", testAnswer},
		{"CancelTurnAndThread", testCancel},
		{"CancelTree", testCancelTree},
		{"SpawnAndJoin", testSpawn},
		{"CancelChildren", testCancelChildren},
		{"Refs", testRefs},
		{"Delete", testDelete},
		{"WakeAfterCommit", testWake},
		{"StressOneOwnerNoGaps", stressOwners},
		{"StressLockOrder", stressLockOrder},
		{"StressSpawnAgainstCancel", stressSpawnCancel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			tc.fn(&suite{T: t, ctx: ctx, s: open(t)})
		})
	}
}

type suite struct {
	*testing.T
	ctx context.Context
	s   store.Store
}

const (
	long  = time.Minute
	short = time.Millisecond
)

func (t *suite) ok(err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (t *suite) is(err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got error %v; want %v", err, want)
	}
}

func (t *suite) equal(got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v; want %+v", got, want)
	}
}

// sameJSON compares by meaning, because a store may reformat JSON.
func (t *suite) sameJSON(got json.RawMessage, want string) {
	t.Helper()
	var g, w any
	t.ok(json.Unmarshal([]byte(want), &w))
	if err := json.Unmarshal(got, &g); err != nil || !reflect.DeepEqual(g, w) {
		t.Fatalf("got JSON %q; want %s", got, want)
	}
}

func (t *suite) thread(tenant string) string {
	t.Helper()
	th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: "r1"})
	t.ok(err)
	return th.ID
}

func (t *suite) submit(thread string) string {
	t.Helper()
	turn, _, err := t.s.Submit(t.ctx, thread, nil, "", 0)
	t.ok(err)
	return turn.ID
}

func (t *suite) claim(thread, owner string, ttl time.Duration) model.Lease {
	t.Helper()
	l, err := t.s.Claim(t.ctx, thread, owner, ttl)
	t.ok(err)
	if l == nil {
		t.Fatalf("thread %s is not claimable", thread)
	}
	return *l
}

func (t *suite) notClaimable(thread string) {
	t.Helper()
	l, err := t.s.Claim(t.ctx, thread, "other", long)
	t.ok(err)
	if l != nil {
		t.Fatalf("thread %s was claimed; want it not claimable", thread)
	}
}

func (t *suite) fenced(l model.Lease, fn func(store.Fenced)) {
	t.Helper()
	t.ok(t.s.Fenced(t.ctx, l, func(f store.Fenced) error { fn(f); return nil }))
}

// running makes a thread with one turn that owner is running.
func (t *suite) running(tenant, owner string) (model.Lease, string) {
	t.Helper()
	thread := t.thread(tenant)
	turn := t.submit(thread)
	l := t.claim(thread, owner, long)
	t.start(l, turn)
	return l, turn
}

func (t *suite) start(l model.Lease, turn string) {
	t.Helper()
	t.fenced(l, func(f store.Fenced) {
		_, err := f.StartTurn(t.ctx, turn, "v1", true)
		t.ok(err)
	})
}

func (t *suite) release(l model.Lease, ready bool) {
	t.Helper()
	t.fenced(l, func(f store.Fenced) { t.ok(f.Release(t.ctx, ready)) })
}

func (t *suite) spawn(l model.Lease, turn, key string) model.Thread {
	t.Helper()
	var child model.Thread
	t.fenced(l, func(f store.Fenced) {
		var err error
		child, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: key, Runtime: "r1"})
		t.ok(err)
	})
	return child
}

func (t *suite) turn(l model.Lease, id string) model.Turn {
	t.Helper()
	var turn model.Turn
	t.fenced(l, func(f store.Fenced) {
		var err error
		turn, err = f.Turn(t.ctx, id)
		t.ok(err)
	})
	return turn
}

func (t *suite) ready(limit, perTenant int, runtimes ...string) []driver.Wake {
	t.Helper()
	w, err := t.s.Ready(t.ctx, runtimes, limit, perTenant)
	t.ok(err)
	return w
}

func (t *suite) isReady(thread string, runtimes ...string) bool {
	t.Helper()
	return slices.ContainsFunc(t.ready(1000, 1000, runtimes...), func(w driver.Wake) bool { return w.Thread == thread })
}

func (t *suite) logEnd(thread string) int64 {
	t.Helper()
	_, last, err := t.s.Events(t.ctx, thread, 0, 1)
	t.ok(err)
	return last
}

// parallel runs fn(0) to fn(n-1) at once and waits for all. A failure in
// one is reported by returning it.
func (t *suite) parallel(n int, fn func(i int) error) {
	t.Helper()
	start := make(chan struct{})
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			errs[i] = fn(i)
		})
	}
	close(start)
	wg.Wait()
	t.ok(errors.Join(errs...))
}

func testCreateThread(t *suite) {
	th, err := t.s.CreateThread(t.ctx, store.NewThread{
		Scope: model.Scope{"acme", "eng", "u17"}, Labels: map[string]string{"project": "p7"}, Runtime: "r1"})
	t.ok(err)
	t.equal(th, model.Thread{ID: th.ID, RootID: th.ID, Scope: model.Scope{"acme", "eng", "u17"},
		Labels: map[string]string{"project": "p7"}, Runtime: "r1"})
	t.notClaimable(th.ID) // it has nothing to do

	_, err = t.s.CreateThread(t.ctx, store.NewThread{Runtime: "r1"})
	t.is(err, model.ErrInvalid)
	_, err = t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme"}})
	t.is(err, model.ErrInvalid)
	_, err = t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme"}, Bot: "nobody"})
	t.is(err, model.ErrNotFound)
}

func testSubmit(t *suite) {
	thread := t.thread("acme")
	input := []model.Message{{Role: "user", Text: "hi"}}
	a, created, err := t.s.Submit(t.ctx, thread, input, "a", 0)
	t.ok(err)
	t.equal(created, true)
	t.equal(a, model.Turn{ID: a.ID, ThreadID: thread, N: a.N, Key: "a", Input: input, Status: model.TurnQueued})

	b, _, err := t.s.Submit(t.ctx, thread, nil, "", 0)
	t.ok(err)
	c, _, err := t.s.Submit(t.ctx, thread, nil, "", 0) // no key never matches no key
	t.ok(err)
	if !(a.N < b.N && b.N < c.N) {
		t.Fatalf("turn numbers %d, %d, %d are not in order", a.N, b.N, c.N)
	}

	again, created, err := t.s.Submit(t.ctx, thread, nil, "a", 1) // a repeat is never busy
	t.ok(err)
	t.equal(created, false)
	t.equal(again, a)

	// The same key at once from many callers gives one turn.
	var mu sync.Mutex
	ids := map[string]int{}
	t.parallel(8, func(int) error {
		turn, created, err := t.s.Submit(t.ctx, thread, nil, "race", 0)
		mu.Lock()
		defer mu.Unlock()
		if created {
			ids[turn.ID]++
		} else {
			ids[turn.ID] += 0
		}
		return err
	})
	if len(ids) != 1 {
		t.Fatalf("one key gave %d turns", len(ids))
	}
	for _, n := range ids {
		t.equal(n, 1)
	}

	// Turns are worked on in order.
	l := t.claim(thread, "w1", long)
	for _, want := range []string{a.ID, b.ID, c.ID} {
		t.fenced(l, func(f store.Fenced) {
			head, err := f.HeadTurn(t.ctx)
			t.ok(err)
			t.equal(head.ID, want)
			t.ok(f.EndTurn(t.ctx, want, model.TurnDone, nil, ""))
		})
	}
	t.equal(t.logEnd(thread), int64(0)) // a submit writes no events
}

func testSubmitBusy(t *suite) {
	thread := t.thread("acme")
	for range 2 {
		_, _, err := t.s.Submit(t.ctx, thread, nil, "", 2)
		t.ok(err)
	}
	_, _, err := t.s.Submit(t.ctx, thread, nil, "", 2)
	t.is(err, model.ErrBusy)

	// A turn that ended makes room.
	l := t.claim(thread, "w1", long)
	t.fenced(l, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		t.ok(f.EndTurn(t.ctx, head.ID, model.TurnDone, nil, ""))
	})
	_, _, err = t.s.Submit(t.ctx, thread, nil, "", 2)
	t.ok(err)
}

func testUnknownIDs(t *suite) {
	l, turn := t.running("acme", "w1")
	_, foreign := t.running("acme", "w1")
	for _, id := range []string{"00000000-0000-0000-0000-000000000000", "nonsense", "", "x' OR 1=1 --"} {
		_, _, err := t.s.Submit(t.ctx, id, nil, "", 0)
		t.is(err, model.ErrNotFound)
		_, err = t.s.Answer(t.ctx, id, turn, "k", json.RawMessage(`1`))
		t.is(err, model.ErrNotFound)
		_, err = t.s.Answer(t.ctx, l.Thread, id, "k", json.RawMessage(`1`))
		t.is(err, model.ErrNotFound)
		t.is(t.s.Delete(t.ctx, id, false), model.ErrNotFound)
		t.is(t.s.Delete(t.ctx, id, true), model.ErrNotFound)
		_, _, err = t.s.Events(t.ctx, id, 0, 10)
		t.is(err, model.ErrNotFound)
		_, err = t.s.Peek(t.ctx, id)
		t.is(err, model.ErrNotFound)
		t.notClaimable(id)
		t.is(t.s.Fenced(t.ctx, model.Lease{Thread: id, Epoch: 1, Owner: "w1"}, nil), model.ErrLeaseLost)
		states, err := t.s.Renew(t.ctx, []model.Lease{{Thread: id, Epoch: 1, Owner: "w1"}}, long)
		t.ok(err)
		t.equal(states, []store.LeaseState{{Thread: id, Lost: true}})
		if id != "" { // empty means the field is not set
			for _, target := range []store.CancelTarget{{Turn: id}, {Thread: id}, {Tree: id}} {
				_, err = t.s.Cancel(t.ctx, target)
				t.is(err, model.ErrNotFound)
			}
		}
	}
	for _, target := range []store.CancelTarget{{}, {Turn: turn, Thread: l.Thread}} {
		_, err := t.s.Cancel(t.ctx, target)
		t.is(err, model.ErrInvalid)
	}

	// A lease on one thread gives nothing on another thread's turn.
	for _, id := range []string{foreign, "nonsense", "00000000-0000-0000-0000-000000000000"} {
		t.ok(t.s.FencedTree(t.ctx, l, func(f store.Fenced) error {
			_, err := f.Turn(t.ctx, id)
			t.is(err, model.ErrNotFound)
			_, err = f.StartTurn(t.ctx, id, "v1", true)
			t.is(err, model.ErrNotFound)
			t.is(f.ParkTurn(t.ctx, id), model.ErrNotFound)
			t.is(f.EndTurn(t.ctx, id, model.TurnDone, nil, ""), model.ErrNotFound)
			_, err = f.Step(t.ctx, id, "k")
			t.is(err, model.ErrNotFound)
			t.is(f.PutStep(t.ctx, model.Step{TurnID: id, Key: "k"}), model.ErrNotFound)
			_, err = f.Append(t.ctx, id, "", model.NewEvent{Type: "x"})
			t.is(err, model.ErrNotFound)
			t.is(f.Outbox(t.ctx, id, nil), model.ErrNotFound)
			_, _, err = f.TakeAnswer(t.ctx, id, "k")
			t.is(err, model.ErrNotFound)
			_, err = f.Spawn(t.ctx, store.NewChild{Turn: id, Key: "k", Runtime: "r1"})
			t.is(err, model.ErrNotFound)
			t.is(f.CancelChildren(t.ctx, id), model.ErrNotFound)
			t.is(f.NotifyParent(t.ctx, id), model.ErrNotFound)
			_, err = f.Children(t.ctx, []string{id})
			t.is(err, model.ErrInvalid)
			return nil
		}))
	}
}

// What the database can't store is the caller's mistake, not an internal
// error.
func testBadValues(t *suite) {
	l, turn := t.running("acme", "w1")
	_, _, err := t.s.Submit(t.ctx, l.Thread, nil, "zero\x00byte", 0)
	t.is(err, model.ErrInvalid)
	_, _, err = t.s.Submit(t.ctx, l.Thread, nil, "not utf-8 \xff", 0)
	t.is(err, model.ErrInvalid)
	t.is(t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "x", Data: json.RawMessage(`{broken`)})
		return err
	}), model.ErrInvalid)
	t.equal(t.logEnd(l.Thread), int64(0))
}

// A runner stalls, loses its lease, and then tries to commit.
func testStaleOwner(t *suite) {
	thread := t.thread("acme")
	turn := t.submit(thread)
	old := t.claim(thread, "w1", short)
	t.start(old, turn)
	time.Sleep(10 * short)

	// The lease ran out, but nobody took over: the owner may still write.
	t.fenced(old, func(f store.Fenced) {
		_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "late"})
		t.ok(err)
	})

	now := t.claim(thread, "w2", long)
	if now.Epoch <= old.Epoch {
		t.Fatalf("epoch went from %d to %d", old.Epoch, now.Epoch)
	}
	for name, l := range map[string]model.Lease{
		"old lease":              old,
		"old epoch, new owner":   {Thread: thread, Epoch: old.Epoch, Owner: "w2"},
		"new epoch, wrong owner": {Thread: thread, Epoch: now.Epoch, Owner: "w1"},
		"no owner":               {Thread: thread, Epoch: now.Epoch},
	} {
		for _, fenced := range []func(context.Context, model.Lease, func(store.Fenced) error) error{t.s.Fenced, t.s.FencedTree} {
			err := fenced(t.ctx, l, func(f store.Fenced) error {
				t.Errorf("%s: the write was let through", name)
				return nil
			})
			t.is(err, model.ErrLeaseLost)
		}
	}
	t.equal(t.logEnd(thread), int64(1))
	t.equal(t.turn(now, turn).Status, model.TurnRunning)

	// A released thread has no owner to write as, and neither does a
	// deleted one.
	t.release(now, false)
	t.is(t.s.Fenced(t.ctx, now, nil), model.ErrLeaseLost)
	t.is(t.s.Fenced(t.ctx, model.Lease{Thread: thread, Epoch: now.Epoch}, nil), model.ErrLeaseLost)
	t.ok(t.s.Delete(t.ctx, thread, false))
	t.is(t.s.Fenced(t.ctx, now, nil), model.ErrLeaseLost)
}

func testRollback(t *suite) {
	l, turn := t.running("acme", "w1")
	boom := errors.New("boom")
	var child string
	err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "x"})
		t.ok(err)
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "k", Kind: model.KindStep, State: model.StepBegun}))
		t.ok(f.SaveRefs(t.ctx, map[string]string{"a": "1"}))
		th, err := f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "c", Runtime: "r1"})
		t.ok(err)
		child = th.ID
		t.ok(f.EndTurn(t.ctx, turn, model.TurnDone, nil, ""))
		t.ok(f.Release(t.ctx, false))
		return boom
	})
	t.is(err, boom)

	_, err = t.s.Peek(t.ctx, child)
	t.is(err, model.ErrNotFound)
	t.fenced(l, func(f store.Fenced) { // still the owner
		t.equal(f.Thread().LastSeq, int64(0))
		step, err := f.Step(t.ctx, turn, "k")
		t.ok(err)
		t.equal(step, (*model.Step)(nil))
		refs, err := f.Refs(t.ctx)
		t.ok(err)
		t.equal(len(refs), 0)
	})
	t.equal(t.turn(l, turn).Status, model.TurnRunning)
}

func testClaim(t *suite) {
	thread := t.thread("acme")
	t.submit(thread)
	first := t.claim(thread, "w1", 200*time.Millisecond)
	t.equal(first.Epoch, int64(1))
	t.notClaimable(thread)
	held, err := t.s.Held(t.ctx, "w1")
	t.ok(err)
	t.equal(held, 1)

	time.Sleep(250 * time.Millisecond)
	held, err = t.s.Held(t.ctx, "w1")
	t.ok(err)
	t.equal(held, 0)
	second := t.claim(thread, "w2", long)
	t.equal(second.Epoch, int64(2))

	// Released with work left: claimable at once. Without: not at all.
	t.release(second, true)
	third := t.claim(thread, "w3", long)
	t.release(third, false)
	t.notClaimable(thread)
	t.submit(thread)
	fourth := t.claim(thread, "w4", short)
	time.Sleep(10 * short)

	// A row that another transaction has locked is skipped, not waited for.
	t.fenced(fourth, func(store.Fenced) {
		t.notClaimable(thread)
		t.equal(t.isReady(thread, "r1"), false)
	})
	t.equal(t.isReady(thread, "r1"), true)

	// Many claims at once: one wins.
	var mu sync.Mutex
	won := 0
	t.parallel(8, func(int) error {
		l, err := t.s.Claim(t.ctx, thread, "racer", long)
		if l != nil {
			mu.Lock()
			won++
			mu.Unlock()
		}
		return err
	})
	t.equal(won, 1)

	_, err = t.s.Claim(t.ctx, thread, "", long)
	t.is(err, model.ErrInvalid)
}

func testReady(t *suite) {
	thread := t.thread("acme")
	t.equal(t.isReady(thread, "r1"), false) // nothing to do
	t.submit(thread)
	t.equal(t.ready(10, 10, "r1"), []driver.Wake{{Thread: thread, Tenant: "acme"}})

	// 1: the runtime.
	t.equal(t.isReady(thread, "r2"), false)
	t.equal(t.isReady(thread), false)
	t.equal(t.isReady(thread, "r2", "r1"), true)

	// 2: marked for settling, whatever the runtime. A claim clears it.
	_, err := t.s.Cancel(t.ctx, store.CancelTarget{Thread: thread})
	t.ok(err)
	t.equal(t.isReady(thread), true)
	p, err := t.s.Peek(t.ctx, thread)
	t.ok(err)
	t.equal(p, store.Peeked{Runtime: "r1", Settle: true})
	l := t.claim(thread, "w1", long)
	t.equal(t.isReady(thread, "r1"), false) // a live lease
	p, err = t.s.Peek(t.ctx, thread)
	t.ok(err)
	t.equal(p, store.Peeked{Runtime: "r1", Owned: true})
	t.release(l, true)
	t.equal(t.isReady(thread), false)

	// 3: a lease that ran out, whatever the runtime.
	t.claim(thread, "w1", short)
	time.Sleep(10 * short)
	t.equal(t.isReady(thread), true)

	// The one that has been ready longest is first.
	older, newer := t.thread("b"), t.thread("b")
	t.submit(older)
	t.submit(newer)
	t.submit(older) // more work doesn't move it back
	var got []string
	for _, w := range t.ready(10, 10, "r1") {
		if w.Tenant == "b" {
			got = append(got, w.Thread)
		}
	}
	t.equal(got, []string{older, newer})
}

func testReadyFair(t *suite) {
	for range 20 {
		t.submit(t.thread("busy"))
	}
	t.submit(t.thread("quiet1"))
	t.submit(t.thread("quiet2"))
	count := map[string]int{}
	for _, w := range t.ready(100, 3, "r1") {
		count[w.Tenant]++
	}
	t.equal(count, map[string]int{"busy": 3, "quiet1": 1, "quiet2": 1})
	t.equal(len(t.ready(4, 3, "r1")), 4)

	// With room for one, every tenant gets its turn.
	seen := map[string]bool{}
	for range 200 {
		seen[t.ready(1, 1, "r1")[0].Tenant] = true
	}
	t.equal(len(seen), 3)
}

func testRenew(t *suite) {
	plain, _ := t.running("acme", "w1")
	cancelled, turn := t.running("acme", "w1")
	lost, _ := t.running("acme", "w1")
	t.release(lost, false)
	queued := t.thread("acme")
	t.submit(queued)
	idle := t.claim(queued, "w1", short) // its turn has not started
	time.Sleep(10 * short)

	running, err := t.s.Cancel(t.ctx, store.CancelTarget{Turn: turn})
	t.ok(err)
	t.equal(running, []store.RunningTurn{{Thread: cancelled.Thread, Turn: turn, Owner: "w1"}})
	_, err = t.s.Cancel(t.ctx, store.CancelTarget{Thread: queued})
	t.ok(err)

	stale := plain
	stale.Epoch--
	states, err := t.s.Renew(t.ctx, []model.Lease{plain, cancelled, lost, stale, idle}, long)
	t.ok(err)
	t.equal(states, []store.LeaseState{
		{Thread: plain.Thread},
		{Thread: cancelled.Thread, CancelledTurn: turn},
		{Thread: lost.Thread, Lost: true},
		{Thread: plain.Thread, Lost: true},
		{Thread: queued},
	})
	t.notClaimable(queued) // the lease had run out, and is live again

	states, err = t.s.Renew(t.ctx, nil, long)
	t.ok(err)
	t.equal(len(states), 0)
}

func testTurnLifecycle(t *suite) {
	thread := t.thread("acme")
	first, second := t.submit(thread), t.submit(thread)
	l := t.claim(thread, "w1", long)
	t.fenced(l, func(f store.Fenced) {
		t.is(f.ParkTurn(t.ctx, first), model.ErrInvalid) // not running
		n, err := f.StartTurn(t.ctx, first, "v1", true)
		t.ok(err)
		t.equal(n, 1)
		n, err = f.StartTurn(t.ctx, first, "v1", true)
		t.ok(err)
		t.equal(n, 2)
	})
	turn := t.turn(l, first)
	t.equal([]any{turn.Status, turn.Attempts, turn.RuntimeVersion, turn.CanPark}, []any{model.TurnRunning, 2, "v1", true})
	p, err := t.s.Peek(t.ctx, thread)
	t.ok(err)
	t.equal(p, store.Peeked{Runtime: "r1", RuntimeVersion: "v1", Owned: true})

	// One turn at a time.
	t.is(t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		_, err := f.StartTurn(t.ctx, second, "v1", true)
		return err
	}), model.ErrInvalid)

	t.fenced(l, func(f store.Fenced) {
		t.ok(f.ParkTurn(t.ctx, first))
		head, err := f.HeadTurn(t.ctx) // a parked turn stays ahead of the queue
		t.ok(err)
		t.equal([]any{head.ID, head.Status, head.Attempts}, []any{first, model.TurnParked, 0})
		n, err := f.StartTurn(t.ctx, first, "v1", true)
		t.ok(err)
		t.equal(n, 1)
		t.is(f.EndTurn(t.ctx, first, model.TurnParked, nil, ""), model.ErrInvalid)
		t.ok(f.EndTurn(t.ctx, first, model.TurnFailed, json.RawMessage(`{"a":1}`), "it broke"))
		t.is(f.EndTurn(t.ctx, first, model.TurnDone, nil, ""), model.ErrInvalid)
		_, err = f.StartTurn(t.ctx, first, "v1", true)
		t.is(err, model.ErrInvalid)
		t.ok(f.EndTurn(t.ctx, second, model.TurnCancelled, nil, ""))
		head, err = f.HeadTurn(t.ctx)
		t.ok(err)
		t.equal(head, (*model.Turn)(nil))
	})
	turn = t.turn(l, first)
	t.equal([]any{turn.Status, turn.Error}, []any{model.TurnFailed, "it broke"})
	t.sameJSON(turn.Result, `{"a":1}`)
}

func testJournal(t *suite) {
	l, turn := t.running("acme", "w1")
	step := model.Step{TurnID: turn, Key: "pay", Kind: model.KindStep, Effect: model.EffectOnce,
		State: model.StepBegun, Attempts: 1, Epoch: l.Epoch}
	t.fenced(l, func(f store.Fenced) {
		got, err := f.Step(t.ctx, turn, "pay")
		t.ok(err)
		t.equal(got, (*model.Step)(nil))
		t.ok(f.PutStep(t.ctx, step))
	})
	t.fenced(l, func(f store.Fenced) {
		got, err := f.Step(t.ctx, turn, "pay")
		t.ok(err)
		t.equal(*got, step)
		step.State, step.Attempts, step.Value = model.StepDone, 2, json.RawMessage(`"ok"`)
		t.ok(f.PutStep(t.ctx, step))
		got, err = f.Step(t.ctx, turn, "pay")
		t.ok(err)
		t.equal(*got, step)
		t.ok(f.Outbox(t.ctx, turn, []model.OutboxJob{{Queue: "q", Kind: "k", Data: json.RawMessage(`{}`)}, {Queue: "q"}}))
	})
}

func testEventPages(t *suite) {
	l, turn := t.running("acme", "w1")
	t.fenced(l, func(f store.Fenced) {
		last, err := f.Append(t.ctx, turn, "s1", model.NewEvent{Type: "a", ID: "e1", Data: json.RawMessage(`{"n":1}`)}, model.NewEvent{Type: "b"})
		t.ok(err)
		t.equal(last, int64(2))
		last, err = f.Append(t.ctx, "", "", model.NewEvent{Type: "c"})
		t.ok(err)
		t.equal(last, int64(3))
		last, err = f.Append(t.ctx, turn, "") // nothing to add
		t.ok(err)
		t.equal(last, int64(3))
	})
	page, last, err := t.s.Events(t.ctx, l.Thread, 0, 2)
	t.ok(err)
	t.equal(last, int64(3))
	t.equal(len(page), 2)
	e := page[0]
	t.sameJSON(e.Data, `{"n":1}`)
	if age := time.Since(e.Time); age < -time.Hour || age > time.Hour {
		t.Fatalf("event time %v", e.Time)
	}
	e.Data, e.Time = nil, time.Time{}
	t.equal(e, model.Event{ThreadID: l.Thread, Seq: 1, TurnID: turn, StepKey: "s1", Type: "a", ID: "e1"})
	page, last, err = t.s.Events(t.ctx, l.Thread, 2, 10)
	t.ok(err)
	t.equal([]any{len(page), page[0].Seq, page[0].Type, page[0].TurnID, last}, []any{1, int64(3), "c", "", int64(3)})
	page, last, err = t.s.Events(t.ctx, l.Thread, 3, 10)
	t.ok(err)
	t.equal([]any{len(page), last}, []any{0, int64(3)})
}

func testAnswer(t *suite) {
	l, turn := t.running("acme", "w1")
	_, err := t.s.Answer(t.ctx, l.Thread, turn, "q", json.RawMessage(`"yes"`))
	t.is(err, model.ErrNotFound) // not asked yet
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "work", Kind: model.KindStep, State: model.StepBegun}))
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun}))
		_, found, err := f.TakeAnswer(t.ctx, turn, "q")
		t.ok(err)
		t.equal(found, false)
		t.ok(f.ParkTurn(t.ctx, turn))
		t.ok(f.Release(t.ctx, false))
	})
	t.notClaimable(l.Thread)

	_, err = t.s.Answer(t.ctx, l.Thread, turn, "work", json.RawMessage(`1`))
	t.is(err, model.ErrNotFound) // a step, but not a question
	_, err = t.s.Answer(t.ctx, t.thread("acme"), turn, "q", json.RawMessage(`1`))
	t.is(err, model.ErrNotFound) // another thread's question
	_, err = t.s.Answer(t.ctx, l.Thread, turn, "q", nil)
	t.is(err, model.ErrInvalid)
	t.notClaimable(l.Thread)

	first, err := t.s.Answer(t.ctx, l.Thread, turn, "q", json.RawMessage(`"yes"`))
	t.ok(err)
	t.equal(first, true)
	first, err = t.s.Answer(t.ctx, l.Thread, turn, "q", json.RawMessage(`"no"`))
	t.ok(err)
	t.equal(first, false)

	l = t.claim(l.Thread, "w2", long)
	for range 2 { // a rerun reads the same answer
		t.fenced(l, func(f store.Fenced) {
			got, found, err := f.TakeAnswer(t.ctx, turn, "q")
			t.ok(err)
			t.equal(found, true)
			t.sameJSON(got, `"yes"`)
		})
	}
	t.equal(t.logEnd(l.Thread), int64(0))
}

func testCancel(t *suite) {
	l, first := t.running("acme", "w1")
	second := t.submit(l.Thread)

	// One turn, which is queued: its neighbours are left alone.
	running, err := t.s.Cancel(t.ctx, store.CancelTarget{Turn: second})
	t.ok(err)
	t.equal(len(running), 0)
	t.equal(t.turn(l, first).CancelRequested, false)
	t.equal(t.turn(l, second).CancelRequested, true)
	t.equal(t.turn(l, second).Status, model.TurnQueued) // it ends nothing

	// The whole thread, twice.
	for range 2 {
		running, err = t.s.Cancel(t.ctx, store.CancelTarget{Thread: l.Thread})
		t.ok(err)
		t.equal(running, []store.RunningTurn{{Thread: l.Thread, Turn: first, Owner: "w1"}})
	}
	t.equal(t.turn(l, first).CancelRequested, true)

	// A parked turn has no runner, and its thread becomes ready.
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.ParkTurn(t.ctx, first))
		t.ok(f.Release(t.ctx, false))
	})
	t.equal(t.isReady(l.Thread), false)
	running, err = t.s.Cancel(t.ctx, store.CancelTarget{Turn: first})
	t.ok(err)
	t.equal(len(running), 0)
	t.equal(t.isReady(l.Thread), true)

	// Turns that have ended are not marked, and wake nothing.
	l = t.claim(l.Thread, "w2", long)
	t.fenced(l, func(f store.Fenced) {
		t.ok(f.EndTurn(t.ctx, first, model.TurnCancelled, nil, ""))
		t.ok(f.EndTurn(t.ctx, second, model.TurnCancelled, nil, ""))
		t.ok(f.Release(t.ctx, false))
	})
	for _, target := range []store.CancelTarget{{Turn: first}, {Thread: l.Thread}, {Tree: l.Thread}} {
		_, err = t.s.Cancel(t.ctx, target)
		t.ok(err)
	}
	t.notClaimable(l.Thread)
	t.equal(t.logEnd(l.Thread), int64(0))
}

func testCancelTree(t *suite) {
	root, rootTurn := t.running("acme", "w1")
	mid := t.spawn(root, rootTurn, "mid")
	midLease := t.claim(mid.ID, "w2", long)
	var midTurn string
	t.fenced(midLease, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		midTurn = head.ID
		_, err = f.StartTurn(t.ctx, midTurn, "v1", true)
		t.ok(err)
	})
	leaf := t.spawn(midLease, midTurn, "leaf")
	t.equal([]any{leaf.Depth, leaf.ParentID, leaf.RootID}, []any{2, mid.ID, root.Thread})

	// From the middle: the root is not touched.
	running, err := t.s.Cancel(t.ctx, store.CancelTarget{Tree: mid.ID})
	t.ok(err)
	t.equal(running, []store.RunningTurn{{Thread: mid.ID, Turn: midTurn, Owner: "w2"}})
	t.equal(t.turn(root, rootTurn).CancelRequested, false)
	t.equal(t.isReady(leaf.ID), true) // marked for settling, so no runtime needed

	running, err = t.s.Cancel(t.ctx, store.CancelTarget{Tree: root.Thread})
	t.ok(err)
	t.equal(len(running), 2)
	t.equal(t.turn(root, rootTurn).CancelRequested, true)
	for _, id := range []string{root.Thread, mid.ID, leaf.ID} {
		t.equal(t.logEnd(id), int64(0))
	}
}

func testSpawn(t *suite) {
	th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme", "eng"}, Labels: map[string]string{"p": "7"}, Runtime: "r1"})
	t.ok(err)
	turn := t.submit(th.ID)
	l := t.claim(th.ID, "w1", long)
	t.start(l, turn)

	input := []model.Message{{Role: "user", Text: "go"}}
	var a model.Thread
	t.fenced(l, func(f store.Fenced) {
		a, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "a", Runtime: "r2", Input: input, Refs: map[string]string{"dir": "x"}})
		t.ok(err)
	})
	t.equal(a, model.Thread{ID: a.ID, Scope: th.Scope, Labels: th.Labels, Runtime: "r2", ParentID: th.ID, RootID: th.ID, Depth: 1})
	b := t.spawn(l, turn, "b")
	t.is(t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		_, err := f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: "a", Runtime: "r1"})
		return err
	}), model.ErrInvalid)

	stranger := t.thread("acme")
	t.fenced(l, func(f store.Fenced) {
		children, threads, err := f.TreeSize(t.ctx)
		t.ok(err)
		t.equal([]int{children, threads}, []int{2, 3})
		got, err := f.Children(t.ctx, []string{b.ID, a.ID})
		t.ok(err)
		t.equal(got, []model.ChildResult{{ThreadID: b.ID, Status: model.TurnQueued}, {ThreadID: a.ID, Status: model.TurnQueued}})
		_, err = f.Children(t.ctx, []string{a.ID, stranger})
		t.is(err, model.ErrInvalid)
		// The parent waits for its children.
		t.ok(f.ParkTurn(t.ctx, turn))
		t.ok(f.Release(t.ctx, false))
	})
	t.notClaimable(th.ID)

	// The child has its input and refs. Later turns don't change its result.
	al := t.claim(a.ID, "w2", long)
	later := t.submit(a.ID)
	t.fenced(al, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		t.equal(head.Input, input)
		refs, err := f.Refs(t.ctx)
		t.ok(err)
		t.equal(refs, map[string]model.Ref{"dir": {Value: "x"}})
		t.ok(f.EndTurn(t.ctx, head.ID, model.TurnFailed, json.RawMessage(`1`), "no luck"))
		t.ok(f.EndTurn(t.ctx, later, model.TurnDone, json.RawMessage(`2`), ""))
		t.ok(f.NotifyParent(t.ctx, head.ID))
		t.ok(f.Release(t.ctx, false))
	})

	l = t.claim(th.ID, "w3", long) // the child's end made it ready
	t.fenced(l, func(f store.Fenced) {
		got, err := f.Children(t.ctx, []string{a.ID})
		t.ok(err)
		t.equal(got, []model.ChildResult{{ThreadID: a.ID, Status: model.TurnFailed, Result: json.RawMessage(`1`), Error: "no luck"}})
		t.ok(f.NotifyParent(t.ctx, turn)) // a root has nobody to tell
	})
}

func testCancelChildren(t *suite) {
	l, turn := t.running("acme", "w1")
	mine := t.spawn(l, turn, "a")
	next := t.submit(l.Thread)
	other := t.spawn(l, next, "a") // spawned by another turn

	if err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error { return f.CancelChildren(t.ctx, turn) }); err == nil {
		t.Fatal("CancelChildren worked without FencedTree")
	}
	t.ok(t.s.FencedTree(t.ctx, l, func(f store.Fenced) error { return f.CancelChildren(t.ctx, turn) }))
	for id, want := range map[string]bool{mine.ID: true, other.ID: false} {
		t.equal(t.isReady(id), want)
		cl := t.claim(id, "w2", long)
		t.fenced(cl, func(f store.Fenced) {
			head, err := f.HeadTurn(t.ctx)
			t.ok(err)
			t.equal([]any{head.CancelRequested, head.Status}, []any{want, model.TurnQueued})
		})
	}
}

func testRefs(t *suite) {
	bots, ok := t.s.(BotWriter)
	if !ok {
		t.Fatal("the store under test must implement storetest.BotWriter")
	}
	t.ok(bots.PutBot(t.ctx, "helper", 1, "r-old", map[string]string{"model": "old"}))
	t.ok(bots.PutBot(t.ctx, "helper", 2, "r-new", map[string]string{"model": "m", "skills": "s"}))
	th, err := t.s.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{"acme"}, Bot: "helper"})
	t.ok(err)
	t.equal(th.Runtime, "r-new")
	// The thread keeps the version it started with.
	t.ok(bots.PutBot(t.ctx, "helper", 3, "r3", map[string]string{"model": "newest"}))

	turn := t.submit(th.ID)
	l := t.claim(th.ID, "w1", long)
	t.fenced(l, func(f store.Fenced) {
		_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "x"}, model.NewEvent{Type: "y"})
		t.ok(err)
		t.ok(f.SaveRefs(t.ctx, map[string]string{"model": "mine", "big": strings.Repeat("x", model.MaxRefBytes)}))
		t.ok(f.SaveRefs(t.ctx, nil))
		_, err = f.Append(t.ctx, turn, "", model.NewEvent{Type: "z"})
		t.ok(err)
		t.ok(f.SaveRefs(t.ctx, map[string]string{"big": ""}))
		t.is(f.SaveRefs(t.ctx, map[string]string{"big": strings.Repeat("x", model.MaxRefBytes+1)}), model.ErrInvalid)
		refs, err := f.Refs(t.ctx)
		t.ok(err)
		t.equal(refs, map[string]model.Ref{"model": {Value: "mine", Seq: 2}, "skills": {Value: "s"}, "big": {Seq: 3}})
	})
}

func testDelete(t *suite) {
	root, turn := t.running("acme", "w1")
	child := t.spawn(root, turn, "a")
	cl := t.claim(child.ID, "w2", long)
	var leaf model.Thread
	t.fenced(cl, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: head.ID, Key: "k", Kind: model.KindStep, State: model.StepBegun}))
		t.ok(f.SaveRefs(t.ctx, map[string]string{"a": "b"}))
		t.ok(f.Outbox(t.ctx, head.ID, []model.OutboxJob{{Queue: "q"}}))
		_, err = f.Append(t.ctx, head.ID, "", model.NewEvent{Type: "x"})
		t.ok(err)
		leaf, err = f.Spawn(t.ctx, store.NewChild{Turn: head.ID, Key: "leaf", Runtime: "r1"})
		t.ok(err)
	})
	t.is(t.s.Delete(t.ctx, root.Thread, false), model.ErrHasChildren)
	t.is(t.s.Delete(t.ctx, child.ID, false), model.ErrHasChildren)
	t.ok(t.s.Delete(t.ctx, leaf.ID, false))

	bystander := t.thread("acme")
	t.ok(t.s.Delete(t.ctx, root.Thread, true))
	for _, id := range []string{root.Thread, child.ID, leaf.ID} {
		_, _, err := t.s.Events(t.ctx, id, 0, 1)
		t.is(err, model.ErrNotFound)
	}
	t.equal(t.logEnd(bystander), int64(0))
	t.is(t.s.Fenced(t.ctx, root, nil), model.ErrLeaseLost)
}

// lossyQueue records the wakes it gets, and fails every one.
type lossyQueue struct {
	mu    sync.Mutex
	wakes []driver.Wake
	tx    bool
}

func (q *lossyQueue) Info() driver.QueueInfo                      { return driver.QueueInfo{Name: "lossy"} }
func (q *lossyQueue) Run(context.Context, int, driver.Next) error { return nil }
func (q *lossyQueue) Wake(_ context.Context, tx driver.Tx, w driver.Wake) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.wakes = append(q.wakes, w)
	q.tx = q.tx || tx != nil
	return errors.New("lost")
}

func (q *lossyQueue) take() []driver.Wake {
	q.mu.Lock()
	defer q.mu.Unlock()
	w := q.wakes
	q.wakes = nil
	return w
}

func testWake(t *suite) {
	q := &lossyQueue{}
	t.s.SetQueue(q)
	woken := func(what string, threads ...string) {
		t.Helper()
		var want []driver.Wake
		for _, id := range threads {
			want = append(want, driver.Wake{Thread: id, Tenant: "acme"})
		}
		if got := q.take(); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s woke %v; want %v", what, got, want)
		}
	}
	thread := t.thread("acme")
	woken("CreateThread")
	turn := t.submit(thread) // stored, although the wake fails
	woken("Submit", thread)
	_, _, err := t.s.Submit(t.ctx, thread, nil, "", 1)
	t.is(err, model.ErrBusy)
	woken("a refused Submit")
	l := t.claim(thread, "w1", long)
	t.start(l, turn)
	woken("Claim and StartTurn")

	child := t.spawn(l, turn, "a")
	woken("Spawn", child.ID)
	t.ok(t.s.FencedTree(t.ctx, l, func(f store.Fenced) error { return f.CancelChildren(t.ctx, turn) }))
	woken("CancelChildren", child.ID)
	cl := t.claim(child.ID, "w2", long)
	t.fenced(cl, func(f store.Fenced) {
		head, err := f.HeadTurn(t.ctx)
		t.ok(err)
		t.ok(f.EndTurn(t.ctx, head.ID, model.TurnDone, nil, ""))
		t.ok(f.NotifyParent(t.ctx, head.ID))
	})
	woken("NotifyParent", thread)
	t.release(cl, true)
	woken("Release with work", child.ID)

	t.fenced(l, func(f store.Fenced) {
		t.ok(f.PutStep(t.ctx, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun}))
	})
	for _, want := range [][]string{{thread}, nil} { // the second answer changes nothing
		_, err = t.s.Answer(t.ctx, thread, turn, "q", json.RawMessage(`1`))
		t.ok(err)
		woken("Answer", want...)
	}
	_, err = t.s.Cancel(t.ctx, store.CancelTarget{Tree: thread})
	t.ok(err)
	woken("Cancel", thread) // the child's turn has ended
	t.is(t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
		t.ok(f.Release(t.ctx, true))
		return model.ErrInvalid
	}), model.ErrInvalid)
	woken("a rolled back transaction")
	t.release(l, false)
	woken("Release without work")
	t.equal(q.tx, false)
}
