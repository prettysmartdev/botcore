package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// standstill is how long nothing may move in a stress test. A round takes a second
// or two on a slow machine, and two that wait for each other wait for ever.
const standstill = time.Minute

var errStandstill = fmt.Errorf("nothing has moved for %v", standstill)

// runStress runs the tests that race with themselves, one after the other. The rest
// of the suite is parallel, so Go starts it when these are done, and nothing else of
// the suite takes the machine from them. How long one takes is no failure, however
// slow the machine is; only a standstill is.
func runStress(t *testing.T, open func(t *testing.T) *dbtest.DB) {
	for _, tc := range []struct {
		name string
		fn   func(*suite)
	}{
		{"StressFeed", stressFeed},
		{"StressOneOwnerNoGaps", stressOwners},
		{"StressLockOrder", stressLockOrder},
		{"StressSpawnAgainstCancel", stressSpawnCancel},
		{"StressTreeLimit", stressTreeLimit},
		{"StressOwnThread", stressOwnThread},
		{"StressOwnThreadDelete", stressOwnThreadDelete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			still := time.AfterFunc(standstill, func() { cancel(errStandstill) })
			defer still.Stop()
			db := open(t)
			suite := &suite{T: t, ctx: ctx, s: db.Store, db: db, ids: dbtest.IDs, still: still}
			suite.ok(db.Migrate(ctx))
			tc.fn(suite)
		})
	}
}

// progress says that a stress test has moved. Any goroutine may call it.
func (t *suite) progress() { t.still.Reset(standstill) }

// mark is what the stress workers write in each event.
type mark struct {
	Epoch int64
	Owner string
}

// stressOwners races 8 workers over 60 threads with 5 turns each. Some
// claims get a lease so short that others take the thread over while its
// owner is still writing. The log must then read as if one owner at a time
// had written it: no gaps, epochs that never go back, one owner for each,
// and turns in order.
func stressOwners(t *suite) {
	const workers, threads, turns = 8, 60, 5
	ids := make([]string, threads)
	order := make([][]string, threads)
	for i := range ids {
		ids[i] = t.thread(fmt.Sprintf("tenant%d", i%7))
	}
	var ended, lost atomic.Int64

	t.parallel(workers+4, func(w int) error {
		if w >= workers { // submitters, each with a quarter of the threads
			for n := range turns {
				for i := w - workers; i < threads; i += 4 {
					sent, err := dbtest.Submit(t.ctx, t.s, ids[i], store.Submission{Key: fmt.Sprint(n)})
					if err != nil {
						return err
					}
					order[i] = append(order[i], sent.Turn.ID)
				}
			}
			return nil
		}
		me := fmt.Sprintf("w%d", w)
		for ended.Load() < threads*turns {
			wakes, err := t.s.Ready(t.ctx, []store.RuntimeVersion{{Name: "r1", Version: "v1"}}, nil, 8, 2)
			if err != nil {
				return err
			}
			if len(wakes) == 0 {
				time.Sleep(time.Millisecond)
			}
			for _, wake := range wakes {
				ttl := long
				if rand.IntN(4) == 0 {
					ttl = 2 * time.Millisecond
				}
				l, err := t.s.Claim(t.ctx, wake.Thread, me, ttl)
				if err != nil {
					return err
				}
				if l == nil {
					continue
				}
				err = work(t, *l, &ended)
				if errors.Is(err, model.ErrLeaseLost) {
					lost.Add(1)
				} else if err != nil {
					return err
				}
			}
		}
		return nil
	})
	t.Logf("%d leases were lost to a takeover", lost.Load())

	for i, id := range ids {
		events, last, err := t.s.Events(t.ctx, id, 0, 1<<20)
		t.ok(err)
		t.equal(int64(len(events)), last)
		owners := map[int64]string{}
		var epoch int64
		var done []string
		for n, e := range events {
			t.equal(e.Seq, int64(n+1))
			var m mark
			t.ok(json.Unmarshal(e.Data, &m))
			if m.Epoch < epoch {
				t.Fatalf("thread %s: event %d has epoch %d after epoch %d", id, e.Seq, m.Epoch, epoch)
			}
			epoch = m.Epoch
			if o, ok := owners[epoch]; ok && o != m.Owner {
				t.Fatalf("thread %s: epoch %d was written by %s and %s", id, epoch, o, m.Owner)
			}
			owners[epoch] = m.Owner
			if len(done) < turns && e.TurnID != order[i][len(done)] {
				t.Fatalf("thread %s: event %d is for the wrong turn", id, e.Seq)
			}
			if e.Type == "end" {
				done = append(done, e.TurnID)
			}
		}
		t.equal(done, order[i])
	}
}

// work runs the turns of a claimed thread until there are none, each in
// three transactions with several calls appending at once.
func work(t *suite, l model.Lease, ended *atomic.Int64) error {
	data, err := json.Marshal(mark{l.Epoch, l.Owner})
	if err != nil {
		return err
	}
	for {
		var turn string
		if err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
			head, err := f.HeadTurn(t.ctx)
			if err != nil {
				return err
			}
			if head == nil {
				return f.Release(t.ctx, false)
			}
			turn = head.ID
			if _, err := f.StartTurn(t.ctx, turn, "v1", full); err != nil {
				return err
			}
			_, err = f.Append(t.ctx, turn, "", model.NewEvent{Type: "start", Data: data})
			return err
		}); err != nil || turn == "" {
			return err
		}
		errs := make([]error, 3)
		var wg sync.WaitGroup
		for i := range errs {
			wg.Go(func() {
				errs[i] = t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
					e := model.NewEvent{Type: "step", Data: data}
					_, err := f.Append(t.ctx, turn, fmt.Sprint(i), e, e)
					return err
				})
			})
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			return err
		}
		if err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
			if _, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "end", Data: data}); err != nil {
				return err
			}
			return f.EndTurn(t.ctx, turn, model.TurnDone, nil, "")
		}); err != nil {
			return err
		}
		ended.Add(1)
		t.progress()
	}
}

// stressLockOrder ends a parent, which cancels its children, while every
// child ends and tells the parent, the whole tree is cancelled, and all the
// leases are renewed. Each needs threads that others have, and none may hold one
// while it waits for another, or they deadlock.
func stressLockOrder(t *suite) {
	const rounds, children = 150, 4
	for round := range rounds {
		t.progress()
		parent, turn := t.running("acme", "w1")
		if round%2 == 0 { // it can't park, so the children queue turns on it
			t.fenced(parent, func(f store.Fenced) {
				_, err := f.StartTurn(t.ctx, turn, "v1", bare)
				t.ok(err)
			})
		}
		leases := []model.Lease{parent}
		turns := make([]string, children)
		for i := range children {
			child := t.spawn(parent, turn, fmt.Sprint(i))
			l := t.claim(child.ID, "w1", long)
			t.fenced(l, func(f store.Fenced) {
				head, err := f.HeadTurn(t.ctx)
				t.ok(err)
				turns[i] = head.ID
			})
			leases = append(leases, l)
		}
		t.parallel(children+3, func(i int) error {
			switch i {
			case children:
				return t.s.FencedTree(t.ctx, parent, func(f store.Fenced) error {
					if err := f.CancelChildren(t.ctx, turn); err != nil {
						return err
					}
					return f.EndTurn(t.ctx, turn, model.TurnDone, nil, "")
				})
			case children + 1:
				_, err := t.s.Cancel(t.ctx, model.CancelTarget{Tree: parent.Thread})
				return err
			case children + 2:
				_, err := t.s.Renew(t.ctx, leases, long)
				return err
			}
			return t.s.FencedTree(t.ctx, leases[i+1], func(f store.Fenced) error {
				if err := f.EndTurn(t.ctx, turns[i], model.TurnDone, nil, ""); err != nil {
					return err
				}
				return f.NotifyParent(t.ctx, turns[i])
			})
		})
	}
}

// stressSpawnCancel spawns children while the tree, or the turn's children,
// are cancelled. A child that was stored before the cancel must be
// cancelled by it.
func stressSpawnCancel(t *suite) {
	for round := range 40 {
		t.progress()
		parent, turn := t.running("acme", "w1")
		var mu sync.Mutex
		var before []string // spawned before the cancel took effect
		t.parallel(5, func(i int) error {
			if i == 4 {
				time.Sleep(time.Duration(rand.IntN(4000)) * time.Microsecond)
				if round%2 == 0 {
					_, err := t.s.Cancel(t.ctx, model.CancelTarget{Tree: parent.Thread})
					return err
				}
				return t.s.FencedTree(t.ctx, parent, func(f store.Fenced) error {
					if err := f.CancelChildren(t.ctx, turn); err != nil {
						return err
					}
					_, err := f.Append(t.ctx, turn, "", model.NewEvent{Type: "cancelled"})
					return err
				})
			}
			for n := range 4 {
				var id string
				var after bool
				if err := t.s.Fenced(t.ctx, parent, func(f store.Fenced) error {
					// Under the thread's lock, this says which came first.
					own, err := f.Turn(t.ctx, turn)
					if err != nil {
						return err
					}
					after = own.CancelRequested || f.Thread().LastSeq > 0
					child, err := f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: fmt.Sprint(i, n), Runtime: "r1"})
					id = child.ID
					return err
				}); err != nil {
					return err
				}
				if !after {
					mu.Lock()
					before = append(before, id)
					mu.Unlock()
				}
			}
			return nil
		})
		for _, id := range before {
			l := t.claim(id, "w2", long)
			t.fenced(l, func(f store.Fenced) {
				head, err := f.HeadTurn(t.ctx)
				t.ok(err)
				if !head.CancelRequested {
					t.Fatalf("round %d: child %s was spawned before the cancel, and missed it", round, id)
				}
			})
		}
	}
}

// stressTreeLimit lets the children of one root spawn at once, each only if
// the tree has room, as the engine does. Nobody locks the tree for that, so each
// may add one too many, and no more. How many children a thread has is exact,
// however many calls spawn for it at once. Meanwhile the root ends children, the
// tree is cancelled, leases are renewed, children tell their parent, and one is
// deleted.
func stressTreeLimit(t *suite) {
	const rounds, children, limit, each = 40, 6, 16, 3
	for range rounds {
		t.progress()
		root, rootTurn := t.running("acme", "w1")
		leases := []model.Lease{root}
		turns := []string{rootTurn}
		for i := range children {
			child := t.spawn(root, rootTurn, fmt.Sprint(i))
			l := t.claim(child.ID, "w1", long)
			t.fenced(l, func(f store.Fenced) {
				head, err := f.HeadTurn(t.ctx)
				t.ok(err)
				turns = append(turns, head.ID)
			})
			leases = append(leases, l)
		}
		doomed := t.spawn(root, rootTurn, "doomed")

		var spawned atomic.Int64
		t.parallel(2*children+4, func(i int) error {
			switch i {
			case 2 * children:
				return t.s.FencedTree(t.ctx, root, func(f store.Fenced) error { return f.CancelChildren(t.ctx, rootTurn) })
			case 2*children + 1:
				_, err := t.s.Cancel(t.ctx, model.CancelTarget{Tree: root.Thread})
				return err
			case 2*children + 2:
				_, err := t.s.Renew(t.ctx, leases, long)
				return err
			case 2*children + 3:
				return t.s.Delete(t.ctx, doomed.ID, true)
			}
			l, turn := leases[i%children+1], turns[i%children+1]
			for n := range 4 {
				if err := t.s.Fenced(t.ctx, l, func(f store.Fenced) error {
					own, threads, err := f.TreeSize(t.ctx)
					if err != nil {
						return err
					}
					if threads >= limit || own >= each {
						return model.ErrLimit
					}
					_, err = f.Spawn(t.ctx, store.NewChild{Turn: turn, Key: fmt.Sprint(i, n), Runtime: "r1"})
					return err
				}); errors.Is(err, model.ErrLimit) {
					continue
				} else if err != nil {
					return err
				}
				spawned.Add(1)
				if err := t.s.FencedTree(t.ctx, l, func(f store.Fenced) error { return f.NotifyParent(t.ctx, turn) }); err != nil {
					return err
				}
			}
			return nil
		})
		t.fenced(root, func(f store.Fenced) {
			_, threads, err := f.TreeSize(t.ctx)
			t.ok(err)
			t.equal(threads, 1+children+int(spawned.Load()))
			// The child that was deleted may have taken a place meanwhile.
			if threads >= limit+children || threads < limit-1 {
				t.Fatalf("the tree has %d threads; want its limit, %d, and less than one more for each of the %d that spawn", threads, limit, children)
			}
		})
		for _, l := range leases[1:] {
			t.fenced(l, func(f store.Fenced) {
				own, _, err := f.TreeSize(t.ctx)
				t.ok(err)
				if own > each {
					t.Fatalf("a thread has %d children; want %d at most", own, each)
				}
			})
		}
	}
}

// stressShared keeps the store writing without a break, in short transactions,
// while programs that share the database want one of their own. Each gets its
// turn before its wait for a lock runs out.
func stressShared(t *suite) {
	const writers, programs = 4, 10
	leases := make([]model.Lease, writers)
	for i := range leases {
		id := t.thread("acme")
		_, err := dbtest.Submit(t.ctx, t.s, id, store.Submission{})
		t.ok(err)
		l, err := t.s.Claim(t.ctx, id, "w", long)
		t.ok(err)
		leases[i] = *l
	}
	var waiting atomic.Int64
	waiting.Store(programs)
	t.parallel(writers+programs, func(w int) error {
		if w >= writers {
			defer waiting.Add(-1)
			time.Sleep(50 * time.Millisecond) // the writers are at it
			if err := t.db.InTx(t.ctx, func(driver.Tx) error { return nil }); err != nil {
				return fmt.Errorf("a program that shares the database: %w", err)
			}
			return nil
		}
		for waiting.Load() > 0 {
			if err := t.s.Fenced(t.ctx, leases[w], func(store.Fenced) error {
				time.Sleep(10 * time.Millisecond)
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	})
}

// How often a write meets a delete of its own thread: in so many rounds, for each of
// so many children at once, with so many tries.
const ownRounds, ownChildren, ownTries = 150, 4, 3

// ownThread calls fn at once for each try with each of a few new children, which w2
// has claimed. other is a store of a second instance. It returns the number of
// children.
func ownThread(t *suite, fn func(other store.Store, l model.Lease, try int) error) int {
	other, rounds := t.db.Another(t).Store, ownRounds
	if !t.concurrent() {
		rounds /= 10 // the writes come one after the other, whatever this does
	}
	for range rounds {
		t.progress()
		var leases []model.Lease
		for range ownChildren {
			// Each has a parent of its own, so that they don't wait for each other.
			parent, turn := t.running("acme", "w1")
			leases = append(leases, t.claim(t.spawn(parent, turn, "k").ID, "w2", long))
		}
		t.parallel(ownChildren*ownTries, func(i int) error {
			return fn(other, leases[i%ownChildren], i/ownChildren)
		})
	}
	return rounds * ownChildren
}

// stressOwnThread has one instance write to a child and its parent while another
// deletes the child. The write has the child, or its lease is lost.
func stressOwnThread(t *suite) {
	ownThread(t, func(other store.Store, l model.Lease, try int) error {
		if try == 0 {
			return other.Delete(t.ctx, l.Thread, false)
		}
		err := t.s.FencedTree(t.ctx, l, func(f store.Fenced) error {
			if got := f.Thread().ID; got != l.Thread {
				return fmt.Errorf("the write has the thread %q; want %q", got, l.Thread)
			}
			_, err := f.Append(t.ctx, "", "", model.NewEvent{Type: "note"})
			return err
		})
		if errors.Is(err, model.ErrLeaseLost) {
			return nil
		}
		return err
	})
}

// stressOwnThreadDelete has two instances delete the same child. One call does, and
// the others find nothing.
func stressOwnThreadDelete(t *suite) {
	var deleted atomic.Int32
	children := ownThread(t, func(other store.Store, l model.Lease, try int) error {
		s := t.s
		if try%2 == 0 {
			s = other
		}
		err := s.Delete(t.ctx, l.Thread, try == 1)
		if errors.Is(err, model.ErrNotFound) {
			return nil
		}
		deleted.Add(1)
		return err
	})
	t.equal(int(deleted.Load()), children)
}
