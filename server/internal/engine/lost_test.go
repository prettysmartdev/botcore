package engine_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
)

// shortLease is also how long a runner must have been here before it takes a lost
// turn over.
const shortLease = 2 * time.Second

// longMoment is a lease for a test in which a new turn has to reach a runner before the
// runner has been here for that long. On a busy machine, that alone can take seconds.
const longMoment = 10 * time.Second

func short(o *engine.Options) { o.LeaseTTL = shortLease }

func (r *rig) peek(thread string) store.Peeked {
	r.Helper()
	p, err := r.st.Peek(r.ctx, thread)
	r.ok(err)
	return p
}

// expired waits until the thread's lease ran out so long ago.
func (r *rig) expired(thread string, ago time.Duration) {
	r.Helper()
	await.Until(r, "the lease to run out", func() bool { p := r.peek(thread); return p.LeaseExpired && p.ExpiredFor >= ago })
}

func (r *rig) status(id string) (out model.TurnStatus) {
	r.Helper()
	r.db.Row(r, []any{&out}, `SELECT status FROM turns WHERE id = $1`, id)
	return out
}

// A runner that was cut off from botcore for much longer than its lease finds its
// thread as it was, as long as no other runner could have it. That holds before
// it dials in again, and for a moment after.
func TestLostTurnStaysWithItsRunner(t *testing.T) {
	for _, back := range []bool{false, true} {
		t.Run(map[bool]string{false: "still away", true: "back"}[back], func(t *testing.T) {
			r := newRig(t, short)
			rn := &runner{rig: r, id: "r1", work: make(chan model.Work, 100), bare: true}
			r.attach(rn, "agent", "v1", 5)
			thread, id := r.submit("agent")
			a := rn.assignment()
			rn.remove()
			r.expired(thread, 2*shortLease)
			r.barrier()
			if back {
				r.attach(rn, "agent", "v1", 5)
				time.Sleep(shortLease / 2) // the pause between two of its tries
			}
			if p := r.peek(thread); p.Epoch != a.Lease.Epoch || p.Owner != "r1" {
				t.Fatalf("the thread is %+v; want it left to its runner", p)
			}
			rn.end(a)
			rn.idle()
			if s := r.status(id); s != model.TurnDone {
				t.Errorf("the turn is %s", s)
			}
		})
	}
}

// A runner whose stream works, but none of its other calls, has two leases to get
// its result through.
func TestLostTurnOfAConnectedRunner(t *testing.T) {
	r := newRig(t, short)
	rn := &runner{rig: r, id: "r1", work: make(chan model.Work, 100)}
	r.attach(rn, "agent", "v1", 5)
	thread, _ := r.submit("agent")
	a := rn.assignment()
	await.Until(r, "the runner to lose its stream", func() bool { return rn.dropped.Load() == 1 })
	r.attach(rn, "agent", "v1", 5)
	r.expired(thread, shortLease)
	rn.idle()
	if n := rn.dropped.Load(); n != 1 {
		t.Errorf("the runner lost its stream %d times; want once", n)
	}
	rn.end(a)
	rn.release(a)

	// One that holds nothing any more gets the turn again after that.
	thread, id := r.submit("agent")
	first := rn.assignment()
	await.Until(r, "the runner to lose its stream", func() bool { return rn.dropped.Load() == 2 })
	r.attach(rn, "agent", "v1", 5)
	if b := rn.assignment(); b.Turn.ID != id || b.Attempt != 2 || b.Lease.Epoch != first.Lease.Epoch+1 {
		t.Fatalf("got %+v; want the second attempt of the turn", b)
	}
}

// A lost turn takes a slot of its runner. The runner gets it again all the same, so
// the slot is never lost for good.
func TestLostTurnInTheLastSlot(t *testing.T) {
	r := newRig(t, short)
	rn := &runner{rig: r, id: "r1", work: make(chan model.Work, 100)}
	r.attach(rn, "agent", "v1", 1)
	_, id := r.submit("agent")
	rn.assignment()
	await.Until(r, "the runner to lose its stream", func() bool { return rn.dropped.Load() == 1 })
	r.attach(rn, "agent", "v1", 1)
	_, fresh := r.submit("agent")
	a := rn.assignment()
	if a.Turn.ID != id || a.Attempt != 2 {
		t.Fatalf("got %+v; want the second attempt of the lost turn", a)
	}
	rn.finish(a)
	if o := rn.offer(); o.Turn != fresh {
		t.Errorf("got turn %s; want the one that waited for the slot", o.Turn)
	}
}

// A runner that has just come may be the first of several that were cut off
// together. So it gets a lost turn after a moment, and new ones at once.
func TestLostTurnGoesToANewRunner(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.LeaseTTL = longMoment })
	for n := range 5 {
		if r.newRunnerGetsBoth(fmt.Sprint("agent", n)) {
			return
		}
	}
	t.Fatal("a new turn waited as long as a lost one, or an offer lapsed, each time")
}

// newRunnerGetsBoth offers a lost turn and a new one to a runner that has just come. It
// is false if the new one took as long as a lost one has to wait, or if the runner was
// too late to accept or to end a turn. On a slow machine, either may happen.
func (r *rig) newRunnerGetsBoth(runtime string) bool {
	r.Helper()
	rn := r.connect("lost/"+runtime, runtime, "v1", 5)
	thread, id := r.submit(runtime)
	rn.assignment()
	rn.remove()
	r.expired(thread, shortLease) // by now, the engine doesn't wait for having just started any more
	_, fresh := r.submit(runtime)
	began := time.Now()
	other := r.connect("new/"+runtime, runtime, "v1", 5)
	defer other.remove()
	atOnce := false
	for range 2 {
		o := other.offer()
		took := time.Since(began)
		if o.Turn == fresh {
			atOnce = took < longMoment
		} else if o.Turn != id || took < longMoment {
			r.Fatalf("got turn %s after %s; want the lost one, %s, and not at once", o.Turn, took, id)
		}
		a, _, err := r.e.Accept(r.ctx, o.Lease, o.Turn, other.rt)
		if err == nil && (a == nil || o.Turn == id && a.Attempt != 2) {
			r.Fatalf("got %+v; want turn %s, and the second attempt of the lost one", a, o.Turn)
		}
		if err == nil {
			// The lease of the new turn would run out just when the lost one is due, and
			// take the stream along.
			_, err = r.e.Turns.End(r.ctx, a.Lease, a.Turn.ID, model.TurnDone, nil, "", nil)
		}
		if errors.Is(err, model.ErrLeaseLost) {
			return false
		}
		r.ok(err)
	}
	return atOnce
}

// A runner that doesn't answer an offer loses its stream before it can get a lost
// turn. It gets both turns once it has dialed in again.
func TestLostTurnWaitsForAStream(t *testing.T) {
	r := newRig(t, short)
	rn := r.connect("r1", "agent", "v1", 5)
	thread, id := r.submit("agent")
	rn.assignment()
	rn.remove()
	r.expired(thread, 0)
	other := r.connect("r2", "agent", "v1", 1) // the offer takes its only slot
	_, fresh := r.submit("agent")
	if o := other.offer(); o.Turn != fresh {
		t.Fatalf("got turn %s; want the new one", o.Turn)
	}
	await.Until(t, "the runner to lose its stream", func() bool { return other.dropped.Load() == 1 })
	r.attach(other, "agent", "v1", 5)
	got := map[string]int{}
	for range 2 {
		a := other.assignment()
		got[a.Turn.ID] = a.Attempt
	}
	if got[fresh] != 1 || got[id] != 2 {
		t.Errorf("got the turns and attempts %v; want the first of %s and the second of %s", got, fresh, id)
	}
}

// An instance without a runner leaves a lost turn to one that has a runner.
func TestLostTurnGoesToAnotherInstance(t *testing.T) {
	r := newRig(t, short)
	rn := r.connect("r1", "agent", "v1", 5)
	thread, id := r.submit("agent")
	rn.assignment()
	rn.remove()
	b := r.another(short)
	other := b.connect("r2", "agent", "v1", 5)
	r.expired(thread, 0)
	if a := other.assignment(); a.Turn.ID != id || a.Attempt != 2 || a.Lease.Epoch != 2 {
		t.Fatalf("got %+v; want the second attempt, and no claim in between", a)
	}
}

// another is another instance on the same database, with a store of its own as each
// instance has.
func (r *rig) another(change func(*engine.Options)) *rig {
	r.Helper()
	o := engine.Options{LeaseTTL: time.Minute, SweepInterval: 20 * time.Millisecond, Workers: 2,
		MaxAttempts: 3, Tree: model.DefaultTreeLimits, Logger: slog.New(slog.DiscardHandler)}
	change(&o)
	next := *r
	next.db = r.db.Another(r.T)
	next.st = next.db.Store
	e, err := engine.New(next.st, engine.Filled(o))
	r.ok(err)
	next.e = e
	ctx, cancel := context.WithCancel(r.ctx)
	done := make(chan error, 1)
	go func() { done <- e.Run(ctx) }()
	r.Cleanup(func() { cancel(); <-done; e.Close() })
	return &next
}

// What needs no runner goes on without one.
func TestLostTurnEndsWithoutARunner(t *testing.T) {
	lose := func(r *rig) (*model.Assignment, string) {
		rn := r.connect("r1", "agent", "v1", 5)
		thread, _ := r.submit("agent")
		a := rn.assignment()
		rn.remove()
		return a, thread
	}
	ended := func(r *rig, id string, want model.TurnStatus) {
		r.Helper()
		await.Until(r, "the turn to end", func() bool { return r.status(id) == want })
	}
	t.Run("cancelled", func(t *testing.T) {
		r := newRig(t, short)
		a, thread := lose(r)
		r.expired(thread, 0)
		r.ok(r.e.Cancel(r.ctx, model.CancelTarget{Turn: a.Turn.ID}))
		ended(r, a.Turn.ID, model.TurnCancelled)
	})
	t.Run("another one cancelled", func(t *testing.T) {
		r := newRig(t, short)
		a, thread := lose(r)
		sent, _, err := r.st.Submit(r.ctx, thread, store.Submission{})
		r.ok(err)
		r.expired(thread, 0)
		r.ok(r.e.Cancel(r.ctx, model.CancelTarget{Turn: sent.Turn.ID}))
		ended(r, sent.Turn.ID, model.TurnCancelled)
		if _, err := r.e.Turns.End(r.ctx, a.Lease, a.Turn.ID, model.TurnDone, nil, "", nil); err != nil {
			t.Errorf("the end of the lost turn: %v", err)
		}
	})
	t.Run("too many attempts", func(t *testing.T) {
		r := newRig(t, func(o *engine.Options) { short(o); o.MaxAttempts = 1 })
		a, thread := lose(r)
		r.expired(thread, shortLease)
		if s := r.status(a.Turn.ID); s != model.TurnRunning {
			t.Errorf("the turn is %s after two leases; want it left for a moment", s)
		}
		ended(r, a.Turn.ID, model.TurnFailed)
	})
}

// slow is a database that needs its time to list what is ready.
type slow struct{ store.Store }

func (s slow) Ready(ctx context.Context, rts []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	select {
	case <-time.After(6 * time.Second):
	case <-ctx.Done():
	}
	return s.Store.Ready(ctx, rts, runners, limit, perTenant)
}

// While the database is slow, lost turns are still taken over.
func TestTakeOverOnASlowDatabase(t *testing.T) {
	r := newRigOn(t, short, func(st store.Store) store.Store { return slow{st} })
	thread, id := r.lost("r0", shortLease)
	rn := r.connect("r1", "agent", "v1", 5)
	await.Until(r, "the turn to be taken over", func() bool { return r.peek(thread).Epoch == 2 })
	if a := rn.assignment(); a.Turn.ID != id || a.Attempt != 2 {
		t.Fatalf("got %+v; want the second attempt", a)
	}
}

// lost makes a thread whose runner has accepted its turn and gone.
func (r *rig) lost(owner string, lease time.Duration) (thread, id string) {
	r.Helper()
	thread, id, _ = lostTurn(r.T, r.db, owner, lease)
	return thread, id
}

func lostTurn(t *testing.T, db *dbtest.DB, owner string, lease time.Duration) (thread, id string, l model.Lease) {
	t.Helper()
	ctx := t.Context()
	ok := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	th, err := db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "agent"})
	ok(err)
	sent, _, err := db.Store.Submit(ctx, th.ID, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}})
	ok(err)
	claimed, err := db.Store.Claim(ctx, th.ID, owner, lease)
	ok(err)
	if claimed == nil {
		t.Fatal("the thread is not claimable")
	}
	ok(db.Store.Fenced(ctx, *claimed, func(f store.Fenced) error {
		_, err := f.StartTurn(ctx, sent.Turn.ID, "v1", model.Capabilities{Replay: true})
		return err
	}))
	db.Exec(t, `UPDATE threads SET lease_until = $2 WHERE id = $1`, th.ID, db.Time(time.Now().Add(-time.Second)))
	return th.ID, sent.Turn.ID, *claimed
}

// The host of the only botcore vanished, and a runner's call to it hangs. With the
// default lease that attempt lasts 10 seconds, and then the runner waits for up to
// one before the next. The new botcore leaves its result that time, also if a
// runner is there that could take the turn over.
func TestStartWaitsForAnAttemptThatHangs(t *testing.T) {
	t.Parallel()
	db := dbtest.Open(t)
	_, id, l := lostTurn(t, db, "r0", 30*time.Second)
	e, err := engine.New(db.Store, engine.Filled(engine.Options{LeaseTTL: 30 * time.Second, SweepInterval: 20 * time.Millisecond, Workers: 2,
		MaxAttempts: 3, Tree: model.DefaultTreeLimits, Logger: slog.New(slog.DiscardHandler)}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	hangs := time.After(11 * time.Second)
	go func() { done <- e.Run(ctx) }()
	defer func() { cancel(); <-done; e.Close() }()
	r := &rig{T: t, ctx: ctx, db: db, st: db.Store, e: e}
	other := r.connect("r1", "agent", "v1", 5)
	<-hangs
	if _, err := e.Turns.End(ctx, l, id, model.TurnDone, nil, "", nil); err != nil {
		t.Fatalf("the end of the turn: %v", err)
	}
	other.idle()
	if s := r.status(id); s != model.TurnDone {
		t.Errorf("the turn is %s", s)
	}
}

// noOffer is a store that fails when an offer is made, and when it is taken back.
type noOffer struct {
	store.Store
	offers, takes atomic.Int32 // how many are to fail
}

var errBroken = errors.New("botcore's own trouble")

func (f *noOffer) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	if f.offers.Add(-1) >= 0 {
		return errBroken
	}
	return f.Store.FencedTree(ctx, l, fn)
}

func (f *noOffer) Fenced(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	if f.takes.Add(-1) >= 0 {
		return errBroken
	}
	return f.Store.Fenced(ctx, l, fn)
}

// If botcore fails between a claim and the offer, the thread is free again at once,
// or if that fails too, when the lease runs out. The runner has nothing to do with
// it, so it keeps its stream and is offered the turn.
func TestOfferThatFailsIsNotTheRunnersFault(t *testing.T) {
	for name, takes := range map[string]int32{"it is taken back": 0, "nor can it be taken back": 1} {
		t.Run(name, func(t *testing.T) {
			db := &noOffer{}
			lease := time.Minute
			if takes > 0 {
				lease = shortLease
			}
			r := newRigOn(t, func(o *engine.Options) { o.LeaseTTL = lease }, func(st store.Store) store.Store { db.Store = st; return db })
			rn := r.connect("r1", "agent", "v1", 5)
			db.offers.Store(1)
			db.takes.Store(takes)
			began := time.Now()
			thread, id := r.submit("agent")
			a := rn.assignment()
			if a.Turn.ID != id || a.Attempt != 1 || rn.dropped.Load() != 0 {
				t.Fatalf("got %+v, and the runner lost its stream %d times; want the first attempt on the same stream", a, rn.dropped.Load())
			}
			if p := r.peek(thread); p.Epoch < 2 || takes == 0 && time.Since(began) > 5*time.Second {
				t.Errorf("the thread is %+v after %s", p, time.Since(began))
			}
		})
	}
}

// tardy is a store whose answers about a thread are late.
type tardy struct{ store.Store }

func (s tardy) Peek(ctx context.Context, thread string) (store.Peeked, error) {
	p, err := s.Store.Peek(ctx, thread)
	time.Sleep(200 * time.Millisecond)
	return p, err
}

// However long a look takes, a runner that has dialed in again after its lease ran
// out keeps the new stream.
func TestNewStreamOfALostRunnerStays(t *testing.T) {
	r := newRigOn(t, short, func(st store.Store) store.Store { return tardy{st} })
	rn := r.connect("r1", "agent", "v1", 5)
	thread, _ := r.submit("agent")
	rn.assignment()
	rn.remove()
	quick := *r
	quick.st = r.db.Store
	quick.expired(thread, 0)
	r.attach(rn, "agent", "v1", 5)
	quick.expired(thread, shortLease)
	if n := rn.dropped.Load(); n != 0 {
		t.Errorf("the new stream was ended %d times", n)
	}
}
