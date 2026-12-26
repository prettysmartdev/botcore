package engine_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
)

// offerLapses makes offers run out soon, whoever has them.
func (r *rig) offerLapses(l model.Lease) {
	r.Helper()
	r.db.Exec(r, `UPDATE threads SET lease_until = $2 WHERE id = $1`, l.Thread, r.db.Time(time.Now().Add(-time.Hour)))
}

func (r *rig) starts(thread string) (n int) {
	r.Helper()
	evs, _, err := r.st.Events(r.ctx, thread, 0, 100)
	r.ok(err)
	for _, e := range evs {
		if e.Type == model.EventTurnStarted {
			n++
		}
	}
	return n
}

// log collects what an engine writes.
type log struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *log) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// A runner that has never answered costs a turn nothing, although its runtime
// can't replay. Another one gets the turn, even if the silent one dials in first.
func TestUnacceptedTurnIsNotCounted(t *testing.T) {
	var out log
	r := newRig(t, func(o *engine.Options) { o.Logger = slog.New(slog.NewTextHandler(&out, nil)) })
	silent := &runner{rig: r, id: "r1", work: make(chan model.Work, 100), bare: true}
	r.attach(silent, "agent", "v1", 5)
	thread, id := r.submit("agent")
	o := silent.offer()
	if o.TTL > 10*time.Second || o.Lease.Owner != "r1" || o.Turn != id {
		t.Fatalf("got the offer %+v; want turn %s for at most 10 s", o, id)
	}
	r.offerLapses(o.Lease)
	await.Until(r, "the silent runner to lose its stream", func() bool { return silent.dropped.Load() == 1 })
	silent.remove()
	other := &runner{rig: r, id: "r2", work: make(chan model.Work, 100), bare: true}
	r.attach(silent, "agent", "v1", 5)
	r.attach(other, "agent", "v1", 5)
	a := other.assignment()
	if a.Turn.ID != id || a.Attempt != 1 || r.starts(thread) != 1 {
		t.Fatalf("got %+v after %d starts; want the first attempt of turn %s", a, r.starts(thread), id)
	}
	silent.idle()
	if got := out.String(); !strings.Contains(got, "a runner did not accept the turn that it was offered") ||
		!strings.Contains(got, "runner=r1") || !strings.Contains(got, "turn="+id) {
		t.Errorf("the log says %q; want the runner and the turn", got)
	}
}

// With no other runner, the same one is offered the turn again, for as long as it
// takes, and nothing is counted.
func TestTurnIsOfferedAgain(t *testing.T) {
	r := newRig(t, nil)
	rn := r.connect("r1", "agent", "v1", 5)
	thread, id := r.submit("agent")
	var last time.Time
	for n := range 3 {
		o := rn.offer()
		if o.Turn != id || r.starts(thread) != 0 {
			t.Fatalf("got %+v after %d starts; want turn %s, and none", o, r.starts(thread), id)
		}
		if n > 0 && time.Since(last) < 100*time.Millisecond<<(n-1) {
			t.Errorf("offer %d came %s after the one before had run out; want a pause", n+1, time.Since(last))
		}
		last = time.Now()
		r.offerLapses(o.Lease)
		await.Until(r, "the runner to lose its stream", func() bool { return rn.dropped.Load() == int32(n+1) })
		rn.remove()
		r.attach(rn, "agent", "v1", 5) // it dials in again
	}
	if a := rn.assignment(); a.Attempt != 1 {
		t.Fatalf("got attempt %d; want 1", a.Attempt)
	}
}

// A runner that gives every offer back at once doesn't keep a turn from one that
// takes it.
func TestRefusedTurnGoesElsewhere(t *testing.T) {
	r := newRig(t, nil)
	refuses := r.connect("r1", "agent", "v1", 5)
	_, id := r.submit("agent")
	o := refuses.offer()
	other := r.connect("r2", "agent", "v1", 5)
	_, err := r.e.Turns.SaveRefs(r.ctx, o.Lease, nil, true, "")
	r.ok(err)
	r.e.Nudge(r.ctx)
	if a := other.assignment(); a.Turn.ID != id || a.Attempt != 1 {
		t.Fatalf("got %+v; want the first attempt of turn %s", a, id)
	}
	refuses.idle()
}

// A runner that gives the only offer back at once is soon asked again, but less and
// less often.
func TestRefusedTurnComesBack(t *testing.T) {
	r := newRig(t, nil)
	rn := r.connect("r1", "agent", "v1", 5)
	thread, id := r.submit("agent")
	began := time.Now()
	const refusals = 5
	for range refusals {
		_, err := r.e.Turns.SaveRefs(r.ctx, rn.offer().Lease, nil, true, id)
		r.ok(err)
		r.e.Nudge(r.ctx)
	}
	a := rn.assignment()
	if took := time.Since(began); a.Attempt != 1 || r.starts(thread) != 1 || took < 3*time.Second {
		t.Fatalf("got attempt %d and %d starts after %s; want one, and pauses of 3.1s", a.Attempt, r.starts(thread), took)
	}
}

// A stream that ends gives back what was offered on it, once and only that.
func TestWithdrawnOfferGoesElsewhere(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.SweepInterval = time.Hour })
	rn := r.connect("r1", "agent", "v1", 5)
	r.submit("agent")
	a := rn.assignment()
	_, id := r.submit("agent")
	o := rn.offer()
	rn.remove()
	other := r.connect("r2", "agent", "v1", 5)
	r.ok(r.e.Withdraw(r.ctx, a.Lease))
	r.ok(r.e.Withdraw(r.ctx, o.Lease))
	if got := other.assignment(); got.Turn.ID != id || got.Attempt != 1 {
		t.Fatalf("got %+v; want the first attempt of turn %s", got, id)
	}
	rn.end(a) // it is still this runner's
	other.idle()
}

// After a start, the leases that have run out are left alone for a moment: their
// runners may be alive, and hold results that they had nobody to give to.
func TestStartWaitsForRunners(t *testing.T) {
	t.Parallel()
	db := dbtest.Open(t)
	ctx := t.Context()
	th, err := db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "agent"})
	if err != nil {
		t.Fatal(err)
	}
	sent, _, err := db.Store.Submit(ctx, th.ID, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}})
	if err != nil {
		t.Fatal(err)
	}
	l, err := db.Store.Claim(ctx, th.ID, "r0", time.Minute)
	if err != nil || l == nil {
		t.Fatal(l, err)
	}
	if err := db.Store.Fenced(ctx, *l, func(f store.Fenced) error {
		_, err := f.StartTurn(ctx, sent.Turn.ID, "v1", model.Capabilities{Replay: true})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	db.Exec(t, `UPDATE threads SET lease_until = $2 WHERE id = $1`, th.ID, db.Time(time.Now().Add(-time.Hour)))

	gate := &unsettled{Store: db.Store}
	e, err := engine.New(gate, engine.Filled(engine.Options{LeaseTTL: longMoment, SweepInterval: 20 * time.Millisecond, Workers: 2,
		MaxAttempts: 3, Tree: model.DefaultTreeLimits, Logger: slog.New(slog.DiscardHandler)}))
	if err != nil {
		t.Fatal(err)
	}
	running, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- e.Run(running) }()
	defer func() { stop(); <-done; e.Close() }()
	r := &rig{T: t, ctx: ctx, db: db, st: db.Store, e: e}
	_, fresh := r.submit("agent")
	came := time.Now()
	rn := r.connect("r1", "agent", "v1", 5)
	a := rn.assignment()
	if a.Turn.ID != fresh { // nobody waits for this one
		t.Fatalf("got turn %s; want %s", a.Turn.ID, fresh)
	}
	rn.finish(a)
	await.Until(r, "the runner to have been here for long enough", func() bool { return time.Since(came) > longMoment })
	r.barrier()
	rn.idle()
	gate.back.Store(true)
	if o := rn.offer(); o.Turn != sent.Turn.ID {
		t.Fatalf("got turn %s; want %s", o.Turn, sent.Turn.ID)
	}
}

// The threads of a tenant that wait for a pause to be over keep no other thread of
// it back, also if they are as many as a look takes of one tenant.
func TestPausedThreadsKeepNoOtherBack(t *testing.T) {
	later := time.Now().Add(time.Hour) // as if they had failed then, so no pause ends here
	for name, pause := range map[string]func(e *engine.Engine, thread, turn string){
		"after hand-overs that failed":  func(e *engine.Engine, thread, turn string) { e.WentBack(thread, turn, 1, later) },
		"after offers that were let go": func(e *engine.Engine, thread, turn string) { e.Refused(thread, turn, "r1", later) },
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, nil)
			for range config.Tuned().QueuePerTenant {
				thread, turn := r.submit("agent")
				pause(r.e, thread, turn)
			}
			rn := r.connect("r1", "agent", "v1", 5)
			_, id := r.submit("agent")
			if a := rn.assignment(); a.Turn.ID != id {
				t.Errorf("got turn %s; want %s", a.Turn.ID, id)
			}
			rn.idle()
		})
	}
}

// away is a database that can be gone for a while.
type away struct {
	store.Store
	gone  atomic.Bool
	peeks atomic.Int64 // of any thread, while it is there
}

var errGone = errors.New("the database is gone")

func (a *away) Ready(ctx context.Context, rts []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	if a.gone.Load() {
		return nil, errGone
	}
	return a.Store.Ready(ctx, rts, runners, limit, perTenant)
}

func (a *away) Peek(ctx context.Context, thread string) (store.Peeked, error) {
	p, err := a.Store.Peek(ctx, thread)
	if !a.gone.Load() {
		a.peeks.Add(1)
	}
	return p, err
}

func (a *away) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	if a.gone.Load() {
		return errGone
	}
	return a.Store.FencedTree(ctx, l, fn)
}

// The database is away for longer than a lease, while a runner holds a finished
// result. The runner gets through before another one is given the turn, which
// would fail, because the runtime can't replay.
func TestResultAfterAnOutage(t *testing.T) {
	const lease = 10 * time.Second // the runner has that long to get through
	db := &away{}
	r := newRigOn(t, func(o *engine.Options) { o.LeaseTTL = lease }, func(st store.Store) store.Store { db.Store = st; return db })
	rn := &runner{rig: r, id: "r1", work: make(chan model.Work, 100), bare: true}
	r.attach(rn, "agent", "v1", 5)
	thread, id := r.submit("agent")
	a := rn.assignment()
	other := &runner{rig: r, id: "r2", work: make(chan model.Work, 100), bare: true}
	r.attach(other, "agent", "v1", 5)

	db.gone.Store(true)
	await.Until(r, "the lease to run out", func() bool {
		p, err := r.st.Peek(r.ctx, thread)
		r.ok(err)
		return p.LeaseExpired
	})
	if _, err := r.e.Turns.End(r.ctx, a.Lease, id, model.TurnDone, nil, "", nil); !errors.Is(err, errGone) {
		t.Fatalf("got %v; want the outage", err)
	}
	looked := db.peeks.Load()
	db.gone.Store(false)
	// The time is for the length of the wait: one that is far too short is over by then.
	back := time.Now()
	await.Until(t, "the engine to look at the lost thread twice, and a second to go by", func() bool {
		return db.peeks.Load() >= looked+2 && time.Since(back) >= time.Second
	})
	r.barrier() // what it did about it is done
	rn.end(a)
	other.idle()
	evs, _, err := r.st.Events(r.ctx, thread, 0, 10)
	r.ok(err)
	if len(evs) != 2 || evs[1].Type != model.EventTurnEnded || !strings.Contains(string(evs[1].Data), `"done"`) {
		t.Fatalf("the log is %+v; want the turn done", evs)
	}
}

// A runner that can't store the end of its turn has no free slot, also when the
// lease has run out in an outage.
func TestSlotAfterAnOutage(t *testing.T) {
	db := &away{}
	r := newRigOn(t, nil, func(st store.Store) store.Store { db.Store = st; return db })
	rn := &runner{rig: r, id: "r1", work: make(chan model.Work, 100), bare: true}
	r.attach(rn, "agent", "v1", 1)
	thread, _ := r.submit("agent")
	a := rn.assignment()
	db.gone.Store(true)
	_, err := r.st.Renew(r.ctx, []model.Lease{a.Lease}, time.Millisecond)
	r.ok(err)
	await.Until(r, "the lease to run out", func() bool {
		p, err := r.st.Peek(r.ctx, thread)
		r.ok(err)
		return p.LeaseExpired
	})
	db.gone.Store(false)
	_, id := r.submit("agent")
	r.barrier()
	rn.idle()
	rn.finish(a)
	// If all this took so long that the engine has settled, it has ended the stream,
	// because the lease had run out. A runner that is alive dials in again.
	r.attach(rn, "agent", "v1", 1)
	if of := rn.offer(); of.Turn != id {
		t.Errorf("the runner was offered turn %s; want %s", of.Turn, id)
	}
}

// stopper is a store that stops the engine after a claim, or after the
// transaction that makes the offer.
type stopper struct {
	store.Store
	after string
	stop  atomic.Pointer[func()]
}

func (s *stopper) now(at string) {
	if stop := s.stop.Load(); stop != nil && s.after == at {
		(*stop)()
	}
}

func (s *stopper) Claim(ctx context.Context, thread, owner string, ttl time.Duration) (*model.Lease, error) {
	l, err := s.Store.Claim(ctx, thread, owner, ttl)
	if l != nil {
		s.now("the claim")
	}
	return l, err
}

func (s *stopper) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	err := s.Store.FencedTree(ctx, l, fn)
	s.now("the offer")
	return err
}

// An instance that is told to stop while it hands a turn over gives the thread
// back before its engine ends. The turn counts nothing, and another instance has
// it at once, also if its runtime can't replay.
func TestStopDuringTheHandOver(t *testing.T) {
	for _, after := range []string{"the claim", "the offer"} {
		t.Run(after, func(t *testing.T) {
			db := &stopper{after: after}
			r := newRigOn(t, nil, func(st store.Store) store.Store { db.Store = st; return db })
			rn := &runner{rig: r, id: "r1", work: make(chan model.Work, 100), bare: true}
			r.attach(rn, "agent", "v1", 5)
			stop := func() { // the streams end too
				rn.gone.Store(true)
				r.stop()
			}
			db.stop.Store(&stop)
			thread, id := r.submit("agent")
			<-r.ended
			p, err := r.st.Peek(r.ctx, thread)
			r.ok(err)
			if p.Owned || !p.Ready || p.Epoch != 1 || p.Head != id || r.starts(thread) != 0 {
				t.Fatalf("the thread is %+v after %d starts; want it claimed once, free, and its turn waiting", p, r.starts(thread))
			}

			next := r.another(func(*engine.Options) {})
			other := &runner{rig: next, id: "r2", work: make(chan model.Work, 100), bare: true}
			next.attach(other, "agent", "v1", 5)
			if a := other.assignment(); a.Turn.ID != id || a.Attempt != 1 {
				t.Fatalf("got %+v; want the first attempt of turn %s", a, id)
			}
		})
	}
}
