package engine_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/driver/queuetest"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
)

// patience is how long a test waits for something that must happen. An engine that
// has just started leaves leases that ran out alone for SettleFor, so a test must
// wait for clearly longer than that.
const patience = engine.SettleFor + 15*time.Second

// sweep is how often the engine of a rig sweeps. That is often enough for a wake that
// got lost. More often would only cost: under the race detector, a look at SQLite
// takes so long that the engine would do little else.
const sweep = 100 * time.Millisecond

// rig is a running engine on a database of its own.
type rig struct {
	*testing.T
	ctx context.Context
	db  *dbtest.DB
	st  store.Store
	e   *engine.Engine
	// stop ends the engine, and ended is closed when it has.
	stop  context.CancelFunc
	ended chan struct{}
}

func newRig(t *testing.T, change func(*engine.Options)) *rig {
	t.Helper()
	return newRigOn(t, change, func(st store.Store) store.Store { return st })
}

// newRigOn is newRig with a store that the test puts in front of the real one.
func newRigOn(t *testing.T, change func(*engine.Options), wrap func(store.Store) store.Store) *rig {
	t.Helper()
	t.Parallel()
	db := dbtest.Open(t)
	st := wrap(db.Store)
	o := engine.Options{LeaseTTL: time.Minute, SweepInterval: sweep, Workers: 4,
		MaxAttempts: 3, Tree: model.DefaultTreeLimits, Logger: slog.New(slog.DiscardHandler)}
	if change != nil {
		change(&o)
	}
	if m, ok := modes.Load(t); ok {
		o.Queue = queuetest.NewThrowaway(t, m.(queuetest.Mode))
		// A lost wake is found with the sweep, so that can't be far away.
		o.SweepInterval = min(o.SweepInterval, sweep)
	}
	e, err := engine.New(st, engine.Filled(o))
	if err != nil {
		t.Fatal(err)
	}
	// Only for a test that hangs where nothing else limits it. A whole test may take
	// long: SQLite is 30 times slower under the race detector.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	running, stop := context.WithCancel(ctx)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		if err := e.Run(running); err != nil {
			t.Errorf("Run: %v", err)
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-ended
		e.Close()
	})
	return &rig{T: t, ctx: ctx, db: db, st: st, e: e, stop: stop, ended: ended}
}

func (r *rig) ok(err error) {
	r.Helper()
	if err != nil {
		r.Fatal(err)
	}
}

func (r *rig) submit(runtime string) (thread, turnID string) {
	r.Helper()
	th, err := r.st.CreateThread(r.ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: runtime})
	r.ok(err)
	sent, _, err := r.st.Submit(r.ctx, th.ID, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}})
	r.ok(err)
	return th.ID, sent.Turn.ID
}

// runner is a connected runner that records what it is sent.
type runner struct {
	*rig
	id      string
	work    chan model.Work
	dropped atomic.Int32
	broken  atomic.Bool
	gone    atomic.Bool // its stream has ended, so nothing can be sent
	bare    bool        // its runtime can do nothing
	rt      model.RuntimeInfo
	remove  func()
	// cancelled are the turns whose cancel the test has seen, for deletion.
	cancelled map[string]bool
}

func (rn *runner) Send(_ context.Context, w model.Work) error {
	if rn.broken.Load() || rn.gone.Load() {
		return errors.New("the stream is broken")
	}
	rn.work <- w
	return nil
}

func (r *rig) connect(id, runtime, version string, maxTurns int) *runner {
	rn := &runner{rig: r, id: id, work: make(chan model.Work, 100)}
	r.attach(rn, runtime, version, maxTurns)
	return rn
}

func (r *rig) attach(rn *runner, runtime, version string, maxTurns int) {
	caps := model.Capabilities{Replay: true, Park: true}
	if rn.bare {
		caps = model.Capabilities{}
	}
	rn.gone.Store(false)
	rn.rt = model.RuntimeInfo{Version: version, Caps: caps}
	remove := r.e.Connect(r.ctx, &dispatch.Runner{ID: rn.id, MaxTurns: maxTurns, Conn: rn,
		Runtimes: map[string]model.RuntimeInfo{runtime: rn.rt},
		Drop:     func() { rn.dropped.Add(1) }})
	rn.remove = func() {
		rn.gone.Store(true)
		remove()
	}
}

func (rn *runner) next() model.Work {
	rn.Helper()
	return await.Get(rn, "something for runner "+rn.id, rn.work)
}

// offer is the next thing that the runner is sent, which must be a turn. The
// runner doesn't answer.
func (rn *runner) offer() *model.Offer {
	rn.Helper()
	w := rn.next()
	if w.Offer == nil {
		rn.Fatalf("runner %s was sent %+v; want an offer", rn.id, w)
	}
	return w.Offer
}

// assignment is a turn that the runner was offered and has accepted.
func (rn *runner) assignment() *model.Assignment {
	rn.Helper()
	return rn.accept(rn.offer())
}

// assignments is assignment for n turns. It accepts each as soon as it is offered, as
// the SDKs do: one that waited for those before it could lapse meanwhile.
func (rn *runner) assignments(n int) []*model.Assignment {
	rn.Helper()
	got, errs := make([]*model.Assignment, n), make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		o := rn.offer()
		wg.Go(func() { got[i], _, errs[i] = rn.e.Accept(rn.ctx, o.Lease, o.Turn, rn.rt) })
	}
	wg.Wait()
	for i, a := range got {
		rn.ok(errs[i])
		if a == nil {
			rn.Fatalf("runner %s was refused one of its %d turns", rn.id, n)
		}
	}
	return got
}

// assignmentAfter is assignment, after what was sent of a deletion before it.
func (rn *runner) assignmentAfter(deletion int64) *model.Assignment {
	rn.Helper()
	for {
		w := rn.next()
		if w.Deleted != nil && w.Deleted.ID == deletion {
			continue
		}
		if w.Offer == nil {
			rn.Fatalf("runner %s was sent %+v; want an offer", rn.id, w)
		}
		return rn.accept(w.Offer)
	}
}

func (rn *runner) accept(o *model.Offer) *model.Assignment {
	rn.Helper()
	a, _, err := rn.e.Accept(rn.ctx, o.Lease, o.Turn, rn.rt)
	rn.ok(err)
	if a == nil {
		rn.Fatalf("runner %s was refused turn %s", rn.id, o.Turn)
	}
	return a
}

func (rn *runner) idle() {
	rn.Helper()
	select {
	case w := <-rn.work:
		rn.Fatalf("runner %s was sent %+v; want nothing", rn.id, w)
	default:
	}
}

// end ends the thread's last turn, after which the runner holds it idle.
func (rn *runner) end(a *model.Assignment) {
	rn.Helper()
	next, err := rn.e.Turns.End(rn.ctx, a.Lease, a.Turn.ID, model.TurnDone, nil, "", nil)
	rn.ok(err)
	if next != nil {
		rn.Fatalf("thread %s had another turn", a.Thread.ID)
	}
}

// finish ends the thread's last turn and gives the thread up.
func (rn *runner) finish(a *model.Assignment) {
	rn.Helper()
	rn.end(a)
	rn.release(a)
}

// release gives a thread up.
func (rn *runner) release(a *model.Assignment) {
	rn.Helper()
	_, err := rn.e.Turns.SaveRefs(rn.ctx, a.Lease, nil, true, "")
	rn.ok(err)
	rn.e.Nudge(rn.ctx)
}

// barrier returns after the engine has looked at everything that was ready
// before the call: a thread submitted later has reached its runner, twice,
// so that the look that found the first one is over.
func (r *rig) barrier() {
	r.Helper()
	rn := r.connect("barrier/"+rand.Text(), "barrier", "", 100)
	defer rn.remove()
	for range 2 {
		r.submit("barrier")
		rn.finish(rn.assignment())
	}
}

// modes holds the tests that run on a throwaway queue, and how it misbehaves.
var modes sync.Map // from *testing.T to queuetest.Mode

// The engine does the same with a driver that repeats, delays or loses every
// wake.
func TestOnAThrowawayQueue(t *testing.T) {
	for _, m := range queuetest.Modes {
		t.Run(m.Name, func(t *testing.T) {
			t.Parallel()
			for name, fn := range map[string]func(*testing.T){
				"RunnerGetsReadyThread":               TestRunnerGetsReadyThread,
				"ConnectingRunnerGetsWaitingThread":   TestConnectingRunnerGetsWaitingThread,
				"FullRunnerGetsNothing":               TestFullRunnerGetsNothing,
				"CancelledTurnEndsWithoutARunner":     TestCancelledTurnEndsWithoutARunner,
				"CancelReachesTheRunner":              TestCancelReachesTheRunner,
				"DeadRunnerIsReplaced":                TestDeadRunnerIsReplaced,
				"SilentRunnerIsDropped":               TestSilentRunnerIsDropped,
				"BrokenStreamIsDropped":               TestBrokenStreamIsDropped,
				"StrandedVersionsDoNotBlockATenant":   TestStrandedVersionsDoNotBlockATenant,
				"HeldThreadWakesItsOwner":             TestHeldThreadWakesItsOwner,
				"HeldThreadWakesAReconnectedOwner":    TestHeldThreadWakesAReconnectedOwner,
				"FailedWakeIsNoReasonToDrop":          TestFailedWakeIsNoReasonToDrop,
				"IdleOwnerDies":                       TestIdleOwnerDies,
				"AbandonedIdleThreadIsNoReasonToDrop": TestAbandonedIdleThreadIsNoReasonToDrop,
				"DeletionReachesOneRunner":            TestDeletionReachesOneRunner,
				"DeletionWaitsForARunner":             TestDeletionWaitsForARunner,
				"DeletionComesAgainUntilConfirmed":    TestDeletionComesAgainUntilConfirmed,
				"TurnsRunInOrder":                     TestTurnsRunInOrder,
				"DelayedThreadWaits":                  TestDelayedThreadWaits,
				"MistakeEndsOneLook":                  TestMistakeEndsOneLook,
			} {
				t.Run(name, func(t *testing.T) {
					modes.Store(t, m)
					fn(t)
				})
			}
		})
	}
}

func TestNewChecksOptions(t *testing.T) {
	st := dbtest.Open(t).Store
	for name, change := range map[string]func(*engine.Options){
		"":                       func(*engine.Options) {},
		"no workers":             func(o *engine.Options) { o.Workers = 0 },
		"no lease":               func(o *engine.Options) { o.LeaseTTL = 0 },
		"no attempts":            func(o *engine.Options) { o.MaxAttempts = 0 },
		"no sweep interval":      func(o *engine.Options) { o.SweepInterval = 0 },
		"no poll interval":       func(o *engine.Options) { o.PollInterval = 0 },
		"no limit for questions": func(o *engine.Options) { o.AskHoldLimit = 0 },
		"no deletion redelivery": func(o *engine.Options) { o.DeletionRedelivery = 0 },
		"no outbox redelivery":   func(o *engine.Options) { o.OutboxRedelivery = 0 },
		"no tuning":              func(o *engine.Options) { o.Tuning = config.Tuning{} },
		"no logger":              func(o *engine.Options) { o.Logger = nil },
	} {
		o := engine.Filled(engine.Options{})
		change(&o)
		_, err := engine.New(st, o)
		if (err == nil) != (name == "") {
			t.Errorf("New with options with %q: %v", name, err)
		}
		if err != nil && (strings.HasPrefix(err.Error(), "engine:") || strings.HasPrefix(err.Error(), "turn:")) { // operators read it
			t.Errorf("options with %s: %v", name, err)
		}
	}
	// Each value of the tuning is needed by some part.
	for i := range reflect.TypeFor[config.Tuning]().NumField() {
		field := reflect.TypeFor[config.Tuning]().Field(i).Name
		if field == "BridgeRetry" || field == "EventPage" {
			continue // of the command layer
		}
		o := engine.Filled(engine.Options{})
		reflect.ValueOf(&o.Tuning).Elem().Field(i).SetZero()
		if _, err := engine.New(st, o); err == nil {
			t.Errorf("New accepted a tuning without %s", field)
		}
	}
}

// counting counts what a look asks the store for.
type counting struct {
	store.Store
	looks, single, grouped atomic.Int64
}

func (c *counting) Ready(ctx context.Context, rts []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	c.looks.Add(1)
	return c.Store.Ready(ctx, rts, runners, limit, perTenant)
}

func (c *counting) Held(ctx context.Context, owner string) (int, error) {
	c.single.Add(1)
	return c.Store.Held(ctx, owner)
}

func (c *counting) HeldBy(ctx context.Context, owners []string) (map[string]int, error) {
	if len(owners) > 0 { // without any, the engine only asks whether the database is there
		c.grouped.Add(1)
	}
	return c.Store.HeldBy(ctx, owners)
}

// A look costs the same number of queries however many runners are connected.
func TestLookAsksOnceForAllRunners(t *testing.T) {
	c := &counting{}
	r := newRigOn(t, nil, func(st store.Store) store.Store { c.Store = st; return c })
	const runners = 25
	for i := range runners {
		r.connect(fmt.Sprint("r", i), "agent", "v1", 1)
	}
	from := c.looks.Load() + 1 // that one can have begun before the last runner came
	await.Until(r, "some looks", func() bool { return c.looks.Load() >= from+10 })
	looks, single, grouped := c.looks.Load(), c.single.Load(), c.grouped.Load()
	if single != 0 || grouped > looks+1 {
		t.Fatalf("%d looks with %d runners made %d queries for one runner and %d for all", looks, runners, single, grouped)
	}
	// It still finds the one that has room.
	rn := r.connect("last", "other", "v1", 1)
	r.submit("other")
	first := rn.assignment()
	_, second := r.submit("other")
	r.barrier()
	rn.idle()
	rn.finish(first)
	if a := rn.assignment(); a.Turn.ID != second {
		t.Fatalf("got turn %s; want %s", a.Turn.ID, second)
	}
}

// timed notes until when each call of a look may take.
type timed struct {
	store.Store
	lease time.Duration

	mu    sync.Mutex
	calls []string
	until []time.Time
}

func (s *timed) SetLease(ttl time.Duration) { s.lease = ttl; s.Store.SetLease(ttl) }

func (s *timed) note(ctx context.Context, call string) {
	until, _ := ctx.Deadline()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls, s.until = append(s.calls, call), append(s.until, until)
}

func (s *timed) Peek(ctx context.Context, thread string) (store.Peeked, error) {
	s.note(ctx, "Peek")
	return s.Store.Peek(ctx, thread)
}

func (s *timed) Held(ctx context.Context, owner string) (int, error) {
	s.note(ctx, "Held")
	return s.Store.Held(ctx, owner)
}

func (s *timed) Claim(ctx context.Context, thread, owner string, ttl time.Duration) (*model.Lease, error) {
	s.note(ctx, "Claim")
	return s.Store.Claim(ctx, thread, owner, ttl)
}

func (s *timed) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	s.note(ctx, "FencedTree")
	return s.Store.FencedTree(ctx, l, fn)
}

func (s *timed) Fenced(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	s.note(ctx, "Fenced")
	return s.Store.Fenced(ctx, l, fn)
}

// A slow call takes no time from those after it: once a thread is claimed, its
// turn must reach the runner, or the thread must be given back.
func TestEachCallOfALookHasItsTime(t *testing.T) {
	s := &timed{}
	r := newRigOn(t, func(o *engine.Options) { o.SweepInterval = time.Hour; o.Workers = 1 }, func(st store.Store) store.Store { s.Store = st; return s })
	if s.lease != time.Minute {
		t.Errorf("the store was told that leases last %s; want 1m", s.lease)
	}
	rn := r.connect("r1", "agent", "v1", 1)
	rn.broken.Store(true) // so that the turn is given back
	r.submit("agent")
	want := []string{"Peek", "Held", "Claim", "FencedTree", "Peek", "Fenced"}
	await.Until(r, "the thread is given back", func() bool { s.mu.Lock(); defer s.mu.Unlock(); return len(s.calls) >= len(want) })
	s.mu.Lock()
	defer s.mu.Unlock()
	if got := s.calls[:len(want)]; !slices.Equal(got, want) {
		t.Fatalf("the look called %q; want %q", got, want)
	}
	for i := range want {
		if i == len(want)-1 { // one call with the look before it
			break
		}
		if s.until[i].IsZero() || i > 0 && !s.until[i].After(s.until[i-1]) {
			t.Errorf("%s may take until %s, and the call before it had less or as long", want[i], s.until[i])
		}
	}
}

func TestRunnerGetsReadyThread(t *testing.T) {
	r := newRig(t, nil)
	rn := r.connect("r1", "agent", "v1", 5)
	thread, id := r.submit("agent")
	a := rn.assignment()
	if a.Thread.ID != thread || a.Turn.ID != id || a.Attempt != 1 || a.Lease.Owner != "r1" || a.Lease.Thread != thread {
		t.Fatalf("got %+v; want turn %s of thread %s for r1", a, id, thread)
	}
	rn.end(a)
	r.barrier()
	rn.idle()
}

func TestConnectingRunnerGetsWaitingThread(t *testing.T) {
	// The sweep is far away, so the wake has to do it.
	r := newRig(t, func(o *engine.Options) { o.SweepInterval = time.Hour })
	thread, _ := r.submit("agent")
	other := r.connect("other", "something-else", "v1", 5)
	if a := r.connect("r1", "agent", "v1", 5).assignment(); a.Thread.ID != thread {
		t.Fatalf("got thread %s; want %s", a.Thread.ID, thread)
	}
	other.idle()
}

func TestFullRunnerGetsNothing(t *testing.T) {
	r := newRig(t, nil)
	const limit, threads = 2, 5 // so three slots become free while threads wait
	rn := r.connect("r1", "agent", "v1", limit)
	for range threads {
		r.submit("agent")
	}
	seen := map[string]bool{}
	var held []*model.Assignment
	for len(seen) < threads {
		for len(held) < limit && len(seen) < threads {
			a := rn.assignment()
			if seen[a.Thread.ID] {
				t.Fatalf("thread %s was assigned twice", a.Thread.ID)
			}
			seen[a.Thread.ID] = true
			held = append(held, a)
		}
		r.barrier()
		rn.idle() // it is full, or there is nothing left
		rn.end(held[0])
		r.barrier()
		rn.idle() // an idle thread still uses its slot
		rn.release(held[0])
		held = held[1:]
	}
}

func TestCancelledTurnEndsWithoutARunner(t *testing.T) {
	r := newRig(t, nil)
	thread, id := r.submit("agent")
	r.ok(r.e.Cancel(r.ctx, model.CancelTarget{Turn: id}))
	var evs []model.Event
	await.Until(r, "the turn to end", func() bool {
		var err error
		evs, _, err = r.st.Events(r.ctx, thread, 0, 10)
		r.ok(err)
		return len(evs) > 0
	})
	if len(evs) != 1 || evs[0].Type != model.EventTurnEnded || evs[0].TurnID != id ||
		!strings.Contains(string(evs[0].Data), `"cancelled"`) {
		t.Fatalf("events %+v; want one turn.ended with status cancelled", evs)
	}
}

func TestCancelReachesTheRunner(t *testing.T) {
	r := newRig(t, nil)
	rn, other := r.connect("r1", "agent", "v1", 5), r.connect("r2", "something-else", "v1", 5)
	thread, id := r.submit("agent")
	rn.assignment()
	r.ok(r.e.Cancel(r.ctx, model.CancelTarget{Thread: thread}))
	w := rn.next()
	if w.Cancel == nil || *w.Cancel != (model.WorkCancel{Thread: thread, Turn: id}) {
		t.Fatalf("got %+v; want the cancel of turn %s", w, id)
	}
	other.idle()
	if err := r.e.Cancel(r.ctx, model.CancelTarget{Turn: "nothing"}); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("cancel of an unknown turn: %v; want ErrNotFound", err)
	}
}

func TestDeadRunnerIsReplaced(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.LeaseTTL = 2 * time.Second })
	dead := r.connect("r1", "agent", "v1", 5)
	thread, id := r.submit("agent")
	first := dead.assignment()
	dead.remove()
	second := r.connect("r2", "agent", "v1", 5).assignment()
	if second.Thread.ID != thread || second.Turn.ID != id || second.Attempt != 2 || second.Lease.Epoch <= first.Lease.Epoch {
		t.Fatalf("got %+v; want attempt 2 of turn %s at a later epoch than %d", second, id, first.Lease.Epoch)
	}
	if _, err := r.e.Turns.Text(r.ctx, first.Lease, id, "k", 0, "late"); !errors.Is(err, model.ErrLeaseLost) {
		t.Fatalf("a write of the dead runner: %v; want ErrLeaseLost", err)
	}
}

// A runner that is still connected but stopped renewing loses its stream
// with its lease, so it is not handed the same thread again.
func TestSilentRunnerIsDropped(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.LeaseTTL = 2 * time.Second })
	silent := r.connect("r1", "agent", "v1", 5)
	_, id := r.submit("agent")
	silent.assignment()
	await.Until(r, "the silent runner to be dropped", func() bool { return silent.dropped.Load() == 1 })
	if a := r.connect("r2", "agent", "v1", 5).assignment(); a.Turn.ID != id {
		t.Fatalf("got turn %s; want %s", a.Turn.ID, id)
	}
	silent.idle()
}

// The turn that couldn't be sent never ran. It goes to another runner at
// once, although its runtime can't replay.
func TestBrokenStreamIsDropped(t *testing.T) {
	r := newRig(t, nil)
	broken := &runner{rig: r, id: "r1", work: make(chan model.Work, 1), bare: true}
	broken.broken.Store(true)
	r.attach(broken, "agent", "v1", 5)
	_, id := r.submit("agent")
	await.Until(r, "the broken runner to be dropped", func() bool { return broken.dropped.Load() == 1 })
	second := &runner{rig: r, id: "r2", work: make(chan model.Work, 100), bare: true}
	r.attach(second, "agent", "v1", 5)
	if a := second.assignment(); a.Turn.ID != id || a.Attempt != 1 {
		t.Fatalf("got %+v; want attempt 1 of turn %s", a, id)
	}
}

// Turns that wait for a runtime version nobody here has must not keep
// their tenant's other threads from running, however many there are.
func TestStrandedVersionsDoNotBlockATenant(t *testing.T) {
	r := newRig(t, nil)
	old := r.connect("r1", "agent", "v1", 100)
	const stranded = 10
	started := map[string]string{} // turn to thread
	for range stranded {
		thread, id := r.submit("agent")
		started[id] = thread
	}
	held := old.assignments(stranded)
	old.remove()
	for _, a := range held { // in the middle of their turns
		old.release(a)
	}

	upgraded := r.connect("r2", "agent", "v2", 100)
	_, fresh := r.submit("agent")
	if a := upgraded.assignment(); a.Turn.ID != fresh {
		t.Fatalf("v2 got turn %s, which started on v1", a.Turn.ID)
	}
	upgraded.idle()

	back := r.connect("r3", "agent", "v1", 100)
	for _, a := range back.assignments(stranded) {
		if started[a.Turn.ID] != a.Thread.ID {
			t.Fatalf("got turn %s, which is not one of the stranded ones", a.Turn.ID)
		}
		delete(started, a.Turn.ID)
	}
}

// wrapped is a throwaway queue that counts what passes through it.
type wrapped struct {
	*queuetest.Throwaway
	mu    sync.Mutex
	wakes int
	looks int
}

func (q *wrapped) Wake(ctx context.Context, w driver.Wake) error {
	q.mu.Lock()
	q.wakes++
	q.mu.Unlock()
	return q.Throwaway.Wake(ctx, w)
}

func (q *wrapped) Run(ctx context.Context, n int, next driver.Next) error {
	return q.Throwaway.Run(ctx, n, func(ctx context.Context, w driver.Wake) error {
		q.mu.Lock()
		q.looks++
		q.mu.Unlock()
		return next(ctx, w)
	})
}

func TestQueueOption(t *testing.T) {
	q := &wrapped{Throwaway: queuetest.NewThrowaway(t, queuetest.Modes[0])}
	r := newRig(t, func(o *engine.Options) {
		o.SweepInterval = time.Hour
		o.Queue = q
	})
	rn := r.connect("r1", "agent", "v1", 1)
	r.submit("agent")
	rn.assignment()
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.wakes != 1 || q.looks != 1 {
		t.Fatalf("%d wakes and %d looks went through the given queue; want the submit's", q.wakes, q.looks)
	}
}

// Many threads with several turns each, on two runners. Each turn runs once,
// after the one before it, and no thread is with two runners.
func TestTurnsRunInOrder(t *testing.T) {
	r := newRig(t, nil)
	const threads, turns = 8, 4
	order := map[string][]string{}
	for range threads {
		thread, first := r.submit("agent")
		order[thread] = []string{first}
	}
	var wg sync.WaitGroup
	var left atomic.Int32
	left.Store(threads * turns)
	stop := make(chan struct{})
	for i := range 2 {
		rn := r.connect(fmt.Sprintf("r%d", i), "agent", "v1", 3)
		wg.Go(func() {
			for {
				var w model.Work
				select {
				case <-stop:
					return
				case w = <-rn.work:
				}
				// As in the SDKs, no offer waits for the turns of another thread, or it
				// could lapse meanwhile.
				wg.Go(func() {
					for o := w.Offer; o != nil; {
						a, _, err := r.e.Accept(r.ctx, o.Lease, o.Turn, rn.rt)
						if err != nil || a == nil || a.Attempt != 1 {
							t.Errorf("accepting turn %s gave %+v, %v; want its first attempt", o.Turn, a, err)
							return
						}
						next, err := r.e.Turns.End(r.ctx, a.Lease, a.Turn.ID, model.TurnDone, nil, "", nil)
						if err != nil {
							t.Errorf("ending turn %s: %v", a.Turn.ID, err)
							return
						}
						if next == nil {
							if _, err := r.e.Turns.SaveRefs(r.ctx, a.Lease, nil, true, ""); err != nil {
								t.Errorf("giving up thread %s: %v", a.Thread.ID, err)
							}
							r.e.Nudge(r.ctx)
						}
						o = next
						left.Add(-1)
					}
				})
			}
		})
	}
	for range turns - 1 {
		for thread := range order {
			order[thread] = append(order[thread], r.resubmit(thread))
		}
	}
	await.Until(r, "every turn to end", func() bool { return left.Load() == 0 })
	close(stop)
	wg.Wait()
	for thread, want := range order {
		evs, _, err := r.st.Events(r.ctx, thread, 0, 100)
		r.ok(err)
		var got []string
		for _, e := range evs {
			got = append(got, e.Type+" "+e.TurnID)
		}
		var all []string
		for _, id := range want {
			all = append(all, model.EventTurnStarted+" "+id, model.EventTurnEnded+" "+id)
		}
		if !slices.Equal(got, all) {
			t.Fatalf("thread %s has the log %v; want %v", thread, got, all)
		}
	}
}

// A thread that has a time doesn't run before it, however often the engine
// is woken. Then the sweep finds it.
func TestDelayedThreadWaits(t *testing.T) {
	r := newRig(t, nil)
	thread, id := r.submit("agent")
	due := time.Now().Add(300 * time.Millisecond)
	r.db.Exec(t, `UPDATE threads SET ready_at = $2 WHERE id = $1`, thread, r.db.Time(due))
	rn := r.connect("r1", "agent", "v1", 5)
	r.barrier()
	if time.Now().Before(due) {
		rn.idle()
	}
	a := rn.assignment()
	if now := time.Now(); a.Turn.ID != id || now.Before(due) {
		t.Fatalf("got turn %s at %s; want %s, and not before %s", a.Turn.ID, now, id, due)
	}
}

// wake reads until the runner is told that the thread has work. The sweep
// repeats the news, so there may be several.
func (rn *runner) wake(thread string) {
	rn.Helper()
	if w := rn.next(); w.Wake == nil || w.Wake.Thread != thread {
		rn.Fatalf("runner %s was sent %+v; want a wake for thread %s", rn.id, w, thread)
	}
}

func (r *rig) resubmit(thread string) string {
	r.Helper()
	sent, _, err := r.st.Submit(r.ctx, thread, store.Submission{Input: []model.Message{{Role: "user", Text: "again"}}})
	r.ok(err)
	return sent.Turn.ID
}

// The next turn of a thread goes to the runner that holds it, and that
// runner asks for it.
func TestHeldThreadWakesItsOwner(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.SweepInterval = time.Hour })
	rn, other := r.connect("r1", "agent", "v1", 1), r.connect("r2", "something-else", "v1", 5)
	thread, _ := r.submit("agent")
	a := rn.assignment()
	rn.end(a)
	r.attach(other, "agent", "v1", 5) // could run it, and has room

	id := r.resubmit(thread)
	rn.wake(thread)
	if p, err := r.st.Peek(r.ctx, thread); err != nil || !p.Idle || p.Owner != "r1" {
		t.Fatalf("the thread is %+v, %v; want it still idle with r1", p, err)
	}
	next, err := r.e.Turns.Next(r.ctx, a.Lease, rn.rt)
	r.ok(err)
	if next == nil || next.Turn != id || next.Lease != a.Lease {
		t.Fatalf("got %+v; want turn %s under the same lease", next, id)
	}
	other.idle()
}

// A wake that was missed comes again when the runner dials in, and with the
// sweep.
func TestHeldThreadWakesAReconnectedOwner(t *testing.T) {
	r := newRig(t, nil)
	rn := r.connect("r1", "agent", "v1", 5)
	thread, _ := r.submit("agent")
	rn.end(rn.assignment())
	rn.remove()
	r.resubmit(thread)
	other := r.connect("r2", "agent", "v1", 5)
	r.barrier()
	other.idle()
	r.attach(rn, "agent", "v1", 5)
	for range 3 {
		rn.wake(thread)
	}
	p, err := r.st.Peek(r.ctx, thread)
	r.ok(err)
	if !p.Idle {
		t.Fatalf("the thread is %+v; want it still held", p)
	}
}

// A runner whose stream can't take a wake is not dropped for it.
func TestFailedWakeIsNoReasonToDrop(t *testing.T) {
	r := newRig(t, nil)
	rn := r.connect("r1", "agent", "v1", 5)
	thread, _ := r.submit("agent")
	rn.end(rn.assignment())
	rn.broken.Store(true)
	r.resubmit(thread)
	r.barrier()
	rn.broken.Store(false)
	rn.wake(thread)
	if rn.dropped.Load() != 0 {
		t.Fatal("the runner was dropped")
	}
}

// A thread whose owner died while it was idle goes to another runner, or
// has its cancel settled by the engine, once there is something to do.
func TestIdleOwnerDies(t *testing.T) {
	r := newRig(t, nil)
	dead := r.connect("r1", "agent", "v1", 5)
	one, _ := r.submit("agent")
	rn1 := dead.assignment()
	two, _ := r.submit("agent")
	rn2 := dead.assignment()
	dead.end(rn1)
	dead.end(rn2)
	dead.remove()
	_, err := r.st.Renew(r.ctx, []model.Lease{rn1.Lease, rn2.Lease}, time.Millisecond)
	r.ok(err)

	cancelled := r.resubmit(two)
	r.ok(r.e.Cancel(r.ctx, model.CancelTarget{Turn: cancelled}))
	await.Until(r, "the cancelled turn to end without a runner", func() bool {
		evs, _, err := r.st.Events(r.ctx, two, 0, 10)
		r.ok(err)
		return len(evs) == 3 && evs[2].Type == model.EventTurnEnded && evs[2].TurnID == cancelled
	})
	id := r.resubmit(one)
	a := r.connect("r2", "agent", "v1", 5).assignment()
	if a.Turn.ID != id || a.Attempt != 1 || a.Lease.Epoch <= rn1.Lease.Epoch {
		t.Fatalf("got %+v; want the first attempt of turn %s at a later epoch", a, id)
	}
}

// A runner that let go of an idle thread is not stuck, so its stream stays.
func TestAbandonedIdleThreadIsNoReasonToDrop(t *testing.T) {
	r := newRig(t, nil)
	rn := r.connect("r1", "agent", "v1", 5)
	thread, _ := r.submit("agent")
	a := rn.assignment()
	rn.end(a)
	_, err := r.st.Renew(r.ctx, []model.Lease{a.Lease}, time.Millisecond)
	r.ok(err)
	r.expired(thread, 0)
	id := r.resubmit(thread)
	if again := rn.assignment(); again.Turn.ID != id || again.Lease.Epoch <= a.Lease.Epoch {
		t.Fatalf("got %+v; want turn %s under a new lease", again, id)
	}
	if rn.dropped.Load() != 0 {
		t.Fatal("the runner was dropped")
	}
}

// Only an instance that has just started, or had an outage, waits with an idle thread
// whose lease ran out. One that has been up for a while offers the turn at once.
func TestAbandonedIdleThreadGoesOnAtOnce(t *testing.T) {
	r := newRig(t, nil)
	rn := r.connect("r1", "agent", "v1", 5)
	thread, _ := r.submit("agent")
	a := rn.assignment()
	// The first time, this waits until the instance has settled.
	for n := range 3 {
		rn.end(a)
		_, err := r.st.Renew(r.ctx, []model.Lease{a.Lease}, time.Millisecond)
		r.ok(err)
		r.expired(thread, 0)
		began := time.Now()
		id := r.resubmit(thread)
		if a = rn.assignment(); a.Turn.ID != id {
			t.Fatalf("got %+v; want turn %s", a, id)
		}
		if took := time.Since(began); n > 0 && took > engine.SettleFor/2 {
			t.Errorf("the turn waited for %s on an instance that has settled", took)
		}
	}
}

// unsettled is a store that fails whenever the engine asks if the database is there,
// until it is back. So until then, its runners never had the time to get through for
// the engine, however slow the test is. Everything else works.
type unsettled struct {
	store.Store
	back atomic.Bool
}

func (u *unsettled) HeldBy(ctx context.Context, owners []string) (map[string]int, error) {
	if len(owners) == 0 && !u.back.Load() {
		return nil, errors.New("the database is gone")
	}
	return u.Store.HeldBy(ctx, owners)
}

// The lease of an idle thread ran out while botcore was away, and a turn waits. The
// runner may have been giving the thread back, with the refs of its pause. So botcore
// waits with this thread too, or the turn would go on without them.
func TestPauseOutlastsItsLease(t *testing.T) {
	r := newRigOn(t, nil, func(st store.Store) store.Store { return &unsettled{Store: st} })
	rn := r.connect("r1", "agent", "v1", 5)
	thread, _ := r.submit("agent")
	a := rn.assignment()
	rn.end(a)
	_, err := r.st.Renew(r.ctx, []model.Lease{a.Lease}, time.Millisecond)
	r.ok(err)
	await.Until(r, "the lease to run out", func() bool {
		p, err := r.st.Peek(r.ctx, thread)
		r.ok(err)
		return p.LeaseExpired
	})
	id := r.resubmit(thread)
	r.barrier()
	rn.idle()
	_, err = r.e.Turns.SaveRefs(r.ctx, a.Lease, map[string]string{"snap": "s1"}, true, "")
	r.ok(err)
	if again := rn.assignment(); again.Turn.ID != id || again.Refs["snap"].Value != "s1" {
		t.Fatalf("got %+v; want turn %s with the refs of the pause", again, id)
	}
}

// deletion is the deletion that the runner is sent next. A cancel that it was
// sent before may come again first: the engine sends one whenever it finds the
// turn cancelled, and a runner takes that twice without harm.
func (rn *runner) deletion() *model.Deletion {
	rn.Helper()
	w := rn.next()
	for w.Cancel != nil && rn.cancelled[w.Cancel.Turn] {
		w = rn.next()
	}
	if w.Deleted == nil {
		rn.Fatalf("runner %s was sent %+v; want a deletion", rn.id, w)
	}
	return w.Deleted
}

func TestDeletionReachesOneRunner(t *testing.T) {
	r := newRig(t, nil)
	rn, other := r.connect("r1", "agent", "v1", 5), r.connect("r2", "something-else", "v1", 5)
	thread, _ := r.submit("agent")
	a := rn.assignment()
	_, err := r.e.Turns.SaveRefs(r.ctx, a.Lease, map[string]string{"snap": "s1"}, false, "")
	r.ok(err)
	const lease = time.Second
	start := time.Now()
	_, err = r.st.Renew(r.ctx, []model.Lease{a.Lease}, lease)
	r.ok(err)
	r.ok(r.e.Delete(r.ctx, thread, false)) // which its runner holds
	d := rn.deletion()
	if waited := time.Since(start); waited < lease {
		t.Fatalf("the deletion came after %s, while the runner held the thread for %s", waited, lease)
	}
	if d.Thread != thread || d.Runtime != "agent" || d.Refs["snap"] != (model.Ref{Value: "s1", Seq: 1}) {
		t.Fatalf("got %+v; want thread %s with its refs", d, thread)
	}
	states, err := r.e.Turns.Renew(r.ctx, []model.Lease{a.Lease})
	r.ok(err)
	if !states[0].Lost {
		t.Fatalf("the lease is %+v; want it lost", states[0])
	}
	r.barrier()
	rn.idle()
	other.idle()
	if err := r.e.Delete(r.ctx, thread, false); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("a second delete: %v; want ErrNotFound", err)
	}
}

func TestDeletionWaitsForARunner(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.SweepInterval = time.Hour })
	want := map[string]bool{}
	for range 40 { // more than one batch
		thread, _ := r.submit("agent")
		r.ok(r.e.Delete(r.ctx, thread, false))
		want[thread] = true
	}
	rn := r.connect("r1", "agent", "v1", 5)
	for len(want) > 0 {
		d := rn.deletion()
		if !want[d.Thread] {
			t.Fatalf("thread %s was sent twice or was never deleted", d.Thread)
		}
		delete(want, d.Thread)
	}
}

func TestDeletionComesAgainUntilConfirmed(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.DeletionRedelivery = 100 * time.Millisecond })
	first := r.connect("r1", "agent", "v1", 5)
	thread, _ := r.submit("agent")
	first.finish(first.assignment())
	r.ok(r.e.Delete(r.ctx, thread, false))
	d := first.deletion()
	first.remove()
	second := r.connect("r2", "agent", "v2", 5) // any version will do
	again := second.deletion()
	if again.ID != d.ID || again.Thread != thread || again.Take == d.Take {
		t.Fatalf("got %+v; want deletion %d again, and another take", again, d.ID)
	}
	// It is sent until the last notice is confirmed, and on a slow machine that
	// may be a later one by now.
	last := again.Take
	await.Until(t, "the deletion to be gone", func() bool {
		for len(second.work) > 0 {
			last = second.deletion().Take
		}
		r.ok(r.st.DeletionDone(r.ctx, d.ID, last, nil))
		var left int
		r.db.Row(t, []any{&left}, `SELECT count(*) FROM deletions`)
		return left == 0
	})
	// Without the row there is nothing to send. One notice can have been on its way,
	// and the one of another thread that is deleted now comes after it.
	next, _ := r.submit("agent")
	second.finish(second.assignmentAfter(d.ID))
	r.ok(r.e.Delete(r.ctx, next, false))
	if d := second.deletion(); d.Thread != next {
		t.Errorf("thread %s was sent again after the confirmation; want only %s", d.Thread, next)
	}
	second.idle()
}

// A queued turn that is cancelled ends at once, however long the turn before it
// runs.
func TestCancelBehindARunningTurnIsPrompt(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.SweepInterval = time.Hour })
	rn := r.connect("w", "agent", "", 1)
	thread, _ := r.submit("agent")
	a := rn.assignment()
	sent, _, err := r.st.Submit(r.ctx, thread, store.Submission{})
	r.ok(err)
	behind := sent.Turn.ID
	r.ok(r.e.Cancel(r.ctx, model.CancelTarget{Turn: behind}))
	await.Until(r, "the end of the turn in the log", func() bool {
		evs, _, err := r.st.Events(r.ctx, thread, 0, 100)
		r.ok(err)
		last := evs[len(evs)-1]
		return last.TurnID == behind && last.Type == model.EventTurnEnded
	})
	rn.finish(a) // under its lease as before
}
