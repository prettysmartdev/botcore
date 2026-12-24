package engine_test

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/engine"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

func newStore(t *testing.T) store.Store {
	t.Helper()
	t.Parallel()
	url := os.Getenv("BOTCORE_TEST_DATABASE_URL")
	if url == "" {
		if os.Getenv("BOTCORE_TEST_REQUIRE_DB") == "1" {
			t.Fatal("BOTCORE_TEST_DATABASE_URL is not set")
		}
		t.Skip("set BOTCORE_TEST_DATABASE_URL to run the tests that need Postgres")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	name := "test_" + strings.ToLower(rand.Text())
	cfg.ConnConfig.RuntimeParams["search_path"] = name
	cfg.MaxConns = 8
	ctx := context.Background()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `CREATE SCHEMA `+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(ctx, `DROP SCHEMA `+name+` CASCADE`); err != nil {
			t.Error(err)
		}
	})
	if err := schema.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return postgres.New(pool)
}

// rig is a running engine on a Postgres schema of its own.
type rig struct {
	*testing.T
	ctx context.Context
	st  store.Store
	e   *engine.Engine
}

func newRig(t *testing.T, change func(*engine.Options)) *rig {
	t.Helper()
	st := newStore(t)
	o := engine.Options{LeaseTTL: time.Minute, SweepInterval: 20 * time.Millisecond, Workers: 4,
		MaxAttempts: 3, Tree: model.DefaultTreeLimits, Logger: slog.New(slog.DiscardHandler)}
	if change != nil {
		change(&o)
	}
	e, err := engine.New(st, o)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	done := make(chan error, 1)
	go func() { done <- e.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	return &rig{T: t, ctx: ctx, st: st, e: e}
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
	sent, err := r.st.Submit(r.ctx, th.ID, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}})
	r.ok(err)
	return th.ID, sent.Turn.ID
}

// eventually polls until ok returns true.
func (r *rig) eventually(what string, ok func() bool) {
	r.Helper()
	for deadline := time.Now().Add(15 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			r.Fatalf("timed out waiting for %s", what)
		}
	}
}

// runner is a connected runner that records what it is sent.
type runner struct {
	*rig
	id      string
	work    chan dispatch.Work
	dropped atomic.Int32
	broken  atomic.Bool
	bare    bool // its runtime can do nothing
	remove  func()
}

func (rn *runner) Send(_ context.Context, w dispatch.Work) error {
	if rn.broken.Load() {
		return errors.New("the stream is broken")
	}
	rn.work <- w
	return nil
}

func (r *rig) connect(id, runtime, version string, maxTurns int) *runner {
	rn := &runner{rig: r, id: id, work: make(chan dispatch.Work, 100)}
	r.attach(rn, runtime, version, maxTurns)
	return rn
}

func (r *rig) attach(rn *runner, runtime, version string, maxTurns int) {
	caps := model.Capabilities{Replay: true, Park: true}
	if rn.bare {
		caps = model.Capabilities{}
	}
	rn.remove = r.e.Connect(r.ctx, &dispatch.Runner{ID: rn.id, MaxTurns: maxTurns, Conn: rn,
		Runtimes: map[string]turn.Runtime{runtime: {Version: version, Caps: caps}},
		Drop:     func() { rn.dropped.Add(1) }})
}

func (rn *runner) next() dispatch.Work {
	rn.Helper()
	select {
	case w := <-rn.work:
		return w
	case <-time.After(15 * time.Second):
		rn.Fatalf("runner %s was sent nothing", rn.id)
		return dispatch.Work{}
	}
}

func (rn *runner) assignment() *turn.Assignment {
	rn.Helper()
	w := rn.next()
	if w.Assignment == nil {
		rn.Fatalf("runner %s was sent %+v; want an assignment", rn.id, w)
	}
	return w.Assignment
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
func (rn *runner) end(a *turn.Assignment) {
	rn.Helper()
	next, err := rn.e.Turns.End(rn.ctx, a.Lease, a.Turn.ID, model.TurnDone, nil, "")
	rn.ok(err)
	if next != nil {
		rn.Fatalf("thread %s had another turn", a.Thread.ID)
	}
}

// finish ends the thread's last turn and gives the thread up.
func (rn *runner) finish(a *turn.Assignment) {
	rn.Helper()
	rn.end(a)
	rn.release(a)
}

// release gives a thread up.
func (rn *runner) release(a *turn.Assignment) {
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

func TestNewChecksOptions(t *testing.T) {
	for name, o := range map[string]engine.Options{
		"no workers":  {LeaseTTL: time.Second, MaxAttempts: 1},
		"no lease":    {Workers: 1, MaxAttempts: 1},
		"no attempts": {Workers: 1, LeaseTTL: time.Second},
	} {
		if _, err := engine.New(nil, o); err == nil {
			t.Errorf("New accepted options with %s", name)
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
	const limit, threads = 2, 9
	rn := r.connect("r1", "agent", "v1", limit)
	for range threads {
		r.submit("agent")
	}
	seen := map[string]bool{}
	var held []*turn.Assignment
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
	r.ok(r.e.Cancel(r.ctx, store.CancelTarget{Turn: id}))
	var evs []model.Event
	r.eventually("the turn to end", func() bool {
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
	r.ok(r.e.Cancel(r.ctx, store.CancelTarget{Thread: thread}))
	w := rn.next()
	if w.Cancel == nil || *w.Cancel != (dispatch.Cancel{Thread: thread, Turn: id}) {
		t.Fatalf("got %+v; want the cancel of turn %s", w, id)
	}
	other.idle()
	if err := r.e.Cancel(r.ctx, store.CancelTarget{Turn: "nothing"}); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("cancel of an unknown turn: %v; want ErrNotFound", err)
	}
}

func TestDeadRunnerIsReplaced(t *testing.T) {
	r := newRig(t, func(o *engine.Options) { o.LeaseTTL = 250 * time.Millisecond })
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
	r := newRig(t, func(o *engine.Options) { o.LeaseTTL = 250 * time.Millisecond })
	silent := r.connect("r1", "agent", "v1", 5)
	_, id := r.submit("agent")
	silent.assignment()
	r.eventually("the silent runner to be dropped", func() bool { return silent.dropped.Load() == 1 })
	if a := r.connect("r2", "agent", "v1", 5).assignment(); a.Turn.ID != id {
		t.Fatalf("got turn %s; want %s", a.Turn.ID, id)
	}
	silent.idle()
}

// The turn that couldn't be sent never ran. It goes to another runner at
// once, although its runtime can't replay.
func TestBrokenStreamIsDropped(t *testing.T) {
	r := newRig(t, nil)
	broken := &runner{rig: r, id: "r1", work: make(chan dispatch.Work, 1), bare: true}
	broken.broken.Store(true)
	r.attach(broken, "agent", "v1", 5)
	_, id := r.submit("agent")
	r.eventually("the broken runner to be dropped", func() bool { return broken.dropped.Load() == 1 })
	second := &runner{rig: r, id: "r2", work: make(chan dispatch.Work, 100), bare: true}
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
	var held []*turn.Assignment
	for range stranded {
		held = append(held, old.assignment())
	}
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
	for range stranded {
		a := back.assignment()
		if started[a.Turn.ID] != a.Thread.ID {
			t.Fatalf("got turn %s, which is not one of the stranded ones", a.Turn.ID)
		}
		delete(started, a.Turn.ID)
	}
}

// wrapped counts what passes through a queue.
type wrapped struct {
	driver.Queue
	mu    sync.Mutex
	wakes int
	looks int
}

func (q *wrapped) Wake(ctx context.Context, tx driver.Tx, w driver.Wake) error {
	q.mu.Lock()
	q.wakes++
	q.mu.Unlock()
	return q.Queue.Wake(ctx, tx, w)
}

func (q *wrapped) Run(ctx context.Context, n int, next driver.Next) error {
	return q.Queue.Run(ctx, n, func(ctx context.Context, w driver.Wake) error {
		q.mu.Lock()
		q.looks++
		q.mu.Unlock()
		return next(ctx, w)
	})
}

func TestQueueOption(t *testing.T) {
	q := &wrapped{}
	r := newRig(t, func(o *engine.Options) {
		o.SweepInterval = time.Hour
		o.Queue = func(builtin driver.Queue) driver.Queue {
			q.Queue = builtin
			return q
		}
	})
	if name := q.Info().Name; name != "builtin" {
		t.Fatalf("the engine passed a queue called %q; want the built-in one", name)
	}
	rn := r.connect("r1", "agent", "v1", 1)
	r.submit("agent")
	rn.assignment()
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.wakes < 2 || q.looks < 1 { // the runner's and the submit's
		t.Fatalf("%d wakes and %d looks went through the given queue; want all of them", q.wakes, q.looks)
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
	sent, err := r.st.Submit(r.ctx, thread, store.Submission{Input: []model.Message{{Role: "user", Text: "again"}}})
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
	next, err := r.e.Turns.Next(r.ctx, a.Lease, a.Turn.ID, turn.Runtime{Version: "v1"})
	r.ok(err)
	if next == nil || next.Turn.ID != id || next.Lease != a.Lease {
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
	r.ok(r.e.Cancel(r.ctx, store.CancelTarget{Turn: cancelled}))
	r.eventually("the cancelled turn to end without a runner", func() bool {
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
	time.Sleep(5 * time.Millisecond)
	id := r.resubmit(thread)
	if again := rn.assignment(); again.Turn.ID != id || again.Lease.Epoch <= a.Lease.Epoch {
		t.Fatalf("got %+v; want turn %s under a new lease", again, id)
	}
	if rn.dropped.Load() != 0 {
		t.Fatal("the runner was dropped")
	}
}

func (rn *runner) deletion() *model.Deletion {
	rn.Helper()
	w := rn.next()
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
	if again := second.deletion(); again.ID != d.ID || again.Thread != thread {
		t.Fatalf("got %+v; want deletion %d again", again, d.ID)
	}
	r.ok(r.st.DeletionDone(r.ctx, d.ID))
	time.Sleep(150 * time.Millisecond)
	for len(second.work) > 0 { // sent before it was confirmed
		<-second.work
	}
	time.Sleep(300 * time.Millisecond)
	second.idle()
}
