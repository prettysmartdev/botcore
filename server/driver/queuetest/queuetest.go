// Package queuetest is the queue suite: what botcore needs of every
// driver.Queue, with the sweep behind it that the engine always adds. A driver
// may lose, repeat and delay wakes, and the suite passes all the same. The
// module of a driver runs it from a test:
//
//	func TestQueue(t *testing.T) {
//		queuetest.Run(t, func(t *testing.T, databaseURL string) driver.Queue { ... })
//	}
//
// Each test has a real store with a database of its own: a schema in the
// Postgres that BOTCORE_TEST_DATABASE_URL names, or a SQLite file if that is
// not set. Only tests may import this package.
package queuetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/database"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/queue"
)

// Open builds the driver to test, for one instance on the database that the URL
// names, in the form that BOTCORE_DATABASE_URL has. The database already has
// botcore's tables. The driver may make tables of its own there, which another
// instance may have made before. Open can skip a test on a database that the
// driver doesn't support. Nil means the built-in queue.
type Open func(t *testing.T, databaseURL string) driver.Queue

// Run runs the suite.
func Run(t *testing.T, open Open) {
	for _, tc := range []struct {
		name string
		fn   func(*suite)
	}{
		{"TurnsInOrderOneRunAtATime", testTurns},
		{"LimitsGoroutines", testLimit},
		{"NothingRunsEarly", testDelayed},
		{"FailedLookComesAgain", testRedelivery},
		{"SubmitInATransactionIsFound", testSubmitIn},
		{"StopsWithItsContext", testStop},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			t.Cleanup(cancel)
			tc.fn(&suite{T: t, ctx: ctx, db: dbtest.Open(t), open: open})
		})
	}
}

const (
	sweep       = 20 * time.Millisecond
	runtimeName = "agent"
)

type suite struct {
	*testing.T
	ctx  context.Context
	db   *dbtest.DB
	open Open
}

func (t *suite) ok(err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// start runs the queue as an instance does, on a store that is the
// instance's own, until the returned function is called. That fails the test
// if Run doesn't return nil.
func (t *suite) start(st store.Store, n int, next driver.Next) (stop func()) {
	t.Helper()
	return t.run(t.queue(st), n, next)
}

// queue builds the queue of an instance, as the engine does.
func (t *suite) queue(st store.Store) driver.Queue {
	t.Helper()
	tuned := config.Tuned()
	q, err := queue.New(st, queue.Options{Sweep: sweep, Batch: tuned.QueueBatch, PerTenant: tuned.QueuePerTenant, Logger: slog.New(slog.DiscardHandler), Driver: t.open(t.T, t.db.URL),
		Runtimes: func(context.Context) []store.RuntimeVersion { return []store.RuntimeVersion{{Name: runtimeName}} },
		Runners:  func() []string { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	st.SetAnnouncer(func(ctx context.Context, did store.Committed) {
		for _, w := range did.Wakes {
			_ = q.Wake(ctx, w) // the sweep finds what is lost
		}
	})
	return q
}

func (t *suite) run(q driver.Queue, n int, next driver.Next) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.ctx)
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx, n, next) }()
	stop = sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run: %v; want nil once its context has ended", err)
			}
		case <-time.After(15 * time.Second):
			t.Error("Run did not return after its context ended")
		}
	})
	t.Cleanup(stop)
	return stop
}

func (t *suite) thread(tenant string) string {
	t.Helper()
	th, err := t.db.Store.CreateThread(t.ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: runtimeName})
	t.ok(err)
	return th.ID
}

func (t *suite) submit(st store.Store, thread string) string {
	t.Helper()
	sent, err := dbtest.Submit(t.ctx, st, thread, store.Submission{})
	t.ok(err)
	return sent.Turn.ID
}

func (t *suite) eventually(what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

// ended counts the turns that have ended.
func (t *suite) ended() (n int) {
	t.Helper()
	t.db.Row(t, []any{&n}, `SELECT count(*) FROM turns WHERE status = 'done'`)
	return n
}

// work is a driver.Next that runs one turn of the thread, if it can have the
// thread.
func (t *suite) work(ctx context.Context, st store.Store, owner, thread string, during func()) error {
	l, err := st.Claim(ctx, thread, owner, time.Minute)
	if err != nil || l == nil {
		return err
	}
	var turn string
	if err := st.Fenced(ctx, *l, func(f store.Fenced) error {
		head, err := f.HeadTurn(ctx)
		if err != nil {
			return err
		}
		if head == nil {
			return errors.New("a claimable thread has no turn")
		}
		turn = head.ID
		_, err = f.StartTurn(ctx, turn, "", model.Capabilities{})
		return err
	}); err != nil {
		return err
	}
	during()
	return st.Fenced(ctx, *l, func(f store.Fenced) error {
		if _, err := f.Append(ctx, turn, "", model.NewEvent{Type: "ran", Data: json.RawMessage(`{}`)}); err != nil {
			return err
		}
		if err := f.EndTurn(ctx, turn, model.TurnDone, nil, ""); err != nil {
			return err
		}
		head, err := f.HeadTurn(ctx)
		if err != nil {
			return err
		}
		return f.Release(ctx, head != nil)
	})
}

// testTurns runs two instances against each other while turns are submitted
// through both.
func testTurns(t *suite) {
	const threads, turns = 12, 4
	other, err := database.Open(t.ctx, t.db.URL, database.Options{})
	t.ok(err)
	t.Cleanup(other.Close)
	var ids []string
	running := map[string]*atomic.Int32{}
	for i := range threads {
		id := t.thread(fmt.Sprintf("tenant%d", i%3))
		ids = append(ids, id)
		running[id] = &atomic.Int32{}
	}
	stores := []store.Store{t.db.Store, other.Store}
	var stops []func()
	for i, st := range stores {
		stops = append(stops, t.start(st, 4, func(ctx context.Context, w driver.Wake) error {
			if running[w.Thread] == nil {
				return nil // a nudge
			}
			return t.work(ctx, st, fmt.Sprintf("instance%d", i), w.Thread, func() {
				if n := running[w.Thread].Add(1); n != 1 {
					t.Errorf("thread %s runs %d times at once", w.Thread, n)
				}
				time.Sleep(time.Duration(rand.IntN(3)) * time.Millisecond)
				running[w.Thread].Add(-1)
			})
		}))
	}
	order := map[string][]string{}
	for n := range turns {
		for i, id := range ids {
			order[id] = append(order[id], t.submit(stores[(n+i)%2], id))
		}
	}
	t.eventually("every turn has ended", func() bool { return t.ended() == threads*turns })
	for _, stop := range stops {
		stop()
	}
	for _, id := range ids {
		evs, _, err := t.db.Store.Events(t.ctx, id, 0, 100)
		t.ok(err)
		if len(evs) != turns {
			t.Fatalf("thread %s ran %d turns; want each of %d once", id, len(evs), turns)
		}
		for n, e := range evs {
			if e.TurnID != order[id][n] {
				t.Fatalf("thread %s ran turn %s in place %d; want %s", id, e.TurnID, n, order[id][n])
			}
		}
	}
}

func testLimit(t *suite) {
	const limit, threads = 3, 10
	// They are there before the queue starts, because a driver may finish what
	// it found before it looks again.
	for range threads {
		t.submit(t.db.Store, t.thread("acme"))
	}
	var now, most atomic.Int32
	gate := make(chan struct{})
	t.start(t.db.Store, limit, func(ctx context.Context, w driver.Wake) error {
		n := now.Add(1)
		defer now.Add(-1)
		for {
			m := most.Load()
			if n <= m || most.CompareAndSwap(m, n) {
				break
			}
		}
		select {
		case <-gate:
		case <-ctx.Done():
			return nil
		}
		return t.work(ctx, t.db.Store, "me", w.Thread, func() {})
	})
	t.eventually("as many calls run as may", func() bool { return most.Load() >= limit })
	time.Sleep(3 * sweep) // time enough for one too many
	close(gate)
	t.eventually("every turn has ended", func() bool { return t.ended() == threads })
	if m := most.Load(); m != limit {
		t.Fatalf("%d calls ran at once; want %d", m, limit)
	}
}

// A thread whose time is still to come is not run before, whatever the driver
// does with a wake that comes too early. When the time comes it runs, although
// nobody wakes the driver then.
func testDelayed(t *suite) {
	const delay = 300 * time.Millisecond
	thread := t.thread("acme")
	turn := t.submit(t.db.Store, thread)
	due := time.Now().Add(delay)
	t.db.Exec(t, `UPDATE threads SET ready_at = $2 WHERE id = $1`, thread, t.db.Time(due))
	ran := make(chan time.Time, 1)
	q := t.queue(t.db.Store)
	stop := t.run(q, 2, func(ctx context.Context, w driver.Wake) error {
		if w.Thread != thread {
			return nil
		}
		return t.work(ctx, t.db.Store, "me", thread, func() { ran <- time.Now() })
	})
	defer stop()
	t.ok(q.Wake(t.ctx, driver.Wake{Thread: thread, Tenant: "acme"})) // which is too early
	select {
	case at := <-ran:
		if at.Before(due) {
			t.Errorf("turn %s ran %s early", turn, due.Sub(at))
		}
	case <-time.After(30 * time.Second):
		t.Error("the turn never ran")
	}
}

func testRedelivery(t *suite) {
	var failures atomic.Int32
	t.start(t.db.Store, 2, func(ctx context.Context, w driver.Wake) error {
		if failures.Add(1) <= 3 {
			return errors.New("not now")
		}
		return t.work(ctx, t.db.Store, "me", w.Thread, func() {})
	})
	t.submit(t.db.Store, t.thread("acme"))
	t.eventually("the turn has ended", func() bool { return t.ended() == 1 })
}

// A submit in a caller's transaction gets to the queue when botcore moves it
// there. One that was rolled back doesn't.
func testSubmitIn(t *suite) {
	t.start(t.db.Store, 2, func(ctx context.Context, w driver.Wake) error {
		return t.work(ctx, t.db.Store, "me", w.Thread, func() {})
	})
	thread := t.thread("acme")
	no := errors.New("no")
	for _, end := range []error{no, nil} {
		err := t.db.InTx(t.ctx, func(tx driver.Tx) error {
			if _, err := t.db.Store.SubmitIn(t.ctx, tx, thread, store.Submission{}); err != nil {
				return err
			}
			return end
		})
		if !errors.Is(err, end) {
			t.Fatal(err)
		}
	}
	if _, err := t.db.Store.MoveInbox(t.ctx, thread, 10); err != nil {
		t.Fatal(err)
	}
	t.eventually("the committed turn has ended", func() bool { return t.ended() == 1 })
	var turns int
	t.db.Row(t, []any{&turns}, `SELECT count(*) FROM turns`)
	if turns != 1 {
		t.Fatalf("there are %d turns; want only the committed one", turns)
	}
}

// Run returns once its context ends, and not before the calls it made have.
func testStop(t *suite) {
	began := make(chan struct{})
	var once sync.Once
	var inside atomic.Int32
	stop := t.start(t.db.Store, 2, func(ctx context.Context, _ driver.Wake) error {
		inside.Add(1)
		defer inside.Add(-1)
		once.Do(func() { close(began) })
		<-ctx.Done()
		time.Sleep(20 * time.Millisecond)
		return ctx.Err()
	})
	t.submit(t.db.Store, t.thread("acme"))
	select {
	case <-began:
	case <-time.After(30 * time.Second):
		t.Fatal("next was never called")
	}
	stop()
	if n := inside.Load(); n != 0 {
		t.Fatalf("Run returned while %d calls it made were running", n)
	}
}
