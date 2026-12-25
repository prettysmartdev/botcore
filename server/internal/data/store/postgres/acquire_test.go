package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// small is a store on a pool of its own with so many connections, and the name
// that these have.
func (m *movedLog) small(conns int32) (*postgres.Store, *pgxpool.Pool, string) {
	m.Helper()
	cfg := m.db.Pool().Config()
	cfg.MaxConns = conns
	name := fmt.Sprintf("botcore test %x", mrand.Uint64())
	cfg.ConnConfig.RuntimeParams["application_name"] = name
	pool, err := pgxpool.NewWithConfig(m.Context(), cfg)
	if err != nil {
		m.Fatal(err)
	}
	m.Cleanup(pool.Close)
	s := postgres.New(pool)
	m.Cleanup(s.Close)
	return s, pool, name
}

// lock has the threads locked until release is called.
func (m *movedLog) lock(threads ...string) (release func()) {
	m.Helper()
	tx, _ := open(m.T, m.db.Pool(), `SELECT`)
	if _, err := tx.Exec(m.Context(), `SELECT FROM threads WHERE id = ANY ($1::text[]::uuid[]) FOR UPDATE`, threads); err != nil {
		m.Fatal(err)
	}
	return func() {
		m.Helper()
		if err := tx.Rollback(m.Context()); err != nil {
			m.Fatal(err)
		}
	}
}

func nothing(store.Fenced) error { return nil }

// However many writes wait for a thread, they have no connection between their
// tries, and work on other threads goes on.
func TestLockedWritesHoldNoConnection(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	s, pool, _ := m.small(4)
	s.SetLease(time.Hour)
	s.SetTimeouts(0, time.Minute)
	release := m.lock(m.threads[0].Thread)
	const writes = 50
	errs := make(chan error, writes)
	for range writes {
		go func() { errs <- s.Fenced(ctx, m.threads[0], nothing) }()
	}
	until(t, "all of them wait", func() bool { return s.Waiting() == writes })
	missed := s.Missed()
	until(t, "one has tried again", func() bool { return s.Missed() > missed })
	until(t, "no connection is in use", func() bool { return pool.Stat().AcquiredConns() == 0 })
	quick, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.Fenced(quick, m.threads[1], nothing); err != nil {
		t.Errorf("a write to another thread: %v", err)
	}
	release()
	for range writes {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	if n := s.Waiting(); n != 0 {
		t.Errorf("%d are still in a line", n)
	}
}

// A runner's write goes before those of others that already wait for the thread.
func TestRunnersGoFirst(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	s, _, _ := m.small(4)
	s.SetLease(time.Hour)
	s.SetTimeouts(0, time.Minute)
	s.SetPatience(time.Hour)
	thread := m.threads[0].Thread
	var turn string
	if err := s.Fenced(ctx, m.threads[0], func(f store.Fenced) error {
		head, err := f.HeadTurn(ctx)
		if err != nil {
			return err
		}
		turn = head.ID
		return f.PutStep(ctx, model.Step{TurnID: turn, Key: "q", Kind: model.KindAsk, State: model.StepBegun})
	}); err != nil {
		t.Fatal(err)
	}
	release := m.lock(thread)
	const answers = 20
	var wg sync.WaitGroup
	for range answers {
		wg.Go(func() {
			if _, err := s.Answer(ctx, thread, turn, "q", json.RawMessage(`1`)); err != nil {
				t.Error(err)
			}
		})
	}
	until(t, "the answers wait", func() bool { return s.Waiting() == answers && s.Missed() > 0 })
	wg.Go(func() {
		if err := s.Fenced(ctx, m.threads[0], func(f store.Fenced) error {
			if _, answered, err := f.TakeAnswer(ctx, turn, "q"); err != nil || answered {
				t.Errorf("answered %v, %v; want the runner's write before all answers", answered, err)
			}
			return nil
		}); err != nil {
			t.Error(err)
		}
	})
	until(t, "the runner's write waits too", func() bool { return s.Waiting() == answers+1 })
	// The answer that is trying now may still get the thread if it is free by then.
	missed := s.Missed()
	until(t, "the next has tried", func() bool { return s.Missed() > missed })
	release()
	wg.Wait()
}

// Of all writes of an instance that have tried for long enough, one waits in
// Postgres at a time.
func TestOneLastResort(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	s, _, name := m.small(16)
	const threads = 10
	for len(m.threads) < threads {
		th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Submit(ctx, th.ID, store.Submission{}); err != nil {
			t.Fatal(err)
		}
		l, err := s.Claim(ctx, th.ID, "w", time.Hour)
		if err != nil || l == nil {
			t.Fatal(l, err)
		}
		m.threads = append(m.threads, *l)
	}
	s.SetTimeouts(0, time.Minute)
	s.SetLease(3 * time.Minute)
	s.SetTries(time.Second)
	ids := make([]string, threads)
	for i, l := range m.threads {
		ids[i] = l.Thread
	}
	release := m.lock(ids...)
	errs := make(chan error, threads)
	for _, l := range m.threads {
		go func() { errs <- s.Fenced(ctx, l, nothing) }()
	}
	until(t, "one waits in Postgres", func() bool { return waiters(t, m.db, name) > 0 })
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if n := waiters(t, m.db, name); n > 1 {
			t.Fatalf("%d writes wait in Postgres; want one", n)
		}
	}
	release()
	for range threads {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
}

// A thread that stays locked is an outage to whoever wants it, after a while and
// without anything done.
func TestLockWaitEnds(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	s, _, _ := m.small(8)
	child := m.children(1)[0]
	thread := m.threads[0].Thread
	ran := false
	did := func(store.Fenced) error { ran = true; return nil }
	for _, tc := range []struct {
		name        string
		locked      string
		lock, lease time.Duration
		call        func() error
	}{
		{"Fenced, by the lock timeout", thread, 2 * time.Second, time.Hour, func() error { return s.Fenced(ctx, m.threads[0], did) }},
		{"Fenced, by the lease", thread, time.Hour, 6 * time.Second, func() error { return s.Fenced(ctx, m.threads[0], did) }},
		{"FencedTree", child, time.Hour, 6 * time.Second, func() error { return s.FencedTree(ctx, m.threads[0], did) }},
		{"Answer", thread, 2 * time.Second, time.Hour, func() error {
			_, err := s.Answer(ctx, thread, thread, "q", json.RawMessage(`1`))
			return err
		}},
		{"Cancel", thread, 2 * time.Second, time.Hour, func() error { _, err := s.Cancel(ctx, store.CancelTarget{Thread: thread}); return err }},
		{"Cancel of a tree", child, 2 * time.Second, time.Hour, func() error { _, err := s.Cancel(ctx, store.CancelTarget{Tree: thread}); return err }},
		{"Delete", child, 2 * time.Second, time.Hour, func() error { return s.Delete(ctx, child, false) }},
		{"Delete whose parent is locked", thread, 2 * time.Second, time.Hour, func() error { return s.Delete(ctx, child, false) }},
		{"Delete of a tree", child, 2 * time.Second, time.Hour, func() error { return s.Delete(ctx, thread, true) }},
	} {
		s.SetTimeouts(0, tc.lock)
		s.SetLease(tc.lease)
		release := m.lock(tc.locked)
		began := time.Now()
		if err := tc.call(); !errors.Is(err, store.ErrThreadsLocked) {
			t.Errorf("%s: %v; want that the thread is locked", tc.name, err)
		}
		if took := time.Since(began); took < time.Second || took > 20*time.Second {
			t.Errorf("%s took %s; want about 2s", tc.name, took)
		}
		release()
	}
	if ran {
		t.Error("a write ran without its thread")
	}
	if n := s.Waiting(); n != 0 {
		t.Errorf("%d are still in a line", n)
	}
	var threads, cancelled int
	m.db.Row(t, []any{&threads, &cancelled}, `SELECT (SELECT count(*) FROM threads), (SELECT count(*) FROM turns WHERE cancel_requested)`)
	if threads != 3 || cancelled != 0 {
		t.Errorf("%d threads are left and %d turns cancelled; want 3 and none", threads, cancelled)
	}
}

// A call with a deadline of its own gets a definite answer before that, or its
// caller couldn't tell a locked thread from a botcore that is gone.
func TestLockWaitEndsBeforeTheCall(t *testing.T) {
	m := newMovedLog(t)
	s, _, _ := m.small(8)
	s.SetLease(time.Hour)
	s.SetTimeouts(0, time.Hour)
	thread := m.threads[0].Thread
	m.lock(thread)
	did := func(store.Fenced) error { t.Error("a write ran without its thread"); return nil }
	for name, call := range map[string]func(context.Context) error{
		"Fenced":     func(ctx context.Context) error { return s.Fenced(ctx, m.threads[0], did) },
		"FencedTree": func(ctx context.Context) error { return s.FencedTree(ctx, m.threads[0], did) },
		"Answer": func(ctx context.Context) error {
			_, err := s.Answer(ctx, thread, thread, "q", json.RawMessage(`1`))
			return err
		},
		"Cancel": func(ctx context.Context) error {
			_, err := s.Cancel(ctx, store.CancelTarget{Thread: thread})
			return err
		},
		"Delete": func(ctx context.Context) error { return s.Delete(ctx, thread, true) },
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		if err := call(ctx); !errors.Is(err, store.ErrThreadsLocked) || ctx.Err() != nil {
			t.Errorf("%s: %v, with the call's time %v; want to hear in time that the thread is locked", name, err, ctx.Err())
		}
		cancel()
	}
}

// A caller's context ends its wait, and the store works on as if it had not been
// there.
func TestLockWaitEndsWithTheCall(t *testing.T) {
	m := newMovedLog(t)
	s, _, _ := m.small(4)
	release := m.lock(m.threads[0].Thread)
	ctx, cancel := context.WithCancel(t.Context())
	errs := make(chan error, 2)
	for range 2 {
		go func() { errs <- s.Fenced(ctx, m.threads[0], nothing) }()
	}
	until(t, "both wait", func() bool { return s.Waiting() == 2 && s.Missed() > 0 })
	cancel()
	for range 2 {
		if err := <-errs; !errors.Is(err, context.Canceled) {
			t.Errorf("%v; want the context's error", err)
		}
	}
	release()
	if err := s.Fenced(t.Context(), m.threads[0], nothing); err != nil {
		t.Error(err)
	}
}

// A child with several unfinished turns is one thread. A tree write that can't have
// all of its threads pauses between its tries, also then.
func TestTreeWritePauses(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	s, _, _ := m.small(4)
	s.SetLease(time.Hour)
	s.SetTimeouts(0, time.Minute)
	child := m.children(1)[0]
	for range 2 {
		if _, _, err := s.Submit(ctx, child, store.Submission{}); err != nil {
			t.Fatal(err)
		}
	}
	release := m.lock(child)
	done := make(chan error, 1)
	began := time.Now()
	go func() { done <- s.FencedTree(ctx, m.threads[0], nothing) }()
	time.Sleep(2 * time.Second) // for so long the child is locked
	missed, most := s.Missed(), int64(10+time.Since(began)/(25*time.Millisecond))
	if missed == 0 || missed > most {
		t.Errorf("%d tries in %s; want some, and %d at most", missed, time.Since(began), most)
	}
	release()
	if err := <-done; err != nil {
		t.Error(err)
	}
}

// A thread that is deleted while its runner's write waits for it in Postgres is a
// lost lease, at once.
func TestDeletedDuringTheLastResort(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	s, _, name := m.small(4)
	s.SetTimeouts(0, time.Minute)
	s.SetLease(3 * time.Minute)
	s.SetTries(time.Second)
	thread := m.threads[0].Thread
	tx, _ := open(t, m.db.Pool(), fmt.Sprintf(`DELETE FROM threads WHERE id = '%s'`, thread))
	done := make(chan error, 1)
	go func() { done <- s.Fenced(ctx, m.threads[0], nothing) }()
	until(t, "the write waits in Postgres", func() bool { return waiters(t, m.db, name) == 1 })
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, model.ErrLeaseLost) {
			t.Errorf("%v; want the lease lost", err)
		}
	case <-time.After(20 * time.Second):
		t.Error("the write still tries to get a thread that is gone")
	}
}

// The last resort counts its time from when the write came, and not from when it
// found a connection.
func TestLastResortKeepsTheTime(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	s, _, _ := m.small(2) // one place for a transaction
	s.SetTimeouts(0, 8*time.Second)
	s.SetLease(time.Hour)
	m.lock(m.threads[0].Thread)
	holds, free := make(chan struct{}), make(chan struct{})
	other := make(chan error, 1)
	go func() {
		other <- s.Fenced(ctx, m.threads[1], func(store.Fenced) error { close(holds); <-free; return nil })
	}()
	<-holds
	s.SetTries(0) // the next one waits in Postgres from the start
	began := time.Now()
	done := make(chan error, 1)
	go func() { done <- s.Fenced(ctx, m.threads[0], nothing) }()
	time.Sleep(6 * time.Second) // for so long there is no place
	close(free)
	if err := <-other; err != nil {
		t.Error(err)
	}
	if err := <-done; !errors.Is(err, store.ErrThreadsLocked) {
		t.Errorf("%v; want that the thread is locked", err)
	}
	if took := time.Since(began); took > 12*time.Second {
		t.Errorf("it took %s; want about 8s", took)
	}
}

// A caller that goes while its submit is being committed leaves nothing that nobody
// knows of: the store says which row it is, so that it can be withdrawn.
func TestSubmitWhoseCallerGoes(t *testing.T) {
	m := newMovedLog(t)
	s, _, name := m.small(4)
	thread := m.threads[0].Thread
	// A commit that waits for the test, and that can't be cancelled, like one that
	// is being written.
	m.db.Exec(t, `CREATE FUNCTION slow_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
		BEGIN PERFORM pg_advisory_xact_lock(4711, 1); EXCEPTION WHEN query_canceled THEN NULL; END; RETURN NULL; END $$`)
	m.db.Exec(t, `CREATE CONSTRAINT TRIGGER slow_commit AFTER INSERT ON inbox DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION slow_commit()`)
	unlock := m.lock(thread) // so that the row waits
	defer unlock()
	commit, _ := open(t, m.db.Pool(), `SELECT pg_advisory_xact_lock(4711, 1)`)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type answer struct {
		own store.Submitted
		err error
	}
	done := make(chan answer, 1)
	go func() { own, _, err := s.Submit(ctx, thread, store.Submission{}); done <- answer{own, err} }()
	until(t, "the submit is being committed", func() bool { return waiters(t, m.db, name) == 1 })
	cancel()
	if err := commit.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if got.err != nil || got.own.ID == "" {
		t.Fatalf("got %+v, %v; want the row", got.own, got.err)
	}
	if gone, err := s.Withdraw(t.Context(), got.own.ID); err != nil || !gone {
		t.Errorf("withdrawn %v, %v", gone, err)
	}
}

// A submit that doesn't get to the database is over in time, and says that it stored
// nothing.
func TestSubmitWithoutAPlace(t *testing.T) {
	m := newMovedLog(t)
	s, _, _ := m.small(2)
	s.SetTimeouts(0, 2*time.Second)
	free := make(chan struct{})
	holds, other := make(chan struct{}), make(chan error, 1)
	go func() {
		other <- s.Fenced(t.Context(), m.threads[1], func(store.Fenced) error { close(holds); <-free; return nil })
	}()
	<-holds
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if _, _, err := s.Submit(ctx, m.threads[0].Thread, store.Submission{}); !errors.Is(err, store.ErrNoConnection) {
		t.Errorf("%v; want that there was no connection", err)
	}
	// At a stop, one that would have to wait is over at once.
	s.SetTimeouts(0, time.Minute)
	stopping := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, _, err := s.Submit(ctx, m.threads[0].Thread, store.Submission{Stopping: stopping})
		done <- err
	}()
	select {
	case err := <-done:
		t.Errorf("%v before the stop", err)
	case <-time.After(time.Second):
	}
	close(stopping)
	select {
	case err := <-done:
		if !errors.Is(err, store.ErrNoConnection) {
			t.Errorf("at the stop: %v; want that there was no connection", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("a submit still waits for a connection after the stop")
	}
	close(free)
	if err := <-other; err != nil {
		t.Error(err)
	}
	// One that needs no wait goes on.
	if own, _, err := s.Submit(t.Context(), m.threads[0].Thread, store.Submission{Stopping: stopping}); err != nil || own.ID == "" {
		t.Errorf("a submit with a free connection after the stop: %+v, %v", own, err)
	}
}

// Once a tree write waits in Postgres for a thread, nobody else of botcore's gets
// the thread before it, however quickly they come after each other.
func TestWaitingWriteIsNext(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	child, err := m.db.Store.Claim(ctx, m.children(1)[0], "w", time.Hour)
	if err != nil || child == nil {
		t.Fatal(child, err)
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	defer wg.Wait()
	defer stop.Store(true)
	var others atomic.Int64
	var inside atomic.Bool
	for range 2 { // instances, of which none gets to its own last resort
		s, _, _ := m.small(4)
		s.SetLease(time.Hour)
		s.SetTimeouts(0, time.Minute)
		for range 2 {
			wg.Go(func() {
				for !stop.Load() {
					if err := s.Fenced(context.Background(), *child, func(store.Fenced) error {
						others.Add(1)
						inside.Store(true)
						time.Sleep(30 * time.Millisecond)
						inside.Store(false)
						return nil
					}); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
	}
	s, _, name := m.small(4)
	s.SetTimeouts(0, time.Minute)
	s.SetLease(time.Hour)
	s.SetTries(0) // it waits at once
	passed, rounds := int64(0), 0
	for range 100 {
		had := others.Load()
		until(t, "one of the others has the thread", func() bool { return others.Load() > had })
		var at atomic.Int64
		var before int64
		done := make(chan error, 1)
		go func() {
			done <- s.FencedTree(ctx, m.threads[0], func(store.Fenced) error { at.Store(others.Load()); return nil })
		}()
		var err error
		for ended := false; !ended; {
			select {
			case err = <-done:
				ended = true
			case <-time.After(time.Millisecond):
				// The one that has the thread may not have counted itself yet, and
				// it isn't one that came later.
				if before == 0 && waiters(t, m.db, name) == 1 && inside.Load() {
					before = others.Load()
				}
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		if before > 0 && at.Load() >= before {
			rounds++
			passed += at.Load() - before
		}
	}
	if rounds < 50 || passed > 0 {
		t.Errorf("%d writes got the thread before one that waited, in %d rounds; want none, in 50 at least", passed, rounds)
	}
}

// How many of the pool's connections 50 writes of a runner have while they wait
// for one thread that somebody else has locked:
//
//	BOTCORE_TEST_MEASURE=1 go test ./internal/data/store/postgres -run TestMeasureWaitingWrites -v
func TestMeasureWaitingWrites(t *testing.T) {
	measured(t)
	m := newMovedLog(t)
	cfg := m.db.Pool().Config()
	cfg.MaxConns = 16
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	defer s.Close()
	s.SetLease(time.Minute) // the last resort comes after 6 seconds
	holder, _ := open(t, m.db.Pool(), fmt.Sprintf(`SELECT FROM threads WHERE id = '%s' FOR UPDATE`, m.threads[0].Thread))
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if err := s.Fenced(t.Context(), m.threads[0], func(store.Fenced) error { return nil }); err != nil {
				t.Error(err)
			}
		})
	}
	time.Sleep(200 * time.Millisecond)
	var sum, most, idle int
	const samples = 300
	for range samples {
		n := int(pool.Stat().AcquiredConns())
		sum, most = sum+n, max(most, n)
		if n == 0 {
			idle++
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Logf("of %d connections, %.2f are in use on average, %d at most, and none in %d of %d samples", cfg.MaxConns, float64(sum)/samples, most, idle, samples)
	if err := holder.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}
