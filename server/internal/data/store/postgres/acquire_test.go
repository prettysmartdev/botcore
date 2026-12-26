package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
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
	await.Until(t, "all of them to wait", func() bool { return s.Waiting() == writes })
	missed := s.Missed()
	await.Until(t, "one to try again", func() bool { return s.Missed() > missed })
	await.Until(t, "no connection to be in use", func() bool { return pool.Stat().AcquiredConns() == 0 })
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
			if _, _, err := s.Answer(ctx, thread, turn, "q", json.RawMessage(`1`)); err != nil {
				t.Error(err)
			}
		})
	}
	await.Until(t, "the answers to wait", func() bool { return s.Waiting() == answers && s.Missed() > 0 })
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
	await.Until(t, "the runner's write to wait too", func() bool { return s.Waiting() == answers+1 })
	// The answer that is trying now may still get the thread if it is free by then.
	missed := s.Missed()
	await.Until(t, "the next to try", func() bool { return s.Missed() > missed })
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
	await.Until(t, "one to wait in Postgres", func() bool { return waiters(t, m.db, name) > 0 })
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
			_, _, err := s.Answer(ctx, thread, thread, "q", json.RawMessage(`1`))
			return err
		}},
		{"Cancel", thread, 2 * time.Second, time.Hour, func() error { _, err := s.Cancel(ctx, model.CancelTarget{Thread: thread}); return err }},
		{"Cancel of a tree", child, 2 * time.Second, time.Hour, func() error { _, err := s.Cancel(ctx, model.CancelTarget{Tree: thread}); return err }},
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
			_, _, err := s.Answer(ctx, thread, thread, "q", json.RawMessage(`1`))
			return err
		},
		"Cancel": func(ctx context.Context) error {
			_, err := s.Cancel(ctx, model.CancelTarget{Thread: thread})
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
	await.Until(t, "both to wait", func() bool { return s.Waiting() == 2 && s.Missed() > 0 })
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
	await.Until(t, "the write to wait in Postgres", func() bool { return waiters(t, m.db, name) == 1 })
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
	await.Until(t, "the submit to be in its commit", func() bool { return waiters(t, m.db, name) == 1 })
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
		await.Until(t, "one of the others to have the thread", func() bool { return others.Load() > had })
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

// turnOf is the key of a thread's turn lock.
func turnOf(thread string) string {
	return fmt.Sprintf(`%d, uuid_hash('%s')`, schema.TurnLock, thread)
}

// ends fails the test if the write doesn't end well in time.
func ends(t *testing.T, what string, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("%s: %v", what, err)
		}
	case <-time.After(30 * time.Second):
		t.Errorf("%s doesn't end", what)
	}
}

// last is a store whose writes wait in Postgres at once, and the name of its
// connections. Postgres looks for a deadlock when one has waited for so long.
func (m *movedLog) last(deadlock string) (*postgres.Store, string) {
	m.Helper()
	cfg := m.db.Pool().Config()
	name := fmt.Sprintf("botcore test %x", mrand.Uint64())
	cfg.ConnConfig.RuntimeParams["application_name"] = name
	cfg.ConnConfig.RuntimeParams["deadlock_timeout"] = deadlock
	pool, err := pgxpool.NewWithConfig(m.Context(), cfg)
	if err != nil {
		m.Fatal(err)
	}
	m.Cleanup(pool.Close)
	s := postgres.New(pool)
	m.Cleanup(s.Close)
	s.SetTimeouts(0, time.Minute)
	s.SetLease(time.Hour)
	s.SetTries(0)
	return s, name
}

// A thread that comes to a family while a write waits for the others isn't waited
// for out of order. Else the two writes here would wait for each other.
func TestChildThatComesUpDuringTheLastResort(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	top := m.threads[0].Thread
	middle := m.children(1)[0]
	middles, err := m.db.Store.Claim(ctx, middle, "w", time.Hour)
	if err != nil || middles == nil {
		t.Fatal(middles, err)
	}
	var child string
	if err := m.db.Store.Fenced(ctx, *middles, func(f store.Fenced) error {
		turn, err := f.HeadTurn(ctx)
		if err != nil {
			return err
		}
		c, err := f.Spawn(ctx, store.NewChild{Turn: turn.ID, Key: "c", Runtime: "r"})
		child = c.ID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	m.db.Exec(t, fmt.Sprintf(`UPDATE turns SET status = 'done' WHERE thread_id = '%s'`, child))

	release := m.lock(top)
	a, nameA := m.last("1h") // so a deadlock would stay
	first := make(chan error, 1)
	go func() { first <- a.FencedTree(ctx, *middles, nothing) }()
	await.Until(t, "the first write to wait for the top", func() bool { return waiters(t, m.db, nameA) == 1 })
	if _, _, err := m.db.Store.Submit(ctx, child, store.Submission{}); err != nil {
		t.Fatal(err)
	}
	childs, err := m.db.Store.Claim(ctx, child, "w", time.Hour)
	if err != nil || childs == nil {
		t.Fatal(childs, err)
	}
	b, nameB := m.last("1h")
	second := make(chan error, 1)
	go func() { second <- b.FencedTree(ctx, *childs, nothing) }()
	await.Until(t, "the second write to wait for the first", func() bool { return waiters(t, m.db, nameB) == 1 })
	release()
	ends(t, "the first write", first)
	ends(t, "the second write", second)
}

// If Postgres ends a write that waits, because of a deadlock, it is tried again.
func TestDeadlockIsAnotherTry(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	parent, child := m.threads[0].Thread, m.children(1)[0]
	s, name := m.last("3s")

	// Of another program, which locks the parent first.
	other, _ := open(t, m.db.Pool(), fmt.Sprintf(`SET LOCAL deadlock_timeout = '1min'; SELECT FROM threads WHERE id = '%s' FOR UPDATE`, parent))
	done := make(chan error, 1)
	go func() { done <- s.FencedTree(ctx, m.threads[0], nothing) }()
	await.Until(t, "the write to wait for the parent", func() bool { return waiters(t, m.db, name) == 1 })
	if _, err := other.Exec(ctx, fmt.Sprintf(`SELECT FROM threads WHERE id = '%s' FOR UPDATE`, child)); err != nil {
		t.Fatal(err)
	}
	if err := other.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	ends(t, "the write", done)
}

// Of a tree with more threads than one write takes turn locks for, it takes those
// at the top. What it sends to Postgres is the same text for every thread.
func TestTurnsOfALargeTree(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	parent, child := m.threads[0].Thread, m.children(1)[0]
	m.db.Exec(t, fmt.Sprintf(`INSERT INTO threads SELECT (jsonb_populate_record(t, jsonb_build_object('id', gen_random_uuid(), 'spawn_key', 'k' || i))).*
		FROM threads t, generate_series(1, 600) i WHERE id = '%s'`, child))
	release := m.lock(parent)
	s, name := m.last("1s")
	s.SetPatience(3 * time.Second) // it tries for so long, and then waits for so long
	done := make(chan error, 1)
	go func() { done <- s.Delete(ctx, parent, true) }()
	await.Until(t, "the delete to wait for the parent", func() bool { return waiters(t, m.db, name) == 1 })
	var all int
	var top bool
	var text string
	m.db.Row(t, []any{&all, &top, &text}, `SELECT count(*), coalesce(bool_or(objid::bigint = uuid_hash($2::text::uuid)::bigint & 4294967295), false), max(a.query)
		FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		WHERE a.application_name = $1 AND locktype = 'advisory' AND classid::bigint = $3 AND mode = 'ExclusiveLock' AND granted`, name, parent, schema.TurnLock)
	if all != 500 || !top {
		t.Errorf("it has %d turn locks, and that of the parent: %v; want 500 with it", all, top)
	}
	if text == "" || strings.Contains(text, parent) {
		t.Errorf("the statement has the thread's id in it: %s", text)
	}
	release()
	ends(t, "the delete", done)
}

// A delete tells the parent, so it leaves the parent to a write that waits for it.
func TestDeleteLeavesTheParentsTurn(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	parent, child := m.threads[0].Thread, m.children(1)[0]
	s, _, _ := m.small(4)
	s.SetPatience(time.Hour) // it only tries
	s.SetTimeouts(0, time.Minute)
	tx, _ := open(t, m.db.Pool(), `SELECT pg_advisory_xact_lock(`+turnOf(parent)+`)`)
	done := make(chan error, 1)
	go func() { done <- s.Delete(ctx, child, false) }()
	await.Until(t, "the delete to miss or be done", func() bool { return s.Missed() > 2 || len(done) > 0 })
	if len(done) > 0 {
		t.Error("the delete took the parent before the one that waits")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	ends(t, "the delete", done)
}

// The read before a submit waits for a connection no longer than the submit, and
// not after a stop.
func TestSubmitWithoutAConnectionToRead(t *testing.T) {
	m := newMovedLog(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	thread := m.threads[0].Thread
	s, pool, _ := m.small(2)
	var taken []*pgxpool.Conn
	for range 2 {
		c, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		taken = append(taken, c)
	}
	free := sync.OnceFunc(func() {
		for _, c := range taken {
			c.Release()
		}
	})
	defer free()
	submit := func(stopping chan struct{}) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, _, err := s.Submit(ctx, thread, store.Submission{Stopping: stopping})
			done <- err
		}()
		return done
	}
	s.SetTimeouts(0, 2*time.Second)
	if err := <-submit(nil); !errors.Is(err, store.ErrNoConnection) {
		t.Errorf("%v; want that there was no connection", err)
	}
	s.SetTimeouts(0, time.Minute)
	stopping := make(chan struct{})
	done := submit(stopping)
	select {
	case err := <-done:
		t.Fatalf("%v before the stop", err)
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
	free()
	if err := <-submit(stopping); err != nil {
		t.Errorf("with a free connection after the stop: %v", err)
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

// A write that panics after it has waited in Postgres gives the place for that back,
// or no other write could wait there any more.
func TestLastResortAfterAMistake(t *testing.T) {
	m := newMovedLog(t)
	s, _, _ := m.small(4)
	s.SetLease(time.Hour)
	s.SetTries(0)
	done := make(chan any, 1)
	release := m.lock(m.threads[0].Thread)
	go func() {
		defer func() { done <- recover() }()
		_ = s.Fenced(t.Context(), m.threads[0], func(store.Fenced) error { panic("a mistake of the test") })
	}()
	await.Until(t, "the write to wait in Postgres", s.LastResort)
	release()
	if got := await.Get(t, "the write to end", done); got != "a mistake of the test" {
		t.Fatalf("the write ended with %v", got)
	}
	if s.LastResort() || s.Waiting() != 0 {
		t.Errorf("the place is taken: %v, and %d writes stand in a line; want neither", s.LastResort(), s.Waiting())
	}
}
