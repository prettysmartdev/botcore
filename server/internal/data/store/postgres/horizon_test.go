package postgres_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
)

// open begins a transaction, runs the statement in it and gives it a
// transaction id. It is rolled back when the test ends.
func open(t *testing.T, pool *pgxpool.Pool, sql string) (tx pgx.Tx, id int64) {
	t.Helper()
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if _, err := tx.Exec(t.Context(), sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	if err := tx.QueryRow(t.Context(), `SELECT pg_current_xact_id()::text::bigint`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return tx, id
}

// all checks that every stored event can be read right now.
func (m *movedLog) all(want int) store.Page {
	m.Helper()
	p, err := m.db.Store.Tail(m.Context(), model.Position{}, 1000)
	if err != nil {
		m.Fatal(err)
	}
	if len(p.Events) != want || p.Waiting() {
		m.Fatalf("%d events, waiting %v; want %d and none that wait", len(p.Events), p.Waiting(), want)
	}
	return p
}

// Whatever else is open in the cluster, readers get what is stored at once.
func TestForeignTransactionsHoldNothingUp(t *testing.T) {
	m := newMovedLog(t)
	ctx, pool := t.Context(), m.db.Pool()

	// In another database.
	name := "feed_" + strings.ToLower(rand.Text())
	if _, err := pool.Exec(ctx, `CREATE DATABASE `+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), `DROP DATABASE `+name+` WITH (FORCE)`) })
	cfg := pool.Config()
	cfg.ConnConfig.Database, cfg.MaxConns = name, 1
	other, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(other.Close)
	open(t, other, `CREATE TABLE public.t (i int)`)

	// In this one: of another program, also with advisory locks of its own, and
	// one of an app that submits.
	open(t, pool, `CREATE TABLE app (i int); INSERT INTO app VALUES (1)`)
	open(t, pool, `SELECT pg_advisory_xact_lock(1, 'events'::regclass::oid::int), pg_advisory_xact_lock(1651471459)`)
	th, err := m.db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	if err != nil {
		t.Fatal(err)
	}
	submitted, finish, done := make(chan error), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- m.db.InTx(ctx, func(tx driver.Tx) error {
			_, err := m.db.Store.SubmitIn(ctx, tx, th.ID, store.Submission{MaxQueued: 10})
			submitted <- err
			<-finish
			return err
		})
	}()
	if err := <-submitted; err != nil {
		t.Fatal(err)
	}
	defer func() {
		close(finish)
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()

	m.add(0, "c")
	m.add(1, "d")
	m.all(4)
	// Nor does one of botcore's that has stored nothing and has no id yet.
	idle, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = idle.Rollback(ctx) }()
	if _, err := idle.Exec(ctx, lockFeed); err != nil {
		t.Fatal(err)
	}
	m.add(0, "e")
	m.all(5)
}

const lockFeed = `SELECT pg_advisory_xact_lock_shared(1651471459, 'events'::regclass::oid::int)`

// A transaction has its id a moment before pg_locks shows it. Here that moment
// lasts: the reader's pg_locks is a view without the one row.
func TestWriterWhoseIDDoesNotShowYet(t *testing.T) {
	m := newMovedLog(t)
	pool := m.db.Pool()
	writer, id := open(t, pool, lockFeed)
	m.db.Exec(t, fmt.Sprintf(`CREATE VIEW pg_locks AS SELECT * FROM pg_catalog.pg_locks
		WHERE transactionid IS NULL OR transactionid::text <> '%d'`, id&(1<<32-1)))
	cfg := pool.Config()
	path := cfg.ConnConfig.RuntimeParams["search_path"]
	cfg.ConnConfig.RuntimeParams["search_path"] = path + ", pg_catalog"
	blind, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(blind.Close)
	st := postgres.New(blind)
	t.Cleanup(st.Close)

	m.add(0, "later")
	p, err := st.Tail(t.Context(), model.Position{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if p.End.N != id || len(p.Events) != 2 || !p.Waiting() {
		t.Errorf("%d events up to %d, waiting %v; want 2 up to %d, and one that waits", len(p.Events), p.End.N, p.Waiting(), id)
	}
	if err := writer.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if p, err = st.Tail(t.Context(), model.Position{}, 10); err != nil || len(p.Events) != 3 {
		t.Errorf("%d events when the writer has ended, %v; want 3", len(p.Events), err)
	}
}

// Events are refused from whoever doesn't have the feed's lock, or took it
// after getting an id, as an instance of an older version would.
func TestEventsNeedTheLock(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	insert := fmt.Sprintf(`INSERT INTO events (thread_id, seq, pos, tenant, type) VALUES ('%s', 9, 1, 'acme', 'x')`, m.threads[0].Thread)
	if _, err := m.db.Pool().Exec(ctx, insert); err == nil || !strings.Contains(err.Error(), "57P03") {
		t.Errorf("without the lock: %v; want it refused", err)
	}
	tx, err := m.db.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, sql := range []string{`SELECT pg_current_xact_id()`, postgres.LockFeed} {
		if _, err := tx.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(ctx, insert); err == nil || !strings.Contains(err.Error(), "57P03") {
		t.Errorf("with the lock after the id: %v; want it refused", err)
	}
	m.add(0, "c") // and the store has it
}

// Writers that take their time or give up, others that keep transactions open,
// and readers that start again from their last cursor: nobody gets an event
// twice or never.
func TestManyWritersAndRestartedReaders(t *testing.T) {
	m := newMovedLog(t)
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	const writers = 10
	for len(m.threads) < writers {
		th, err := m.db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := m.db.Store.Submit(ctx, th.ID, store.Submission{}); err != nil {
			t.Fatal(err)
		}
		l, err := m.db.Store.Claim(ctx, th.ID, "w", time.Hour)
		if err != nil || l == nil {
			t.Fatal(l, err)
		}
		m.threads = append(m.threads, *l)
	}
	cfg := m.db.Pool().Config()
	cfg.MaxConns = writers + 3
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	st := postgres.New(pool)
	t.Cleanup(st.Close)

	var stored atomic.Int64
	stored.Store(2)
	var writing, reading sync.WaitGroup
	var written atomic.Bool
	pause := func(most time.Duration) { time.Sleep(mrand.N(most)) }
	giveUp := errors.New("give up")
	end := time.Now().Add(3 * time.Second)
	for i := range writers {
		writing.Go(func() {
			for time.Now().Before(end) && ctx.Err() == nil {
				n := 1 + mrand.IntN(3)
				rollback := mrand.IntN(4) == 0
				err := st.FencedTree(ctx, m.threads[i], func(f store.Fenced) error {
					for range n {
						if _, err := f.Append(ctx, "", "", model.NewEvent{Type: "x"}); err != nil {
							return err
						}
						pause(3 * time.Millisecond)
					}
					if mrand.IntN(20) == 0 {
						pause(200 * time.Millisecond)
					}
					if rollback {
						return giveUp
					}
					return nil
				})
				switch {
				case rollback && errors.Is(err, giveUp):
				case err != nil:
					t.Error(err)
					return
				default:
					stored.Add(int64(n))
				}
			}
		})
	}
	// Ids that belong to nobody, some of them for long.
	writing.Go(func() {
		for time.Now().Before(end) && ctx.Err() == nil {
			_ = pgx.BeginFunc(ctx, m.db.Pool(), func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `SELECT pg_current_xact_id()`)
				pause(20 * time.Millisecond)
				return err
			})
		}
	})
	for r := range 3 {
		reading.Go(func() {
			var at model.Position
			seen := map[string]int64{}
			var n int64
			for finished := false; ctx.Err() == nil; {
				last := written.Load() // before the read, so that it gets everything
				reader := postgres.New(m.db.Pool())
				for range 1 + mrand.IntN(40) {
					var p store.Page
					var err error
					if r == 0 {
						p, err = reader.Feed(ctx, model.Selector{Under: model.Scope{"acme"}}, at, 1+mrand.IntN(20))
					} else {
						p, err = reader.Tail(ctx, at, 1+mrand.IntN(20))
					}
					if err != nil {
						t.Error(err)
						break
					}
					for _, e := range p.Events {
						if e.Seq != seen[e.ThreadID]+1 {
							t.Errorf("thread %s: event %d comes after %d", e.ThreadID, e.Seq, seen[e.ThreadID])
							stop()
							break
						}
						seen[e.ThreadID] = e.Seq
						n++
					}
					if at.Before(p.To) {
						at = p.To
					}
					if finished = last && !p.More && !p.Waiting(); finished {
						break
					}
				}
				reader.Close()
				if finished {
					break
				}
			}
			if n != stored.Load() {
				t.Errorf("a reader got %d events; %d are stored", n, stored.Load())
			}
		})
	}
	writing.Wait()
	written.Store(true)
	reading.Wait()
	t.Logf("%d events", stored.Load())
}

// Instances that see a restore at the same time raise the generation once.
func TestOneRaiseForARestore(t *testing.T) {
	m := newMovedLog(t)
	old := m.all(2)
	m.db.Exec(t, `UPDATE feed SET database = 0`)
	var wg sync.WaitGroup
	var raises atomic.Int64
	generations := make([]int64, 6)
	for i := range generations {
		wg.Go(func() {
			st := postgres.New(m.db.Pool())
			defer st.Close()
			p, raised, err := noted(t.Context(), st, func() (store.Page, error) { return st.Tail(t.Context(), model.Position{}, 10) })
			if err != nil {
				t.Error(err)
				return
			}
			if raised != "" {
				raises.Add(1)
			}
			if len(p.Events) != 2 {
				t.Errorf("%d events; want 2", len(p.Events))
			}
			generations[i] = p.Generation
		})
	}
	wg.Wait()
	for _, g := range generations {
		if g <= old.Generation || g != generations[0] {
			t.Fatalf("generations %d after %d; want one that is higher", generations, old.Generation)
		}
	}
	if raises.Load() != 1 {
		t.Errorf("raised %d times; want once", raises.Load())
	}
	m.add(0, "c")
	m.all(3)
}

// children gives the first thread some, and returns them in their order.
func (m *movedLog) children(n int) (ids []string) {
	m.Helper()
	ctx := m.Context()
	if err := m.db.Store.Fenced(ctx, m.threads[0], func(f store.Fenced) error {
		turn, err := f.HeadTurn(ctx)
		if err != nil {
			return err
		}
		for i := range n {
			c, err := f.Spawn(ctx, store.NewChild{Turn: turn.ID, Key: fmt.Sprint(i), Runtime: "r"})
			if err != nil {
				return err
			}
			ids = append(ids, c.ID)
		}
		return nil
	}); err != nil {
		m.Fatal(err)
	}
	slices.Sort(ids)
	return ids
}

// A write to a tree gets its turn although other instances always write to a child
// of it, without a break and for longer than a first try waits. Otherwise the
// result of a turn could be lost.
func TestTreeWriteGetsItsTurn(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	const (
		writers = 3
		hold    = 1500 * time.Millisecond
		// The write tries for a tenth of this and waits for the thread after that.
		// It has a third in all. Before it are the one that has the thread and those
		// that wait already: 3s and 3 times 1.5s are less than the 10s.
		lease = 30 * time.Second
	)
	child, err := m.db.Store.Claim(ctx, m.children(1)[0], "w", time.Hour)
	if err != nil || child == nil {
		t.Fatal(child, err)
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	defer wg.Wait()
	defer stop.Store(true)
	var busy atomic.Int64
	for range writers {
		s, _, _ := m.small(2)
		s.SetLease(lease)
		wg.Go(func() {
			for !stop.Load() {
				err := s.Fenced(context.Background(), *child, func(store.Fenced) error { time.Sleep(hold); return nil })
				if err != nil && !errors.Is(err, store.ErrThreadsLocked) {
					t.Error(err)
					return
				}
				busy.Add(1)
			}
		})
	}
	until(t, "a writer has had the child", func() bool { return busy.Load() > 0 })
	s, _, _ := m.small(4)
	s.SetLease(lease)
	began := time.Now()
	calls := 0
	if err := s.FencedTree(ctx, m.threads[0], func(store.Fenced) error { calls++; return nil }); err != nil || calls != 1 {
		t.Errorf("the write: %v after %d calls and %s; want it done by one", err, calls, time.Since(began))
	}
}

// A try to lock a tree waits for nothing, however many of its threads are locked.
// So it holds the feeds up for a moment only.
func TestMissedTryHoldsNoFeed(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	cfg := m.db.Pool().Config()
	name := "botcore " + rand.Text()
	cfg.ConnConfig.RuntimeParams["application_name"] = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	st := postgres.New(pool)
	t.Cleanup(st.Close)
	st.SetLease(time.Hour)
	st.SetTimeouts(0, time.Minute)
	var holders []pgx.Tx
	for _, id := range m.children(8)[1:] { // it gets the first one, and an id with it
		tx, _ := open(t, m.db.Pool(), fmt.Sprintf(`SELECT FROM threads WHERE id = '%s' FOR UPDATE`, id))
		if holders = append(holders, tx); len(holders) == 6 {
			break // the pool has 8
		}
	}
	done := make(chan error, 1)
	go func() { done <- st.FencedTree(ctx, m.threads[0], func(store.Fenced) error { return nil }) }()
	began := time.Now()
	for st.Missed() < 30 || time.Since(began) < 3*time.Second {
		var held time.Duration
		var waits int
		if err := m.db.Pool().QueryRow(ctx, `SELECT coalesce(max(clock_timestamp() - xact_start), '0'), count(*) FILTER (WHERE wait_event_type = 'Lock')
			FROM pg_stat_activity WHERE application_name = $1 AND state <> 'idle'`, name).Scan(&held, &waits); err != nil {
			t.Fatal(err)
		}
		if held > time.Second || waits > 0 {
			t.Fatalf("a try has lasted for %s, and %d wait for a lock; want none that waits", held, waits)
		}
		if time.Since(began) > time.Minute {
			t.Fatalf("%d tries in a minute", st.Missed())
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, tx := range holders {
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A write to a tree that waits for one of its threads holds no feed up, whether
// that is its own thread or a child after another one that it already had.
func TestTreeWriteThatWaitsHoldsNothingUp(t *testing.T) {
	m := newMovedLog(t)
	ctx, st, parent := t.Context(), m.db.Store.(*postgres.Store), m.threads[0]
	st.SetLease(time.Hour) // the test is done long before the write has to insist
	st.SetTimeouts(0, time.Minute)
	children := m.children(2)
	stored := 2
	for _, held := range []string{parent.Thread, children[1]} {
		missed := st.Missed()
		holder, _ := open(t, m.db.Pool(), fmt.Sprintf(`SELECT FROM threads WHERE id = '%s' FOR UPDATE`, held))
		done := make(chan error, 1)
		calls := 0
		go func() {
			done <- st.FencedTree(ctx, parent, func(f store.Fenced) error {
				calls++
				_, err := f.Append(ctx, "", "", model.NewEvent{Type: "tree"})
				return err
			})
		}()
		until(t, "the write has tried", func() bool { return st.Missed() > missed })
		m.add(1, "other")
		stored++
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			p, err := st.Tail(ctx, model.Position{}, 1000)
			if err != nil {
				t.Fatal(err)
			}
			if len(p.Events) == stored {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("a reader has %d events while a write waits for %s; want %d", len(p.Events), held, stored)
			}
		}
		if err := holder.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil || calls != 1 {
			t.Fatalf("the write: %v after %d calls; want it stored by one", err, calls)
		}
		stored++
		m.all(stored)
	}
}

// An instance that hangs in the middle of a write holds readers up only until
// the server ends its transaction.
func TestHungWriterIsEnded(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	hung := postgres.New(m.db.Pool())
	t.Cleanup(hung.Close)
	hung.SetTimeouts(2*time.Second, 0)
	stored, resume, done := make(chan error, 1), make(chan struct{}), make(chan error, 1)
	wake := sync.OnceFunc(func() { close(resume) })
	defer wake()
	go func() {
		done <- hung.Fenced(ctx, m.threads[0], func(f store.Fenced) error {
			_, err := f.Append(ctx, "", "", model.NewEvent{Type: "lost"})
			stored <- err
			<-resume
			return err
		})
	}()
	if err := <-stored; err != nil {
		t.Fatal(err)
	}
	m.add(1, "c")
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		p, err := m.db.Store.Tail(ctx, model.Position{}, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Events) == 3 && !p.Waiting() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a reader has %d events, waiting %v; want 3 once the server ended the writer", len(p.Events), p.Waiting())
		}
	}
	wake()
	if err := <-done; !errors.Is(err, model.ErrUnavailable) {
		t.Fatalf("the writer that hung: %v; want ErrUnavailable", err)
	}
	m.add(0, "d")
	m.all(4)
}

// The timeouts are the store's own: they last for its transactions, and what
// else uses the connection keeps what it had.
func TestTimeoutsStayInTheTransaction(t *testing.T) {
	m := newMovedLog(t)
	ctx := t.Context()
	cfg := m.db.Pool().Config()
	cfg.MaxConns = 1
	one, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(one.Close)
	st := postgres.New(one)
	t.Cleanup(st.Close)
	st.SetTimeouts(7*time.Second, 6*time.Second)
	show := func(q interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	}) (s string) {
		t.Helper()
		if err := q.QueryRow(ctx, `SELECT current_setting('idle_in_transaction_session_timeout') || ' ' || current_setting('lock_timeout')`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	before := show(one)
	var inside string
	if err := st.InTx(ctx, func(tx pgx.Tx) error {
		inside = show(tx)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if inside != "7s 6s" || show(one) != before {
		t.Errorf("inside %q and after %q; want 7s 6s and %q", inside, show(one), before)
	}
}
