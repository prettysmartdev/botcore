package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/data/store/storetest"
)

func TestStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) *dbtest.DB { return dbtest.Postgres(t) })
}

// An upgrade keeps what is there, including a turn that runs.
func TestMigrateFromVersion1(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	pool := db.Pool()
	first, err := os.ReadFile("../../schema/migrations/postgres/0001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	const thread, turn = "00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002"
	if _, err := pool.Exec(ctx, string(first)+`;
		CREATE TABLE botcore_schema (version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT clock_timestamp());
		INSERT INTO botcore_schema (version) VALUES (1);
		INSERT INTO threads (id, tenant, scope, runtime, root_id, epoch, owner, lease_until, ready_at, next_turn)
			VALUES ('`+thread+`', 'acme', 'acme/', 'r', '`+thread+`', 3, 'w1', clock_timestamp() + interval '1 minute', clock_timestamp(), 2);
		INSERT INTO turns (id, thread_id, n, input, status, attempts) VALUES ('`+turn+`', '`+thread+`', 1, '[]', 'running', 1);
		INSERT INTO signals (thread_id, turn_id, kind) VALUES ('`+thread+`', '`+turn+`', 'cancel');
		INSERT INTO outbox (thread_id, turn_id, queue, kind, data)
			VALUES ('`+thread+`', '`+turn+`', 'mail', 'a', '1'), ('`+thread+`', '`+turn+`', 'mail', 'b', NULL)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Check(ctx); err == nil {
		t.Fatal("Check accepted version 1")
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Check(ctx); err != nil {
		t.Fatal(err)
	}
	s := db.Store
	if _, err := s.Submit(ctx, thread, store.Submission{MaxTenant: 1}); !errors.Is(err, model.ErrBusy) {
		t.Errorf("a turn from before doesn't count for its tenant: %v", err)
	}
	if err := s.Fenced(ctx, model.Lease{Thread: thread, Epoch: 3, Owner: "w1"}, func(f store.Fenced) error {
		if err := f.EndTurn(ctx, turn, model.TurnDone, nil, ""); err != nil {
			return err
		}
		return f.Hold(ctx, false)
	}); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Held(ctx, "w1"); err != nil || n != 1 {
		t.Fatalf("w1 holds %d threads, %v; want 1", n, err)
	}
	jobs, err := s.TakeOutbox(ctx, []string{"mail"}, time.Minute, 10)
	if err != nil || len(jobs) != 2 || jobs[0].Kind != "a" || jobs[1].Kind != "b" || jobs[0].ID == jobs[1].ID {
		t.Fatalf("the outbox has %+v, %v; want both jobs, with ids", jobs, err)
	}
}

// until waits for something that happens by itself.
func until(t *testing.T, what string, done func() bool) {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for end := time.Now().Add(30 * time.Second); !done(); <-tick.C {
		if time.Now().After(end) {
			t.Fatalf("waited 30s until %s", what)
		}
	}
}

// waiters returns how many of the pool's connections wait for a lock now. The
// pool has the name for its connections to itself.
func waiters(t *testing.T, db *dbtest.DB, name string) (n int) {
	t.Helper()
	db.Row(t, []any{&n}, `SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock'`, name)
	return n
}

// A row that another transaction has locked is listed and not claimed, and nobody
// waits for it.
func TestLockedRowsAreSkipped(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	s := db.Store
	th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Submit(ctx, th.ID, store.Submission{}); err != nil {
		t.Fatal(err)
	}
	old, err := s.Claim(ctx, th.ID, "w1", time.Millisecond)
	if err != nil || old == nil {
		t.Fatal(old, err)
	}
	until(t, "the lease lapses", func() (lapsed bool) {
		db.Row(t, []any{&lapsed}, `SELECT lease_until < clock_timestamp() FROM threads WHERE id = $1`, th.ID)
		return lapsed
	})
	look := func() (listed int, lease *model.Lease) {
		t.Helper()
		wakes, err := s.Ready(ctx, nil, nil, 10, 10)
		if err != nil {
			t.Fatal(err)
		}
		lease, err = s.Claim(ctx, th.ID, "w2", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return len(wakes), lease
	}
	if err := s.Fenced(ctx, *old, func(store.Fenced) error {
		if listed, lease := look(); listed != 1 || lease != nil {
			t.Errorf("%d threads listed and lease %v while the row is locked; want the thread and no lease", listed, lease)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if listed, lease := look(); listed != 1 || lease == nil {
		t.Errorf("%d threads listed and lease %v afterwards; want the thread", listed, lease)
	}
}

// A look for work locks no row, whatever it lists. With a lock on it, a lease
// that has just run out could not be renewed.
func TestReadyOnlyReads(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var threads []string
	for range 2 {
		th, err := db.Store.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Store.Submit(ctx, th.ID, store.Submission{}); err != nil {
			t.Fatal(err)
		}
		threads = append(threads, th.ID)
	}
	if l, err := db.Store.Claim(ctx, threads[0], "w1", -time.Second); err != nil || l == nil {
		t.Fatal(l, err)
	}
	cfg := db.Pool().Config()
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	defer s.Close()
	if w, err := s.Ready(ctx, []store.RuntimeVersion{{Name: "r"}}, nil, 10, 10); err != nil || len(w) != 2 {
		t.Errorf("a session that may only read lists %v, %v; want the lease that ran out and the thread without one", w, err)
	}
}

// Connections the server cuts are an outage and nothing else, wherever they
// are cut, and the store works again without help.
func TestTerminatedConnections(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	admin := db.Pool()
	cfg := admin.Config()
	cfg.MaxConns = 1 // so the one connection is the one to cut
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	s := postgres.New(pool)
	th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	if err != nil {
		t.Fatal(err)
	}
	sent, err := s.Submit(ctx, th.ID, store.Submission{})
	if err != nil {
		t.Fatal(err)
	}
	l, err := s.Claim(ctx, th.ID, "w1", time.Minute)
	if err != nil || l == nil {
		t.Fatal(l, err)
	}
	backend := func() (pid int) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
			t.Fatal(err)
		}
		return pid
	}
	cut := func(pid int) {
		t.Helper()
		if _, err := admin.Exec(ctx, `SELECT pg_terminate_backend($1)`, pid); err != nil {
			t.Fatal(err)
		}
		for gone := false; !gone; {
			if err := admin.QueryRow(ctx, `SELECT NOT EXISTS (SELECT FROM pg_stat_activity WHERE pid = $1)`, pid).Scan(&gone); err != nil {
				t.Fatal(err)
			}
		}
	}

	for name, call := range map[string]func() error{
		"Submit":     func() error { _, err := s.Submit(ctx, th.ID, store.Submission{}); return err },
		"Events":     func() error { _, _, err := s.Events(ctx, th.ID, 0, 1); return err },
		"EventsHeld": func() error { _, _, err := s.EventsHeld(ctx, *l, th.ID, 0, 1); return err },
		"Ready":      func() error { _, err := s.Ready(ctx, nil, nil, 1, 1); return err },
		"Peek":       func() error { _, err := s.Peek(ctx, th.ID); return err },
		"Claim":      func() error { _, err := s.Claim(ctx, th.ID, "w2", time.Minute); return err },
		"Renew":      func() error { _, err := s.Renew(ctx, []model.Lease{*l}, time.Minute); return err },
		"Held":       func() error { _, err := s.Held(ctx, "w1"); return err },
	} {
		cut(backend())
		if err := call(); err != nil && !errors.Is(err, model.ErrUnavailable) {
			t.Errorf("%s on a cut connection: %v; want success or ErrUnavailable", name, err)
		}
		if err := call(); err != nil {
			t.Errorf("%s after the outage: %v", name, err)
		}
	}

	// In the middle of a transaction it can't succeed.
	pid := backend()
	err = s.Fenced(ctx, *l, func(f store.Fenced) error {
		if _, err := f.Append(ctx, sent.Turn.ID, "", model.NewEvent{Type: "x"}); err != nil {
			return err
		}
		cut(pid)
		_, err := f.Append(ctx, sent.Turn.ID, "", model.NewEvent{Type: "y"})
		return err
	})
	if !errors.Is(err, model.ErrUnavailable) {
		t.Fatalf("a transaction that was cut: %v; want ErrUnavailable", err)
	}
	if _, last, err := s.Events(ctx, th.ID, 0, 1); err != nil || last != 0 {
		t.Fatalf("the log ends at %d, %v; want nothing stored", last, err)
	}

	// Nobody listens on this port.
	cfg = admin.Config()
	cfg.ConnConfig.Host, cfg.ConnConfig.Port, cfg.ConnConfig.Fallbacks = "127.0.0.1", 1, nil
	down, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer down.Close()
	if _, err := postgres.New(down).Peek(ctx, th.ID); !errors.Is(err, model.ErrUnavailable) {
		t.Fatalf("no server: %v; want ErrUnavailable", err)
	}
}

// model.CheckJSON refuses the numbers that Postgres does, and no others.
func TestCheckJSONIsWhatPostgresDoes(t *testing.T) {
	pool := dbtest.Postgres(t).Pool()
	for range 400 {
		number := []string{"", "-"}[rand.IntN(2)]
		if whole := strings.Repeat("0", rand.IntN(2)) + fmt.Sprint(rand.IntN(200)); whole[0] == '0' {
			number += "0"
		} else {
			number += whole
		}
		if rand.IntN(2) == 0 {
			number += "." + strings.Repeat("0", rand.IntN(4)) + fmt.Sprint(rand.IntN(100))
		}
		number += fmt.Sprintf("e%d", []int{131071, -16383, 0, 1 << 30, -400000}[rand.IntN(5)]+rand.IntN(9)-4)
		_, err := pool.Exec(t.Context(), `SELECT $1::text::jsonb`, number)
		if ours := model.CheckJSON([]byte(number)); (ours == nil) != (err == nil) {
			t.Errorf("%s: CheckJSON says %v, and Postgres %v", number, ours, err)
		}
	}
}

// A transaction that keeps the tenant's lock and a thread's holds up the tenant's
// other submits, and work on that thread. Whatever waits there, heartbeats and
// lookups go on, and so does the work of other tenants' threads.
func TestSubmitsThatWaitLeaveConnections(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	db := dbtest.Postgres(t)
	ok := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ok(db.Migrate(ctx))
	cfg := db.Pool().Config()
	cfg.MaxConns = 4
	name := fmt.Sprintf("botcore test %x", rand.Uint64())
	cfg.ConnConfig.RuntimeParams["application_name"] = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	ok(err)
	t.Cleanup(pool.Close)
	s := postgres.New(pool)
	t.Cleanup(s.Close)
	thread := func(tenant string) string {
		th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: "r"})
		ok(err)
		return th.ID
	}
	limited := store.Submission{MaxTenant: 100}
	busy, other := thread("acme"), thread("other")
	_, err = s.Submit(ctx, other, limited)
	ok(err)
	lease, err := s.Claim(ctx, other, "w", time.Minute)
	ok(err)
	_, err = s.CreateToken(ctx, model.Token{ID: "t", Kind: model.TokenAdmin, Hash: "h"})
	ok(err)

	hold := func() (release func()) {
		held, end, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		go func() {
			done <- db.InTx(ctx, func(tx driver.Tx) error {
				err := dbtest.ExecTx(ctx, tx, `SELECT pg_advisory_xact_lock(
					hashtextextended('botcore submits ' || current_schema() || ' acme', 0))`)
				if err == nil {
					err = dbtest.ExecTx(ctx, tx, `UPDATE threads SET epoch = epoch WHERE id = $1`, busy)
				}
				close(held)
				select {
				case <-end:
				case <-ctx.Done():
				}
				return err
			})
		}()
		<-held
		return func() { close(end); ok(<-done) }
	}
	release := hold()
	var wg sync.WaitGroup
	for range 8 {
		id := thread("acme")
		wg.Go(func() {
			if _, err := s.Submit(ctx, id, limited); err != nil {
				t.Errorf("a submit that waited: %v", err)
			}
		})
	}
	until(t, "all submits wait, and one of them in the database", func() bool {
		_, tenants, _ := s.Lines()
		return tenants == 8 && waiters(t, db, name) > 0
	})
	quick := func(what string, fn func(context.Context) error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := fn(ctx); err != nil {
			t.Fatalf("%s while submits of another tenant wait: %v", what, err)
		}
	}
	renew := func(ctx context.Context) error {
		_, err := s.Renew(ctx, []model.Lease{*lease}, time.Minute)
		return err
	}
	find := func(ctx context.Context) error { _, err := s.Token(ctx, "t"); return err }
	for range 5 {
		quick("a heartbeat", renew)
		quick("a token's lookup", find)
		quick("a submit", func(ctx context.Context) error { _, err := s.Submit(ctx, other, limited); return err })
	}

	// More calls that wait for the thread than there are connections.
	for range 8 {
		wg.Go(func() {
			if _, err := s.Cancel(ctx, store.CancelTarget{Thread: busy}); err != nil {
				t.Errorf("a cancel that waited: %v", err)
			}
		})
	}
	until(t, "cancels have every place for a transaction", func() bool { return waiters(t, db, name) == 3 })
	quick("a heartbeat", renew)
	quick("a token's lookup", find)
	release()
	wg.Wait()

	// The wait has an end.
	release = hold()
	s.SetSubmitWait(300 * time.Millisecond)
	for _, id := range []string{busy, thread("acme")} {
		if _, err := s.Submit(ctx, id, limited); !errors.Is(err, model.ErrUnavailable) {
			t.Errorf("a submit that waited for too long: %v; want unavailable", err)
		}
	}
	release()
}

// However many submits wait for locked threads, other tenants' work goes on as if
// they weren't there: many that wait for one thread, and some for each of many.
func TestSubmitsToLockedThreadsHoldUpNoOther(t *testing.T) {
	for _, tc := range []struct{ threads, each int }{{1, 200}, {40, 3}} {
		t.Run(fmt.Sprintf("%dx%d", tc.threads, tc.each), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			db := dbtest.Postgres(t)
			ok := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			ok(db.Migrate(ctx))
			cfg := db.Pool().Config()
			cfg.MaxConns = 5
			name := fmt.Sprintf("botcore test %x", rand.Uint64())
			cfg.ConnConfig.RuntimeParams["application_name"] = name
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			ok(err)
			t.Cleanup(pool.Close)
			s := postgres.New(pool)
			t.Cleanup(s.Close)
			s.SetSubmitWait(time.Minute)
			thread := func(tenant string) string {
				th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: "r"})
				ok(err)
				return th.ID
			}
			limited := store.Submission{MaxTenant: 10000}
			other := thread("other")
			_, err = s.Submit(ctx, other, limited)
			ok(err)
			lease, err := s.Claim(ctx, other, "w", time.Hour)
			ok(err)
			locked := make([]string, tc.threads)
			for i := range locked {
				locked[i] = thread("acme")
			}

			var wg sync.WaitGroup
			ok(db.InTx(ctx, func(tx driver.Tx) error {
				for _, id := range locked {
					if err := dbtest.ExecTx(ctx, tx, `UPDATE threads SET epoch = epoch WHERE id = $1`, id); err != nil {
						return err
					}
					for range tc.each {
						wg.Go(func() {
							if _, err := s.Submit(ctx, id, limited); err != nil {
								t.Errorf("a submit that waited: %v", err)
							}
						})
					}
				}
				until(t, "every submit is in line, and every thread was found locked", func() bool {
					submits, _, found := s.Lines()
					return submits == tc.threads*tc.each && found == tc.threads
				})
				until(t, "one waits in the database", func() bool { return waiters(t, db, name) > 0 })
				const writes = 15
				var worst, all time.Duration
				for range writes {
					began := time.Now()
					if err := s.Fenced(ctx, *lease, func(f store.Fenced) error {
						_, err := f.Append(ctx, "", "", model.NewEvent{Type: "e"})
						return err
					}); err != nil {
						return err
					}
					took := time.Since(began)
					worst, all = max(worst, took), all+took
				}
				t.Logf("another tenant's write takes %v, and at most %v", all/writes, worst)
				// It takes a millisecond or so without them, and some seconds if they
				// have all the places for transactions.
				if all/writes > time.Second {
					t.Errorf("another tenant's write takes %v", all/writes)
				}
				began := time.Now()
				if _, err := s.Submit(ctx, thread("acme"), limited); err != nil {
					return err
				}
				if took := time.Since(began); took > 5*time.Second {
					t.Errorf("a submit to another thread of the tenant took %v", took)
				}
				return nil
			}))
			wg.Wait()
			var stored int
			ok(pool.QueryRow(ctx, `SELECT count(*) FROM turns WHERE tenant = 'acme'`).Scan(&stored))
			if want := tc.threads*tc.each + 1; stored != want {
				t.Errorf("%d turns are stored; want %d", stored, want)
			}
		})
	}
}

// There is room for more reads at once in a larger pool, and for as many as were
// asked for.
func TestCatchUpsFollowThePool(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		conns     int32
		ask, want int
	}{{1, 0, 2}, {5, 0, 2}, {16, 0, 8}, {5, 7, 7}} {
		cfg := db.Pool().Config()
		cfg.MaxConns = tc.conns
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		s := postgres.New(pool)
		if got := s.CatchUps(tc.ask); got != tc.want {
			t.Errorf("with %d connections and %d asked for: %d; want %d", tc.conns, tc.ask, got, tc.want)
		}
		s.Close()
		pool.Close()
	}
}

// However many threads are ready, a look for work reads about as many as it
// lists.
func TestReadyReadsWhatItLists(t *testing.T) {
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	const threads, tenants = 20_000, 10
	db.Exec(t, fmt.Sprintf(`INSERT INTO threads (id, root_id, tenant, scope, runtime, labels, ready_at)
		SELECT id, id, 't' || i %% %[2]d, 't' || i %% %[2]d || '/', 'r', '{}', clock_timestamp() - i * interval '1 second'
		FROM (SELECT gen_random_uuid() AS id, i FROM generate_series(1, %[1]d) i) s`, threads, tenants))
	db.Exec(t, `ANALYZE threads`)
	var plan []struct{ Plan planNode }
	if err := db.Pool().QueryRow(ctx, `EXPLAIN (ANALYZE, FORMAT JSON) `+postgres.ReadyQuery,
		postgres.ReadyArgs([]store.RuntimeVersion{{Name: "r"}}, nil, 64, 4)...).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	// One probe and four threads for each tenant, and a step or two between them.
	if n := plan[0].Plan.read("threads"); n < 4*tenants || n > 20*tenants {
		t.Errorf("a look at %d tenants with %d threads read %v rows", tenants, threads, n)
	}
}

type planNode struct {
	Relation string  `json:"Relation Name"`
	Rows     float64 `json:"Actual Rows"`
	Filtered float64 `json:"Rows Removed by Filter"`
	Loops    float64 `json:"Actual Loops"`
	Plans    []planNode
}

// read counts the rows of a table that the plan looked at.
func (p planNode) read(table string) (n float64) {
	if p.Relation == table {
		n = (p.Rows + p.Filtered) * p.Loops
	}
	for _, c := range p.Plans {
		n += c.read(table)
	}
	return n
}
