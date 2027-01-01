package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/await"
	"github.com/prettysmartdev/botcore/server/internal/data/dbtest"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/data/store/storetest"
)

func TestStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) *dbtest.DB { return dbtest.Postgres(t) })
}

// heldCommit begins transactions that wait before they commit.
type heldCommit struct {
	schema.PostgresBeginner
	reached, goOn chan struct{}
}

func (h heldCommit) BeginTx(ctx context.Context, o pgx.TxOptions) (pgx.Tx, error) {
	tx, err := h.PostgresBeginner.BeginTx(ctx, o)
	return heldTx{tx, h}, err
}

type heldTx struct {
	pgx.Tx
	h heldCommit
}

func (t heldTx) Commit(ctx context.Context) error {
	close(t.h.reached)
	<-t.h.goOn
	return t.Tx.Commit(ctx)
}

// Installations in two Postgres schemas of one database migrate side by side, and
// two instances of one installation go one after the other. The lock for that is
// one with two keys, which no other lock of botcore's or an app's can meet.
func TestMigrationsOfTwoSchemas(t *testing.T) {
	ctx := t.Context()
	one, two := dbtest.Postgres(t), dbtest.Postgres(t)
	held := heldCommit{one.Pool(), make(chan struct{}), make(chan struct{})}
	errs := make(chan error, 2)
	goOn := sync.OnceFunc(func() { close(held.goOn) })
	defer goOn()
	go func() { _, err := schema.MigratePostgres(ctx, held); errs <- err }()
	select {
	case <-held.reached:
	case err := <-errs:
		t.Fatalf("the first migration didn't get to its commit: %v", err)
	}

	locks := func(granted bool) (n int) {
		one.Row(t, []any{&n}, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid::bigint = $1 AND objsubid = 2
			AND objid = (SELECT oid FROM pg_namespace WHERE nspname = current_schema())
			AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND granted = $2`,
			schema.MigrationLock, granted)
		return n
	}
	if n := locks(true); n != 1 {
		t.Errorf("%d locks with two keys are held; want one", n)
	}
	other, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := two.Migrate(other); err != nil {
		t.Errorf("the other schema, while the first is being migrated: %v", err)
	}
	go func() { errs <- one.Migrate(ctx) }()
	await.Until(t, "the second instance to wait for the first", func() bool { return locks(false) == 1 })
	goOn()
	for range 2 {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	if err := one.Check(ctx); err != nil {
		t.Error(err)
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
	if _, _, err := s.Submit(ctx, th.ID, store.Submission{}); err != nil {
		t.Fatal(err)
	}
	old, err := s.Claim(ctx, th.ID, "w1", time.Millisecond)
	if err != nil || old == nil {
		t.Fatal(old, err)
	}
	await.Until(t, "the lease to lapse", func() (lapsed bool) {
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
		if _, _, err := db.Store.Submit(ctx, th.ID, store.Submission{}); err != nil {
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
	sent, _, err := s.Submit(ctx, th.ID, store.Submission{})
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
		"Submit":     func() error { _, _, err := s.Submit(ctx, th.ID, store.Submission{}); return err },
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

// small is a store on a pool of its own with so many connections, which have a name
// that nobody else has.
func small(t *testing.T, db *dbtest.DB, conns int32) (s *postgres.Store, pool *pgxpool.Pool, name string) {
	t.Helper()
	cfg := db.Pool().Config()
	cfg.MaxConns = conns
	name = fmt.Sprintf("botcore test %x", rand.Uint64())
	cfg.ConnConfig.RuntimeParams["application_name"] = name
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s = postgres.New(pool)
	t.Cleanup(s.Close)
	return s, pool, name
}

// hold keeps the threads locked, in a transaction that isn't the store's, until
// release.
func hold(t testing.TB, db *dbtest.DB, threads ...string) (release func()) {
	t.Helper()
	held, end, done := make(chan error, 1), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- db.InTx(t.Context(), func(tx driver.Tx) error {
			err := dbtest.ExecTx(t.Context(), tx, `SELECT FROM threads WHERE id = ANY ($1::text[]::uuid[]) FOR UPDATE`, threads)
			if held <- err; err == nil {
				<-end
			}
			return err
		})
	}()
	if err := <-held; err != nil {
		t.Fatal(err)
	}
	return sync.OnceFunc(func() {
		close(end)
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

// Calls that wait for a locked thread leave connections for heartbeats and lookups,
// however many they are.
func TestCallsThatWaitLeaveConnections(t *testing.T) {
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
	s, _, _ := small(t, db, 4)
	thread := func(tenant string) string {
		th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: "r"})
		ok(err)
		return th.ID
	}
	busy, other := thread("acme"), thread("other")
	_, _, err := s.Submit(ctx, other, store.Submission{})
	ok(err)
	lease, err := s.Claim(ctx, other, "w", time.Minute)
	ok(err)
	_, err = s.CreateToken(ctx, model.Token{ID: "t", Kind: model.TokenAdmin, Hash: "h"})
	ok(err)

	release := hold(t, db, busy)
	defer release()
	var wg sync.WaitGroup
	for range 8 { // more than there are connections
		wg.Go(func() {
			if _, err := s.Cancel(ctx, model.CancelTarget{Thread: busy}); err != nil {
				t.Errorf("a cancel that waited: %v", err)
			}
		})
	}
	await.Until(t, "all cancels to wait", func() bool { return s.Waiting() == 8 })
	quick := func(what string, fn func(context.Context) error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := fn(ctx); err != nil {
			t.Errorf("%s while cancels wait: %v", what, err)
		}
	}
	quick("a heartbeat", func(ctx context.Context) error {
		_, err := s.Renew(ctx, []model.Lease{*lease}, time.Minute)
		return err
	})
	quick("a token's lookup", func(ctx context.Context) error { _, err := s.Token(ctx, "t"); return err })
	release()
	wg.Wait()
}

// A full tenant's callers are told so, however many there are, however few
// connections, and whoever has the tenant's threads locked.
func TestManyRefusals(t *testing.T) {
	const callers, most, threads = 200, 1000, 20
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	s, pool, _ := small(t, db, 4)
	ids := make([]string, threads)
	for i := range ids {
		th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = th.ID
	}
	db.Exec(t, `INSERT INTO turns (thread_id, tenant, root_id, n, input)
		SELECT id, tenant, root_id, i, '[]' FROM threads, generate_series(1, $1::int) i`, most/threads)
	defer hold(t, db, ids[:threads/2]...)()
	began := time.Now()
	var wg sync.WaitGroup
	for i := range callers {
		wg.Go(func() {
			if _, _, err := s.Submit(ctx, ids[i%threads], store.Submission{Room: dbtest.Room(most)}); !errors.Is(err, model.ErrBusy) {
				t.Errorf("a submit for a full tenant: %v; want busy", err)
			}
		})
	}
	wg.Wait()
	t.Logf("%d refusals over %d connections took %v", callers, pool.Config().MaxConns, time.Since(began))
	var left int
	if db.Row(t, []any{&left}, `SELECT count(*) FROM inbox`); left != 0 {
		t.Errorf("%d refused submits are in the inbox", left)
	}
}

// However many submits wait for locked threads, they hold no connection meanwhile,
// and other tenants' work goes on as if they weren't there: many that wait for one
// thread, and some for each of many.
func TestPendingSubmitsHoldNoConnection(t *testing.T) {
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
			s, pool, name := small(t, db, 5)
			thread := func(tenant string) string {
				th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{tenant}, Runtime: "r"})
				ok(err)
				return th.ID
			}
			limited := store.Submission{Room: dbtest.Room(10000)}
			other := thread("other")
			_, _, err := s.Submit(ctx, other, limited)
			ok(err)
			lease, err := s.Claim(ctx, other, "w", time.Hour)
			ok(err)
			locked := make([]string, tc.threads)
			for i := range locked {
				locked[i] = thread("acme")
			}

			release := hold(t, db, locked...)
			defer release()
			var wg sync.WaitGroup
			var mu sync.Mutex
			var ids []string
			for _, id := range locked {
				for range tc.each {
					wg.Go(func() {
						own, _, err := s.Submit(ctx, id, limited)
						if err != nil || own.Turn.Status != model.TurnPending {
							t.Errorf("a submit to a locked thread: %+v, %v; want one that waits", own.Turn, err)
						}
						mu.Lock()
						defer mu.Unlock()
						ids = append(ids, own.ID)
					})
				}
			}
			wg.Wait() // for the submits, which are done although the threads are locked
			if held, waiting := pool.Stat().AcquiredConns(), waiters(t, db, name); held != 0 || waiting != 0 {
				t.Errorf("%d connections are in use and %d wait for a lock; want none", held, waiting)
			}
			// Whoever tries to have them decided doesn't wait either.
			for _, id := range locked {
				if _, err := s.MoveInbox(ctx, id, store.MoveRows); !errors.Is(err, store.ErrLocked) {
					t.Errorf("moving the rows of a locked thread: %v; want ErrLocked", err)
				}
			}
			const writes = 15
			began := time.Now()
			for range writes {
				ok(s.Fenced(ctx, *lease, func(f store.Fenced) error {
					_, err := f.Append(ctx, "", "", model.NewEvent{Type: "e"})
					return err
				}))
			}
			// It takes a millisecond or so each, and some seconds if others have all the
			// places for transactions.
			if took := time.Since(began); took > writes*time.Second {
				t.Errorf("%d writes of another tenant took %v", writes, took)
			}
			own, _, err := s.Submit(ctx, thread("acme"), limited)
			ok(err)
			if own.Turn.Status != model.TurnQueued {
				t.Errorf("a submit to another thread of the tenant is %s; want it queued", own.Turn.Status)
			}
			release()
			for _, id := range locked {
				for n := 1; n > 0; {
					moved, err := s.MoveInbox(ctx, id, store.MoveRows)
					ok(err)
					n = len(moved)
				}
			}
			decided, err := s.Decisions(ctx, ids)
			ok(err)
			if want := tc.threads * tc.each; len(decided) != want {
				t.Errorf("%d submits are decided; want %d", len(decided), want)
			}
			for _, d := range decided {
				if d.Turn.Status != model.TurnQueued {
					t.Errorf("a submit that waited: %+v", d)
				}
			}
		})
	}
}

// What a submit asks the database is found through indexes, however much the
// database has, also in a plan that is made for any arguments. It reads no more than
// what is open in the thread or the tenant.
func TestAdmissionPlan(t *testing.T) {
	const tenants, threads, turns = 20, 200, 10
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	db.Exec(t, fmt.Sprintf(`INSERT INTO threads (id, root_id, tenant, scope, runtime, labels)
		SELECT id, id, 't' || i %% %[1]d, 't' || i %% %[1]d || '/', 'r', '{}' FROM (SELECT gen_random_uuid() AS id, i FROM generate_series(1, %[2]d) i) s`,
		tenants, tenants*threads))
	db.Exec(t, `INSERT INTO turns (thread_id, tenant, root_id, n, key, input, status)
		SELECT id, tenant, root_id, i, 'k' || i, '[]', CASE WHEN i % 2 = 0 THEN 'done' ELSE 'queued' END FROM threads, generate_series(1, $1::int) i`, turns)
	db.Exec(t, `INSERT INTO inbox (thread_id, tenant, scope, key, input, mode, origin, decided_at, refused)
		SELECT id, tenant, scope, 'w' || i, '[]', 'queue', 'app', CASE WHEN i % 2 = 0 THEN clock_timestamp() END, CASE WHEN i % 2 = 0 THEN 'busy' END
		FROM threads, generate_series(1, $1::int) i`, turns)
	db.Exec(t, `INSERT INTO signals (thread_id, turn_id, kind, key, submit_id)
		SELECT thread_id, id, 'steer', 's' || n, gen_random_uuid() FROM turns WHERE n <= 10`)
	db.Exec(t, `ANALYZE`)
	var thread, turn string
	db.Row(t, []any{&thread}, `SELECT id::text FROM threads LIMIT 1`)
	db.Row(t, []any{&turn}, `SELECT id::text FROM turns LIMIT 1`)

	tx, err := db.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for i, tc := range []struct {
		what, types, query, args string
		indexes                  []string
		most                     float64 // rows that it may read
	}{
		{"admission with a key", "uuid, int, text", postgres.AdmitQuery, `'` + thread + `', 10, 'nobody'`,
			[]string{"threads_pkey", "turns_thread_id_key_key", "signals_steer_key", "turns_open", "inbox_waiting"}, 4*turns + 40},
		{"admission without one", "uuid, int, text", postgres.AdmitQuery, `'` + thread + `', 10, NULL`,
			[]string{"threads_pkey", "turns_open", "inbox_waiting"}, 4*turns + 40},
		{"the tenant's count", "text, int", postgres.TenantQuery, `'t1', 5000`, []string{"turns_tenant", "inbox_tenant"}, threads * turns},
		{"the rows to decide", "uuid, int, int", postgres.RowsQuery, `'` + thread + `', 10, 16`,
			[]string{"inbox_waiting", "turns_open"}, 0},
		{"decisions", "text[]", postgres.FoundQuery, `ARRAY['` + turn + `']`,
			[]string{"inbox_id_key", "turns_pkey", "signals_submit_id"}, 10},
	} {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`PREPARE q%d (%s) AS %s`, i, tc.types, tc.query)); err != nil {
			t.Fatal(tc.what, err)
		}
		for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
			if _, err := tx.Exec(ctx, `SET LOCAL plan_cache_mode = `+mode); err != nil {
				t.Fatal(err)
			}
			rows, err := tx.Query(ctx, fmt.Sprintf(`EXPLAIN (ANALYZE, TIMING OFF) EXECUTE q%d (%s)`, i, tc.args), pgx.QueryExecModeSimpleProtocol)
			if err != nil {
				t.Fatal(tc.what, err)
			}
			lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				t.Fatal(tc.what, err)
			}
			plan := strings.Join(lines, "\n")
			for _, index := range tc.indexes {
				if !strings.Contains(plan, index) {
					t.Errorf("%s, %s: doesn't use %s:\n%s", tc.what, mode, index, plan)
				}
			}
			if strings.Contains(plan, "Seq Scan") {
				t.Errorf("%s, %s: reads a whole table:\n%s", tc.what, mode, plan)
			}
			if read := scanned(t, lines); tc.most > 0 && read > tc.most {
				t.Errorf("%s, %s: reads %v rows; want %v at most:\n%s", tc.what, mode, read, tc.most, plan)
			}
		}
	}
}

// scanned adds up the rows that the scans of a plan found.
func scanned(t *testing.T, plan []string) (n float64) {
	t.Helper()
	for _, line := range plan {
		_, actual, found := strings.Cut(line, "(actual rows=")
		if !found || !strings.Contains(line, "Scan") || strings.Contains(line, "Bitmap Index Scan") {
			continue // its rows are those of the bitmap heap scan above it
		}
		var rows, loops float64
		if _, err := fmt.Sscanf(actual, "%g loops=%g", &rows, &loops); err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		n += rows * loops
	}
	return n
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

// asked records the statements that go to the server, with their arguments.
type asked struct {
	mu    sync.Mutex
	stmts []pgx.QueuedQuery
}

func (a *asked) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stmts = append(a.stmts, pgx.QueuedQuery{SQL: d.SQL, Arguments: d.Args})
	return ctx
}
func (a *asked) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (a *asked) TraceBatchStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceBatchStartData) context.Context {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, q := range d.Batch.QueuedQueries {
		a.stmts = append(a.stmts, pgx.QueuedQuery{SQL: q.SQL, Arguments: q.Arguments})
	}
	return ctx
}
func (a *asked) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (a *asked) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

// Postgres counts turns and threads again after so many changes, however large the tables
// are. With its defaults a table of a million rows has statistics from a hundred thousand
// changes ago, and if that was a quiet moment, each look for work reads all that waits.
func TestStatisticsFollowTheWork(t *testing.T) {
	db := dbtest.Postgres(t)
	if err := db.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"threads", "turns"} {
		var got []string
		db.Row(t, []any{&got}, `SELECT array_agg(o ORDER BY o) FROM pg_class, unnest(reloptions) o WHERE oid = $1::regclass`, table)
		want := []string{"autovacuum_analyze_scale_factor=0", "autovacuum_analyze_threshold=2000",
			"autovacuum_vacuum_scale_factor=0.02", "autovacuum_vacuum_threshold=2000"}
		if !slices.Equal(got, want) {
			t.Errorf("%s has %v; want %v", table, got, want)
		}
	}
}

// What starts and ends a turn finds it by its id, and looks for children only if there
// are some, also if Postgres takes the indexes of the unfinished turns for empty. It
// does as long as its statistics are from a moment without any. A turn would cost more
// with every other one that is unfinished then, whoever's it is.
func TestTurnsDontReadTheOthers(t *testing.T) {
	const others = 3000
	ctx := t.Context()
	db := dbtest.Postgres(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"threads", "turns"} {
		db.Exec(t, `ALTER TABLE `+table+` SET (autovacuum_enabled = false)`)
	}
	run := func() {
		db.Exec(t, `INSERT INTO threads (id, root_id, tenant, scope, runtime)
			SELECT id, id, 'other', 'other/', 'r1' FROM (SELECT gen_random_uuid() AS id FROM generate_series(1, $1::int)) s`, others)
		db.Exec(t, `INSERT INTO turns (thread_id, tenant, root_id, n, input, status)
			SELECT id, tenant, id, 1, '[]', 'running' FROM threads WHERE NOT EXISTS (SELECT FROM turns WHERE thread_id = threads.id)`)
	}
	run()
	db.Exec(t, `UPDATE turns SET status = 'done'`)
	db.Exec(t, `VACUUM ANALYZE turns`)
	db.Exec(t, `VACUUM ANALYZE threads`)
	run()

	cfg := db.Pool().Config()
	seen := &asked{}
	cfg.ConnConfig.Tracer = seen
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	st := postgres.New(pool)
	defer st.Close()
	th, err := st.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	sent, _, err := st.Submit(ctx, th.ID, store.Submission{Input: []model.Message{{Role: "user", Text: "hi"}}, MaxQueued: 100, Room: dbtest.Room(1000)})
	if err != nil {
		t.Fatal(err)
	}
	l, err := st.Claim(ctx, th.ID, "w1", time.Minute)
	if err != nil || l == nil {
		t.Fatal(l, err)
	}
	seen.stmts = nil
	turn := sent.Turn.ID
	if err := st.FencedTree(ctx, *l, func(f store.Fenced) error {
		if _, err := f.StartTurn(ctx, turn, "", model.Capabilities{Park: true}); err != nil {
			return err
		}
		if err := f.ParkTurn(ctx, turn); err != nil {
			return err
		}
		if _, err := f.StartTurn(ctx, turn, "", model.Capabilities{Park: true}); err != nil {
			return err
		}
		if err := f.EndTurn(ctx, turn, model.TurnDone, nil, ""); err != nil {
			return err
		}
		if err := f.CancelChildren(ctx, turn); err != nil {
			return err
		}
		return f.NotifyParent(ctx, turn)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.TextSteps(ctx, []store.TextKey{{Lease: *l, Turn: turn, Step: "s"}}); err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, q := range seen.stmts {
		if !strings.Contains(q.SQL, "turns") {
			continue
		}
		found++
		var plan []struct{ Plan planNode }
		tx, err := db.Pool().Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		err = tx.QueryRow(ctx, `EXPLAIN (ANALYZE, FORMAT JSON) `+q.SQL, q.Arguments...).Scan(&plan)
		_ = tx.Rollback(ctx)
		if err != nil {
			t.Fatal(q.SQL, err)
		}
		if n := plan[0].Plan.read("turns"); n > 10 {
			t.Errorf("this read %v turns:\n%s", n, q.SQL)
		}
	}
	if found < 7 {
		t.Errorf("%d statements were about turns, so some are missing here", found)
	}
}

type planNode struct {
	Type     string  `json:"Node Type"`
	Relation string  `json:"Relation Name"`
	Rows     float64 `json:"Actual Rows"`
	Filtered float64 `json:"Rows Removed by Filter"`
	Loops    float64 `json:"Actual Loops"`
	Plans    []planNode
}

// read counts the rows of a table that the plan looked at.
func (p planNode) read(table string) (n float64) {
	if p.Relation == table && p.Type != "ModifyTable" {
		n = (p.Rows + p.Filtered) * p.Loops
	}
	for _, c := range p.Plans {
		n += c.read(table)
	}
	return n
}
