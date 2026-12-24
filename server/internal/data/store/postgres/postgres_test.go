package postgres_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/data/store/storetest"
)

// emptyDB returns a pool whose search_path is a new, empty Postgres schema
// that is dropped after the test.
func emptyDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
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
	cfg.MaxConns = 12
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
	return pool
}

func migratedDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool := emptyDB(t)
	if err := schema.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		return postgres.New(migratedDB(t))
	})
}

func TestMigrate(t *testing.T) {
	ctx := context.Background()
	pool := emptyDB(t)

	err := schema.Check(ctx, pool)
	if err == nil || !strings.Contains(err.Error(), "version 0") || !strings.Contains(err.Error(), fmt.Sprintf("version %d", schema.Version)) {
		t.Fatalf("Check on an empty database: %v; want both versions named", err)
	}

	// Several instances start at once.
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			if err := schema.Migrate(ctx, pool); err != nil {
				t.Errorf("Migrate: %v", err)
			}
		})
	}
	wg.Wait()
	if err := schema.Check(ctx, pool); err != nil {
		t.Fatal(err)
	}

	// Again, with data in place: nothing changes.
	s := postgres.New(pool)
	th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	if err != nil {
		t.Fatal(err)
	}
	if err := schema.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Peek(ctx, th.ID); err != nil {
		t.Fatal(err)
	}

	// A newer database is refused by both, and left alone.
	if _, err := pool.Exec(ctx, `INSERT INTO botcore_schema (version) VALUES (99)`); err != nil {
		t.Fatal(err)
	}
	for name, err := range map[string]error{"Check": schema.Check(ctx, pool), "Migrate": schema.Migrate(ctx, pool)} {
		if err == nil || !strings.Contains(err.Error(), "version 99") {
			t.Errorf("%s on a newer database: %v; want an error that names version 99", name, err)
		}
	}
}

// An upgrade keeps what is there, including a turn that runs.
func TestMigrateFromVersion1(t *testing.T) {
	ctx := t.Context()
	pool := emptyDB(t)
	first, err := os.ReadFile("../../schema/migrations/0001_init.sql")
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
		INSERT INTO signals (thread_id, turn_id, kind) VALUES ('`+thread+`', '`+turn+`', 'cancel')`); err != nil {
		t.Fatal(err)
	}
	if err := schema.Check(ctx, pool); err == nil {
		t.Fatal("Check accepted version 1")
	}
	if err := schema.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := schema.Check(ctx, pool); err != nil {
		t.Fatal(err)
	}
	s := postgres.New(pool)
	if err := s.Fenced(ctx, model.Lease{Thread: thread, Epoch: 3, Owner: "w1"}, func(f store.Fenced) error {
		if err := f.EndTurn(ctx, turn, model.TurnDone, nil, ""); err != nil {
			return err
		}
		return f.Hold(ctx)
	}); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Held(ctx, "w1"); err != nil || n != 1 {
		t.Fatalf("w1 holds %d threads, %v; want 1", n, err)
	}
}

// countingQueue writes to the database through the transaction it is given.
type countingQueue struct{ fail bool }

func (q *countingQueue) Info() driver.QueueInfo                      { return driver.QueueInfo{SharesTx: true} }
func (q *countingQueue) Run(context.Context, int, driver.Next) error { return nil }
func (q *countingQueue) Wake(ctx context.Context, tx driver.Tx, w driver.Wake) error {
	if _, err := tx.Driver().(pgx.Tx).Exec(ctx, `INSERT INTO woken VALUES ($1)`, w.Thread); err != nil {
		return err
	}
	if q.fail {
		return errors.New("queue is down")
	}
	return nil
}

func TestSharedTransactionWake(t *testing.T) {
	ctx := context.Background()
	pool := migratedDB(t)
	if _, err := pool.Exec(ctx, `CREATE TABLE woken (thread text)`); err != nil {
		t.Fatal(err)
	}
	q := &countingQueue{}
	s := postgres.New(pool)
	s.SetQueue(q)
	th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Submit(ctx, th.ID, store.Submission{Key: "a"}); err != nil {
		t.Fatal(err)
	}
	q.fail = true
	if _, err := s.Submit(ctx, th.ID, store.Submission{Key: "b"}); err == nil {
		t.Fatal("a failed wake in the transaction must fail the submit")
	}
	var wakes, turns int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM woken), (SELECT count(*) FROM turns)`).Scan(&wakes, &turns); err != nil {
		t.Fatal(err)
	}
	if wakes != 1 || turns != 1 {
		t.Fatalf("%d wakes and %d turns stored; want 1 of each, and nothing from the failed submit", wakes, turns)
	}
}

// Connections the server cuts are an outage and nothing else, wherever they
// are cut, and the store works again without help.
func TestTerminatedConnections(t *testing.T) {
	ctx := t.Context()
	admin := migratedDB(t)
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
		"Submit": func() error { _, err := s.Submit(ctx, th.ID, store.Submission{}); return err },
		"Events": func() error { _, _, err := s.Events(ctx, th.ID, 0, 1); return err },
		"Ready":  func() error { _, err := s.Ready(ctx, nil, nil, 1, 1); return err },
		"Peek":   func() error { _, err := s.Peek(ctx, th.ID); return err },
		"Claim":  func() error { _, err := s.Claim(ctx, th.ID, "w2", time.Minute); return err },
		"Renew":  func() error { _, err := s.Renew(ctx, []model.Lease{*l}, time.Minute); return err },
		"Held":   func() error { _, err := s.Held(ctx, "w1"); return err },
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

	// A caller that gives up is told so.
	gone, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.Submit(gone, th.ID, store.Submission{}); !errors.Is(err, context.Canceled) || errors.Is(err, model.ErrUnavailable) {
		t.Fatalf("a cancelled context: %v; want context.Canceled alone", err)
	}
}
