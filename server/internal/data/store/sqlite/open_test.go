package sqlite

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

func openTest(t *testing.T, path string, busy time.Duration) *Store {
	t.Helper()
	s, err := open(t.Context(), path, true, busy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.TimeLooks(func() time.Time { return time.Time{} }) // none is cut short
	if _, err := schema.MigrateSQLite(t.Context(), s.DB()); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestOpen(t *testing.T) {
	ctx := t.Context()
	// Characters that mean something in the URL the driver takes.
	path := filepath.Join(t.TempDir(), "a b?mode=memory#%41&c.db")
	if _, err := Open(ctx, path, false); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a file that isn't there: %v; want os.ErrNotExist", err)
	}
	if _, err := os.Stat(path); err == nil {
		t.Fatal("opening created the file")
	}
	s := openTest(t, path, time.Second)
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"journal_mode": "wal", "synchronous": "2", "foreign_keys": "1"} {
		var got string
		if err := s.write.QueryRowContext(ctx, `PRAGMA `+name).Scan(&got); err != nil || got != want {
			t.Errorf("%s is %s, %v; want %s", name, got, err, want)
		}
	}
	if _, err := s.read.ExecContext(ctx, `DELETE FROM threads`); err == nil {
		t.Error("the connections for reads can write")
	}
	if _, err := Open(ctx, filepath.Join(path, "x"), true); !errors.Is(err, model.ErrUnavailable) {
		t.Errorf("a path that can't be opened: %v; want ErrUnavailable", err)
	}
}

// Another process that holds the write lock too long is an outage. Reads
// don't notice it, and writes work again without help.
func TestLockedByAnotherProcess(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "botcore.db")
	s := openTest(t, path, 50*time.Millisecond)
	other := openTest(t, path, time.Second)
	th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := other.write.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Submit(ctx, th.ID, store.Submission{}); !errors.Is(err, model.ErrUnavailable) {
		t.Errorf("a write: %v; want ErrUnavailable", err)
	}
	if _, err := s.Peek(ctx, th.ID); err != nil {
		t.Errorf("a read: %v", err)
	}
	short, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
	defer cancel()
	if _, _, err := s.Submit(short, th.ID, store.Submission{}); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, model.ErrUnavailable) {
		t.Errorf("a caller that gives up while it waits: %v; want context.DeadlineExceeded alone", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Submit(ctx, th.ID, store.Submission{}); err != nil {
		t.Errorf("a write after the lock is gone: %v", err)
	}
}

// A store that writes without a break while others use the file leaves the lock
// free for a share of the time, which is when another process can get it.
func TestRest(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, filepath.Join(t.TempDir(), "botcore.db"), time.Second)
	s.shared = time.Now().Add(time.Hour)
	var held time.Duration
	began := time.Now()
	for range 60 {
		if err := s.inTx(ctx, func(*txn) error {
			start := time.Now()
			time.Sleep(5 * time.Millisecond)
			held += time.Since(start)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	// The break after the last of them comes with the next one, unless they
	// were too short for it.
	if err := s.inTx(ctx, func(*txn) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if free, want := time.Since(began)-held, (held-restAfter)/restShare; free < want {
		t.Errorf("the lock was free for %s beside the %s that it was held; want %s at least", free, held, want)
	}
	s.held, s.freed = time.Hour, time.Now()
	short, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
	defer cancel()
	if err := s.inTx(short, func(*txn) error { return nil }); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a caller that gives up during a break: %v; want context.DeadlineExceeded", err)
	}
}

// A store that has the file to itself takes a break only once in a while, and
// does as TestRest says as soon as somebody else writes or has the lock.
func TestRestAlone(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "botcore.db")
	s := openTest(t, path, 10*time.Second)
	write := func() {
		t.Helper()
		if _, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"}); err != nil {
			t.Fatal(err)
		}
	}
	// at says for how long the store had the lock, and whether it takes a break
	// before the next write.
	at := func(held time.Duration) (rested bool) {
		t.Helper()
		s.held, s.freed = held, time.Now()
		write()
		return s.held < held
	}
	alone := func() { s.shared = time.Time{} }
	write()
	alone()
	at(restAfter) // it asks SQLite for the first time
	alone()
	if at(aloneAfter / 2) {
		t.Error("it rested, and nobody else uses the file")
	}
	alone()
	start := time.Now()
	if !at(aloneAfter) || time.Since(start) < aloneBreak {
		t.Errorf("a break of %s after %s; want one of %s, in case somebody waits", time.Since(start), aloneAfter, aloneBreak)
	}

	other := openTest(t, path, 10*time.Second)
	if _, err := other.CreateThread(ctx, store.NewThread{Scope: model.Scope{"acme"}, Runtime: "r"}); err != nil {
		t.Fatal(err)
	}
	alone()
	if !at(aloneAfter / 2) {
		t.Error("no rest after somebody else's commit")
	}

	alone()
	s.held = 0
	tx, err := other.write.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	timer := time.AfterFunc(200*time.Millisecond, func() { _ = tx.Rollback() })
	defer timer.Stop()
	write() // it waits for the other one, who changes nothing
	if !at(aloneAfter / 2) {
		t.Error("no rest after somebody else had the lock")
	}
}

// The queries that run at every sweep use an index.
func TestQueryPlans(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, filepath.Join(t.TempDir(), "botcore.db"), time.Second)
	for _, tc := range []struct {
		query, index string
		args         []any
	}{
		{`SELECT id FROM threads WHERE ` + claimable + ` AND (settle OR owner IS NOT NULL) ORDER BY ready_at`, "threads_engine", nil},
		{`SELECT tenant FROM threads WHERE runtime = 'r' AND ` + unowned + ` AND tenant > 'x' ORDER BY tenant LIMIT 1`,
			"SEARCH threads USING INDEX threads_runnable (runtime=? AND tenant>?)", nil},
		{`SELECT id FROM threads WHERE runtime = 'r' AND tenant = 'x' AND ` + unowned + ` AND ready_at <= :now ORDER BY ready_at LIMIT 4`,
			"SEARCH threads USING INDEX threads_runnable (runtime=? AND tenant=? AND ready_at>? AND ready_at<?)", nil},
		{ownQuery, "SEARCH threads EXISTS USING INDEX threads_runnable (runtime=? AND tenant=?", []any{`[]`}},
		{`SELECT count(*) FROM turns WHERE tenant = 'x' AND ` + openTurn, "turns_tenant", nil},
		{`SELECT 1 FROM turns WHERE thread_id = 'x' AND ` + ops.Parked, "turns_one_active", nil},
		{`SELECT ` + headVersion + ` FROM threads WHERE id = 'x'`, "turns_open", nil},
		{admitQuery, "turns_open", []any{"x", 10, "k"}},
		{admitQuery, "inbox_waiting", []any{"x", 10, "k"}},
		{admitQuery, "signals_steer_key", []any{"x", 10, "k"}},
		{tenantQuery, "turns_tenant", []any{"x", 10}},
		{tenantQuery, "inbox_tenant", []any{"x", 10}},
		{rowsQuery, "inbox_waiting", []any{"x", 10, 16}},
		{rowsQuery, "signals_steer_key", []any{"x", 10, 16}},
		{foundQuery, "signals_submit_id", []any{`["x"]`}},
		// A thread can have had many children, so these go by the ids.
		{dialect.Text(ops.ChildResults), "threads_1 (id=?)", []any{`["x"]`}},
		{dialect.Text(ops.SpawnedBy), "threads_1 (id=?)", []any{`["x"]`}},
		{busyChildren, "turns_live (root_id=? AND parent_id=?)", []any{"x", "y"}},
	} {
		args, err := bind(&s.clock, tc.query, tc.args)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := s.read.QueryContext(ctx, `EXPLAIN QUERY PLAN `+tc.query, args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan strings.Builder
		for rows.Next() {
			var a, b, c int
			var line string
			if err := rows.Scan(&a, &b, &c, &line); err != nil {
				t.Fatal(err)
			}
			plan.WriteString(line + "\n")
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if tc.args != nil && regexp.MustCompile(`SCAN (turns|inbox|signals|threads|[a-v])\b`).MatchString(plan.String()) {
			t.Errorf("%s\nreads a whole table:\n%s", tc.query, plan.String())
		}
		if !strings.Contains(plan.String(), tc.index) ||
			tc.index != "turns_open" && strings.Contains(plan.String(), "TEMP B-TREE") {
			t.Errorf("%s\ndoesn't use %s:\n%s", tc.query, tc.index, plan.String())
		}
	}
}

// Each look for ready threads goes on where the last one ended, and begins again
// after the last tenant. So every tenant gets its turn, whatever is left lying.
func TestReadyGoesRound(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, filepath.Join(t.TempDir(), "botcore.db"), time.Second)
	const tenants = 10
	for i := range tenants {
		for range 3 {
			th, err := s.CreateThread(ctx, store.NewThread{Scope: model.Scope{fmt.Sprint("t", i)}, Runtime: fmt.Sprint("r", i%3)})
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := s.Submit(ctx, th.ID, store.Submission{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	// To two runtimes for all, and to one for a single tenant.
	offers := []store.RuntimeVersion{{Name: "r0"}, {Name: "r1", Version: "2"}, {Name: "r1", Version: "3"}, {Name: "r2", Tenant: "t5"}, {Name: "r2", Tenant: "gone"}}
	const served = 8 // not t2 and t8
	for range 2 {
		seen := map[string]int{}
		for range served / 2 {
			w, err := s.Ready(ctx, offers, nil, 4, 2)
			if err != nil || len(w) != 4 {
				t.Fatal(w, err)
			}
			for _, w := range w {
				seen[w.Tenant]++
			}
		}
		if len(seen) != served || seen["t5"] != 2 || seen["t2"] != 0 {
			t.Errorf("%d looks list %v; want two threads of each of %d tenants", served/2, seen, served)
		}
	}
}
