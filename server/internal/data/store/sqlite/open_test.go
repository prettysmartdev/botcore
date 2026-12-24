package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

func openTest(t *testing.T, path string, busy time.Duration) *Store {
	t.Helper()
	s, err := open(t.Context(), path, true, busy)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := schema.MigrateSQLite(t.Context(), s.DB()); err != nil {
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
	if _, err := s.Submit(ctx, th.ID, store.Submission{}); !errors.Is(err, model.ErrUnavailable) {
		t.Errorf("a write: %v; want ErrUnavailable", err)
	}
	if _, err := s.Peek(ctx, th.ID); err != nil {
		t.Errorf("a read: %v", err)
	}
	short, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
	defer cancel()
	if _, err := s.Submit(short, th.ID, store.Submission{}); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, model.ErrUnavailable) {
		t.Errorf("a caller that gives up while it waits: %v; want context.DeadlineExceeded alone", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Submit(ctx, th.ID, store.Submission{}); err != nil {
		t.Errorf("a write after the lock is gone: %v", err)
	}
}

// The queries that run at every sweep use an index.
func TestQueryPlans(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, filepath.Join(t.TempDir(), "botcore.db"), time.Second)
	for _, tc := range []struct{ query, index string }{
		{`SELECT id FROM threads WHERE ` + claimable + ` AND (settle OR owner IS NOT NULL) ORDER BY ready_at`, "threads_engine"},
		{`SELECT DISTINCT tenant FROM threads WHERE ready_at <= :now AND owner IS NULL`, "threads_ready"},
		{`SELECT ` + headVersion + ` FROM threads WHERE id = 'x'`, "turns_open"},
	} {
		rows, err := s.read.QueryContext(ctx, `EXPLAIN QUERY PLAN `+tc.query, sql.Named("now", 1))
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
		if !strings.Contains(plan.String(), tc.index) {
			t.Errorf("%s\ndoesn't use %s:\n%s", tc.query, tc.index, plan.String())
		}
	}
}
