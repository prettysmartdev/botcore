package conformance

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
)

// lock locks a thread's row, as another transaction does that takes long, until
// unlock is called. See needsRowLocks.
func (d *deployment) lock(t *testing.T, th *thread) (unlock func()) {
	t.Helper()
	tx, err := d.db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	unlock = sync.OnceFunc(func() { _ = tx.Rollback() })
	t.Cleanup(unlock)
	res, err := tx.ExecContext(context.Background(), "UPDATE threads SET epoch = epoch WHERE id = $1", th.id)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("locked %d threads, %v; want 1", n, err)
	}
	return unlock
}

// needsRowLocks skips a scenario on a database that has none.
func needsRowLocks(t *testing.T) {
	t.Helper()
	if base := os.Getenv("BOTCORE_TEST_DATABASE_URL"); !strings.HasPrefix(base, "postgres") {
		t.Skip("this database has no locks on rows")
	}
}
