package conformance

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib" // the driver "pgx"
	_ "modernc.org/sqlite"             // the driver "sqlite"
)

// openDatabase makes an empty database for one deployment, and returns the URL
// for botcore and a connection to read what was stored. This is the only place
// that knows which database it is: the queries of the suite are plain SQL, with
// every value cast to text.
//
// BOTCORE_TEST_DATABASE_URL says where: in a Postgres, or with "sqlite:DIR" in a
// file under that directory. If it isn't set, or names no directory, that is a
// file in a temporary one.
func openDatabase(t *testing.T) (url string, db *sql.DB) {
	t.Helper()
	base := os.Getenv("BOTCORE_TEST_DATABASE_URL")
	if base == "" {
		if os.Getenv("BOTCORE_TEST_REQUIRE_DB") == "1" {
			t.Fatal("BOTCORE_TEST_DATABASE_URL is not set")
		}
		base = "sqlite:"
	}
	switch scheme, rest, _ := strings.Cut(base, ":"); scheme {
	case "postgres", "postgresql":
		return openPostgres(t, base)
	case "sqlite":
		return openSQLite(t, rest)
	default:
		t.Fatalf("the suite can't open a %q database", scheme)
		return "", nil
	}
}

func open(t *testing.T, driver, url string) *sql.DB {
	t.Helper()
	db, err := sql.Open(driver, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func openPostgres(t *testing.T, base string) (string, *sql.DB) {
	t.Helper()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	schema := "conformance_" + hex.EncodeToString(b)
	admin := open(t, "pgx", base)
	exec := func(stmt string) {
		if _, err := admin.ExecContext(context.Background(), stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	exec("CREATE SCHEMA " + schema)
	t.Cleanup(func() { exec("DROP SCHEMA " + schema + " CASCADE") })
	sep := "?"
	if strings.Contains(base, "?") {
		sep = "&"
	}
	url := base + sep + "search_path=" + schema
	return url, open(t, "pgx", url)
}

func openSQLite(t *testing.T, dir string) (string, *sql.DB) {
	t.Helper()
	tmp := t.TempDir()
	if dir != "" {
		var err error
		if tmp, err = os.MkdirTemp(dir, "conformance-"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(tmp) })
	}
	file, err := filepath.Abs(filepath.Join(tmp, "botcore.db"))
	if err != nil {
		t.Fatal(err)
	}
	// Not mode=ro: the reader has to be able to open the write-ahead log that a
	// killed botcore has left. query_only keeps it from writing.
	return "sqlite:" + file, open(t, "sqlite", "file:"+file+"?_pragma=busy_timeout(10000)&_pragma=query_only(1)")
}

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
