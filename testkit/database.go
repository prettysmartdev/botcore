//go:build unix

package testkit

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib" // the driver "pgx"
	_ "modernc.org/sqlite"             // the driver "sqlite"
)

// Database makes an empty database that is gone after the test, and returns its
// URL for botcore. BOTCORE_TEST_DATABASE_URL says where: in a Postgres it is a
// schema whose name begins with name, and with "sqlite:DIR" a file under that
// directory. If it isn't set, or names no directory, that is a file in a temporary
// one, unless BOTCORE_TEST_REQUIRE_DB is 1.
func Database(t testing.TB, name string) string {
	t.Helper()
	base := os.Getenv("BOTCORE_TEST_DATABASE_URL")
	if base == "" && os.Getenv("BOTCORE_TEST_REQUIRE_DB") == "1" {
		t.Fatal("BOTCORE_TEST_DATABASE_URL is not set")
	}
	if base == "" {
		return SQLite(t, "")
	}
	switch scheme, rest, _ := strings.Cut(base, ":"); scheme {
	case "postgres", "postgresql":
		return postgres(t, base, name)
	case "sqlite":
		return SQLite(t, rest)
	default:
		t.Fatalf("a test can't open a %q database", scheme)
		return ""
	}
}

func postgres(t testing.TB, base, name string) string {
	t.Helper()
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	schema := name + "_" + hex.EncodeToString(b)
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
	return base + sep + "search_path=" + schema
}

// SQLite is Database for a file under dir, or in a temporary directory if that is
// empty.
func SQLite(t testing.TB, dir string) string {
	t.Helper()
	tmp := t.TempDir()
	if dir != "" {
		var err error
		if tmp, err = os.MkdirTemp(dir, "botcore-"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(tmp) })
	}
	file, err := filepath.Abs(filepath.Join(tmp, "botcore.db"))
	if err != nil {
		t.Fatal(err)
	}
	return "sqlite:" + file
}

// Reader is a connection to a database of botcore's that only reads, where the
// database can hold it to that.
func Reader(t testing.TB, url string) *sql.DB {
	t.Helper()
	// Not mode=ro: the reader has to be able to open the write-ahead log that a
	// killed botcore has left. query_only keeps it from writing.
	return database(t, url, "&_pragma=query_only(1)")
}

// Writer is one that can write too.
func Writer(t testing.TB, url string) *sql.DB {
	t.Helper()
	return database(t, url, "")
}

func database(t testing.TB, url, pragma string) *sql.DB {
	t.Helper()
	if file, ok := strings.CutPrefix(url, "sqlite:"); ok {
		return open(t, "sqlite", "file:"+file+"?mode=rw&_pragma=busy_timeout(10000)"+pragma)
	}
	return open(t, "pgx", url)
}

func open(t testing.TB, driver, url string) *sql.DB {
	t.Helper()
	db, err := sql.Open(driver, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}
