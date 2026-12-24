// Package dbtest gives tests a real database: a Postgres schema or a SQLite
// file of their own, gone after the test. Only tests may import it.
//
// Open picks the database for a test that is not about storage: Postgres if
// BOTCORE_TEST_DATABASE_URL is set, else SQLite.
package dbtest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/data/store/sqlite"
)

// DB is a database that only one test uses. Its methods take SQL that
// Postgres and SQLite both know, with $1 for the first argument, so a test
// needn't ask which one it has.
type DB struct {
	// Store is on the database. Its tables are there after Migrate.
	Store store.Store
	// URL is what BOTCORE_DATABASE_URL would be.
	URL string

	// Exactly one is set.
	pool *pgxpool.Pool
	file *sql.DB
	app  *sql.DB // the same file, as a program that shares it has it open
}

// Open returns a database with botcore's tables and nothing in them.
func Open(t testing.TB) *DB {
	t.Helper()
	open := SQLite
	if os.Getenv("BOTCORE_TEST_DATABASE_URL") != "" || os.Getenv("BOTCORE_TEST_REQUIRE_DB") == "1" {
		open = Postgres
	}
	d := open(t)
	if err := d.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return d
}

// SQLite returns an empty SQLite database.
func SQLite(t testing.TB) *DB {
	t.Helper()
	path := filepath.Join(t.TempDir(), "botcore.db")
	s, err := sqlite.Open(t.Context(), path, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	// As package submit says to.
	app, err := sql.Open("sqlite", "file:"+path+"?_txlock=immediate&_pragma=busy_timeout(10000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })
	return &DB{Store: s, URL: "sqlite:" + path, file: s.DB(), app: app}
}

// Postgres returns an empty Postgres schema in the database that
// BOTCORE_TEST_DATABASE_URL names. Without that, the test is skipped, or
// fails if BOTCORE_TEST_REQUIRE_DB is 1.
func Postgres(t testing.TB) *DB {
	t.Helper()
	url := os.Getenv("BOTCORE_TEST_DATABASE_URL")
	if url == "" {
		if os.Getenv("BOTCORE_TEST_REQUIRE_DB") == "1" {
			t.Fatal("BOTCORE_TEST_DATABASE_URL is not set")
		}
		t.Skip("set BOTCORE_TEST_DATABASE_URL to run the tests that need Postgres")
	}
	name := "test_" + strings.ToLower(rand.Text())
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	url += sep + "search_path=" + name
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 12
	ctx := context.Background() // the clean-up runs after the test's context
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
	return &DB{Store: postgres.New(pool), URL: url, pool: pool}
}

// Pool is the pool under a Postgres database, for the tests of that store.
func (d *DB) Pool() *pgxpool.Pool { return d.pool }

// Migrate brings the tables to schema.Version.
func (d *DB) Migrate(ctx context.Context) error {
	if d.pool != nil {
		return schema.MigratePostgres(ctx, d.pool)
	}
	return schema.MigrateSQLite(ctx, d.file)
}

// Check is the check that botcore makes before it serves.
func (d *DB) Check(ctx context.Context) error {
	if d.pool != nil {
		return schema.CheckPostgres(ctx, d.pool)
	}
	return schema.CheckSQLite(ctx, d.file)
}

// Exec runs a statement and returns how many rows it changed.
func (d *DB) Exec(t testing.TB, query string, args ...any) int64 {
	t.Helper()
	var n int64
	var err error
	if d.pool != nil {
		tag, e := d.pool.Exec(t.Context(), query, args...)
		n, err = tag.RowsAffected(), e
	} else {
		var res sql.Result
		if res, err = d.file.ExecContext(t.Context(), query, args...); err == nil {
			n, err = res.RowsAffected()
		}
	}
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// Row reads the first row of a query into dst.
func (d *DB) Row(t testing.TB, dst []any, query string, args ...any) {
	t.Helper()
	var err error
	if d.pool != nil {
		err = d.pool.QueryRow(t.Context(), query, args...).Scan(dst...)
	} else {
		err = d.file.QueryRowContext(t.Context(), query, args...).Scan(dst...)
	}
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// InTx runs fn in a transaction of a program that shares the database, on a
// connection that is not the store's. It commits if fn returns nil.
func (d *DB) InTx(ctx context.Context, fn func(driver.Tx) error) error {
	if d.pool != nil {
		return pgx.BeginFunc(ctx, d.pool, func(tx pgx.Tx) error { return fn(appTx{tx}) })
	}
	tx, err := d.app.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // after a commit it does nothing
	if err := fn(appTx{tx}); err != nil {
		return err
	}
	return tx.Commit()
}

type appTx struct{ tx any }

func (t appTx) Driver() any { return t.tx }

// Time is a point in time as an argument for a column that holds one.
func (d *DB) Time(at time.Time) any {
	if d.pool != nil {
		return at
	}
	return at.UnixMicro()
}

// ErrNoRow is what RowTx returns if the query has no row.
var ErrNoRow = errors.New("no row")

// RowTx reads the first row of a query in a transaction into dst.
func RowTx(ctx context.Context, tx driver.Tx, dst []any, query string, args ...any) error {
	var err error
	switch tx := tx.Driver().(type) {
	case pgx.Tx:
		err = tx.QueryRow(ctx, query, args...).Scan(dst...)
	case *sql.Tx:
		err = tx.QueryRowContext(ctx, query, args...).Scan(dst...)
	default:
		err = fmt.Errorf("the store's transaction is a %T; want a pgx.Tx or a *sql.Tx", tx)
	}
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, pgx.ErrNoRows) {
		return ErrNoRow
	}
	return err
}

// ExecTx runs a statement in a transaction of the store, as a queue driver
// that shares it does.
func ExecTx(ctx context.Context, tx driver.Tx, query string, args ...any) error {
	var err error
	switch tx := tx.Driver().(type) {
	case pgx.Tx:
		_, err = tx.Exec(ctx, query, args...)
	case *sql.Tx:
		_, err = tx.ExecContext(ctx, query, args...)
	default:
		err = fmt.Errorf("the store's transaction is a %T; want a pgx.Tx or a *sql.Tx", tx)
	}
	return err
}
