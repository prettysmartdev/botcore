// Package database opens the store that a database URL names. It is the one
// place that turns the URL into an implementation; nothing above it asks
// which one is in use.
//
//	postgres://user@host/name    Postgres, also postgresql://
//	sqlite:botcore.db            a SQLite file, relative to the working directory
//	sqlite:/var/lib/botcore.db   the same with an absolute path, also sqlite:///
package database

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/data/store/sqlite"
)

// connectTimeout is how long opening may take.
const connectTimeout = 10 * time.Second

// Database is an open store. The caller closes it.
type Database struct {
	Store store.Store
	close func()
}

// Close ends the connections. No call to the store may be running.
func (d *Database) Close() { d.close() }

// Open connects to the database. One that is not at schema.Version is a
// schema.VersionError.
func Open(ctx context.Context, url string) (*Database, error) {
	path, isFile, err := sqliteFile(url)
	if err != nil {
		return nil, err
	}
	if isFile {
		s, err := sqlite.Open(ctx, path, false)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("there is no file %s: %w", path, &schema.VersionError{})
		}
		if err != nil {
			return nil, fmt.Errorf("can't open %s: %w", path, err)
		}
		if err := schema.CheckSQLite(ctx, s.DB()); err != nil {
			_ = s.Close()
			return nil, err
		}
		return &Database{Store: s, close: func() { _ = s.Close() }}, nil
	}
	pool, err := connect(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := schema.CheckPostgres(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	s := postgres.New(pool)
	return &Database{Store: s, close: func() { s.Close(); pool.Close() }}, nil
}

// Migrate brings botcore's own tables to schema.Version. A SQLite file that
// isn't there is created.
func Migrate(ctx context.Context, url string) error {
	path, isFile, err := sqliteFile(url)
	if err != nil {
		return err
	}
	if isFile {
		s, err := sqlite.Open(ctx, path, true)
		if err != nil {
			return fmt.Errorf("can't open %s: %w", path, err)
		}
		return errors.Join(schema.MigrateSQLite(ctx, s.DB()), s.Close())
	}
	pool, err := connect(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	return schema.MigratePostgres(ctx, pool)
}

// sqliteFile returns the path in a SQLite URL, or false for a Postgres one.
// The errors don't repeat the URL, which may hold a password.
func sqliteFile(url string) (path string, ok bool, err error) {
	if strings.HasPrefix(url, "postgres://") || strings.HasPrefix(url, "postgresql://") {
		return "", false, nil
	}
	path, ok = strings.CutPrefix(url, "sqlite:")
	if !ok {
		return "", false, errors.New("the database must be a Postgres URL, such as postgres://localhost/botcore, " +
			"or a SQLite file, such as sqlite:botcore.db")
	}
	path = strings.TrimPrefix(path, "//")
	if path == "" || strings.HasPrefix(path, ":memory:") {
		return "", false, errors.New("a SQLite database needs a file, such as sqlite:botcore.db")
	}
	return path, true, nil
}

func connect(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("the database URL is not usable: %w", err)
	}
	if !strings.Contains(url, "pool_max_conns") {
		cfg.MaxConns++ // the store keeps one free of transactions
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("the database URL is not usable: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("can't reach the database: %w", err)
	}
	return pool, nil
}
