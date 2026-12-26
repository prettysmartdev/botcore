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
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/data/store/sqlite"
)

// connectTimeout is how long opening may take.
const connectTimeout = 10 * time.Second

// ErrLocked is what an error is, for errors.Is, if another program has the SQLite
// file locked. It is a model.ErrUnreachable too.
var ErrLocked = errors.New("another program has the database locked")

// unreachable makes err a model.ErrUnreachable. Its text stays the same.
type unreachable struct{ error }

func (e unreachable) Unwrap() []error {
	if sqlite.IsLocked(e.error) {
		return []error{e.error, model.ErrUnreachable, ErrLocked}
	}
	return []error{e.error, model.ErrUnreachable}
}

// missing makes err an fs.ErrNotExist too. Its text stays the same.
type missing struct{ error }

func (e missing) Unwrap() []error { return []error{e.error, fs.ErrNotExist} }

// marked makes err a model.ErrUnreachable if it is an outage.
func marked(outage bool, err error) error {
	if outage {
		return unreachable{err}
	}
	return err
}

// Database is an open store. The caller closes it.
type Database struct {
	Store store.Store
	close func() error
	check func(context.Context) error
	pools func() []Pool
}

// Pool is what a pool of connections looks like at a moment.
type Pool struct {
	Name             string // "main" on Postgres, and "write" and "read" on SQLite
	InUse, Idle, Max int64
	// Waits is how often something had to wait for a connection so far, and Waited
	// for how long in all.
	Waits  int64
	Waited time.Duration
}

// Check asks the database for the version of botcore's tables. It is nil if that
// is schema.Version, and else as an error of Open. It waits for no lock of botcore's.
func (d *Database) Check(ctx context.Context) error { return d.check(ctx) }

// Pools returns the pools of the store. It waits for nothing.
func (d *Database) Pools() []Pool { return d.pools() }

// Close ends the connections. No call to the store may be running. An error says
// that some of a SQLite file stayed open.
func (d *Database) Close() error { return d.close() }

// Options adjust how a database is used. The zero value has the defaults.
type Options struct {
	// IdleTimeout is how long a transaction may sit idle before Postgres ends it,
	// and LockTimeout how long one may wait for a lock. SQLite has neither: there
	// only one transaction runs at a time, and one that is idle belongs to a
	// process on the same host.
	IdleTimeout, LockTimeout time.Duration
}

// Open connects to the database. One that is not at schema.Version is a
// model.SchemaError, one that can't be reached is model.ErrUnreachable, and a URL
// that can't work is model.ErrConfig.
func Open(ctx context.Context, url string, o Options) (*Database, error) {
	path, isFile, err := sqliteFile(url)
	if err != nil {
		return nil, err
	}
	if isFile {
		s, err := sqlite.Open(ctx, path, false)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, missing{fmt.Errorf("there is no file %s: %w", path, &model.SchemaError{})}
		}
		if err != nil {
			return nil, marked(sqlite.IsOutage(ctx, err), fmt.Errorf("can't open %s: %w", path, err))
		}
		check := func(ctx context.Context) error {
			err := schema.CheckSQLite(ctx, s.Reader())
			return marked(sqlite.IsOutage(ctx, err), err)
		}
		if err := check(ctx); err != nil {
			_ = s.Close()
			return nil, err
		}
		return &Database{Store: s, close: s.Close, check: check,
			pools: func() []Pool { return []Pool{filePool("write", s.DB()), filePool("read", s.Reader())} }}, nil
	}
	pool, err := connect(ctx, url)
	if err != nil {
		return nil, err
	}
	check := func(ctx context.Context) error {
		err := schema.CheckPostgres(ctx, pool)
		return marked(postgres.IsOutage(ctx, err), err)
	}
	if err := check(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	s := postgres.New(pool)
	s.SetTimeouts(o.IdleTimeout, o.LockTimeout)
	return &Database{Store: s, close: func() error { s.Close(); pool.Close(); return nil }, check: check,
		pools: func() []Pool {
			p := pool.Stat()
			return []Pool{{Name: "main", InUse: int64(p.AcquiredConns()), Idle: int64(p.IdleConns()), Max: int64(p.MaxConns()),
				Waits: p.EmptyAcquireCount(), Waited: p.EmptyAcquireWaitTime()}}
		}}, nil
}

func filePool(name string, db *sql.DB) Pool {
	p := db.Stats()
	return Pool{Name: name, InUse: int64(p.InUse), Idle: int64(p.Idle), Max: int64(p.MaxOpenConnections),
		Waits: p.WaitCount, Waited: p.WaitDuration}
}

// Migrate brings botcore's own tables to schema.Version. A SQLite file that
// isn't there is created. It returns the versions that it applied, and none if
// the tables were at that version already.
func Migrate(ctx context.Context, url string) ([]int, error) {
	path, isFile, err := sqliteFile(url)
	if err != nil {
		return nil, err
	}
	if isFile {
		s, err := sqlite.Open(ctx, path, true)
		if err != nil {
			return nil, marked(sqlite.IsOutage(ctx, err), fmt.Errorf("can't open %s: %w", path, err))
		}
		applied, err := schema.MigrateSQLite(ctx, s.DB())
		if err == nil {
			err = s.NoteFile(ctx)
		}
		err = errors.Join(err, s.Close())
		return applied, marked(sqlite.IsOutage(ctx, err), err)
	}
	pool, err := connect(ctx, url)
	if err != nil {
		return nil, err
	}
	defer pool.Close()
	applied, err := schema.MigratePostgres(ctx, pool)
	return applied, marked(postgres.IsOutage(ctx, err), err)
}

// sqliteFile returns the path in a SQLite URL, or false for a Postgres one.
// The errors don't repeat the URL, which may hold a password.
func sqliteFile(url string) (path string, ok bool, err error) {
	if strings.HasPrefix(url, "postgres://") || strings.HasPrefix(url, "postgresql://") {
		return "", false, nil
	}
	path, ok = strings.CutPrefix(url, "sqlite:")
	if !ok {
		return "", false, config.Invalid(errors.New("the database must be a Postgres URL, such as postgres://localhost/botcore, " +
			"or a SQLite file, such as sqlite:botcore.db"))
	}
	path = strings.TrimPrefix(path, "//")
	if path == "" || strings.HasPrefix(path, ":memory:") {
		return "", false, config.Invalid(errors.New("a SQLite database needs a file, such as sqlite:botcore.db"))
	}
	return path, true, nil
}

func connect(caller context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, config.Invalid(fmt.Errorf("the database URL is not usable: %w", err))
	}
	if !strings.Contains(url, "pool_max_conns") {
		cfg.MaxConns++ // the store keeps one free of transactions
	}
	if !strings.Contains(url, "connect_timeout") && os.Getenv("PGCONNECT_TIMEOUT") == "" {
		cfg.ConnConfig.ConnectTimeout = connectTimeout
	}
	// A connection to a host that vanished must be noticed before the next call
	// that gets it from the pool has waited for long. The driver's own dialer
	// asks every five minutes.
	cfg.ConnConfig.DialFunc = (&net.Dialer{Timeout: cfg.ConnConfig.ConnectTimeout,
		KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 15 * time.Second, Interval: 5 * time.Second, Count: 3}}).DialContext
	postgres.CheckServer(cfg.ConnConfig)
	pool, err := pgxpool.NewWithConfig(caller, cfg)
	if err != nil {
		return nil, config.Invalid(fmt.Errorf("the database URL is not usable: %w", err))
	}
	ctx, cancel := context.WithTimeout(caller, connectTimeout)
	defer cancel()
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, refused(caller, err)
	}
	return pool, nil
}

// refused says why there is no connection. If the server is there but knows no
// such user, password or database, waiting doesn't help: the URL is wrong. ctx
// is the caller's. If it is done, that is the reason.
func refused(ctx context.Context, err error) error {
	var fix *model.FixError
	if errors.As(err, &fix) {
		// Not a server for botcore. A standby can become one.
		err = fmt.Errorf("%w; %s", fix, fix.Fix)
		if errors.Is(err, postgres.ErrStandby) {
			return unreachable{err}
		}
		return config.Invalid(err)
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) && (strings.HasPrefix(pg.Code, "28") || pg.Code == "3D000") {
		return config.Invalid(fmt.Errorf("the database refused the connection: %w", err))
	}
	return marked(ctx.Err() == nil, fmt.Errorf("can't reach the database: %w", err))
}
