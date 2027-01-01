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
	"crypto/x509"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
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

// byServer makes err a model.ErrRefused. Its text stays the same.
type byServer struct{ error }

func (e byServer) Unwrap() []error { return []error{e.error, model.ErrRefused} }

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
	// PoolSize is how many connections to Postgres the pool may have. 0 means what
	// the URL says, and without that a number that goes by the host's cores.
	PoolSize int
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
	pool, err := connect(ctx, url, o.PoolSize)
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

// one is the size of a pool for work that does one thing after the other. What the URL
// says of the size is for a botcore that serves.
const one = 1

// Migrate brings botcore's own tables to schema.Version. A SQLite file that
// isn't there is created. With onlyNew, tables of an older version are a
// model.SchemaError and stay as they are. It returns the versions that it applied, and none if
// the tables were at that version already.
func Migrate(ctx context.Context, url string, onlyNew bool) ([]int, error) {
	path, isFile, err := sqliteFile(url)
	if err != nil {
		return nil, err
	}
	if isFile {
		// SQLite only says that it can't open the file. It can come yet, with a disk.
		dir := filepath.Dir(path)
		if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
			return nil, marked(true, fmt.Errorf("can't make the file %s: there is no directory %s", path, dir))
		}
		s, err := sqlite.Open(ctx, path, true)
		if err != nil {
			return nil, marked(sqlite.IsOutage(ctx, err), fmt.Errorf("can't open %s: %w", path, err))
		}
		migrate := schema.MigrateSQLite
		if onlyNew {
			migrate = schema.MigrateNewSQLite
		}
		applied, err := migrate(ctx, s.DB())
		if err == nil {
			err = s.NoteFile(ctx)
		}
		err = errors.Join(err, s.Close())
		return applied, marked(sqlite.IsOutage(ctx, err), err)
	}
	pool, err := connect(ctx, url, one)
	if err != nil {
		return nil, err
	}
	defer pool.Close()
	migrate := schema.MigratePostgres
	if onlyNew {
		migrate = schema.MigrateNewPostgres
	}
	applied, err := migrate(ctx, pool)
	var refused *pgconn.PgError
	if errors.As(err, &refused) && refused.Code == "42501" && strings.Contains(refused.Message, "for schema") {
		// The first thing that somebody meets who made a role and a database for botcore.
		err = fmt.Errorf("%w; the role needs the right to make tables there: make it the owner of the database, or GRANT USAGE, CREATE ON SCHEMA to it", err)
	}
	return applied, marked(postgres.IsOutage(ctx, err), err)
}

// Inspect returns the version of botcore's tables, 0 if there are none, and the store's
// generation, nil if it can't be read. It changes nothing and waits for no lock of
// botcore's. Tables of any version are no error, and all others are those of Open.
func Inspect(ctx context.Context, url string) (version int, generation *int64, err error) {
	path, isFile, err := sqliteFile(url)
	if err != nil {
		return 0, nil, err
	}
	// It is in the tables of every version so far, but nobody knows about later ones.
	const readGeneration = `SELECT generation FROM feed`
	var wrong *model.SchemaError
	if isFile {
		s, err := sqlite.Open(ctx, path, false)
		if errors.Is(err, fs.ErrNotExist) {
			return 0, nil, nil
		}
		if err != nil {
			return 0, nil, marked(sqlite.IsOutage(ctx, err), fmt.Errorf("can't open %s: %w", path, err))
		}
		defer func() { _ = s.Close() }()
		if err := schema.CheckSQLite(ctx, s.Reader()); err != nil && !errors.As(err, &wrong) {
			return 0, nil, marked(sqlite.IsOutage(ctx, err), err)
		}
		var g int64
		if s.Reader().QueryRowContext(ctx, readGeneration).Scan(&g) == nil {
			generation = &g
		}
	} else {
		pool, err := connect(ctx, url, one)
		if err != nil {
			return 0, nil, err
		}
		defer pool.Close()
		ctx, cancel := context.WithTimeout(ctx, connectTimeout)
		defer cancel()
		if err := schema.CheckPostgres(ctx, pool); err != nil && !errors.As(err, &wrong) {
			return 0, nil, marked(postgres.IsOutage(ctx, err), err)
		}
		var g int64
		if pool.QueryRow(ctx, readGeneration).Scan(&g) == nil {
			generation = &g
		}
	}
	if wrong != nil {
		return wrong.Found, generation, nil
	}
	return schema.Version, generation, nil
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

// options is where the options of a URL begin.
var options = regexp.MustCompile(`\?[A-Za-z_][\w.]*=`)

// separated refuses a Postgres URL with an @ or a / inside of its user, password or
// database that isn't escaped. The driver ends the password at the first of them, so
// everything after it would be read as something else.
func separated(url string) error {
	_, rest, _ := strings.Cut(url, "://")
	if i := strings.IndexAny(rest, "@/"); i >= 0 && rest[i] == '@' {
		rest = rest[i+1:]
	}
	if at := options.FindStringIndex(rest); at != nil {
		rest = rest[:at[0]]
	}
	if strings.Contains(rest, "@") {
		return config.Invalid(errors.New("the database URL has more than one @, or a / before it. " +
			"In the user, the password and the name of the database, write @ as %40 and / as %2F"))
	}
	return nil
}

func connect(caller context.Context, url string, size int) (*pgxpool.Pool, error) {
	if err := separated(url); err != nil {
		return nil, err
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, config.Invalid(fmt.Errorf("the database URL is not usable: %w", err))
	}
	if size > 0 {
		cfg.MaxConns = int32(min(size, math.MaxInt32))
		cfg.MinConns, cfg.MinIdleConns = min(cfg.MinConns, cfg.MaxConns), min(cfg.MinIdleConns, cfg.MaxConns)
	} else if !strings.Contains(url, "pool_max_conns") {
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
// such user, password or database, or can't have the TLS that the URL asks for,
// waiting doesn't help: the URL is wrong. ctx
// is the caller's. If it is done, that is the reason.
func refused(ctx context.Context, err error) error {
	var fix *model.FixError
	if errors.As(err, &fix) {
		// Not a server for botcore. A standby can become one.
		err = fmt.Errorf("%w; %s", fix, fix.Fix)
		if errors.Is(err, postgres.ErrStandby) {
			return unreachable{err}
		}
		return byServer{config.Invalid(err)}
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) && (strings.HasPrefix(pg.Code, "28") || pg.Code == "3D000") || refusedTLS(err) {
		return byServer{config.Invalid(fmt.Errorf("the database refused the connection: %w", err))}
	}
	return marked(ctx.Err() == nil, fmt.Errorf("can't reach the database: %w", err))
}

// refusedTLS reports whether the server has no TLS or not a certificate that the URL
// accepts. If the URL allows a connection without TLS too, that was tried as well, and
// this isn't the reason.
func refusedTLS(err error) bool {
	var to *pgconn.ConnectError
	if !errors.As(err, &to) || to.Config.TLSConfig == nil ||
		slices.ContainsFunc(to.Config.Fallbacks, func(f *pgconn.FallbackConfig) bool { return f.TLSConfig == nil }) {
		return false
	}
	var unknown x509.UnknownAuthorityError
	var name x509.HostnameError
	var invalid x509.CertificateInvalidError
	return errors.As(err, &unknown) || errors.As(err, &name) || errors.As(err, &invalid) ||
		strings.Contains(err.Error(), "server refused TLS connection") // the driver has no value for it
}
