package schema

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// PostgresBeginner is a connection or a pool that can open a transaction.
type PostgresBeginner interface {
	BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
}

// PostgresQuerier is a connection, a pool or a transaction that can read.
type PostgresQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// MigratePostgres brings the tables in the schema that the connection's
// search_path selects to Version. An empty database gets all of them in one
// transaction, and any other gets each version in its own. So a migration that fails
// leaves the version that was reached, which is whole, and the next call goes on from
// there. At the end, the table of the installation is made if it isn't there, without a
// key. Several instances may call it at once: one migrates and the others wait and find
// nothing to do. A database that is newer than Version, or has a layout from before the
// first migration, is a model.SchemaError and is left alone. It returns the versions that
// it applied, in order, and none if the tables were at Version already.
func MigratePostgres(ctx context.Context, conn PostgresBeginner) ([]int, error) {
	return shipped.migratePostgres(ctx, conn, false)
}

// MigrateNewPostgres is MigratePostgres for a database without tables, or with those of
// Version. Older ones are a model.SchemaError and are left alone, also if another
// botcore makes them while this one waits.
func MigrateNewPostgres(ctx context.Context, conn PostgresBeginner) ([]int, error) {
	return shipped.migratePostgres(ctx, conn, true)
}

func (s source) migratePostgres(ctx context.Context, conn PostgresBeginner, onlyNew bool) ([]int, error) {
	var applied []int
	for done := false; !done; {
		var now []int
		// Read committed, so that what is read after waiting for the lock is
		// what the instance before us committed.
		err := pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) (err error) {
			now, done, err = s.stepPostgres(ctx, tx, onlyNew)
			return err
		})
		if err != nil {
			return applied, fmt.Errorf("migrate the database schema: %w", err)
		}
		applied = append(applied, now...)
	}
	return applied, nil
}

// stepPostgres does what goes in one transaction. It returns the versions that are reached
// with it, and whether nothing is left to do.
func (s source) stepPostgres(ctx context.Context, tx pgx.Tx, onlyNew bool) (applied []int, done bool, _ error) {
	var target *string
	if err := tx.QueryRow(ctx, `SELECT current_schema()::text`).Scan(&target); err != nil {
		return nil, false, err
	}
	if target == nil {
		return nil, false, errors.New("the connection's search_path names no existing schema to create tables in")
	}
	// One lock per Postgres schema, so separate installations in one
	// database don't wait for each other.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, oid::int) FROM pg_catalog.pg_namespace WHERE nspname = $2`,
		MigrationLock, *target); err != nil {
		return nil, false, err
	}
	found, err := installedPostgres(ctx, tx)
	if err != nil {
		return nil, false, err
	}
	todo, err := s.migrations("postgres", found, onlyNew)
	if err != nil {
		return nil, false, err
	}
	if len(todo) == 0 {
		_, err := tx.Exec(ctx, addInstallationPostgres)
		return nil, true, err
	}
	if found == 0 {
		if _, err := tx.Exec(ctx, `CREATE TABLE botcore_schema (
			version    integer PRIMARY KEY,
			applied_at timestamptz NOT NULL DEFAULT clock_timestamp())`); err != nil {
			return nil, false, err
		}
	} else {
		todo = todo[:1] // the others have a transaction each, and so has the last look
	}
	for _, m := range todo {
		if _, err := tx.Exec(ctx, m.sql); err != nil {
			return nil, false, fmt.Errorf("migration %d: %w", m.version, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO botcore_schema (version) VALUES ($1)`, m.version); err != nil {
			return nil, false, err
		}
		applied = append(applied, m.version)
	}
	return applied, found == 0, nil
}

// CheckPostgres returns a model.SchemaError if the database is not at Version.
func CheckPostgres(ctx context.Context, conn PostgresQuerier) error {
	return checkVersion(installedPostgres(ctx, conn))
}

// installedPostgres returns the version of the database, or 0 for an empty
// one.
func installedPostgres(ctx context.Context, conn PostgresQuerier) (int, error) {
	// A plain read of the catalog, which sees a table that was committed
	// while the transaction waited for the lock. to_regclass may not.
	var exists bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relname = 'botcore_schema' AND n.nspname = ANY (current_schemas(false)))`).Scan(&exists); err != nil || !exists {
		return 0, err
	}
	var v int
	err := conn.QueryRow(ctx, `SELECT coalesce(max(version), 0) FROM botcore_schema`).Scan(&v)
	return v, err
}
