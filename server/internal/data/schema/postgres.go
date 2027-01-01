package schema

import (
	"context"
	"errors"
	"fmt"
	"strings"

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

// nextTransaction is the line in a migration for Postgres before what goes in
// another transaction.
const nextTransaction = "\n-- next transaction\n"

// MigratePostgres brings the tables in the schema that the connection's
// search_path selects to Version. An empty database gets all of them in one
// transaction. Any other gets each version in its own, or in several if the
// migration says so, and the version is written down with the last. So a migration
// that fails leaves the version that was reached, which is whole, and the next call
// goes on from there. After them the table of the installation is made if it isn't
// there, without a key, then known_names is made right, and then an index that is no longer used
// goes, each in another transaction. Several instances may call it at once: one
// migrates and the others wait and find nothing to do. A database that is newer than
// Version, or has a layout from before the first migration, is a model.SchemaError and
// is left alone. It returns the versions that it applied, in order, and none if the
// tables were at Version already.
func MigratePostgres(ctx context.Context, conn PostgresBeginner) ([]int, error) {
	return migrateAllPostgres(ctx, conn, false)
}

// MigrateNewPostgres is MigratePostgres for a database without tables, or with those of
// Version. Older ones are a model.SchemaError and are left alone, also if another
// botcore makes them while this one waits.
func MigrateNewPostgres(ctx context.Context, conn PostgresBeginner) ([]int, error) {
	return migrateAllPostgres(ctx, conn, true)
}

func migrateAllPostgres(ctx context.Context, conn PostgresBeginner, onlyNew bool) ([]int, error) {
	var applied []int
	var at step
	for !at.done {
		// Nothing is kept of a transaction that fails.
		next, now := at, []int(nil)
		// Read committed, so that what is read after waiting for the lock is
		// what the instance before us committed.
		err := pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) (err error) {
			next, now, err = migratePostgres(ctx, tx, at, onlyNew)
			return err
		})
		if err != nil {
			return applied, fmt.Errorf("migrate the database schema: %w", err)
		}
		at, applied = next, append(applied, now...)
		if !at.done && at.version == runtimesVersion && at.parts == 1 {
			if err := storeRuntimesPostgres(ctx, conn); err != nil {
				return applied, fmt.Errorf("migrate the database schema: migration %d: %w", at.version, err)
			}
		}
	}
	if at.empty {
		return applied, nil
	}
	if err := storeNamesPostgres(ctx, conn); err != nil {
		return applied, fmt.Errorf("the database schema is migrated, but the names of some tenants and runtimes aren't stored yet; the next migration mends that: %w", err)
	}
	if !at.left {
		return applied, nil
	}
	// It has nothing locked while it waits, so whoever it waits for can go on. Until
	// it is done, the index only costs some writing. If this fails, the next call
	// does it.
	err := pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{}, func(tx pgx.Tx) error { return dropOld(ctx, tx) })
	if err != nil {
		return applied, fmt.Errorf("the database schema is migrated, but an index that nobody uses any more is still there; the next migration removes it: %w", err)
	}
	return applied, nil
}

// step is how far MigratePostgres has got.
type step struct {
	version, parts int  // of the migration to this version, so many are done
	done           bool // the tables are at Version
	empty          bool // there were none before, so there is no name in them
	left           bool // an index that has to go
}

// migratePostgres does what goes in one transaction, and returns how far that is and
// the versions that are reached with it.
func migratePostgres(ctx context.Context, tx pgx.Tx, at step, onlyNew bool) (_ step, applied []int, _ error) {
	var target *string
	if err := tx.QueryRow(ctx, `SELECT current_schema()::text`).Scan(&target); err != nil {
		return at, nil, err
	}
	if target == nil {
		return at, nil, errors.New("the connection's search_path names no existing schema to create tables in")
	}
	// One lock per Postgres schema, so separate installations in one
	// database don't wait for each other.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, oid::int) FROM pg_catalog.pg_namespace WHERE nspname = $2`,
		MigrationLock, *target); err != nil {
		return at, nil, err
	}
	found, err := installedPostgres(ctx, tx)
	if err != nil {
		return at, nil, err
	}
	todo, err := migrations("postgres", found, onlyNew)
	if err != nil {
		return at, nil, err
	}
	if found == 0 { // nobody else sees the tables yet
		if _, err := tx.Exec(ctx, `CREATE TABLE botcore_schema (
			version    integer PRIMARY KEY,
			applied_at timestamptz NOT NULL DEFAULT clock_timestamp())`); err != nil {
			return at, nil, err
		}
		for _, m := range todo {
			if err := apply(ctx, tx, m, m.sql, true); err != nil {
				return at, nil, err
			}
			applied = append(applied, m.version)
		}
		if _, err := tx.Exec(ctx, addInstallationPostgres); err != nil {
			return at, nil, err
		}
		return step{done: true, empty: true}, applied, dropOld(ctx, tx)
	}
	if len(todo) > 0 {
		m := todo[0]
		if m.version != at.version {
			at = step{version: m.version} // another instance may have done the one before
		}
		parts := strings.Split(m.sql, nextTransaction)
		last := at.parts == len(parts)-1
		if err := apply(ctx, tx, m, parts[at.parts], last); err != nil {
			return at, nil, err
		}
		if last {
			applied = []int{m.version}
		}
		at.parts++
		return at, applied, nil
	}
	// The tables are at Version, and what the migrations had locked is free again.
	if _, err := tx.Exec(ctx, addInstallationPostgres); err != nil {
		return at, nil, err
	}
	at.done = true
	return at, applied, tx.QueryRow(ctx, `SELECT to_regclass('threads_scope_old') IS NOT NULL`).Scan(&at.left)
}

// apply runs a migration or a part of it, and writes the version down with the last.
func apply(ctx context.Context, tx pgx.Tx, m migration, sql string, last bool) error {
	if _, err := tx.Exec(ctx, sql); err != nil {
		return fmt.Errorf("migration %d: %w", m.version, err)
	}
	if !last {
		return nil
	}
	_, err := tx.Exec(ctx, `INSERT INTO botcore_schema (version) VALUES ($1)`, m.version)
	return err
}

func dropOld(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `DROP INDEX IF EXISTS threads_scope_old`)
	return err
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
