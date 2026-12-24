// Package schema holds botcore's own tables as numbered migrations. It
// works in whatever Postgres schema the connection's search_path selects,
// and never touches an app's tables.
package schema

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/jackc/pgx/v5"
)

// Version is the schema version this build works with: the number of the
// last migration.
const Version = 2

//go:embed migrations/*.sql
var files embed.FS

// Beginner is a connection or a pool that can open a transaction.
type Beginner interface {
	BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
}

// Querier is a connection, a pool or a transaction that can read.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Migrate brings the database to Version in one transaction, so a failed
// migration leaves nothing behind. Several instances may call it at once:
// one migrates and the others wait and find nothing to do. A database that
// is newer than Version is an error and is left alone.
func Migrate(ctx context.Context, conn Beginner) error {
	all, err := migrations()
	if err != nil {
		return err
	}
	// Read committed, so that what is read after waiting for the lock is
	// what the instance before us committed.
	err = pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		var target *string
		if err := tx.QueryRow(ctx, `SELECT current_schema()::text`).Scan(&target); err != nil {
			return err
		}
		if target == nil {
			return errors.New("the connection's search_path names no existing schema to create tables in")
		}
		// One lock per Postgres schema, so separate installations in one
		// database don't wait for each other.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('botcore schema ' || $1, 0))`, *target); err != nil {
			return err
		}
		found, err := installed(ctx, tx)
		if err != nil {
			return err
		}
		if found > Version {
			return mismatch(found)
		}
		if found == 0 {
			if _, err := tx.Exec(ctx, `CREATE TABLE botcore_schema (
				version    integer PRIMARY KEY,
				applied_at timestamptz NOT NULL DEFAULT clock_timestamp())`); err != nil {
				return err
			}
		}
		for v := found + 1; v <= Version; v++ {
			if _, err := tx.Exec(ctx, all[v-1]); err != nil {
				return fmt.Errorf("migration %d: %w", v, err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO botcore_schema (version) VALUES ($1)`, v); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("migrate the database schema: %w", err)
	}
	return nil
}

// Check returns an error that names both versions if the database is not
// at Version. Version 0 means botcore's tables are not there.
func Check(ctx context.Context, conn Querier) error {
	found, err := installed(ctx, conn)
	if err != nil {
		return fmt.Errorf("read the database schema version: %w", err)
	}
	if found != Version {
		return mismatch(found)
	}
	return nil
}

func mismatch(found int) error {
	return fmt.Errorf("the database has botcore schema version %d, but this build expects version %d", found, Version)
}

// installed returns the version of the database, or 0 for an empty one.
func installed(ctx context.Context, conn Querier) (int, error) {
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

// migrations returns the SQL of each migration in order. The files must be
// numbered 0001 to Version with none missing.
func migrations() ([]string, error) {
	entries, err := fs.ReadDir(files, "migrations")
	if err != nil {
		return nil, err
	}
	if len(entries) != Version {
		return nil, fmt.Errorf("this build has %d migrations but schema version %d", len(entries), Version)
	}
	var out []string
	for i, e := range entries {
		if !strings.HasPrefix(e.Name(), fmt.Sprintf("%04d_", i+1)) {
			return nil, fmt.Errorf("migration %d is missing: found %s in its place", i+1, e.Name())
		}
		sql, err := fs.ReadFile(files, "migrations/"+e.Name())
		if err != nil {
			return nil, err
		}
		out = append(out, string(sql))
	}
	return out, nil
}
