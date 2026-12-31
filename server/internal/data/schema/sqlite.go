package schema

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// MigrateSQLite brings the tables in the file to Version. It works in one
// transaction, so a failed migration leaves nothing behind. Transactions on
// db must take the write lock as they begin, as those of the store's
// connection do: then several instances may call it at once, and one
// migrates while the others wait and find nothing to do. A database that is
// newer than Version, or has a layout from before the first migration, is a
// model.SchemaError and is left alone. It returns the versions that it applied, in
// order, and none if the tables were at Version already.
func MigrateSQLite(ctx context.Context, db *sql.DB) ([]int, error) {
	return migrateAllSQLite(ctx, db, false)
}

// MigrateNewSQLite is to MigrateSQLite what MigrateNewPostgres is to MigratePostgres.
func MigrateNewSQLite(ctx context.Context, db *sql.DB) ([]int, error) {
	return migrateAllSQLite(ctx, db, true)
}

func migrateAllSQLite(ctx context.Context, db *sql.DB, onlyNew bool) ([]int, error) {
	applied, err := migrateSQLite(ctx, db, onlyNew)
	if err != nil {
		return nil, fmt.Errorf("migrate the database schema: %w", err)
	}
	return applied, nil
}

func migrateSQLite(ctx context.Context, db *sql.DB, onlyNew bool) (applied []int, _ error) {
	// Closing the connection waits for a rollback that the end of ctx began in the
	// background, so the caller can close the database.
	c, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = c.Close() }()
	tx, err := c.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }() // after a commit it does nothing
	found, err := installedSQLite(ctx, tx)
	if err != nil {
		return nil, err
	}
	todo, err := migrations("sqlite", found, onlyNew)
	if err != nil {
		return nil, err
	}
	if found == 0 {
		if _, err := tx.ExecContext(ctx, `CREATE TABLE botcore_schema (
			version    INTEGER PRIMARY KEY,
			applied_at INTEGER NOT NULL) STRICT`); err != nil {
			return nil, err
		}
	}
	for _, m := range todo {
		if _, err := tx.ExecContext(ctx, m.sql); err != nil {
			return nil, fmt.Errorf("migration %d: %w", m.version, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO botcore_schema (version, applied_at) VALUES ($1, $2)`,
			m.version, time.Now().UnixMicro()); err != nil {
			return nil, err
		}
		applied = append(applied, m.version)
	}
	if _, err := tx.ExecContext(ctx, addInstallationSQLite); err != nil {
		return nil, err
	}
	if err := storeNamesSQLite(ctx, tx); err != nil {
		return nil, fmt.Errorf("store the names of tenants and runtimes: %w", err)
	}
	return applied, tx.Commit()
}

// SQLiteQuerier is a database or a transaction that can read.
type SQLiteQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// CheckSQLite returns a model.SchemaError if the database is not at Version.
func CheckSQLite(ctx context.Context, db SQLiteQuerier) error {
	return checkVersion(installedSQLite(ctx, db))
}

// installedSQLite returns the version of the database, or 0 for an empty
// one.
func installedSQLite(ctx context.Context, q SQLiteQuerier) (int, error) {
	var exists bool
	if err := q.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sqlite_schema
		WHERE type = 'table' AND name = 'botcore_schema')`).Scan(&exists); err != nil || !exists {
		return 0, err
	}
	var v int
	err := q.QueryRowContext(ctx, `SELECT coalesce(max(version), 0) FROM botcore_schema`).Scan(&v)
	return v, err
}
