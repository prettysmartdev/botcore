package database

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/postgres"
	"github.com/prettysmartdev/botcore/server/internal/data/store/sqlite"
)

// Joined submits in the transactions of a program that shares the database
// and has no store open. The transaction says which database it is.
type Joined struct {
	// Schema is the Postgres schema that botcore's tables are in. Empty means
	// that the transaction's search_path finds them.
	Schema string

	checked atomic.Bool // the tables are at schema.Version
}

// Submit is store.Store's SubmitIn. If the tables are not at schema.Version,
// it is a schema.VersionError.
func (j *Joined) Submit(ctx context.Context, tx driver.Tx, thread string, in store.Submission) (out store.Submitted, err error) {
	err = j.with(ctx, tx, func(s store.Store) (err error) {
		out, err = s.SubmitIn(ctx, tx, thread, in)
		return err
	})
	return out, err
}

// FindTurn is store.Store's FindTurn, with the same check.
func (j *Joined) FindTurn(ctx context.Context, tx driver.Tx, id string) (out store.Found, err error) {
	err = j.with(ctx, tx, func(s store.Store) (err error) {
		out, err = s.FindTurn(ctx, tx, id)
		return err
	})
	return out, err
}

// with calls fn with a store for the transaction's database, which has nothing
// but the transaction to work with.
func (j *Joined) with(ctx context.Context, tx driver.Tx, fn func(store.Store) error) error {
	switch t := tx.Driver().(type) {
	case pgx.Tx:
		check := func() error { return schema.CheckPostgres(ctx, t) }
		if j.Schema == "" {
			return j.checkedBy(check, new(postgres.Store), fn)
		}
		var before string
		if err := t.QueryRow(ctx, `SELECT current_setting('search_path')`).Scan(&before); err != nil {
			return err
		}
		const set = `SELECT set_config('search_path', $1, true)`
		if _, err := t.Exec(ctx, set, pgx.Identifier{j.Schema}.Sanitize()); err != nil {
			return err
		}
		err := j.checkedBy(check, new(postgres.Store), fn)
		if _, e := t.Exec(ctx, set, before); err == nil {
			err = e
		}
		return err
	case *sql.Tx:
		if j.Schema != "" {
			return fmt.Errorf("%w: SQLite has no schema %q to look in", model.ErrInvalid, j.Schema)
		}
		return j.checkedBy(func() error { return schema.CheckSQLite(ctx, t) }, new(sqlite.Store), fn)
	}
	return fmt.Errorf("%w: the transaction is a %T; want a pgx.Tx or a *sql.Tx", model.ErrInvalid, tx.Driver())
}

func (j *Joined) checkedBy(check func() error, s store.Store, fn func(store.Store) error) error {
	if !j.checked.Load() {
		if err := check(); err != nil {
			return err
		}
		j.checked.Store(true)
	}
	return fn(s)
}
