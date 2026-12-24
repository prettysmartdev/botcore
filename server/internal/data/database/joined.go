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
func (j *Joined) Submit(ctx context.Context, tx driver.Tx, thread string, in store.Submission) (store.Submitted, error) {
	switch t := tx.Driver().(type) {
	case pgx.Tx:
		if j.Schema == "" {
			return j.submit(ctx, new(postgres.Store), tx, thread, in, func() error { return schema.CheckPostgres(ctx, t) })
		}
		var before string
		if err := t.QueryRow(ctx, `SELECT current_setting('search_path')`).Scan(&before); err != nil {
			return store.Submitted{}, err
		}
		const set = `SELECT set_config('search_path', $1, true)`
		if _, err := t.Exec(ctx, set, pgx.Identifier{j.Schema}.Sanitize()); err != nil {
			return store.Submitted{}, err
		}
		out, err := j.submit(ctx, new(postgres.Store), tx, thread, in, func() error { return schema.CheckPostgres(ctx, t) })
		if _, e := t.Exec(ctx, set, before); err == nil {
			err = e
		}
		return out, err
	case *sql.Tx:
		if j.Schema != "" {
			return store.Submitted{}, fmt.Errorf("%w: SQLite has no schema %q to look in", model.ErrInvalid, j.Schema)
		}
		return j.submit(ctx, new(sqlite.Store), tx, thread, in, func() error { return schema.CheckSQLite(ctx, t) })
	}
	return store.Submitted{}, fmt.Errorf("%w: the transaction is a %T; want a pgx.Tx or a *sql.Tx", model.ErrInvalid, tx.Driver())
}

func (j *Joined) submit(ctx context.Context, s store.Store, tx driver.Tx, thread string, in store.Submission, check func() error) (store.Submitted, error) {
	if !j.checked.Load() {
		if err := check(); err != nil {
			return store.Submitted{}, err
		}
		j.checked.Store(true)
	}
	return s.SubmitIn(ctx, tx, thread, in)
}
