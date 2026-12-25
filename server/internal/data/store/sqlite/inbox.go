package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	sqlite3 "modernc.org/sqlite/lib"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// Submit implements store.Store. The row is inserted and decided in one
// transaction, by the function that decides every other row. Only if it is behind
// many others does it wait.
func (s *Store) Submit(ctx context.Context, thread string, in store.Submission) (own store.Submitted, others []store.Submitted, err error) {
	a, err := ops.Admit(ctx, s.reader(), thread, in, false)
	if err != nil {
		return own, nil, dbErr(ctx, err)
	}
	if a.First != nil {
		return *a.First, nil, nil
	}
	var decided []store.Submitted
	err = s.inTx(ctx, func(t *txn) error {
		if err := ops.CheckThread(ctx, t, thread); err != nil {
			return err // deleted since then
		}
		var row ops.Stmt
		row, own = ops.NewRow(dialect, thread, a.Scope, in, store.OriginAPI)
		if err := t.All(ctx, row); err != nil {
			return err
		}
		own.ID, own.Origin = own.Turn.ID, store.OriginAPI
		decided, err = ops.MoveRows(ctx, t, thread, s.maxQueued, store.MoveRows)
		t.did.Decide(decided, own.ID)
		return err
	})
	if err != nil {
		return store.Submitted{}, nil, err
	}
	for _, d := range decided {
		if d.ID == own.ID {
			own = d
		} else {
			others = append(others, d)
		}
	}
	if own.Refused != nil {
		return store.Submitted{}, others, own.Refused
	}
	return own, others, nil
}

// appTx is the transaction of an app.
func appTx(tx driver.Tx) (*sql.Tx, error) {
	outer, ok := tx.Driver().(*sql.Tx)
	if !ok {
		return nil, fmt.Errorf("%w: the transaction is a %T, and on SQLite it must be a *sql.Tx", model.ErrInvalid, tx.Driver())
	}
	return outer, nil
}

// SubmitIn implements store.Store. The caller's transaction has the write lock
// anyway. That the turn goes through the inbox here too makes both databases
// behave the same.
func (s *Store) SubmitIn(ctx context.Context, tx driver.Tx, thread string, in store.Submission) (store.Submitted, error) {
	outer, err := appTx(tx)
	if err != nil {
		return store.Submitted{}, err
	}
	var out store.Submitted
	err = s.savepoint(ctx, outer, func(t *txn) error {
		// The caller's transaction may not have the write lock yet. This takes
		// it, before a read could fix what the transaction sees.
		if _, err := t.Do(ctx, `UPDATE inbox SET seq = seq WHERE seq = 0`); err != nil {
			if code(err) == sqlite3.SQLITE_BUSY && ctx.Err() == nil {
				// One that began with the lock can't get this.
				return fmt.Errorf("%w: %w", store.ErrNoWriteLock, err)
			}
			return err
		}
		var err error
		out, err = ops.SubmitIn(ctx, t, thread, in)
		return err
	})
	if err != nil {
		return store.Submitted{}, dbErr(ctx, err)
	}
	return out, nil
}

// FindTurn implements store.Store.
func (s *Store) FindTurn(ctx context.Context, tx driver.Tx, id string) (store.Found, error) {
	outer, err := appTx(tx)
	if err != nil {
		return store.Found{}, err
	}
	out, err := ops.FindTurn(ctx, &conn{q: outer, clock: &s.clock}, id)
	return out, dbErr(ctx, err)
}

// Decisions implements store.Store.
func (s *Store) Decisions(ctx context.Context, ids []string) (map[string]store.Submitted, error) {
	out, err := ops.Decisions(ctx, s.reader(), ids)
	return out, dbErr(ctx, err)
}

// Withdraw implements store.Store.
func (s *Store) Withdraw(ctx context.Context, id string) (bool, error) {
	var n int64
	err := s.inTx(ctx, func(t *txn) (err error) {
		n, err = t.Do(ctx, `DELETE FROM inbox WHERE id = $1 AND `+ops.Waits, ops.Ident(id))
		return err
	})
	return err == nil && n > 0, err
}

// InboxThreads implements store.Store. It goes from one thread to the next in
// the index, so one with many rows costs no more than one with a single row.
func (s *Store) InboxThreads(ctx context.Context, limit int) ([]string, error) {
	// Whoever is behind in the order of the ids must get its turn too. So it
	// starts anywhere, and goes on from the lowest.
	out := []string{}
	for _, from := range []string{ops.NewID(), ""} {
		if limit <= len(out) {
			break
		}
		more, err := s.reader().texts(ctx, `WITH RECURSIVE w AS (
				SELECT (SELECT min(thread_id) FROM inbox WHERE `+ops.Waits+` AND thread_id > $1) AS thread_id
				UNION ALL
				SELECT (SELECT min(thread_id) FROM inbox WHERE `+ops.Waits+` AND thread_id > w.thread_id)
				FROM w WHERE w.thread_id IS NOT NULL
			) SELECT thread_id FROM w WHERE thread_id IS NOT NULL
				AND thread_id NOT IN (SELECT value FROM json_each($3)) LIMIT $2`, from, limit-len(out), out)
		if err != nil {
			return nil, dbErr(ctx, err)
		}
		out = append(out, more...)
	}
	return out, nil
}

// MoveInbox implements store.Store.
func (s *Store) MoveInbox(ctx context.Context, thread string, limit int) (out []store.Submitted, err error) {
	err = s.inTx(ctx, func(t *txn) error {
		gone := ops.CheckThread(ctx, t, thread)
		switch {
		case gone == nil:
			out, err = ops.MoveRows(ctx, t, thread, s.maxQueued, limit)
		case errors.Is(gone, model.ErrNotFound):
			out, err = ops.RefuseRows(ctx, t, thread, limit, gone)
		default:
			return gone
		}
		t.did.Decide(out, "")
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// PurgeInbox implements store.Store.
func (s *Store) PurgeInbox(ctx context.Context, app, api time.Duration) error {
	for {
		// Each round is a transaction of its own, which is over soon.
		var n int64
		err := s.inTx(ctx, func(t *txn) (err error) {
			n, err = t.Do(ctx, `DELETE FROM inbox WHERE seq IN (SELECT seq FROM inbox
				WHERE decided_at < :now - min($1, $2) AND decided_at < :now - CASE origin WHEN 'api' THEN $2 ELSE $1 END
				ORDER BY decided_at LIMIT $3)`, app.Microseconds(), api.Microseconds(), store.PurgeBatch)
			return err
		})
		if err != nil || n < store.PurgeBatch {
			return err
		}
	}
}
