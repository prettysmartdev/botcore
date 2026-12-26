package postgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// appTx is the transaction of an app.
func appTx(tx driver.Tx) (pgx.Tx, error) {
	outer, ok := tx.Driver().(pgx.Tx)
	if !ok {
		return nil, fmt.Errorf("%w: the transaction is a %T, and on Postgres it must be a pgx.Tx", model.ErrInvalid, tx.Driver())
	}
	return outer, nil
}

// SubmitIn implements store.Store. All it writes is a row of the inbox, and it
// reads without locks. So nothing that botcore does waits for the caller.
func (s *Store) SubmitIn(ctx context.Context, tx driver.Tx, thread string, in store.Submission) (store.Submitted, error) {
	outer, err := appTx(tx)
	if err != nil {
		return store.Submitted{}, err
	}
	var out store.Submitted
	// A savepoint, so that a failure leaves the caller's transaction usable.
	err = pgx.BeginFunc(ctx, outer, func(sp pgx.Tx) (err error) {
		t := &txn{Tx: sp}
		out, err = ops.SubmitIn(ctx, t, thread, in)
		return cmp.Or(err, t.refused)
	})
	if err != nil {
		return store.Submitted{}, dbErr(ctx, err)
	}
	return out, nil
}

// Submit implements store.Store. If the thread is free, the row is inserted and
// decided in one transaction, by the function that decides every other row. That
// commit goes on if the caller goes, so that the row can be withdrawn by its id.
func (s *Store) Submit(ctx context.Context, thread string, in store.Submission) (own store.Submitted, others []store.Submitted, err error) {
	waiting, cancel := context.WithTimeout(ctx, store.WaitFor(ctx, time.Now(), s.lockTimeout))
	defer cancel()
	if in.Stopping != nil {
		go func() {
			select {
			case <-in.Stopping:
				cancel()
			case <-waiting.Done():
			}
		}()
	}
	a, err := s.admit(ctx, waiting, thread, in)
	if err != nil {
		return own, nil, dbErr(ctx, err)
	}
	if a.First != nil {
		return *a.First, nil, nil
	}
	if ctx.Err() != nil {
		return own, nil, ctx.Err()
	}
	call := ctx
	ctx, done := outliving(call, commitOutlives)
	defer done()
	var row ops.Stmt
	row, own = ops.NewRow(dialect, thread, a.Scope, in, store.OriginAPI)
	own.ID, own.Origin = own.Turn.ID, store.OriginAPI
	args, err := bind(row.Args)
	if err != nil {
		return store.Submitted{}, nil, err
	}
	var decided []store.Submitted
	err = s.inTxWithin(ctx, waiting, func(t *txn) error {
		var batch pgx.Batch
		batch.Queue(row.Query, args...)
		var free bool
		batch.Queue(tryThread, thread).QueryRow(func(row pgx.Row) (err error) {
			free, err = locked(row)
			return err
		})
		if err := t.SendBatch(ctx, &batch).Close(); err != nil {
			return err
		}
		if !free {
			// Whoever has the thread may be deleting it. Then the mover finds out.
			err = ops.CheckThread(ctx, t, thread)
		} else {
			decided, err = ops.MoveRows(ctx, t, thread, s.maxQueued, store.MoveRows)
			t.did.Decide(decided, own.ID)
		}
		return cmp.Or(err, call.Err()) // nobody to answer: nothing is stored
	})
	if err != nil {
		if errors.Is(err, store.ErrNoConnection) && call.Err() != nil {
			err = call.Err()
		}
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

// admit is ops.Admit for a submit of the API. It waits for a connection until waiting
// ends, and then a moment longer, in which it gets one that is free.
func (s *Store) admit(ctx, waiting context.Context, thread string, in store.Submission) (ops.Admission, error) {
	acquiring, done := outliving(waiting, aMoment)
	defer done()
	c, err := s.pool.Acquire(acquiring)
	if err != nil {
		if ctx.Err() == nil && acquiring.Err() != nil {
			if err = store.ErrNoConnection; s.pool.Stat().ConstructingConns() > 0 {
				err = fmt.Errorf("%w: a new connection to the database takes too long", model.ErrUnavailable)
			}
		}
		return ops.Admission{}, err
	}
	defer c.Release()
	return ops.Admit(ctx, conn{c}, thread, in, false)
}

// tryThread locks the thread $1 if nobody else has it locked or waits for it. It
// never waits.
var tryThread = `SELECT true FROM threads WHERE id = $1 AND ` + notWaitedFor(itself) + ` FOR UPDATE SKIP LOCKED`

// locked reads the answer to tryThread.
func locked(row pgx.Row) (got bool, err error) {
	if err = row.Scan(&got); errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	return got, err
}

// FindTurn implements store.Store.
func (s *Store) FindTurn(ctx context.Context, tx driver.Tx, id string) (store.Found, error) {
	outer, err := appTx(tx)
	if err != nil {
		return store.Found{}, err
	}
	out, err := ops.FindTurn(ctx, conn{outer}, id)
	return out, dbErr(ctx, err)
}

// Decisions implements store.Store.
func (s *Store) Decisions(ctx context.Context, ids []string) (map[string]store.Submitted, error) {
	out, err := ops.Decisions(ctx, s.reader(), ids)
	return out, dbErr(ctx, err)
}

// Withdraw implements store.Store.
func (s *Store) Withdraw(ctx context.Context, id string) (bool, error) {
	if !isID(id) {
		return false, nil
	}
	tag, err := s.pool.Exec(ctx, `DELETE FROM inbox WHERE id = $1 AND `+ops.Waits, id)
	return tag.RowsAffected() > 0, dbErr(ctx, err)
}

// InboxThreads implements store.Store. It goes from one thread to the next in
// the index, so one with many rows costs no more than one with a single row.
func (s *Store) InboxThreads(ctx context.Context, limit int) ([]string, error) {
	// Whoever is behind in the order of the ids must get its turn too. So it
	// starts anywhere, and goes on from the lowest.
	out := []string{}
	for _, from := range []string{`gen_random_uuid()`, `'00000000-0000-0000-0000-000000000000'::uuid`} {
		if limit <= len(out) {
			break
		}
		rows, err := s.pool.Query(ctx, `WITH RECURSIVE w AS (
				(SELECT thread_id FROM inbox WHERE `+ops.Waits+` AND thread_id > (SELECT `+from+`) ORDER BY thread_id LIMIT 1)
				UNION ALL
				SELECT (SELECT thread_id FROM inbox WHERE `+ops.Waits+` AND thread_id > w.thread_id ORDER BY thread_id LIMIT 1)
				FROM w WHERE w.thread_id IS NOT NULL
			) SELECT thread_id::text FROM w WHERE thread_id IS NOT NULL AND thread_id <> ALL ($2::text[]::uuid[]) LIMIT $1`,
			limit-len(out), out)
		if err != nil {
			return nil, dbErr(ctx, err)
		}
		more, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, dbErr(ctx, err)
		}
		out = append(out, more...)
	}
	return out, nil
}

// MoveInbox implements store.Store.
func (s *Store) MoveInbox(ctx context.Context, thread string, limit int) (out []store.Submitted, err error) {
	if !isID(thread) {
		return nil, nil
	}
	err = s.inTx(ctx, func(t *txn) error {
		free, err := locked(t.QueryRow(ctx, tryThread, thread))
		if err != nil {
			return err
		}
		if free {
			out, err = ops.MoveRows(ctx, t, thread, s.maxQueued, limit)
			t.did.Decide(out, "")
			return err
		}
		gone := ops.CheckThread(ctx, t, thread)
		if errors.Is(gone, model.ErrNotFound) {
			out, err = ops.RefuseRows(ctx, t, thread, limit, gone)
			t.did.Decide(out, "")
			return err
		}
		return cmp.Or(gone, store.ErrLocked)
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
		tag, err := s.pool.Exec(ctx, `DELETE FROM inbox WHERE seq IN (SELECT seq FROM inbox
			WHERE decided_at < statement_timestamp() - least($1::bigint, $2::bigint) * interval '1 microsecond'
				AND decided_at < statement_timestamp() - CASE origin WHEN 'api' THEN $2::bigint ELSE $1::bigint END * interval '1 microsecond'
			ORDER BY decided_at LIMIT $3 FOR UPDATE SKIP LOCKED)`, app.Microseconds(), api.Microseconds(), store.PurgeBatch)
		if err != nil || tag.RowsAffected() < store.PurgeBatch {
			return dbErr(ctx, err)
		}
	}
}
