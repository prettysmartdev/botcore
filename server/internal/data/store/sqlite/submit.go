package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Submit implements store.Store.
func (s *Store) Submit(ctx context.Context, thread string, in store.Submission) (store.Submitted, error) {
	var out store.Submitted
	var refused error
	err := s.inTx(ctx, func(t *txn) (err error) {
		if _, err := t.placeWithin(ctx, thread, in.Within); err != nil {
			return err
		}
		// What an app has submitted before this comes first.
		if _, err := t.moveInbox(ctx, thread, -1); err != nil {
			return err
		}
		out, err = t.submit(ctx, thread, "", in)
		if errors.Is(err, model.ErrBusy) {
			// It has changed nothing, and what was moved stays moved.
			refused, err = err, nil
		}
		return err
	})
	if err == nil {
		err = refused
	}
	if err != nil {
		return store.Submitted{}, err
	}
	return out, nil
}

// placeWithin locates the thread, if it is in the scope.
func (t *txn) placeWithin(ctx context.Context, thread string, within model.Scope) (store.Place, error) {
	place, err := t.locate(ctx, thread, "")
	if err == nil && within != nil && !within.Contains(place.Scope) {
		err = notFound("thread", thread)
	}
	return place, err
}

// submit stores the input. An id is the one that its turn gets, and empty means
// a new one. If it is model.ErrBusy, the transaction has changed nothing.
func (t *txn) submit(ctx context.Context, thread, id string, in store.Submission) (out store.Submitted, err error) {
	place, err := t.locate(ctx, thread, "")
	if err != nil {
		return out, err
	}
	if in.Key != "" {
		first, seen, err := t.submitted(ctx, thread, in.Key)
		if err != nil || seen {
			return first, err
		}
	}
	if in.MaxQueued > 0 {
		var open int
		if err := t.get(ctx, []any{&open}, `SELECT `+openOnThread, thread); err != nil {
			return out, err
		}
		if open >= in.MaxQueued {
			return out, threadFull(thread, open, in.MaxQueued)
		}
	}
	if in.Steer {
		out.Turn, err = t.getTurn(ctx, `SELECT `+turnCols+` FROM turns
			WHERE thread_id = $1 AND status = 'running' AND can_steer`, thread)
		if err == nil {
			out.Created, out.Steered = true, true
			_, err = t.exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload, submit_id, created_at)
				VALUES ($1, $2, 'steer', $3, $4, $5, :now)`, thread, out.Turn.ID, key(in.Key), list(in.Input), optional{key(id)})
			return out, err
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return out, err
		}
	}
	if in.MaxTenant > 0 {
		var full bool
		if err := t.get(ctx, []any{&full}, `SELECT count(*) >= $2 FROM
			(SELECT 1 FROM turns WHERE tenant = $1 AND `+openTurn+` LIMIT $2)`, place.Scope.Tenant(), in.MaxTenant); err != nil {
			return store.Submitted{}, err
		}
		if full {
			return store.Submitted{}, tenantFull(in.MaxTenant)
		}
	}
	out.Turn, err = t.queueTurn(ctx, thread, id, in.Input, in.Key)
	out.Created = true
	return out, err
}

// openOnThread counts the input of the thread $1 that is not done with.
const openOnThread = `(SELECT count(*) FROM turns WHERE thread_id = $1 AND ` + openTurn + `) +
	(SELECT count(*) FROM signals WHERE thread_id = $1 AND kind = 'steer' AND used_at IS NULL)`

func threadFull(thread string, open, most int) error {
	return fmt.Errorf("%w: thread %s already has %d turns that have not ended, and the most is %d",
		model.ErrBusy, thread, open, most)
}

func tenantFull(most int) error {
	return fmt.Errorf("%w: the tenant already has as many turns that have not ended as it may, which is %d", model.ErrBusy, most)
}

// submitted finds what an earlier submit with the key stored. A steer
// signal that became a turn is found as that turn.
func (t *txn) submitted(ctx context.Context, thread, submitKey string) (store.Submitted, bool, error) {
	turn, err := t.getTurn(ctx, `SELECT `+turnCols+` FROM turns
		WHERE thread_id = $1 AND key = $2`, thread, submitKey)
	if !errors.Is(err, sql.ErrNoRows) {
		return store.Submitted{Turn: turn}, err == nil, err
	}
	turn, err = t.getTurn(ctx, `SELECT `+turnCols+` FROM turns
		WHERE id = (SELECT turn_id FROM signals WHERE thread_id = $1 AND kind = 'steer' AND key = $2)`, thread, submitKey)
	if errors.Is(err, sql.ErrNoRows) {
		return store.Submitted{}, false, nil
	}
	return store.Submitted{Turn: turn, Steered: true}, err == nil, err
}

// waits is true for a row of the inbox that nobody has moved yet. The text
// matches the predicate of the indexes.
const waits = `decided_at IS NULL`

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
		if _, err := t.exec(ctx, `UPDATE inbox SET seq = seq WHERE seq = 0`); err != nil {
			return err
		}
		place, err := t.placeWithin(ctx, thread, in.Within)
		if err != nil {
			return err
		}
		tenant := place.Scope.Tenant()
		if in.Key != "" {
			first, seen, err := t.submitted(ctx, thread, in.Key)
			if err != nil || seen {
				out = first
				return err
			}
			waiting, err := t.pending(ctx, `SELECT `+pendingCols+` FROM inbox
				WHERE thread_id = $1 AND key = $2 AND `+waits, thread, in.Key)
			if err != nil {
				return err
			}
			if len(waiting) > 0 {
				out = store.Submitted{Turn: waiting[0].Turn}
				return nil
			}
		}
		if err := t.seemsFull(ctx, thread, tenant, in); err != nil {
			return err
		}
		added, err := t.pending(ctx, `INSERT INTO inbox (id, thread_id, tenant, scope, key, input, steer, max_queued, max_tenant, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, :now) RETURNING `+pendingCols, newID(), thread, tenant, place.Scope.Path(),
			optional{key(in.Key)}, list(in.Input), in.Steer, in.MaxQueued, in.MaxTenant)
		if err != nil {
			return err
		}
		out = store.Submitted{Turn: added[0].Turn, Created: true}
		return nil
	})
	if err != nil {
		return store.Submitted{}, dbErr(ctx, err)
	}
	return out, nil
}

// seemsFull refuses input that is past a limit now. The transaction that moves
// it to the queue decides.
func (t *txn) seemsFull(ctx context.Context, thread, tenant string, in store.Submission) error {
	if in.MaxQueued > 0 {
		var open int
		if err := t.get(ctx, []any{&open}, `SELECT `+openOnThread+` + (SELECT count(*) FROM inbox WHERE thread_id = $1 AND `+waits+`)`,
			thread); err != nil {
			return err
		}
		if open >= in.MaxQueued {
			return threadFull(thread, open, in.MaxQueued)
		}
	}
	if in.MaxTenant > 0 && !in.Steer {
		var full bool
		if err := t.get(ctx, []any{&full}, `SELECT
			(SELECT count(*) FROM (SELECT 1 FROM turns WHERE tenant = $1 AND `+openTurn+` LIMIT $2)) +
			(SELECT count(*) FROM inbox WHERE tenant = $1 AND `+waits+` AND NOT steer) >= $2`, tenant, in.MaxTenant); err != nil {
			return err
		}
		if full {
			return tenantFull(in.MaxTenant)
		}
	}
	return nil
}

const pendingCols = `id, thread_id, coalesce(key, ''), input, refused, error, scope, seq, steer, max_queued, max_tenant`

// pending is a row of the inbox.
type pending struct {
	model.Turn
	scope string
	seq   int64
	in    store.Submission
}

// pending reads rows of the inbox from a query for pendingCols.
func (c *conn) pending(ctx context.Context, query string, args ...any) ([]pending, error) {
	var out []pending
	var p pending
	err := c.each(ctx, []any{&p.ID, &p.ThreadID, &p.Key, fromJSON{&p.Input}, &p.Refused, &p.Error, &p.scope, &p.seq,
		&p.in.Steer, &p.in.MaxQueued, &p.in.MaxTenant}, func() {
		p.Status = model.TurnPending
		if p.Refused != "" {
			p.Status = model.TurnFailed
		}
		p.in.Key, p.in.Input = p.Key, p.Input
		out = append(out, p)
	}, query, args...)
	return out, err
}

// FindTurn implements store.Store.
func (s *Store) FindTurn(ctx context.Context, tx driver.Tx, id string) (store.Found, error) {
	outer, err := appTx(tx)
	if err != nil {
		return store.Found{}, err
	}
	out, err := (&conn{q: outer}).findTurn(ctx, id)
	return out, dbErr(ctx, err)
}

// findTurn looks in the inbox first: a row goes from there to the turns, and
// never back.
func (c *conn) findTurn(ctx context.Context, id string) (out store.Found, err error) {
	waiting, err := c.pending(ctx, `SELECT `+pendingCols+` FROM inbox WHERE id = $1 AND turn_id IS NULL`, ident(id))
	if err != nil {
		return out, err
	}
	if len(waiting) > 0 {
		out.Turn, out.Created, out.Scope = waiting[0].Turn, true, model.ParseScope(waiting[0].scope)
		return out, nil
	}
	var scope, turn string
	err = c.get(ctx, []any{&turn, &out.Created, &out.Steered, &scope}, `SELECT w.id, w.created, w.steered, t.scope FROM (
			SELECT id, thread_id, 1 AS created, 0 AS steered, 0 AS place FROM turns WHERE id = $1
			UNION ALL SELECT turn_id, thread_id, 1, 1, 1 FROM signals WHERE submit_id = $1
			UNION ALL SELECT turn_id, thread_id, 0, EXISTS (SELECT 1 FROM signals s WHERE s.thread_id = i.thread_id AND s.kind = 'steer' AND s.key = i.key AND s.turn_id = i.turn_id), 2
				FROM inbox i WHERE id = $1 AND turn_id IS NOT NULL
		) w JOIN threads t ON t.id = w.thread_id ORDER BY place LIMIT 1`, ident(id))
	if err == nil {
		out.Scope = model.ParseScope(scope)
		out.Turn, err = c.getTurn(ctx, `SELECT `+turnCols+` FROM turns WHERE id = $1`, turn)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return store.Found{}, notFound("turn", id)
	}
	return out, err
}

// InboxThreads implements store.Store. It goes from one thread to the next in
// the index, so one with many rows costs no more than one with a single row.
func (s *Store) InboxThreads(ctx context.Context, limit int) ([]string, error) {
	// Whoever is behind in the order of the ids must get its turn too. So it
	// starts anywhere, and goes on from the lowest.
	out := []string{}
	for _, from := range []string{newID(), ""} {
		if limit <= len(out) {
			break
		}
		more, err := s.reader().texts(ctx, `WITH RECURSIVE w AS (
				SELECT (SELECT min(thread_id) FROM inbox WHERE `+waits+` AND thread_id > $1) AS thread_id
				UNION ALL
				SELECT (SELECT min(thread_id) FROM inbox WHERE `+waits+` AND thread_id > w.thread_id)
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
func (s *Store) MoveInbox(ctx context.Context, thread string, limit int) ([]store.Submitted, error) {
	var out []store.Submitted
	err := s.inTx(ctx, func(t *txn) (err error) {
		out, err = t.moveInbox(ctx, thread, limit)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// moveInbox moves the thread's rows in their order, which here is that of the
// commits. A negative limit is none.
func (t *txn) moveInbox(ctx context.Context, thread string, limit int) ([]store.Submitted, error) {
	rows, err := t.pending(ctx, `SELECT `+pendingCols+` FROM inbox WHERE thread_id = $1 AND `+waits+` ORDER BY seq LIMIT $2`,
		ident(thread), limit)
	if err != nil {
		return nil, err
	}
	var out []store.Submitted
	for _, p := range rows {
		moved, err := t.move(ctx, p)
		if err != nil {
			return nil, err
		}
		out = append(out, moved)
	}
	return out, nil
}

func (t *txn) move(ctx context.Context, p pending) (store.Submitted, error) {
	out, err := t.submit(ctx, p.ThreadID, p.ID, p.in)
	switch {
	case errors.Is(err, model.ErrNotFound):
		// The thread was deleted, so there is nothing to hold a turn. The row
		// says so instead.
		p.Status, p.Refused, p.Error, p.Input = model.TurnFailed, model.RefusedNotFound, err.Error(), nil
		_, err := t.exec(ctx, `UPDATE inbox SET decided_at = :now, input = '[]', refused = $2, error = $3 WHERE seq = $1`,
			p.seq, p.Refused, p.Error)
		return store.Submitted{Turn: p.Turn, Created: true}, err
	case errors.Is(err, model.ErrBusy):
		out = store.Submitted{Created: true}
		if out.Turn, err = t.refuseTurn(ctx, p.ThreadID, p.ID, p.Input, model.RefusedBusy, err.Error()); err != nil {
			return out, err
		}
	case err != nil:
		return out, err
	case !out.Created:
		_, err := t.exec(ctx, `UPDATE inbox SET decided_at = :now, input = '[]', turn_id = $2 WHERE seq = $1`, p.seq, out.Turn.ID)
		return out, err
	}
	_, err = t.exec(ctx, `DELETE FROM inbox WHERE seq = $1`, p.seq)
	return out, err
}

// refuseTurn stores a turn that has failed before it could run, and has the
// thread settled, because only its owner can write that to the log. The turn
// leaves its key free, so that the same submit can be made again.
func (t *txn) refuseTurn(ctx context.Context, thread, id string, input []model.Message, code, why string) (model.Turn, error) {
	var n int64
	var tenant string
	if err := t.get(ctx, []any{&n, &tenant}, `UPDATE threads SET next_turn = next_turn + 1, settle = 1, `+makeReady+`
		WHERE id = $1 RETURNING next_turn - 1, tenant`, thread); err != nil {
		return model.Turn{}, err
	}
	t.wake(thread, tenant)
	return t.getTurn(ctx, `INSERT INTO turns (id, thread_id, tenant, n, input, status, refused, error, unannounced, created_at, ended_at)
		VALUES ($1, $2, $3, $4, $5, 'failed', $6, $7, 1, :now, :now) RETURNING `+turnCols,
		id, thread, tenant, n, list(input), code, why)
}

// PurgeInbox implements store.Store.
func (s *Store) PurgeInbox(ctx context.Context, age time.Duration) error {
	return s.inTx(ctx, func(t *txn) error {
		_, err := t.exec(ctx, `DELETE FROM inbox WHERE refused <> '' AND decided_at < :now - $1`, age.Microseconds())
		return err
	})
}
