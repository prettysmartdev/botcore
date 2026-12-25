package sqlite

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	sqlite3 "modernc.org/sqlite/lib"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Submit implements store.Store.
func (s *Store) Submit(ctx context.Context, thread string, in store.Submission) (own store.Submitted, others []store.Submitted, err error) {
	if in.Room != nil {
		return own, nil, store.ErrRoom
	}
	var out store.Submitted
	var refused error
	// What an app has submitted before this comes first.
	err = s.drained(ctx, func(t *txn) ([]string, error) {
		_, err := t.placeWithin(ctx, thread, in.Within)
		return []string{thread}, err
	}, func(t *txn) (err error) {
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
		return own, nil, err
	}
	return out, nil, nil
}

// atOnce is how many rows of the inbox one transaction moves, because every
// other writer waits for it.
const atOnce = 100

// drained runs fn in a transaction once everything that the threads have in the
// inbox is in the queue. Rows beyond the first few are moved in transactions
// before that. If those take too long, it is errTooMuch, and fn doesn't run: it
// would overtake what is left, which the mover gets. threads can run several
// times.
func (s *Store) drained(ctx context.Context, threads func(*txn) ([]string, error), fn func(*txn) error) error {
	for began := time.Now(); ; {
		more := false
		err := s.inTx(ctx, func(t *txn) error {
			ids, err := threads(t)
			if err != nil {
				return err
			}
			left := atOnce
			for _, id := range ids {
				moved, err := t.moveInbox(ctx, id, left)
				if err != nil {
					return err
				}
				if left -= len(moved); left == 0 {
					more = true
					return nil
				}
			}
			return fn(t)
		})
		if err != nil || !more {
			return err
		}
		if time.Since(began) >= s.submitWait {
			return errTooMuch
		}
	}
}

var errTooMuch = fmt.Errorf("%w: the thread has input from before that is not in its queue yet, and moving it takes too long", model.ErrUnavailable)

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
	if in.Mode == model.SubmitSteer {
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
		if err := t.get(ctx, []any{&full}, `SELECT `+tenantHas, place.Scope.Tenant(), in.MaxTenant); err != nil {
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

// openOnThread counts the input of the thread $1 that is not done with, what is
// in the inbox included.
const openOnThread = `(SELECT count(*) FROM turns WHERE thread_id = $1 AND ` + openTurn + `) +
	(SELECT count(*) FROM signals WHERE thread_id = $1 AND kind = 'steer' AND used_at IS NULL AND NOT cancelled) +
	(SELECT count(*) FROM inbox WHERE thread_id = $1 AND ` + waits + `)`

// tenantHas is true if the tenant $1 has at least $2 turns that have not ended
// or that are in the inbox.
const tenantHas = `(SELECT count(*) FROM (SELECT 1 FROM turns WHERE tenant = $1 AND ` + openTurn + ` LIMIT $2)) +
	(SELECT count(*) FROM inbox WHERE tenant = $1 AND ` + waits + `) >= $2`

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
	if in.Room != nil {
		return store.Submitted{}, store.ErrRoom
	}
	outer, err := appTx(tx)
	if err != nil {
		return store.Submitted{}, err
	}
	var out store.Submitted
	err = s.savepoint(ctx, outer, func(t *txn) error {
		// The caller's transaction may not have the write lock yet. This takes
		// it, before a read could fix what the transaction sees.
		if _, err := t.exec(ctx, `UPDATE inbox SET seq = seq WHERE seq = 0`); err != nil {
			if code(err) == sqlite3.SQLITE_BUSY && ctx.Err() == nil {
				// One that began with the lock can't get this.
				return &model.FixError{Err: fmt.Errorf("%w: %w", store.ErrNoWriteLock, err), Fix: "open the file with _txlock=immediate " +
					"and a busy_timeout in every program that writes to it, and run the whole transaction again"}
			}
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
				WHERE thread_id = $1 AND key = $2 AND `+waits+` ORDER BY seq LIMIT 1`, thread, in.Key)
			if err != nil {
				return err
			}
			if len(waiting) > 0 {
				out = store.Submitted{Turn: waiting[0].Turn}
				return nil
			}
		}
		if err := t.hasRoom(ctx, thread, tenant, in); err != nil {
			return err
		}
		added, err := t.pending(ctx, `INSERT INTO inbox (id, thread_id, tenant, scope, key, input, mode, origin, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, :now) RETURNING `+pendingCols, newID(), thread, tenant, place.Scope.Path(),
			optional{key(in.Key)}, list(in.Input), string(cmp.Or(in.Mode, model.SubmitQueue)), store.OriginApp)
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

// hasRoom refuses input that is past a limit. This is the only check: what is
// committed gets its turn.
func (t *txn) hasRoom(ctx context.Context, thread, tenant string, in store.Submission) error {
	if in.MaxQueued > 0 {
		var open int
		if err := t.get(ctx, []any{&open}, `SELECT `+openOnThread, thread); err != nil {
			return err
		}
		if open >= in.MaxQueued {
			return threadFull(thread, open, in.MaxQueued)
		}
	}
	if in.MaxTenant > 0 {
		// As in submit, input for a turn that is running needs no place.
		var full bool
		if err := t.get(ctx, []any{&full}, `SELECT `+tenantHas+` AND NOT ($3 AND EXISTS (SELECT 1 FROM turns
			WHERE thread_id = $4 AND status = 'running' AND can_steer))`, tenant, in.MaxTenant, in.Mode == model.SubmitSteer, thread); err != nil {
			return err
		}
		if full {
			return tenantFull(in.MaxTenant)
		}
	}
	return nil
}

const pendingCols = `id, thread_id, coalesce(key, ''), input, coalesce(refused, ''), error, scope, seq, mode`

// pending is a row of the inbox.
type pending struct {
	model.Turn
	scope   string
	seq     int64
	in      store.Submission
	refused string
}

// pending reads rows of the inbox from a query for pendingCols.
func (c *conn) pending(ctx context.Context, query string, args ...any) ([]pending, error) {
	var out []pending
	var p pending
	err := c.each(ctx, []any{&p.ID, &p.ThreadID, &p.Key, fromJSON{&p.Input}, &p.refused, &p.Error, &p.scope, &p.seq,
		&p.in.Mode}, func() {
		p.Status, p.Refused = model.TurnPending, p.refused != ""
		if p.Refused {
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
	out, err := (&conn{q: outer, clock: &s.clock}).findTurn(ctx, id)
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
		p := waiting[0]
		out.Turn, out.Created, out.Scope, out.Refused = p.Turn, true, model.ParseScope(p.scope), store.Refusal(p.refused, p.Error)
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

// Decisions implements store.Store.
func (s *Store) Decisions(ctx context.Context, ids []string) (map[string]store.Submitted, error) {
	out := map[string]store.Submitted{}
	for _, id := range ids {
		found, err := s.reader().findTurn(ctx, id)
		switch {
		case errors.Is(err, model.ErrNotFound):
			found.Refused = err
		case err != nil:
			return nil, dbErr(ctx, err)
		case found.Turn.Status == model.TurnPending:
			continue
		}
		found.ID = id
		out[id] = found.Submitted
	}
	return out, nil
}

// Withdraw implements store.Store.
func (s *Store) Withdraw(ctx context.Context, id string) (bool, error) {
	var n int64
	err := s.inTx(ctx, func(t *txn) (err error) {
		n, err = t.exec(ctx, `DELETE FROM inbox WHERE id = $1 AND `+waits, ident(id))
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

// moveInbox moves up to limit of the thread's rows in their order, which here is
// that of the commits.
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

// move queues what a row has, without a limit: that was checked before the
// commit, and the app counts on the turn now.
func (t *txn) move(ctx context.Context, p pending) (store.Submitted, error) {
	out, err := t.submit(ctx, p.ThreadID, p.ID, p.in)
	out.ID = p.ID
	switch {
	case errors.Is(err, model.ErrNotFound):
		// The thread was deleted, so there is nothing to hold a turn. The row
		// says so instead.
		out.Refused, out.Created = err, true
		p.Status, p.Turn.Refused, p.Error, p.Input = model.TurnFailed, true, err.Error(), nil
		out.Turn = p.Turn
		_, err := t.exec(ctx, `UPDATE inbox SET decided_at = :now, input = '[]', refused = $3, error = $2 WHERE seq = $1`,
			p.seq, p.Error, store.RefusedNotFound)
		return out, err
	case err != nil:
		return out, err
	case !out.Created:
		_, err := t.exec(ctx, `UPDATE inbox SET decided_at = :now, input = '[]', turn_id = $2 WHERE seq = $1`, p.seq, out.Turn.ID)
		return out, err
	}
	_, err = t.exec(ctx, `DELETE FROM inbox WHERE seq = $1`, p.seq)
	return out, err
}

// PurgeInbox implements store.Store.
func (s *Store) PurgeInbox(ctx context.Context, app, api time.Duration) error {
	for {
		// Each round is a transaction of its own, which is over soon.
		var n int64
		err := s.inTx(ctx, func(t *txn) (err error) {
			n, err = t.exec(ctx, `DELETE FROM inbox WHERE seq IN (SELECT seq FROM inbox
				WHERE decided_at < :now - min($1, $2) AND decided_at < :now - CASE origin WHEN 'api' THEN $2 ELSE $1 END
				ORDER BY decided_at LIMIT $3)`, app.Microseconds(), api.Microseconds(), store.PurgeBatch)
			return err
		})
		if err != nil || n < store.PurgeBatch {
			return err
		}
	}
}
