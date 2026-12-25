package sqlite

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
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
	a, err := s.reader().admit(ctx, thread, in, false)
	if err != nil {
		return own, nil, dbErr(ctx, err)
	}
	if a.first != nil {
		return *a.first, nil, nil
	}
	var decided []store.Submitted
	err = s.inTx(ctx, func(t *txn) error {
		if err := t.checkThread(ctx, thread); err != nil {
			return err // deleted since then
		}
		if own, err = t.put(ctx, thread, a.scope, in, store.OriginAPI); err != nil {
			return err
		}
		own.ID, own.Origin = own.Turn.ID, store.OriginAPI
		decided, err = s.moveRows(ctx, t, thread, store.MoveRows)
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

// admission is what a submit is told before it adds anything.
type admission struct {
	scope model.Scope
	// first is set if the key was used: there is nothing to add.
	first *store.Submitted
}

// admitQuery reads all that admission needs, in one statement. $1 is the thread,
// $2 the limit on it, up to which this counts, and $3 the key or null.
const admitQuery = `SELECT t.scope,
	EXISTS (SELECT 1 FROM turns WHERE thread_id = t.id AND key = $3)
		OR EXISTS (SELECT 1 FROM signals WHERE thread_id = t.id AND kind = 'steer' AND key = $3 AND key <> ''),
	EXISTS (SELECT 1 FROM inbox WHERE thread_id = t.id AND ` + waits + ` AND key = $3),
	coalesce((SELECT id FROM inbox WHERE thread_id = t.id AND ` + waits + ` AND key = $3 AND origin = 'app' ORDER BY seq LIMIT 1), ''),
	EXISTS (SELECT 1 FROM turns WHERE thread_id = t.id AND status = 'running' AND can_steer),
	` + openOnThread + ` + (SELECT count(*) FROM (SELECT 1 FROM inbox WHERE thread_id = $1 AND ` + waits + ` LIMIT $2))
	FROM threads t WHERE t.id = $1`

// openOnThread counts the input of the thread $1 that is in its queue and not done
// with. It stops at $2 of each kind, so it says whether there are that many.
const openOnThread = `(SELECT count(*) FROM (SELECT 1 FROM turns WHERE thread_id = $1 AND ` + openTurn + ` LIMIT $2)) +
	(SELECT count(*) FROM (SELECT 1 FROM signals WHERE thread_id = $1 AND kind = 'steer' AND used_at IS NULL AND NOT cancelled LIMIT $2))`

// admit refuses what can be refused without the write lock, and finds the first
// submit with the key. app is true for a submit in an app's transaction, which c
// is then.
func (c *conn) admit(ctx context.Context, thread string, in store.Submission, app bool) (out admission, err error) {
	var scope, before string
	var used, waiting, steerable bool
	var open int
	err = c.Get(ctx, []any{&scope, &used, &waiting, &before, &steerable, &open}, admitQuery,
		ops.Ident(thread), in.MaxQueued, ops.Optional(in.Key))
	if errors.Is(err, ops.ErrNoRow) {
		return out, ops.NotFound("thread", thread)
	}
	if err != nil {
		return out, err
	}
	if out.scope = model.ParseScope(scope); in.Within != nil && !in.Within.Contains(out.scope) {
		return out, ops.NotFound("thread", thread)
	}
	if used {
		first, seen, err := c.submitted(ctx, thread, in.Key)
		if err == nil && !seen {
			err = ops.NotFound("thread", thread) // deleted since then
		}
		out.first = &first
		return out, err
	}
	if app && before != "" {
		// That one is final. A row of the API isn't: its caller can still withdraw
		// it. So whoever repeats it adds a row, and the mover makes one turn of both.
		found, err := c.findTurn(ctx, before)
		out.first = &store.Submitted{Turn: found.Turn}
		return out, err
	}
	if waiting {
		return out, nil // most likely a repeat, which is never busy
	}
	if in.MaxQueued > 0 && open >= in.MaxQueued {
		return out, store.ThreadFull(thread, in.MaxQueued)
	}
	if in.Room == nil || in.Mode == model.SubmitSteer && steerable {
		return out, nil
	}
	// If a count fails in an app's transaction, so does the submit, whatever Room
	// says; see run.
	return out, in.Room(ctx, out.scope.Tenant(), func(ctx context.Context, most int) (n int, err error) {
		err = c.Get(ctx, []any{&n}, tenantQuery, out.scope.Tenant(), max(most, 0))
		return n, dbErr(ctx, err)
	})
}

// tenantQuery counts the turns of the tenant $1 that have not ended and its rows
// that wait, up to $2.
const tenantQuery = `SELECT count(*) FROM (SELECT 1 FROM (SELECT 1 FROM turns WHERE tenant = $1 AND ` + openTurn + ` LIMIT $2)
	UNION ALL SELECT 1 FROM (SELECT 1 FROM inbox WHERE tenant = $1 AND ` + waits + ` LIMIT $2) LIMIT $2)`

// submitted finds what an earlier submit with the key stored, in one statement: a
// steer signal can become a turn at any time, and is found as that turn then.
func (c *conn) submitted(ctx context.Context, thread, submitKey string) (out store.Submitted, seen bool, err error) {
	out.Turn, err = c.getTurn(ctx, `SELECT `+turnCols+` FROM turns WHERE id = coalesce(
			(SELECT id FROM turns WHERE thread_id = $1 AND key = $2),
			(SELECT turn_id FROM signals WHERE thread_id = $1 AND kind = 'steer' AND key = $2 AND key <> ''))`, thread, submitKey)
	if errors.Is(err, ops.ErrNoRow) {
		return store.Submitted{}, false, nil
	}
	out.Steered = out.Turn.Key != submitKey
	return out, err == nil, err
}

// waits is true for a row of the inbox that nobody has decided yet. The text
// matches the predicate of the indexes.
const waits = `decided_at IS NULL`

// put adds a row to the inbox.
func (t *txn) put(ctx context.Context, thread string, scope model.Scope, in store.Submission, origin string) (store.Submitted, error) {
	if in.Input == nil {
		in.Input = []model.Message{}
	}
	id := ops.NewID()
	_, err := t.Do(ctx, `INSERT INTO inbox (id, thread_id, tenant, scope, key, input, mode, origin, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, :now)`, id, thread, scope.Tenant(), scope.Path(),
		ops.Optional(in.Key), in.Input, string(cmp.Or(in.Mode, model.SubmitQueue)), origin)
	return store.Submitted{Turn: model.Turn{ID: id, ThreadID: thread, Key: in.Key, Input: in.Input, Status: model.TurnPending}, Created: true}, err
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
				return &model.FixError{Err: fmt.Errorf("%w: %w", store.ErrNoWriteLock, err), Fix: "open the file with _txlock=immediate " +
					"and a busy_timeout in every program that writes to it, and run the whole transaction again"}
			}
			return err
		}
		a, err := t.admit(ctx, thread, in, true)
		if err != nil {
			return err
		}
		if a.first != nil {
			out = *a.first
			return nil
		}
		out, err = t.put(ctx, thread, a.scope, in, store.OriginApp)
		return err
	})
	if err != nil {
		return store.Submitted{}, dbErr(ctx, err)
	}
	return out, nil
}

// foundQuery reads what became of the submits with the ids $1, in one statement: a
// row goes from the inbox to the turns or the signals in one commit, and never
// back, so none is missed. Steer that nobody took is a signal and a turn with the
// same id, and then it is the turn that counts.
//
// It has the columns of a turn. For a row that led to none, these are its own.
const foundQuery = `SELECT w.submit, w.created, w.steered, w.refused, w.scope,
		coalesce(t.id, w.submit), w.thread_id, coalesce(t.n, 0), coalesce(t.key, CASE WHEN t.id IS NULL THEN w.key END, ''),
		coalesce(t.input, w.input), coalesce(t.status, CASE WHEN w.refused = '' THEN 'pending' ELSE 'failed' END),
		coalesce(t.attempts, 0), coalesce(t.runtime_version, ''), coalesce(t.can_park, 0), coalesce(t.can_steer, 0),
		coalesce(t.epoch, 0), coalesce(t.cancel_requested, 0), coalesce(t.resume, 0), t.result, coalesce(t.error, w.error)
	FROM (
		SELECT i.id AS submit, i.turn_id, i.thread_id, i.turn_id IS NULL AS created, EXISTS (SELECT 1 FROM signals s
				WHERE s.thread_id = i.thread_id AND s.kind = 'steer' AND s.key = i.key AND s.key <> '' AND s.turn_id = i.turn_id) AS steered,
			coalesce(i.refused, '') AS refused, i.scope, i.key, i.input, i.error
			FROM inbox i WHERE i.id IN (SELECT value FROM json_each($1))
		UNION ALL SELECT o.id, o.id, o.thread_id, 1, 0, '', h.scope, NULL, NULL, ''
			FROM turns o JOIN threads h ON h.id = o.thread_id WHERE o.id IN (SELECT value FROM json_each($1))
		UNION ALL SELECT g.submit_id, g.turn_id, g.thread_id, 1, 1, '', h.scope, NULL, NULL, ''
			FROM signals g JOIN threads h ON h.id = g.thread_id WHERE g.submit_id IN (SELECT value FROM json_each($1))
				AND NOT EXISTS (SELECT 1 FROM turns WHERE id = g.submit_id)
	) w LEFT JOIN turns t ON t.id = w.turn_id`

// findTurns reads what became of submits, by their ids. Those that are nowhere are
// left out.
func (c *conn) findTurns(ctx context.Context, ids []string) (map[string]store.Found, error) {
	out := map[string]store.Found{}
	var f store.Found
	var id, refused, scope string
	err := c.Each(ctx, append([]any{&id, &f.Created, &f.Steered, &refused, &scope}, turnDst(&f.Turn)...), func() {
		f.Turn.Refused, f.Scope, f.Refused = refused != "", model.ParseScope(scope), store.Refusal(refused, f.Turn.Error)
		out[id] = f
	}, foundQuery, list(slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return !model.IsID(id) })))
	return out, err
}

func (c *conn) findTurn(ctx context.Context, id string) (store.Found, error) {
	found, err := c.findTurns(ctx, []string{id})
	if f, ok := found[id]; ok || err != nil {
		return f, err
	}
	return store.Found{}, ops.NotFound("turn", id)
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

// Decisions implements store.Store.
func (s *Store) Decisions(ctx context.Context, ids []string) (map[string]store.Submitted, error) {
	found, err := s.reader().findTurns(ctx, ids)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	return store.Decided(ids, found), nil
}

// Withdraw implements store.Store.
func (s *Store) Withdraw(ctx context.Context, id string) (bool, error) {
	var n int64
	err := s.inTx(ctx, func(t *txn) (err error) {
		n, err = t.Do(ctx, `DELETE FROM inbox WHERE id = $1 AND `+waits, ops.Ident(id))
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
func (s *Store) MoveInbox(ctx context.Context, thread string, limit int) (out []store.Submitted, err error) {
	err = s.inTx(ctx, func(t *txn) error {
		out, err = s.moveRows(ctx, t, thread, limit)
		t.did.Decide(out, "")
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// rowsQuery reads the first $3 rows of the thread $1, and with each whether its key
// was used, the running turn that takes steer, and how full the thread is.
const rowsQuery = `SELECT i.seq, i.id, coalesce(i.key, ''), i.input, i.mode, i.origin, i.cancel_requested,
		EXISTS (SELECT 1 FROM turns WHERE thread_id = $1 AND key = i.key)
			OR EXISTS (SELECT 1 FROM signals WHERE thread_id = $1 AND kind = 'steer' AND key = i.key AND key <> ''),
		coalesce((SELECT id FROM turns WHERE thread_id = $1 AND status = 'running' AND can_steer), ''),
		` + openOnThread + `
	FROM inbox i WHERE i.thread_id = $1 AND i.` + waits + ` ORDER BY i.seq LIMIT $3`

// inboxRow is a row that waits.
type inboxRow struct {
	seq             int64
	id, key, origin string
	input           []model.Message
	mode            model.SubmitMode
	cancelled, used bool
}

// moveRows decides the first rows of the thread that wait, in their order, which
// here is that of the commits. It is the only way from a submit to a turn.
func (s *Store) moveRows(ctx context.Context, t *txn, thread string, limit int) ([]store.Submitted, error) {
	var waiting []inboxRow
	var r inboxRow
	var steerable string // the running turn that takes steer
	var open int
	if err := t.Each(ctx, []any{&r.seq, &r.id, &r.key, ops.JSON{To: &r.input}, &r.mode, &r.origin, &r.cancelled, &r.used, &steerable, &open},
		func() { waiting = append(waiting, r) }, rowsQuery, ops.Ident(thread), s.maxQueued, limit); err != nil || len(waiting) == 0 {
		return nil, err
	}
	gone := t.checkThread(ctx, thread)
	if gone != nil && !errors.Is(gone, model.ErrNotFound) {
		return nil, gone
	}
	var out []store.Submitted
	var running model.Turn
	used := map[string]bool{} // by the rows before
	for _, r := range waiting {
		d := store.Submitted{ID: r.id, Origin: r.origin, Created: true}
		var err error
		switch {
		case gone != nil:
			if err := t.refuse(ctx, r.seq, store.RefusedNotFound, gone); err != nil {
				return nil, err
			}
			out = append(out, store.RefusedRow(r.id, r.origin, thread, r.key, gone))
			continue
		case r.used || used[r.key]:
			if d, err = t.repeat(ctx, thread, r); err != nil {
				return nil, err
			}
			if r.cancelled && s.maxQueued > 0 {
				// That can have cancelled steer, which then has no place any more.
				if err := t.Get(ctx, []any{&open}, `SELECT `+openOnThread, thread, s.maxQueued); err != nil {
					return nil, err
				}
			}
			d.Origin = r.origin
			out = append(out, d)
			continue // the row stays, and leads to the first
		case r.mode == model.SubmitSteer && steerable != "" && !r.cancelled:
			if running.ID == "" {
				if running, err = t.getTurn(ctx, `SELECT `+turnCols+` FROM turns WHERE id = $1`, steerable); err != nil {
					return nil, err
				}
			}
			d.Turn, d.Steered = running, true
			if _, err := t.Do(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload, submit_id, created_at)
				VALUES ($1, $2, 'steer', $3, $4, $5, :now)`, thread, steerable, ops.Key(r.key), list(r.input), r.id); err != nil {
				return nil, err
			}
		case r.origin == store.OriginAPI && s.maxQueued > 0 && open >= s.maxQueued && !r.cancelled:
			// Those that passed admission together with the one that got the last
			// place. The callers wait for this answer. An app's row is never refused:
			// the app has committed, and counts on the turn.
			full := store.ThreadFull(thread, s.maxQueued)
			if err := t.refuse(ctx, r.seq, store.RefusedBusy, full); err != nil {
				return nil, err
			}
			out = append(out, store.RefusedRow(r.id, r.origin, thread, r.key, full))
			continue // the key was not used
		default:
			if d.Turn, err = ops.QueueTurn(ctx, t, thread, r.id, r.input, r.key); err != nil {
				return nil, err
			}
			if r.cancelled {
				// The engine ends it like any other that is cancelled in the queue.
				if _, err := t.markCancelled(ctx, []string{thread}, r.id); err != nil {
					return nil, err
				}
				d.Turn.CancelRequested = true
			}
		}
		if _, err := t.Do(ctx, `DELETE FROM inbox WHERE seq = $1`, r.seq); err != nil {
			return nil, err
		}
		open++
		if r.key != "" {
			used[r.key] = true
		}
		out = append(out, d)
	}
	return out, nil
}

func (t *txn) refuse(ctx context.Context, seq int64, kind string, why error) error {
	_, err := t.Do(ctx, `UPDATE inbox SET decided_at = :now, input = '[]', refused = $2, error = $3 WHERE seq = $1`,
		seq, kind, why.Error())
	return err
}

// repeat decides a row whose key was used: it leads to the first input with that
// key. If it was cancelled, so is that input.
func (t *txn) repeat(ctx context.Context, thread string, r inboxRow) (store.Submitted, error) {
	first, seen, err := t.submitted(ctx, thread, r.key)
	if err == nil && !seen {
		err = fmt.Errorf("the key of submit %s was used, and nothing has it", r.id)
	}
	if err != nil {
		return first, err
	}
	first.ID = r.id
	if _, err := t.Do(ctx, `UPDATE inbox SET decided_at = :now, input = '[]', turn_id = $2 WHERE seq = $1`,
		r.seq, first.Turn.ID); err != nil || !r.cancelled {
		return first, err
	}
	running, err := t.cancelInput(ctx, thread, r.id)
	if errors.Is(err, store.ErrSteerTaken) {
		return first, nil // too late, and there is nobody to tell
	}
	if len(running) > 0 {
		first.Running = &running[0]
	}
	if !first.Steered && !first.Turn.Status.Ended() {
		first.Turn.CancelRequested = true
	}
	return first, err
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
