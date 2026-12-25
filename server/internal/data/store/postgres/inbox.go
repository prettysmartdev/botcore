package postgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// waits is true for a row of the inbox that nobody has moved yet. The text
// matches the predicate of the indexes.
const waits = `decided_at IS NULL`

// appTx is the transaction of an app.
func appTx(tx driver.Tx) (pgx.Tx, error) {
	outer, ok := tx.Driver().(pgx.Tx)
	if !ok {
		return nil, fmt.Errorf("%w: the transaction is a %T, and on Postgres it must be a pgx.Tx", model.ErrInvalid, tx.Driver())
	}
	return outer, nil
}

// admission is what a submit is told before it adds anything.
type admission struct {
	scope model.Scope
	// first is set if the key was used: there is nothing to add.
	first *store.Submitted
}

// admitQuery reads all that admission needs, in one statement and without a lock,
// so the transaction gets no id. $1 is the thread, $2 the limit on it, up to which
// this counts, and $3 the key or null.
//
// It asks for a key that isn't empty, which it never is, because the index on the
// keys of steer has only those. Without that a plan for any key can't use it.
const admitQuery = `SELECT t.scope,
	EXISTS (SELECT FROM turns WHERE thread_id = t.id AND key = $3::text)
		OR EXISTS (SELECT FROM signals WHERE thread_id = t.id AND kind = 'steer' AND key = $3::text AND key <> ''),
	EXISTS (SELECT FROM inbox WHERE thread_id = t.id AND ` + waits + ` AND key = $3::text),
	coalesce((SELECT id FROM inbox WHERE thread_id = t.id AND ` + waits + ` AND key = $3::text AND origin = 'app' ORDER BY seq LIMIT 1)::text, ''),
	EXISTS (SELECT FROM turns WHERE thread_id = t.id AND status = 'running' AND can_steer),
	` + openOnThread + ` + (SELECT count(*) FROM (SELECT FROM inbox WHERE thread_id = $1 AND ` + waits + ` LIMIT $2) w)
	FROM threads t WHERE t.id = $1`

// openOnThread counts the input of the thread $1 that is in its queue and not done
// with. It stops at $2 of each kind, so it says whether there are that many.
const openOnThread = `(SELECT count(*) FROM (SELECT FROM turns WHERE thread_id = $1 AND ` + openTurn + ` LIMIT $2) q) +
	(SELECT count(*) FROM (SELECT FROM signals WHERE thread_id = $1 AND kind = 'steer' AND used_at IS NULL AND NOT cancelled LIMIT $2) s)`

// admit refuses what can be refused without a lock, and finds the first submit
// with the key. app is true for a submit in an app's transaction, which q is then.
func admit(ctx context.Context, q querier, thread string, in store.Submission, app bool) (out admission, err error) {
	if !isID(thread) {
		return out, ops.NotFound("thread", thread)
	}
	var scope, before string
	var used, waiting, steerable bool
	var open int
	err = q.QueryRow(ctx, admitQuery, thread, in.MaxQueued, nullable(in.Key)).
		Scan(&scope, &used, &waiting, &before, &steerable, &open)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, ops.NotFound("thread", thread)
	}
	if err != nil {
		return out, err
	}
	if out.scope = model.ParseScope(scope); in.Within != nil && !in.Within.Contains(out.scope) {
		return out, ops.NotFound("thread", thread)
	}
	if used {
		first, seen, err := submitted(ctx, q, thread, in.Key)
		if err == nil && !seen {
			err = ops.NotFound("thread", thread) // deleted since then
		}
		out.first = &first
		return out, err
	}
	if app && before != "" {
		// That one is final. A row of the API isn't: its caller can still withdraw
		// it. So whoever repeats it adds a row, and the mover makes one turn of both.
		found, err := findTurn(ctx, q, before)
		if errors.Is(err, model.ErrNotFound) || err == nil && found.Refused != nil {
			err = ops.NotFound("thread", thread)
		}
		out.first = &store.Submitted{Turn: found.Turn, Steered: found.Steered}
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
	var failed error
	err = in.Room(ctx, out.scope.Tenant(), func(ctx context.Context, most int) (n int, err error) {
		n, err = countTenant(ctx, q, out.scope.Tenant(), most)
		failed = err
		return n, dbErr(ctx, err)
	})
	if err == nil && app {
		// Room can go on without a count. A transaction with a failed statement can't.
		err = failed
	}
	return out, err
}

// tenantQuery counts the turns of the tenant $1 that have not ended and its rows
// that wait, up to $2. A row goes from there to the turns in one commit, and this
// looks at both in one statement, so it counts each once.
const tenantQuery = `SELECT count(*) FROM (
	(SELECT FROM turns WHERE tenant = $1 AND ` + openTurn + ` LIMIT $2)
	UNION ALL (SELECT FROM inbox WHERE tenant = $1 AND ` + waits + ` LIMIT $2) LIMIT $2) open`

func countTenant(ctx context.Context, q querier, tenant string, most int) (n int, err error) {
	err = q.QueryRow(ctx, tenantQuery, tenant, max(most, 0)).Scan(&n)
	return n, err
}

// submitted finds what an earlier submit with the key stored, in one statement: a
// steer signal can become a turn at any time, and is found as that turn then.
func submitted(ctx context.Context, q querier, thread, key string) (out store.Submitted, seen bool, err error) {
	out.Turn, err = scanTurn(q.QueryRow(ctx, `SELECT `+turnCols+` FROM turns WHERE id = coalesce(
			(SELECT id FROM turns WHERE thread_id = $1 AND key = $2),
			(SELECT turn_id FROM signals WHERE thread_id = $1 AND kind = 'steer' AND key = $2 AND key <> ''))`, thread, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Submitted{}, false, nil
	}
	out.Steered = out.Turn.Key != key
	return out, err == nil, err
}

const putQuery = `INSERT INTO inbox (thread_id, tenant, scope, key, input, mode, origin)
	VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id::text`

// putArgs are the arguments of putQuery. pending is the turn that the row stands
// for, but for its id.
func putArgs(thread string, scope model.Scope, in store.Submission, origin string) (args []any, pending model.Turn) {
	if in.Input == nil {
		in.Input = []model.Message{}
	}
	return []any{thread, scope.Tenant(), scope.Path(), nullable(in.Key), in.Input, cmp.Or(in.Mode, model.SubmitQueue), origin},
		model.Turn{ThreadID: thread, Key: in.Key, Input: in.Input, Status: model.TurnPending}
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
	err = pgx.BeginFunc(ctx, outer, func(sp pgx.Tx) error {
		a, err := admit(ctx, sp, thread, in, true)
		if err != nil {
			return err
		}
		if a.first != nil {
			out = *a.first
			return nil
		}
		args, turn := putArgs(thread, a.scope, in, store.OriginApp)
		out = store.Submitted{Turn: turn, Created: true}
		return sp.QueryRow(ctx, putQuery, args...).Scan(&out.Turn.ID)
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
	if a.first != nil {
		return *a.first, nil, nil
	}
	if ctx.Err() != nil {
		return own, nil, ctx.Err()
	}
	call := ctx
	ctx, done := outliving(call, commitOutlives)
	defer done()
	args, turn := putArgs(thread, a.scope, in, store.OriginAPI)
	own = store.Submitted{Origin: store.OriginAPI, Turn: turn, Created: true}
	var decided []store.Submitted
	err = s.inTxWithin(ctx, waiting, func(t *txn) error {
		var batch pgx.Batch
		batch.Queue(putQuery, args...).QueryRow(func(row pgx.Row) error { return row.Scan(&own.ID) })
		var free bool
		batch.Queue(tryThread, thread).QueryRow(func(row pgx.Row) (err error) {
			free, err = locked(row)
			return err
		})
		if err := t.SendBatch(ctx, &batch).Close(); err != nil {
			return err
		}
		own.Turn.ID = own.ID
		if !free {
			// Whoever has the thread may be deleting it. Then the mover finds out.
			err = checkThread(ctx, t, thread)
		} else {
			decided, err = s.moveRows(ctx, t, thread, store.MoveRows)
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

// admit is admit for a submit of the API. It waits for a connection until waiting
// ends, and then a moment longer, in which it gets one that is free.
func (s *Store) admit(ctx, waiting context.Context, thread string, in store.Submission) (admission, error) {
	acquiring, done := outliving(waiting, aMoment)
	defer done()
	c, err := s.pool.Acquire(acquiring)
	if err != nil {
		if ctx.Err() == nil && acquiring.Err() != nil {
			if err = store.ErrNoConnection; s.pool.Stat().ConstructingConns() > 0 {
				err = fmt.Errorf("%w: a new connection to the database takes too long", model.ErrUnavailable)
			}
		}
		return admission{}, err
	}
	defer c.Release()
	return admit(ctx, c, thread, in, false)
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

// checkThread refuses a thread that isn't there.
func checkThread(ctx context.Context, t *txn, id string) error {
	var there bool
	err := t.QueryRow(ctx, `SELECT EXISTS (SELECT FROM threads WHERE id = $1)`, id).Scan(&there)
	if err == nil && !there {
		err = ops.NotFound("thread", id)
	}
	return err
}

// foundQuery reads what became of the submits with the ids $1, in one statement: a
// row goes from the inbox to the turns or the signals in one commit, and never
// back, so none is missed. Steer that nobody took is a signal and a turn with the
// same id, and then it is the turn that counts.
//
// It has the columns of a turn. For a row that led to none, these are its own.
const foundQuery = `SELECT w.submit::text, w.created, w.steered, w.refused, w.scope,
		coalesce(t.id, w.submit)::text, w.thread_id::text, coalesce(t.n, 0), coalesce(t.key, CASE WHEN t.id IS NULL THEN w.key END, ''),
		coalesce(t.input, w.input), coalesce(t.status, CASE WHEN w.refused = '' THEN 'pending' ELSE 'failed' END),
		coalesce(t.attempts, 0), coalesce(t.runtime_version, ''), coalesce(t.can_park, false), coalesce(t.can_steer, false),
		coalesce(t.epoch, 0), coalesce(t.cancel_requested, false), coalesce(t.resume, false), t.result, coalesce(t.error, w.error)
	FROM (
		SELECT i.id AS submit, i.turn_id, i.thread_id, i.turn_id IS NULL AS created, EXISTS (SELECT FROM signals s
				WHERE s.thread_id = i.thread_id AND s.kind = 'steer' AND s.key = i.key AND s.key <> '' AND s.turn_id = i.turn_id) AS steered,
			coalesce(i.refused, '') AS refused, i.scope, i.key, i.input, i.error
			FROM inbox i WHERE i.id = ANY ($1::text[]::uuid[])
		UNION ALL SELECT o.id, o.id, o.thread_id, true, false, '', h.scope, NULL, NULL, ''
			FROM turns o JOIN threads h ON h.id = o.thread_id WHERE o.id = ANY ($1::text[]::uuid[])
		UNION ALL SELECT g.submit_id, g.turn_id, g.thread_id, true, true, '', h.scope, NULL, NULL, ''
			FROM signals g JOIN threads h ON h.id = g.thread_id WHERE g.submit_id = ANY ($1::text[]::uuid[])
				AND NOT EXISTS (SELECT FROM turns WHERE id = g.submit_id)
	) w LEFT JOIN turns t ON t.id = w.turn_id`

// findTurns reads what became of submits, by their ids. Those that are nowhere are
// left out.
func findTurns(ctx context.Context, q querier, ids []string) (map[string]store.Found, error) {
	rows, err := q.Query(ctx, foundQuery, slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return !isID(id) }))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]store.Found{}
	for rows.Next() {
		var f store.Found
		var id, refused, scope string
		if f.Turn, err = scanTurn(rows, &id, &f.Created, &f.Steered, &refused, &scope); err != nil {
			return nil, err
		}
		f.Scope, f.Turn.Refused, f.Refused = model.ParseScope(scope), refused != "", store.Refusal(refused, f.Turn.Error)
		out[id] = f
	}
	return out, rows.Err()
}

func findTurn(ctx context.Context, q querier, id string) (store.Found, error) {
	found, err := findTurns(ctx, q, []string{id})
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
	out, err := findTurn(ctx, outer, id)
	return out, dbErr(ctx, err)
}

// Decisions implements store.Store.
func (s *Store) Decisions(ctx context.Context, ids []string) (map[string]store.Submitted, error) {
	found, err := findTurns(ctx, s.pool, ids)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	return store.Decided(ids, found), nil
}

// Withdraw implements store.Store.
func (s *Store) Withdraw(ctx context.Context, id string) (bool, error) {
	if !isID(id) {
		return false, nil
	}
	tag, err := s.pool.Exec(ctx, `DELETE FROM inbox WHERE id = $1 AND `+waits, id)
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
				(SELECT thread_id FROM inbox WHERE `+waits+` AND thread_id > (SELECT `+from+`) ORDER BY thread_id LIMIT 1)
				UNION ALL
				SELECT (SELECT thread_id FROM inbox WHERE `+waits+` AND thread_id > w.thread_id ORDER BY thread_id LIMIT 1)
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
			out, err = s.moveRows(ctx, t, thread, limit)
			t.did.Decide(out, "")
			return err
		}
		gone := checkThread(ctx, t, thread)
		if errors.Is(gone, model.ErrNotFound) {
			out, err = refuseRows(ctx, t, thread, limit, gone)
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

// refuseRows refuses the first rows of a thread that is gone. The rows are locked
// in their order, so those who do this at once don't wait for each other in a
// circle.
func refuseRows(ctx context.Context, t *txn, thread string, limit int, why error) ([]store.Submitted, error) {
	rows, err := t.Query(ctx, `SELECT seq, id::text, coalesce(key, ''), origin FROM inbox
		WHERE thread_id = $1 AND `+waits+` ORDER BY seq LIMIT $2 FOR UPDATE`, thread, limit)
	if err != nil {
		return nil, err
	}
	var out []store.Submitted
	var seqs []int64
	var seq int64
	var id, key, origin string
	if _, err := pgx.ForEachRow(rows, []any{&seq, &id, &key, &origin}, func() error {
		seqs = append(seqs, seq)
		out = append(out, store.RefusedRow(id, origin, thread, key, why))
		return nil
	}); err != nil {
		return nil, err
	}
	return out, refuse(ctx, t, seqs, store.RefusedNotFound, why)
}

func refuse(ctx context.Context, t *txn, seqs []int64, kind string, why error) error {
	_, err := t.Exec(ctx, `UPDATE inbox SET decided_at = clock_timestamp(), input = '[]', refused = $2, error = $3
		WHERE seq = ANY ($1)`, seqs, kind, why.Error())
	return err
}

// rowsQuery reads the first $3 rows of the thread $1, and with each whether its key
// was used, the running turn that takes steer, and how full the thread is.
//
// It locks the rows, although whoever has the thread is the only one to decide
// them: Withdraw deletes one without having the thread.
const rowsQuery = `SELECT i.seq, i.id::text, coalesce(i.key, ''), i.input, i.mode, i.origin, i.cancel_requested,
		EXISTS (SELECT FROM turns WHERE thread_id = $1 AND key = i.key)
			OR EXISTS (SELECT FROM signals WHERE thread_id = $1 AND kind = 'steer' AND key = i.key AND key <> ''),
		coalesce((SELECT id FROM turns WHERE thread_id = $1 AND status = 'running' AND can_steer)::text, ''),
		` + openOnThread + `
	FROM inbox i WHERE i.thread_id = $1 AND i.` + waits + ` ORDER BY i.seq LIMIT $3 FOR UPDATE OF i`

// inboxRow is a row that waits.
type inboxRow struct {
	seq             int64
	id, key, origin string
	input           []model.Message
	mode            model.SubmitMode
	cancelled, used bool
}

// moveRows decides the first rows of the thread that wait, in their order. It is
// the only way from a submit to a turn. The caller has the thread locked, and this
// runs as a statement after that. So it sees what the last one to decide rows has
// done, and each row is decided once.
func (s *Store) moveRows(ctx context.Context, t *txn, thread string, limit int) ([]store.Submitted, error) {
	var steerable string // the running turn that takes steer
	var open int
	rows, err := t.Query(ctx, rowsQuery, thread, s.maxQueued, limit)
	if err != nil {
		return nil, err
	}
	waiting, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (r inboxRow, err error) {
		err = row.Scan(&r.seq, &r.id, &r.key, &r.input, &r.mode, &r.origin, &r.cancelled, &r.used, &steerable, &open)
		return r, err
	})
	if err != nil || len(waiting) == 0 {
		return nil, err
	}
	var out []store.Submitted
	var running model.Turn
	used := map[string]bool{} // by the rows before
	for _, r := range waiting {
		d := store.Submitted{ID: r.id, Origin: r.origin, Created: true}
		// The row, once it has led to something else.
		gone := ops.Stmt{Query: `DELETE FROM inbox WHERE seq = $1`, Args: []any{r.seq}}
		switch {
		case r.used || used[r.key]:
			if d, err = repeat(ctx, t, thread, r); err != nil {
				return nil, err
			}
			if r.cancelled && s.maxQueued > 0 {
				// That can have cancelled steer, which then has no place any more.
				if err := t.QueryRow(ctx, `SELECT `+openOnThread, thread, s.maxQueued).Scan(&open); err != nil {
					return nil, err
				}
			}
			d.Origin = r.origin
			out = append(out, d)
			continue // the row stays, and leads to the first
		case r.mode == model.SubmitSteer && steerable != "" && !r.cancelled:
			if running.ID == "" {
				if running, err = scanTurn(t.QueryRow(ctx, `SELECT `+turnCols+` FROM turns WHERE id = $1`, steerable)); err != nil {
					return nil, err
				}
			}
			d.Turn, d.Steered = running, true
			if err := t.All(ctx, gone, ops.Stmt{Query: `INSERT INTO signals (thread_id, turn_id, kind, key, payload, submit_id)
				VALUES ($1, $2, 'steer', $3, $4, $5)`, Args: []any{thread, steerable, r.key, r.input, r.id}}); err != nil {
				return nil, err
			}
		case r.origin == store.OriginAPI && s.maxQueued > 0 && open >= s.maxQueued && !r.cancelled:
			// Those that passed admission together with the one that got the last
			// place. The callers wait for this answer. An app's row is never refused:
			// the app has committed, and counts on the turn.
			full := store.ThreadFull(thread, s.maxQueued)
			if err := refuse(ctx, t, []int64{r.seq}, store.RefusedBusy, full); err != nil {
				return nil, err
			}
			out = append(out, store.RefusedRow(r.id, r.origin, thread, r.key, full))
			continue // the key was not used
		default:
			if d.Turn, err = ops.QueueTurn(ctx, t, thread, r.id, r.input, r.key, gone); err != nil {
				return nil, err
			}
			if r.cancelled {
				// The engine ends it like any other that is cancelled in the queue.
				if _, err := markCancelled(ctx, t, []string{thread}, r.id); err != nil {
					return nil, err
				}
				d.Turn.CancelRequested = true
			}
		}
		open++
		if r.key != "" {
			used[r.key] = true
		}
		out = append(out, d)
	}
	return out, nil
}

// repeat decides a row whose key was used: it leads to the first input with that
// key. If it was cancelled, so is that input.
func repeat(ctx context.Context, t *txn, thread string, r inboxRow) (store.Submitted, error) {
	first, seen, err := submitted(ctx, t, thread, r.key)
	if err == nil && !seen {
		err = fmt.Errorf("the key of submit %s was used, and nothing has it", r.id)
	}
	if err != nil {
		return first, err
	}
	first.ID = r.id
	if _, err := t.Exec(ctx, `UPDATE inbox SET decided_at = clock_timestamp(), input = '[]', turn_id = $2 WHERE seq = $1`,
		r.seq, first.Turn.ID); err != nil || !r.cancelled {
		return first, err
	}
	running, err := cancelInput(ctx, t, thread, r.id)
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
		tag, err := s.pool.Exec(ctx, `DELETE FROM inbox WHERE seq IN (SELECT seq FROM inbox
			WHERE decided_at < statement_timestamp() - least($1::bigint, $2::bigint) * interval '1 microsecond'
				AND decided_at < statement_timestamp() - CASE origin WHEN 'api' THEN $2::bigint ELSE $1::bigint END * interval '1 microsecond'
			ORDER BY decided_at LIMIT $3 FOR UPDATE SKIP LOCKED)`, app.Microseconds(), api.Microseconds(), store.PurgeBatch)
		if err != nil || tag.RowsAffected() < store.PurgeBatch {
			return dbErr(ctx, err)
		}
	}
}
