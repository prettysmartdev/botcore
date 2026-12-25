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

// SubmitIn implements store.Store. All it writes is a row of the inbox, and it
// reads without locks. So nothing that botcore does waits for the caller.
func (s *Store) SubmitIn(ctx context.Context, tx driver.Tx, thread string, in store.Submission) (store.Submitted, error) {
	if in.Room != nil {
		return store.Submitted{}, store.ErrRoom
	}
	outer, err := appTx(tx)
	if err != nil {
		return store.Submitted{}, err
	}
	var out store.Submitted
	// A savepoint, so that a failure leaves the caller's transaction usable.
	err = pgx.BeginFunc(ctx, outer, func(sp pgx.Tx) (err error) {
		place, err := locate(ctx, sp, thread, "")
		if err != nil {
			return err
		}
		if in.Within != nil && !in.Within.Contains(place.Scope) {
			return notFound("thread", thread)
		}
		out, err = putInInbox(ctx, sp, thread, place.Scope, in)
		return err
	})
	if err != nil {
		return store.Submitted{}, dbErr(ctx, err)
	}
	return out, nil
}

func putInInbox(ctx context.Context, tx pgx.Tx, thread string, scope model.Scope, in store.Submission) (out store.Submitted, err error) {
	if in.Input == nil {
		in.Input = []model.Message{}
	}
	if in.Key != "" {
		// First the inbox, because a row goes from there to the turns.
		if out.Turn, err = scanPending(tx.QueryRow(ctx, `SELECT `+pendingCols+` FROM inbox
			WHERE thread_id = $1 AND key = $2 AND `+waits+` ORDER BY seq LIMIT 1`, thread, in.Key)); !errors.Is(err, pgx.ErrNoRows) {
			return out, err
		}
		first, seen, err := submitted(ctx, tx, thread, in.Key)
		if err != nil || seen {
			return first, err
		}
	}
	if err := hasRoom(ctx, tx, thread, scope.Tenant(), in); err != nil {
		return out, err
	}
	out.Turn, err = scanPending(tx.QueryRow(ctx, `INSERT INTO inbox (thread_id, tenant, scope, key, input, mode, origin)
		VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING `+pendingCols,
		thread, scope.Tenant(), scope.Path(), nullable(in.Key), in.Input, cmp.Or(in.Mode, model.SubmitQueue), store.OriginApp))
	out.Created = err == nil
	return out, err
}

// hasRoom refuses input that is past a limit as far as the transaction can see.
// This is the only check: what is committed gets its turn. So the limits can be
// passed by what is in other transactions meanwhile.
func hasRoom(ctx context.Context, q querier, thread, tenant string, in store.Submission) error {
	if in.MaxQueued > 0 {
		var open int
		if err := q.QueryRow(ctx, `SELECT `+openOnThread, thread).Scan(&open); err != nil {
			return err
		}
		if open >= in.MaxQueued {
			return threadFull(thread, open, in.MaxQueued)
		}
	}
	if in.MaxTenant > 0 {
		// As in submit, input for a turn that is running needs no place.
		var full bool
		if err := q.QueryRow(ctx, `SELECT `+tenantHas+` AND NOT ($3 AND EXISTS (SELECT FROM turns
			WHERE thread_id = $4 AND status = 'running' AND can_steer))`, tenant, in.MaxTenant, in.Mode == model.SubmitSteer, thread).Scan(&full); err != nil {
			return err
		}
		if full {
			return tenantFull(in.MaxTenant)
		}
	}
	return nil
}

const pendingCols = `id::text, thread_id::text, coalesce(key, ''), input, refused IS NOT NULL, error`

// scanPending reads a row of the inbox as a turn, and more columns after
// pendingCols.
func scanPending(row pgx.Row, more ...any) (model.Turn, error) {
	t := model.Turn{Status: model.TurnPending}
	err := row.Scan(append([]any{&t.ID, &t.ThreadID, &t.Key, &t.Input, &t.Refused, &t.Error}, more...)...)
	if t.Refused {
		t.Status = model.TurnFailed
	}
	return t, err
}

// FindTurn implements store.Store.
func (s *Store) FindTurn(ctx context.Context, tx driver.Tx, id string) (store.Found, error) {
	outer, err := appTx(tx)
	if err != nil {
		return store.Found{}, err
	}
	if !isID(id) {
		return store.Found{}, notFound("turn", id)
	}
	out, err := findTurn(ctx, outer, id)
	return out, dbErr(ctx, err)
}

// findTurn looks in the inbox first: a row goes from there to the turns, and
// never back, so it isn't missed in between.
func findTurn(ctx context.Context, q querier, id string) (out store.Found, err error) {
	var scope, turn, refused string
	out.Turn, err = scanPending(q.QueryRow(ctx, `SELECT `+pendingCols+`, scope, coalesce(refused, '')
		FROM inbox WHERE id = $1 AND turn_id IS NULL`, id), &scope, &refused)
	if err == nil {
		out.Created, out.Scope, out.Refused = true, model.ParseScope(scope), store.Refusal(refused, out.Turn.Error)
		return out, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	err = q.QueryRow(ctx, `SELECT w.id::text, w.created, w.steered, t.scope FROM (
			SELECT id, thread_id, true AS created, false AS steered, 0 AS place FROM turns WHERE id = $1
			UNION ALL SELECT turn_id, thread_id, true, true, 1 FROM signals WHERE submit_id = $1
			UNION ALL SELECT turn_id, thread_id, false, EXISTS (SELECT 1 FROM signals s WHERE s.thread_id = i.thread_id AND s.kind = 'steer' AND s.key = i.key AND s.turn_id = i.turn_id), 2
				FROM inbox i WHERE id = $1 AND turn_id IS NOT NULL
		) w JOIN threads t ON t.id = w.thread_id ORDER BY place LIMIT 1`, id).Scan(&turn, &out.Created, &out.Steered, &scope)
	if err == nil {
		out.Scope = model.ParseScope(scope)
		out.Turn, err = scanTurn(q.QueryRow(ctx, `SELECT `+turnCols+` FROM turns WHERE id = $1`, turn))
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Found{}, notFound("turn", id)
	}
	return out, err
}

// Decisions implements store.Store.
func (s *Store) Decisions(ctx context.Context, ids []string) (map[string]store.Submitted, error) {
	out := map[string]store.Submitted{}
	for _, id := range ids {
		found, err := store.Found{}, notFound("submit", id)
		if isID(id) {
			found, err = findTurn(ctx, s.pool, id)
		}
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

// errTaken says that another transaction moves the row, or has just done so.
var errTaken = errors.New("the row of the inbox is being moved")

// briefly is how long the mover waits for a lock, and a submit for that of a
// thread that it found locked. It is enough to get one that changes hands all the
// time, because Postgres keeps a line for it.
const briefly = 25 * time.Millisecond

// MoveInbox implements store.Store.
func (s *Store) MoveInbox(ctx context.Context, thread string, limit int) ([]store.Submitted, error) {
	var out []store.Submitted
	for len(out) < limit {
		moved, err := s.moveNext(ctx, thread, func(fn func(*txn, room) error) error {
			err := s.attempt(ctx, room{}, briefly, fn)
			if isLockTimeout(err) {
				return store.ErrLocked
			}
			return err
		})
		if errors.Is(err, errTaken) {
			break // whoever has it goes on with the thread
		}
		if err != nil || moved == nil {
			return out, err
		}
		out = append(out, *moved)
	}
	return out, nil
}

// moveNext moves the thread's first row, in a transaction of its own that run
// makes. Nil means that there is none.
//
// Whoever moves a row has it locked, and it is always the first of those that
// are committed. So each is moved once, and before every row that was inserted
// after its commit.
func (s *Store) moveNext(ctx context.Context, thread string, run func(func(*txn, room) error) error) (*store.Submitted, error) {
	if !isID(thread) {
		return nil, nil
	}
	var seq int64
	err := s.pool.QueryRow(ctx, `SELECT seq FROM inbox
		WHERE thread_id = $1 AND `+waits+` ORDER BY seq LIMIT 1`, thread).Scan(&seq)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	var out store.Submitted
	// Without a limit: that was checked before the commit, and the app counts on
	// the turn now. The tenant's turns and rows are as many after this as before,
	// so it needs none of the tenant's locks.
	err = run(func(t *txn, r room) error {
		var id string
		var in store.Submission
		err := t.QueryRow(ctx, `SELECT id::text, coalesce(key, ''), input, mode FROM inbox
			WHERE seq = $1 AND `+waits+` FOR UPDATE SKIP LOCKED`, seq).Scan(&id, &in.Key, &in.Input, &in.Mode)
		if errors.Is(err, pgx.ErrNoRows) {
			return errTaken
		}
		if err != nil {
			return err
		}
		out, err = submit(ctx, t, r, thread, id, in)
		out.ID = id
		switch {
		case errors.Is(err, model.ErrNotFound):
			// The thread was deleted, so there is nothing to hold a turn. The row
			// says so instead.
			out = store.Submitted{ID: id, Created: true, Refused: err}
			out.Turn, err = scanPending(t.QueryRow(ctx, `UPDATE inbox SET decided_at = clock_timestamp(), input = '[]',
				refused = $3, error = $2 WHERE seq = $1 RETURNING `+pendingCols, seq, err.Error(), store.RefusedNotFound))
			return err
		case err != nil:
			return err
		case !out.Created:
			_, err := t.Exec(ctx, `UPDATE inbox SET decided_at = clock_timestamp(), input = '[]', turn_id = $2 WHERE seq = $1`,
				seq, out.Turn.ID)
			return err
		}
		_, err = t.Exec(ctx, `DELETE FROM inbox WHERE seq = $1`, seq)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// drain moves what waits for the thread now, so that what the caller does next
// comes after it. It waits for others who are moving it. If waiting ends before
// all is moved, it gives up, and the rest is left to the mover. The caller can't
// go on then, because it would overtake that. The caller is in the thread's line.
func (s *Store) drain(ctx, waiting context.Context, thread string) error {
	var last *int64
	if err := s.pool.QueryRow(ctx, `SELECT max(seq) FROM inbox WHERE thread_id = $1 AND `+waits, thread).Scan(&last); err != nil || last == nil {
		return dbErr(ctx, err)
	}
	for {
		var left bool
		if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM inbox WHERE thread_id = $1 AND seq <= $2 AND `+waits+`)`,
			thread, *last).Scan(&left); err != nil {
			return dbErr(ctx, err)
		}
		if !left {
			return nil
		}
		_, err := s.moveNext(ctx, thread, func(fn func(*txn, room) error) error {
			return s.submitting(ctx, waiting, thread, "", 0, fn)
		})
		if err != nil && !errors.Is(err, errTaken) {
			return err
		}
		var soon <-chan time.Time
		if err != nil {
			soon = time.After(5 * time.Millisecond)
		} else if waiting.Err() == nil {
			continue
		}
		select {
		case <-waiting.Done():
			return tooMuch(ctx)
		case <-soon:
		}
	}
}

func tooMuch(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return fmt.Errorf("%w: the thread has input from before that is not in its queue yet, and moving it takes too long", model.ErrUnavailable)
}

// drainFor is drain for the threads of what is to be cancelled.
func (s *Store) drainFor(ctx context.Context, target store.CancelTarget) error {
	// The threads of it that have something there.
	query, id := `SELECT $1::uuid AS id`, target.Thread
	switch {
	case target.Tree != "":
		id = target.Tree
		query = `WITH RECURSIVE tree AS (
				SELECT id FROM threads WHERE id = $1
				UNION ALL
				SELECT c.id FROM threads c JOIN tree p ON c.parent_id = p.id
			) SELECT id FROM tree`
	case target.Turn != "":
		id, query = target.Turn, `SELECT thread_id AS id FROM inbox WHERE id = $1 AND `+waits
	}
	if !isID(id) {
		return nil
	}
	rows, err := s.pool.Query(ctx, `SELECT id::text FROM (`+query+`) t
		WHERE EXISTS (SELECT FROM inbox WHERE thread_id = t.id AND `+waits+`)`, id)
	if err != nil {
		return dbErr(ctx, err)
	}
	threads, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return dbErr(ctx, err)
	}
	waiting, cancel := context.WithTimeout(ctx, s.submitWait)
	defer cancel()
	for _, thread := range threads {
		leave, ok := s.threads.enter(waiting, thread)
		if !ok {
			return tooLong(ctx)
		}
		err := s.drain(ctx, waiting, thread)
		leave()
		if err != nil {
			return err
		}
	}
	return nil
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
