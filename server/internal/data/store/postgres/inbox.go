package postgres

import (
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
	for range 3 {
		if in.Key != "" {
			// First the inbox, because a row goes from there to the turns.
			if out.Turn, err = scanPending(tx.QueryRow(ctx, `SELECT `+pendingCols+` FROM inbox
				WHERE thread_id = $1 AND key = $2 AND `+waits, thread, in.Key)); !errors.Is(err, pgx.ErrNoRows) {
				return out, err
			}
			first, seen, err := submitted(ctx, tx, thread, in.Key)
			if err != nil || seen {
				return first, err
			}
		}
		if err := seemsFull(ctx, tx, thread, scope.Tenant(), in); err != nil {
			return out, err
		}
		out.Turn, err = scanPending(tx.QueryRow(ctx, `INSERT INTO inbox (thread_id, tenant, scope, key, input, steer, max_queued, max_tenant)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (thread_id, key) WHERE `+waits+` DO NOTHING
			RETURNING `+pendingCols, thread, scope.Tenant(), scope.Path(), nullable(in.Key), in.Input, in.Steer, in.MaxQueued, in.MaxTenant))
		if !errors.Is(err, pgx.ErrNoRows) {
			out.Created = err == nil
			return out, err
		}
		// Another transaction had the key and has committed it meanwhile. It is
		// in the inbox now, or already a turn.
	}
	return out, fmt.Errorf("%w: the key is being used at the same time", model.ErrUnavailable)
}

// seemsFull refuses input that is past a limit as far as the transaction can
// see. The one that moves it to the queue decides.
func seemsFull(ctx context.Context, q querier, thread, tenant string, in store.Submission) error {
	if in.MaxQueued > 0 {
		var open int
		if err := q.QueryRow(ctx, `SELECT `+openOnThread+` + (SELECT count(*) FROM inbox WHERE thread_id = $1 AND `+waits+`)`,
			thread).Scan(&open); err != nil {
			return err
		}
		if open >= in.MaxQueued {
			return threadFull(thread, open, in.MaxQueued)
		}
	}
	if in.MaxTenant > 0 && !in.Steer {
		var full bool
		if err := q.QueryRow(ctx, `SELECT count(*) >= $2 FROM (
				(SELECT FROM turns WHERE tenant = $1 AND `+openTurn+` LIMIT $2)
				UNION ALL (SELECT FROM inbox WHERE tenant = $1 AND `+waits+` AND NOT steer LIMIT $2)
			) open`, tenant, in.MaxTenant).Scan(&full); err != nil {
			return err
		}
		if full {
			return tenantFull(in.MaxTenant)
		}
	}
	return nil
}

const pendingCols = `id::text, thread_id::text, coalesce(key, ''), input, refused, error`

// scanPending reads a row of the inbox as a turn, and more columns after
// pendingCols.
func scanPending(row pgx.Row, more ...any) (model.Turn, error) {
	t := model.Turn{Status: model.TurnPending}
	err := row.Scan(append([]any{&t.ID, &t.ThreadID, &t.Key, &t.Input, &t.Refused, &t.Error}, more...)...)
	if t.Refused != "" {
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
	var scope, turn string
	out.Turn, err = scanPending(q.QueryRow(ctx, `SELECT `+pendingCols+`, scope FROM inbox WHERE id = $1 AND turn_id IS NULL`, id), &scope)
	if err == nil {
		out.Created, out.Scope = true, model.ParseScope(scope)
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

// MoveInbox implements store.Store.
func (s *Store) MoveInbox(ctx context.Context, thread string, limit int) ([]store.Submitted, error) {
	var out []store.Submitted
	for len(out) < limit {
		moved, err := s.moveNext(ctx, thread)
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

// moveNext moves the thread's first row, in a transaction of its own. Nil means
// that there is none.
//
// Whoever moves a row has it locked, and it is always the first of those that
// are committed. So each is moved once, and before every row that was inserted
// after its commit.
func (s *Store) moveNext(ctx context.Context, thread string) (*store.Submitted, error) {
	if !isID(thread) {
		return nil, nil
	}
	var seq int64
	var tenant string
	var most int
	err := s.pool.QueryRow(ctx, `SELECT seq, tenant, max_tenant FROM inbox
		WHERE thread_id = $1 AND `+waits+` ORDER BY seq LIMIT 1`, thread).Scan(&seq, &tenant, &most)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	var out store.Submitted
	err = s.submitting(ctx, tenant, most, func(t *txn, r room) error {
		var id string
		var in store.Submission
		err := t.QueryRow(ctx, `SELECT id::text, coalesce(key, ''), input, steer, max_queued FROM inbox
			WHERE seq = $1 AND `+waits+` FOR UPDATE SKIP LOCKED`, seq).Scan(&id, &in.Key, &in.Input, &in.Steer, &in.MaxQueued)
		if errors.Is(err, pgx.ErrNoRows) {
			return errTaken
		}
		if err != nil {
			return err
		}
		out, err = submit(ctx, t, r, thread, id, in)
		switch {
		case errors.Is(err, model.ErrNotFound):
			// The thread was deleted, so there is nothing to hold a turn. The row
			// says so instead.
			out = store.Submitted{Created: true}
			out.Turn, err = scanPending(t.QueryRow(ctx, `UPDATE inbox SET decided_at = clock_timestamp(), input = '[]',
				refused = $2, error = $3 WHERE seq = $1 RETURNING `+pendingCols, seq, model.RefusedNotFound, err.Error()))
			return err
		case errors.Is(err, model.ErrBusy):
			out = store.Submitted{Created: true}
			if out.Turn, err = t.refuseTurn(ctx, thread, id, in.Input, model.RefusedBusy, err.Error()); err != nil {
				return err
			}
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

// refuseTurn stores a turn that has failed before it could run, and has the
// thread settled, because only its owner can write that to the log. The turn
// leaves its key free, so that the same submit can be made again. The caller has
// the thread locked.
func (t *txn) refuseTurn(ctx context.Context, thread, id string, input []model.Message, code, why string) (model.Turn, error) {
	var n int64
	var tenant string
	if err := t.QueryRow(ctx, `UPDATE threads SET next_turn = next_turn + 1, settle = true, `+makeReady+`
		WHERE id = $1 RETURNING next_turn - 1, tenant`, thread).Scan(&n, &tenant); err != nil {
		return model.Turn{}, err
	}
	t.wake(thread, tenant)
	return scanTurn(t.QueryRow(ctx, `INSERT INTO turns (id, thread_id, tenant, n, input, status, refused, error, unannounced, ended_at)
		VALUES ($1, $2, $3, $4, $5, 'failed', $6, $7, true, clock_timestamp()) RETURNING `+turnCols,
		id, thread, tenant, n, input, code, why))
}

// drain moves what waits for the threads now, so that what the caller does next
// comes after it. It waits for others who are moving it.
func (s *Store) drain(ctx context.Context, threads []string) error {
	last := map[string]int64{}
	rows, err := s.pool.Query(ctx, `SELECT thread_id::text, max(seq) FROM inbox
		WHERE thread_id = ANY ($1::text[]::uuid[]) AND `+waits+` GROUP BY thread_id`, threads)
	if err != nil {
		return dbErr(ctx, err)
	}
	var thread string
	var seq int64
	if _, err := pgx.ForEachRow(rows, []any{&thread, &seq}, func() error { last[thread] = seq; return nil }); err != nil {
		return dbErr(ctx, err)
	}
	if len(last) == 0 {
		return nil
	}
	waiting, cancel := context.WithTimeout(ctx, s.submitWait)
	defer cancel()
	for thread, seq := range last {
		for {
			var left bool
			if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM inbox WHERE thread_id = $1 AND seq <= $2 AND `+waits+`)`,
				thread, seq).Scan(&left); err != nil {
				return dbErr(ctx, err)
			}
			if !left {
				break
			}
			_, err := s.moveNext(ctx, thread)
			if err == nil {
				continue
			}
			if !errors.Is(err, errTaken) {
				return err
			}
			select {
			case <-waiting.Done():
				return tooLong(ctx)
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	return nil
}

// drainFor is drain for the threads of what is to be cancelled.
func (s *Store) drainFor(ctx context.Context, target store.CancelTarget) error {
	query, id := `SELECT $1::uuid::text`, target.Thread
	switch {
	case target.Tree != "":
		id = target.Tree
		query = `WITH RECURSIVE tree AS (
				SELECT id FROM threads WHERE id = $1
				UNION ALL
				SELECT c.id FROM threads c JOIN tree p ON c.parent_id = p.id
			) SELECT id::text FROM tree`
	case target.Turn != "":
		id, query = target.Turn, `SELECT thread_id::text FROM inbox WHERE id = $1 AND `+waits
	}
	if !isID(id) {
		return nil
	}
	rows, err := s.pool.Query(ctx, query, id)
	if err != nil {
		return dbErr(ctx, err)
	}
	threads, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(threads) == 0 {
		return dbErr(ctx, err)
	}
	return s.drain(ctx, threads)
}

// PurgeInbox implements store.Store.
func (s *Store) PurgeInbox(ctx context.Context, age time.Duration) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM inbox
		WHERE refused <> '' AND decided_at < clock_timestamp() - $1::bigint * interval '1 microsecond'`, age.Microseconds())
	return dbErr(ctx, err)
}
