package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// CreateThread implements store.Store.
func (s *Store) CreateThread(ctx context.Context, n store.NewThread) (model.Thread, error) {
	return ops.CreateThread(ctx, s.opsTx, n)
}

// Answer implements store.Store.
func (s *Store) Answer(ctx context.Context, thread, turn, key string, answer json.RawMessage) (refused model.AnswerRefusal, trace string, err error) {
	if err := model.CheckAnswer(answer); err != nil {
		return "", "", err
	}
	err = s.acquire(ctx, want{rank: callersWrite, line: thread, begin: s.begins.plain}, func(t *txn, _ *model.Thread, _ []model.Thread) (err error) {
		refused, trace, err = ops.Answer(ctx, t, thread, turn, key, answer)
		return err
	})
	return refused, trace, err
}

// Cancel implements store.Store.
func (s *Store) Cancel(ctx context.Context, target model.CancelTarget) ([]store.RunningTurn, error) {
	if err := target.Check(); err != nil {
		return nil, err
	}

	w := want{rank: callersWrite, line: target.Thread, begin: s.begins.plain}
	switch {
	case target.Tree != "":
		w.line, w.list, w.maybe = target.Tree, busyBelow, true
	case target.Turn != "":
		var err error
		if w.line, err = ops.ThreadOf(ctx, s.reader(), target.Turn); err != nil {
			return nil, dbErr(ctx, err)
		}
	}
	var running []store.RunningTurn
	err := s.acquire(ctx, w, func(t *txn, _ *model.Thread, held []model.Thread) (err error) {
		if target.Turn != "" {
			running, err = ops.CancelInput(ctx, t, w.line, target.Turn)
			return err
		}
		var ids, below []string
		for _, th := range held {
			if ids = append(ids, th.ID); th.ID != w.line {
				below = append(below, th.ID)
			}
		}
		if running, err = ops.CancelThreads(ctx, t, ids); err != nil || len(below) == 0 {
			return err
		}
		return ops.Orphan(ctx, t, below)
	})
	if err != nil {
		return nil, err
	}
	return running, nil
}

// Delete implements store.Store. A spawn needs the lock of the parent, so no child
// can appear once a thread and all below it are locked.
func (s *Store) Delete(ctx context.Context, thread string, tree bool) error {
	w := want{rank: callersWrite, line: thread, begin: s.begins.plain, list: `SELECT id FROM threads WHERE id = $1`, parent: true}
	if tree {
		w.list = subtree
	}
	w.list += ` UNION ALL SELECT parent_id FROM threads WHERE id = $1 AND parent_id IS NOT NULL`
	return s.acquire(ctx, w, func(t *txn, own *model.Thread, held []model.Thread) error {
		if !tree {
			if err := ops.CheckNoChildren(ctx, t, thread); err != nil {
				return err
			}
		}
		// All but the parent, which is there to be told.
		var ids []string
		for _, th := range held {
			if th.ID != own.ParentID {
				ids = append(ids, th.ID)
			}
		}
		if err := ops.Remove(ctx, t, thread, ids); err != nil {
			return err
		}
		// Last, because deletes wait for each other from here to the commit.
		_, err := t.Exec(ctx, `UPDATE feed SET deletes = deletes + 1`)
		return err
	})
}

// subtree selects the thread $1 and every thread below it. Nothing if there is no
// such thread.
const subtree = `SELECT id FROM (WITH RECURSIVE tree AS (
		SELECT id FROM threads WHERE id = $1
		UNION ALL
		SELECT c.id FROM threads c JOIN tree p ON c.parent_id = p.id
	) SELECT id FROM tree) below`

// busyBelow selects those of the thread $1 and all below it that have an unfinished
// turn or input that waits. A child can only be spawned by a turn that runs, so
// none appears below the others.
const busyBelow = subtree + ` WHERE EXISTS (SELECT FROM turns WHERE thread_id = below.id AND ` + openTurn + `)
	OR EXISTS (SELECT FROM inbox WHERE thread_id = below.id AND ` + ops.Waits + `)`

const logCols = `coalesce(e.seq, 0), coalesce(e.turn_id::text, ''), coalesce(e.step_key, ''),
		       coalesce(e.type, ''), coalesce(e.id, ''), e.data, coalesce(e.created_at, to_timestamp(0))`

// Events implements store.Store.
func (s *Store) Events(ctx context.Context, thread string, after int64, limit int) ([]model.Event, int64, error) {
	if !isID(thread) {
		return nil, 0, ops.NotFound("thread", thread)
	}
	// One statement, so the page and the end of the log agree.
	var last int64
	events, found, err := s.events(ctx, thread, []any{&last}, `
		SELECT t.last_seq, `+logCols+`
		FROM threads t LEFT JOIN LATERAL (
			SELECT * FROM events WHERE thread_id = t.id AND seq > $2 ORDER BY seq LIMIT $3
		) e ON true
		WHERE t.id = $1 ORDER BY e.seq`, thread, after, max(limit, 0))
	if err == nil && !found {
		err = ops.NotFound("thread", thread)
	}
	return events, last, err
}

// EventsHeld implements store.Store.
func (s *Store) EventsHeld(ctx context.Context, l model.Lease, thread string, after int64, limit int) ([]model.Event, int64, error) {
	if !isID(l.Thread) {
		return nil, 0, leaseLost(l)
	}
	var target *string // null is no thread's id
	if isID(thread) {
		target = &thread
	}
	// One statement, so that the lease holds for what is read. It always
	// returns a row, which says what is missing.
	var held, there bool
	var last int64
	events, _, err := s.events(ctx, thread, []any{&held, &there, &last}, `
		SELECT held.id IS NOT NULL, t.id IS NOT NULL, coalesce(t.last_seq, 0), `+logCols+`
		FROM (SELECT 1) one
		LEFT JOIN threads held ON held.id = $1 AND held.epoch = $2 AND held.owner = $3
		LEFT JOIN threads t ON t.id = $4 AND (t.id = held.id OR t.id = held.parent_id OR t.parent_id = held.id)
		LEFT JOIN LATERAL (
			SELECT * FROM events WHERE thread_id = t.id AND seq > $5 ORDER BY seq LIMIT $6
		) e ON true
		ORDER BY e.seq`, l.Thread, l.Epoch, l.Owner, target, after, max(limit, 0))
	switch {
	case err != nil:
		return nil, 0, err
	case !held:
		return nil, 0, leaseLost(l)
	case !there:
		return nil, 0, ops.NotFound("thread", thread)
	}
	return events, last, nil
}

// events reads a page of a thread's log from a query for logCols, with other
// columns before them. A page without events is a row with the number 0. It
// reports whether there was a row.
func (s *Store) events(ctx context.Context, thread string, before []any, query string, args ...any) (events []model.Event, found bool, _ error) {
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, false, dbErr(ctx, err)
	}
	var e model.Event
	var data []byte
	tag, err := pgx.ForEachRow(rows, append(before, &e.Seq, &e.TurnID, &e.StepKey, &e.Type, &e.ID, &data, &e.Time), func() error {
		if e.Seq > 0 {
			e.ThreadID, e.Data = thread, slices.Clone(data)
			events = append(events, e)
		}
		return nil
	})
	if err != nil {
		return nil, false, dbErr(ctx, err)
	}
	return events, tag.RowsAffected() > 0, nil
}

// Locate implements store.Store.
func (s *Store) Locate(ctx context.Context, thread, turn string) (store.Place, error) {
	p, err := ops.Locate(ctx, s.reader(), thread, turn)
	return p, dbErr(ctx, err)
}

// Peek implements store.Store.
func (s *Store) Peek(ctx context.Context, thread string) (store.Peeked, error) {
	var p store.Peeked
	if !isID(thread) {
		return p, ops.NotFound("thread", thread)
	}
	var expired int64 // microseconds
	err := s.pool.QueryRow(ctx, `SELECT t.tenant, t.runtime, t.epoch, t.settle, t.owner IS NOT NULL, coalesce(t.owner, ''),
			t.owner IS NOT NULL AND coalesce(t.lease_until < clock_timestamp(), false),
			coalesce((extract(epoch FROM greatest(clock_timestamp() - t.lease_until, interval '0')) * 1000000)::bigint, 0), t.idle,
			coalesce(t.ready_at <= clock_timestamp(), false),
			coalesce(h.id::text, ''), coalesce(h.runtime_version, ''), coalesce(h.epoch = t.epoch AND h.epoch > 0, false),
			coalesce(h.attempts, 0), coalesce(h.cancel_requested, false)
		FROM threads t LEFT JOIN LATERAL (
			SELECT id, runtime_version, epoch, attempts, cancel_requested FROM turns WHERE thread_id = t.id AND `+openTurn+` `+headOrder+`
		) h ON true
		WHERE t.id = $1`, thread).
		Scan(&p.Tenant, &p.Runtime, &p.Epoch, &p.Settle, &p.Owned, &p.Owner, &p.LeaseExpired, &expired, &p.Idle, &p.Ready,
			&p.Head, &p.RuntimeVersion, &p.Accepted, &p.Attempts, &p.Cancelled)
	p.ExpiredFor = time.Duration(expired) * time.Microsecond
	if errors.Is(err, pgx.ErrNoRows) {
		return p, ops.NotFound("thread", thread)
	}
	return p, dbErr(ctx, err)
}
