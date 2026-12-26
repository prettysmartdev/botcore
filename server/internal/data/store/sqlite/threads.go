package sqlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// CreateThread implements store.Store.
func (s *Store) CreateThread(ctx context.Context, n store.NewThread) (model.Thread, error) {
	return ops.CreateThread(ctx, s.opsTx, n)
}

// Answer implements store.Store.
func (s *Store) Answer(ctx context.Context, thread, turn, question string, answer json.RawMessage) (refused model.AnswerRefusal, trace string, err error) {
	if err := model.CheckAnswer(answer); err != nil {
		return "", "", err
	}
	err = s.inTx(ctx, func(t *txn) error {
		if err := ops.CheckThread(ctx, t, thread); err != nil {
			return err
		}
		refused, trace, err = ops.Answer(ctx, t, thread, turn, question, answer)
		return err
	})
	return refused, trace, err
}

// Cancel implements store.Store.
func (s *Store) Cancel(ctx context.Context, target model.CancelTarget) ([]store.RunningTurn, error) {
	if err := target.Check(); err != nil {
		return nil, err
	}
	var running []store.RunningTurn
	err := s.inTx(ctx, func(t *txn) (err error) {
		switch {
		case target.Tree != "":
			ids, err := t.subtree(ctx, target.Tree)
			if err != nil {
				return err
			}
			if running, err = ops.CancelThreads(ctx, t, ids); err != nil {
				return err
			}
			return ops.Orphan(ctx, t, slices.DeleteFunc(ids, func(id string) bool { return id == target.Tree }))
		case target.Thread != "":
			if err := ops.CheckThread(ctx, t, target.Thread); err != nil {
				return err
			}
			running, err = ops.CancelThreads(ctx, t, []string{target.Thread})
			return err
		}
		thread, err := ops.ThreadOf(ctx, t, target.Turn)
		if err != nil {
			return err
		}
		running, err = ops.CancelInput(ctx, t, thread, target.Turn)
		return err
	})
	if err != nil {
		return nil, err
	}
	return running, nil
}

// Delete implements store.Store.
func (s *Store) Delete(ctx context.Context, thread string, tree bool) error {
	return s.inTx(ctx, func(t *txn) error {
		ids, err := t.subtree(ctx, thread)
		if err != nil {
			return err
		}
		if !tree {
			if err := ops.CheckNoChildren(ctx, t, thread); err != nil {
				return err
			}
		}
		if _, err := t.Do(ctx, `UPDATE feed SET deletes = deletes + 1`); err != nil {
			return err
		}
		return ops.Remove(ctx, t, thread, ids)
	})
}

// subtree lists a thread and every thread below it, deepest first. An
// unknown thread is model.ErrNotFound.
func (t *txn) subtree(ctx context.Context, thread string) ([]string, error) {
	ids, err := t.texts(ctx, `
		WITH RECURSIVE tree AS (
			SELECT id, depth FROM threads WHERE id = $1
			UNION ALL
			SELECT c.id, c.depth FROM threads c JOIN tree p ON c.parent_id = p.id
		) SELECT id FROM tree ORDER BY depth DESC, id`, ops.Ident(thread))
	if err == nil && len(ids) == 0 {
		return nil, ops.NotFound("thread", thread)
	}
	return ids, err
}

const logCols = `coalesce(e.seq, 0), coalesce(e.turn_id, ''), coalesce(e.step_key, ''),
		       coalesce(e.type, ''), coalesce(e.id, ''), e.data, coalesce(e.created_at, 0)`

// Events implements store.Store.
func (s *Store) Events(ctx context.Context, thread string, after int64, limit int) ([]model.Event, int64, error) {
	// One statement, so the page and the end of the log agree.
	var last int64
	events, found, err := s.events(ctx, thread, []any{&last}, `SELECT t.last_seq, `+logCols+`
		FROM threads t LEFT JOIN events e ON e.thread_id = t.id AND e.seq > $2 AND $3 > 0
		WHERE t.id = $1 ORDER BY e.seq LIMIT max($3, 1)`, ops.Ident(thread), after, limit)
	if err == nil && !found {
		err = ops.NotFound("thread", thread)
	}
	return events, last, err
}

// EventsHeld implements store.Store.
func (s *Store) EventsHeld(ctx context.Context, l model.Lease, thread string, after int64, limit int) ([]model.Event, int64, error) {
	// One statement, so that the lease holds for what is read. It always
	// returns a row, which says what is missing.
	var held, there bool
	var last int64
	events, _, err := s.events(ctx, thread, []any{&held, &there, &last}, `
		SELECT held.id IS NOT NULL, t.id IS NOT NULL, coalesce(t.last_seq, 0), `+logCols+`
		FROM (SELECT 1) one
		LEFT JOIN threads held ON held.id = $1 AND held.epoch = $2 AND held.owner = $3
		LEFT JOIN threads t ON t.id = $4 AND (t.id = held.id OR t.id = held.parent_id OR t.parent_id = held.id)
		LEFT JOIN events e ON e.thread_id = t.id AND e.seq > $5 AND $6 > 0
		ORDER BY e.seq LIMIT max($6, 1)`, ops.Ident(l.Thread), l.Epoch, l.Owner, ops.Ident(thread), after, limit)
	switch {
	case err != nil:
		return nil, 0, err
	case !held:
		return nil, 0, fmt.Errorf("%w: %q no longer holds thread %q at epoch %d", model.ErrLeaseLost, l.Owner, l.Thread, l.Epoch)
	case !there:
		return nil, 0, ops.NotFound("thread", thread)
	}
	return events, last, nil
}

// events reads a page of a thread's log from a query for logCols, with other
// columns before them. A page without events is a row with the number 0. It
// reports whether there was a row.
func (s *Store) events(ctx context.Context, thread string, before []any, query string, args ...any) (events []model.Event, found bool, _ error) {
	var created int64
	e := model.Event{ThreadID: thread}
	err := s.reader().Each(ctx, append(before, &e.Seq, &e.TurnID, &e.StepKey, &e.Type, &e.ID, ops.JSON{To: &e.Data}, &created), func() {
		found = true
		if e.Seq > 0 {
			e.Time = time.UnixMicro(created)
			events = append(events, e)
		}
	}, query, args...)
	if err != nil {
		return nil, false, dbErr(ctx, err)
	}
	return events, found, nil
}

// Locate implements store.Store.
func (s *Store) Locate(ctx context.Context, thread, turn string) (store.Place, error) {
	p, err := ops.Locate(ctx, s.reader(), thread, turn)
	return p, dbErr(ctx, err)
}

// Peek implements store.Store.
func (s *Store) Peek(ctx context.Context, thread string) (store.Peeked, error) {
	var p store.Peeked
	var expired int64 // microseconds
	err := s.reader().Get(ctx, []any{&p.Tenant, &p.Runtime, &p.Epoch, &p.Settle, &p.Owned, &p.Owner, &p.LeaseExpired, &expired, &p.Idle, &p.Ready,
		&p.Head, &p.RuntimeVersion, &p.Accepted, &p.Attempts, &p.Cancelled},
		`SELECT t.tenant, t.runtime, t.epoch, t.settle, t.owner IS NOT NULL, coalesce(t.owner, ''),
			t.owner IS NOT NULL AND coalesce(t.lease_until < :lease, 0),
			max(coalesce(:lease - t.lease_until, 0), 0), t.idle, coalesce(t.ready_at <= :now, 0),
			coalesce(h.id, ''), coalesce(h.runtime_version, ''), coalesce(h.epoch = t.epoch AND h.epoch > 0, 0),
			coalesce(h.attempts, 0), coalesce(h.cancel_requested, 0)
		FROM threads t LEFT JOIN turns h ON h.id = (
			SELECT id FROM turns WHERE thread_id = t.id AND `+openTurn+` `+headOrder+`)
		WHERE t.id = $1`, ops.Ident(thread))
	p.ExpiredFor = time.Duration(expired) * time.Microsecond
	if errors.Is(err, ops.ErrNoRow) {
		return p, ops.NotFound("thread", thread)
	}
	return p, dbErr(ctx, err)
}
