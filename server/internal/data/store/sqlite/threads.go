package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// CreateThread implements store.Store.
func (s *Store) CreateThread(ctx context.Context, n store.NewThread) (model.Thread, error) {
	var out model.Thread
	if n.Scope.Tenant() == "" {
		return out, fmt.Errorf("%w: a thread needs a scope", model.ErrInvalid)
	}
	if n.Runtime == "" && n.Bot == "" {
		return out, fmt.Errorf("%w: a thread needs a runtime or a bot", model.ErrInvalid)
	}
	if n.Labels == nil {
		n.Labels = map[string]string{}
	}
	err := s.inTx(ctx, func(t *txn) error {
		var version any
		if n.Bot != "" {
			bot, err := t.readBot(ctx, n.Bot, 0)
			if err != nil {
				return err
			}
			version = bot.Version
			if n.Runtime == "" {
				n.Runtime = bot.Runtime
			}
		}
		var err error
		out, err = t.getThread(ctx, `INSERT INTO threads
				(id, root_id, tenant, scope, labels, runtime, bot_name, bot_version, created_at)
			VALUES ($1, $1, $2, $3, $4, $5, $6, $7, :now)
			RETURNING `+threadCols,
			newID(), key(n.Scope.Tenant()), key(n.Scope.Path()), n.Labels, key(n.Runtime), optional{key(n.Bot)}, version)
		return err
	})
	if err != nil {
		return model.Thread{}, err
	}
	return out, nil
}

// checkThread refuses a thread that isn't there.
func (t *txn) checkThread(ctx context.Context, id string) error {
	var one int
	err := t.get(ctx, []any{&one}, `SELECT 1 FROM threads WHERE id = $1`, ident(id))
	if errors.Is(err, sql.ErrNoRows) {
		return notFound("thread", id)
	}
	return err
}

// Answer implements store.Store.
func (s *Store) Answer(ctx context.Context, thread, turn, question string, answer json.RawMessage) (refused model.AnswerRefusal, err error) {
	if len(answer) == 0 {
		return "", fmt.Errorf("%w: the answer is empty, and it must be JSON", model.ErrInvalid)
	}
	err = s.inTx(ctx, func(t *txn) error {
		if err := t.checkThread(ctx, thread); err != nil {
			return err
		}
		var status model.TurnStatus
		var state model.StepState
		var answered bool
		err := t.get(ctx, []any{&status, &state, &answered}, `SELECT t.status, s.state, EXISTS (SELECT 1 FROM signals a WHERE a.turn_id = s.turn_id AND a.kind = 'answer' AND a.key = s.key)
			FROM steps s JOIN turns t ON t.id = s.turn_id
			WHERE s.turn_id = $1 AND s.key = $2 AND s.kind = $3 AND t.thread_id = $4`,
			ident(turn), question, string(model.KindAsk), thread)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: turn %s of thread %s has not asked a question %q", model.ErrNotFound, turn, thread, question)
		}
		if err != nil {
			return err
		}
		if refused = store.RefusedAnswer(state, answered, status); refused != "" {
			return nil
		}
		if _, err := t.exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload, created_at)
			VALUES ($1, $2, 'answer', $3, $4, :now)`, thread, turn, key(question), answer); err != nil {
			return err
		}
		return t.resume(ctx, thread)
	})
	return refused, err
}

// Cancel implements store.Store.
func (s *Store) Cancel(ctx context.Context, target store.CancelTarget) ([]store.RunningTurn, error) {
	set := 0
	for _, id := range []string{target.Turn, target.Thread, target.Tree} {
		if id != "" {
			set++
		}
	}
	if set != 1 {
		return nil, fmt.Errorf("%w: a cancel names one turn, one thread or one tree, not %d of them", model.ErrInvalid, set)
	}
	var running []store.RunningTurn
	err := s.inTx(ctx, func(t *txn) (err error) {
		switch {
		case target.Tree != "":
			ids, err := t.subtree(ctx, target.Tree)
			if err != nil {
				return err
			}
			if running, err = t.cancelThreads(ctx, ids); err != nil {
				return err
			}
			return t.orphan(ctx, slices.DeleteFunc(ids, func(id string) bool { return id == target.Tree }))
		case target.Thread != "":
			if err := t.checkThread(ctx, target.Thread); err != nil {
				return err
			}
			running, err = t.cancelThreads(ctx, []string{target.Thread})
			return err
		}
		thread, err := t.texts(ctx, `SELECT id FROM threads WHERE id = `+threadOfTurn, ident(target.Turn))
		if err != nil {
			return err
		}
		if len(thread) == 0 {
			return notFound("turn", target.Turn)
		}
		running, err = t.cancelInput(ctx, thread[0], target.Turn)
		return err
	})
	if err != nil {
		return nil, err
	}
	return running, nil
}

// cancelThreads asks for the cancel of all that the threads have to do. What still
// waits in the inbox is marked, and cancelled when it is decided, however much that
// is.
func (t *txn) cancelThreads(ctx context.Context, ids []string) ([]store.RunningTurn, error) {
	running, err := t.markCancelled(ctx, ids, "")
	if err != nil {
		return nil, err
	}
	_, err = t.exec(ctx, `UPDATE inbox SET cancel_requested = 1 WHERE thread_id IN (SELECT value FROM json_each($1)) AND `+waits, list(ids))
	return running, err
}

// cancelInput asks for the cancel of the input that was submitted with the id,
// wherever it is: in the inbox, with a turn that takes steer, or in a turn.
func (t *txn) cancelInput(ctx context.Context, thread, id string) ([]store.RunningTurn, error) {
	if steer, err := t.cancelSteer(ctx, id); err != nil || steer {
		return nil, err
	}
	if n, err := t.exec(ctx, `UPDATE inbox SET cancel_requested = 1 WHERE id = $1 AND `+waits, id); err != nil || n > 0 {
		return nil, err
	}
	// The turn that has the input: itself, or if it was a repeat, that one.
	var turn string
	if err := t.get(ctx, []any{&turn}, `SELECT coalesce((SELECT id FROM turns WHERE id = $1),
		(SELECT turn_id FROM inbox WHERE id = $1), $1)`, id); err != nil {
		return nil, err
	}
	return t.markCancelled(ctx, []string{thread}, turn)
}

// threadOfTurn is the thread of the turn $1. The turn can be one that is still
// in the inbox, or one whose input went to another turn.
const threadOfTurn = `coalesce((SELECT thread_id FROM turns WHERE id = $1),
	(SELECT thread_id FROM signals WHERE submit_id = $1), (SELECT thread_id FROM inbox WHERE id = $1))`

// cancelSteer cancels the input of the turn, if that went to a running turn as
// steer. It is false if it did not, or has its own turn since.
func (t *txn) cancelSteer(ctx context.Context, turn string) (bool, error) {
	var signal int64
	var to string
	var taken bool
	err := t.get(ctx, []any{&signal, &to, &taken}, `SELECT s.id, s.turn_id, s.used_at IS NOT NULL FROM signals s
		WHERE s.id = (`+store.SteerSignal+`) AND NOT EXISTS (SELECT 1 FROM turns WHERE id = $1)`, ident(turn))
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err == nil && taken {
		err = store.SteerTaken(turn, to)
	}
	if err != nil {
		return false, err
	}
	_, err = t.exec(ctx, `UPDATE signals SET cancelled = 1 WHERE id = $1`, signal)
	return true, err
}

// markCancelled asks for the cancel of every open turn of the threads, or
// of just the one turn if it is set. A turn that was marked before gets no
// second signal, but its thread is made ready again and a live runner is
// reported again. Without a turn, steer signals that nobody took are
// cancelled too.
func (t *txn) markCancelled(ctx context.Context, threads []string, turn string) ([]store.RunningTurn, error) {
	const marked = ` FROM turns WHERE thread_id IN (SELECT value FROM json_each($1)) AND ` + openTurn + `
		AND ($2 IS NULL OR id = $2)`
	args := []any{list(threads), optional{key(turn)}}
	if _, err := t.exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, created_at)
		SELECT thread_id, id, 'cancel', :now`+marked+`
		AND NOT EXISTS (SELECT 1 FROM signals s WHERE s.turn_id = turns.id AND s.kind = 'cancel')`, args...); err != nil {
		return nil, err
	}
	if _, err := t.exec(ctx, `UPDATE turns SET cancel_requested = 1 WHERE id IN (SELECT id`+marked+`)`, args...); err != nil {
		return nil, err
	}
	if turn == "" {
		if _, err := t.exec(ctx, `UPDATE signals SET cancelled = 1
			WHERE thread_id IN (SELECT value FROM json_each($1)) AND kind = 'steer' AND used_at IS NULL`, args[0]); err != nil {
			return nil, err
		}
	}
	if _, err := t.exec(ctx, `UPDATE threads SET settle = 1, `+makeReady+`
		WHERE id IN (SELECT thread_id`+marked+`)`, args...); err != nil {
		return nil, err
	}
	var running []store.RunningTurn
	var r store.RunningTurn
	var tenant string
	var live bool
	err := t.each(ctx, []any{&r.Thread, &tenant, &r.Owner, &r.Turn, &live}, func() {
		t.did.Wake(r.Thread, tenant)
		if live {
			running = append(running, r)
			t.did.Cancelled(r)
		}
	}, `SELECT w.id, w.tenant, coalesce(w.owner, ''), m.id, coalesce(w.lease_until > :lease, 0) AND m.status = 'running'
		FROM (SELECT id, thread_id, n, status`+marked+`) m JOIN threads w ON w.id = m.thread_id
		ORDER BY w.id, m.n`, args...)
	return running, err
}

// orphan marks children that were cancelled along with their parent's turn
// or tree.
func (t *txn) orphan(ctx context.Context, children []string) error {
	_, err := t.exec(ctx, `UPDATE threads SET orphaned = 1 WHERE id IN (SELECT value FROM json_each($1))`, list(children))
	return err
}

// Delete implements store.Store.
func (s *Store) Delete(ctx context.Context, thread string, tree bool) error {
	return s.inTx(ctx, func(t *txn) error {
		ids, err := t.subtree(ctx, thread)
		if err != nil {
			return err
		}
		if !tree && len(ids) > 1 {
			children, err := t.texts(ctx, `SELECT id FROM threads WHERE parent_id = $1`, thread)
			if err != nil {
				return err
			}
			return fmt.Errorf("%w: thread %s has %d; delete the whole tree or delete them first", model.ErrHasChildren, thread, len(children))
		}
		if _, err := t.exec(ctx, `UPDATE feed SET deletes = deletes + 1`); err != nil {
			return err
		}
		return t.remove(ctx, thread, ids)
	})
}

// remove deletes the threads, which are top and all below it, leaves a
// deletion for each, and tells top's parent. A runner with a live lease
// hears of the delete with its next heartbeat and may use what the refs name
// until then, so the deletion waits for the lease's end.
func (t *txn) remove(ctx context.Context, top string, ids []string) error {
	parent, err := t.parentOf(ctx, top)
	if err != nil {
		return err
	}
	var unfinished bool
	if err := t.get(ctx, []any{&unfinished}, `SELECT EXISTS (SELECT 1 FROM turns WHERE thread_id = $1 AND n = 1 AND `+openTurn+`)`,
		top); err != nil {
		return err
	}
	for _, id := range ids {
		refs, err := t.refs(ctx, id)
		if err != nil {
			return err
		}
		if _, err := t.exec(ctx, `INSERT INTO deletions (thread_id, runtime, tenant, scope, refs, created_at, sent_until)
			SELECT id, runtime, tenant, scope, $2, :now, lease_until FROM threads WHERE id = $1`, id, refs); err != nil {
			return err
		}
	}
	if _, err := t.exec(ctx, `DELETE FROM inbox WHERE thread_id IN (SELECT value FROM json_each($1)) AND decided_at IS NOT NULL`, ids); err != nil {
		return err
	}
	t.did.Deleted = true
	// One statement, so parents and children go together.
	if _, err := t.exec(ctx, `DELETE FROM threads WHERE id IN (SELECT value FROM json_each($1))`, ids); err != nil {
		return err
	}
	if parent.thread == "" {
		return nil
	}
	if err := t.resumeParent(ctx, parent); err != nil {
		return err
	}
	if parent.canPark || !unfinished || parent.orphaned {
		return nil
	}
	return t.reportChild(ctx, parent.thread, deletedChild(top))
}

// subtree lists a thread and every thread below it, deepest first. An
// unknown thread is model.ErrNotFound.
func (t *txn) subtree(ctx context.Context, thread string) ([]string, error) {
	ids, err := t.texts(ctx, `
		WITH RECURSIVE tree AS (
			SELECT id, depth FROM threads WHERE id = $1
			UNION ALL
			SELECT c.id, c.depth FROM threads c JOIN tree p ON c.parent_id = p.id
		) SELECT id FROM tree ORDER BY depth DESC, id`, ident(thread))
	if err == nil && len(ids) == 0 {
		return nil, notFound("thread", thread)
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
		WHERE t.id = $1 ORDER BY e.seq LIMIT max($3, 1)`, ident(thread), after, limit)
	if err == nil && !found {
		err = notFound("thread", thread)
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
		ORDER BY e.seq LIMIT max($6, 1)`, ident(l.Thread), l.Epoch, l.Owner, ident(thread), after, limit)
	switch {
	case err != nil:
		return nil, 0, err
	case !held:
		return nil, 0, fmt.Errorf("%w: %q no longer holds thread %q at epoch %d", model.ErrLeaseLost, l.Owner, l.Thread, l.Epoch)
	case !there:
		return nil, 0, notFound("thread", thread)
	}
	return events, last, nil
}

// events reads a page of a thread's log from a query for logCols, with other
// columns before them. A page without events is a row with the number 0. It
// reports whether there was a row.
func (s *Store) events(ctx context.Context, thread string, before []any, query string, args ...any) (events []model.Event, found bool, _ error) {
	var created int64
	e := model.Event{ThreadID: thread}
	err := s.reader().each(ctx, append(before, &e.Seq, &e.TurnID, &e.StepKey, &e.Type, &e.ID, fromJSON{&e.Data}, &created), func() {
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
	p, err := s.reader().locate(ctx, thread, turn)
	return p, dbErr(ctx, err)
}

func (c *conn) locate(ctx context.Context, thread, turn string) (store.Place, error) {
	what, id, query := "thread", thread, `SELECT scope, runtime FROM threads WHERE id = $1`
	if thread == "" && turn != "" {
		what, id, query = "turn", turn, `SELECT scope, runtime FROM threads
			WHERE id = `+threadOfTurn
	}
	var scope string
	var p store.Place
	err := c.get(ctx, []any{&scope, &p.Runtime}, query, ident(id))
	if errors.Is(err, sql.ErrNoRows) {
		return store.Place{}, notFound(what, id)
	}
	p.Scope = model.ParseScope(scope)
	return p, err
}

// Peek implements store.Store.
func (s *Store) Peek(ctx context.Context, thread string) (store.Peeked, error) {
	var p store.Peeked
	var expired int64 // microseconds
	err := s.reader().get(ctx, []any{&p.Tenant, &p.Runtime, &p.Epoch, &p.Settle, &p.Owned, &p.Owner, &p.LeaseExpired, &expired, &p.Idle, &p.Ready,
		&p.Head, &p.RuntimeVersion, &p.Accepted, &p.Attempts, &p.Cancelled},
		`SELECT t.tenant, t.runtime, t.epoch, t.settle, t.owner IS NOT NULL, coalesce(t.owner, ''),
			t.owner IS NOT NULL AND coalesce(t.lease_until < :lease, 0),
			max(coalesce(:lease - t.lease_until, 0), 0), t.idle, coalesce(t.ready_at <= :now, 0),
			coalesce(h.id, ''), coalesce(h.runtime_version, ''), coalesce(h.epoch = t.epoch AND h.epoch > 0, 0),
			coalesce(h.attempts, 0), coalesce(h.cancel_requested, 0)
		FROM threads t LEFT JOIN turns h ON h.id = (
			SELECT id FROM turns WHERE thread_id = t.id AND `+openTurn+` `+headOrder+`)
		WHERE t.id = $1`, ident(thread))
	p.ExpiredFor = time.Duration(expired) * time.Microsecond
	if errors.Is(err, sql.ErrNoRows) {
		return p, notFound("thread", thread)
	}
	return p, dbErr(ctx, err)
}
