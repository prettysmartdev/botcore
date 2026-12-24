package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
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

// Submit implements store.Store.
func (s *Store) Submit(ctx context.Context, thread string, in store.Submission) (store.Submitted, error) {
	var out store.Submitted
	err := s.inTx(ctx, func(t *txn) (err error) {
		out, err = t.submit(ctx, thread, in)
		return err
	})
	if err != nil {
		return store.Submitted{}, err
	}
	return out, nil
}

// SubmitIn implements store.Store.
func (s *Store) SubmitIn(ctx context.Context, tx driver.Tx, thread string, in store.Submission) (store.Submitted, error) {
	outer, ok := tx.Driver().(*sql.Tx)
	if !ok {
		return store.Submitted{}, fmt.Errorf("%w: the transaction is a %T, and on SQLite it must be a *sql.Tx", model.ErrInvalid, tx.Driver())
	}
	var out store.Submitted
	err := s.savepoint(ctx, outer, func(t *txn) (err error) {
		// The caller's transaction may not have the write lock yet. This takes
		// it, before a read could fix what the transaction sees.
		if _, err := t.exec(ctx, `UPDATE threads SET id = id WHERE id = $1`, ident(thread)); err != nil {
			return err
		}
		out, err = t.submit(ctx, thread, in)
		return err
	})
	if err != nil {
		return store.Submitted{}, dbErr(ctx, err)
	}
	return out, nil
}

func (t *txn) submit(ctx context.Context, thread string, in store.Submission) (out store.Submitted, err error) {
	place, err := t.locate(ctx, thread, "")
	if err != nil {
		return out, err
	}
	if in.Within != nil && !in.Within.Contains(place.Scope) {
		return out, notFound("thread", thread)
	}
	if in.Key != "" {
		first, seen, err := t.submitted(ctx, thread, in.Key)
		if err != nil || seen {
			return first, err
		}
	}
	if in.MaxQueued > 0 {
		var open int
		if err := t.get(ctx, []any{&open}, `SELECT
			(SELECT count(*) FROM turns WHERE thread_id = $1 AND `+openTurn+`) +
			(SELECT count(*) FROM signals WHERE thread_id = $1 AND kind = 'steer' AND used_at IS NULL)`,
			thread); err != nil {
			return out, err
		}
		if open >= in.MaxQueued {
			return out, fmt.Errorf("%w: thread %s already has %d turns that have not ended, and the most is %d",
				model.ErrBusy, thread, open, in.MaxQueued)
		}
	}
	if in.Steer {
		out.Turn, err = t.getTurn(ctx, `SELECT `+turnCols+` FROM turns
			WHERE thread_id = $1 AND status = 'running' AND can_steer`, thread)
		if err == nil {
			out.Created, out.Steered = true, true
			_, err = t.exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload, created_at)
				VALUES ($1, $2, 'steer', $3, $4, :now)`, thread, out.Turn.ID, key(in.Key), list(in.Input))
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
			return out, err
		}
		if full {
			return out, fmt.Errorf("%w: the tenant already has as many turns that have not ended as it may, which is %d",
				model.ErrBusy, in.MaxTenant)
		}
	}
	out.Turn, err = t.queueTurn(ctx, thread, in.Input, in.Key)
	out.Created = true
	return out, err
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

// Answer implements store.Store.
func (s *Store) Answer(ctx context.Context, thread, turn, question string, answer json.RawMessage) (bool, error) {
	if len(answer) == 0 {
		return false, fmt.Errorf("%w: the answer is empty, and it must be JSON", model.ErrInvalid)
	}
	var first bool
	err := s.inTx(ctx, func(t *txn) error {
		if err := t.checkThread(ctx, thread); err != nil {
			return err
		}
		var status model.TurnStatus
		var asked bool
		err := t.get(ctx, []any{&status, &asked}, `SELECT t.status, s.state = $5 FROM steps s JOIN turns t ON t.id = s.turn_id
			WHERE s.turn_id = $1 AND s.key = $2 AND s.kind = $3 AND t.thread_id = $4`,
			ident(turn), question, string(model.KindAsk), thread, string(model.StepBegun))
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: turn %s of thread %s has not asked a question %q", model.ErrNotFound, turn, thread, question)
		}
		if err != nil || status.Ended() || !asked { // nobody would read the answer
			return err
		}
		stored, err := t.exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload, created_at)
			VALUES ($1, $2, 'answer', $3, $4, :now)
			ON CONFLICT (turn_id, key) WHERE kind = 'answer' DO NOTHING`,
			thread, turn, key(question), answer)
		if err != nil || stored == 0 {
			return err
		}
		first = true
		return t.makeThreadReady(ctx, thread)
	})
	return first && err == nil, err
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
	err := s.inTx(ctx, func(t *txn) error {
		var threads []string
		var err error
		switch {
		case target.Tree != "":
			threads, err = t.subtree(ctx, target.Tree)
		case target.Thread != "":
			threads, err = []string{target.Thread}, t.checkThread(ctx, target.Thread)
		default:
			threads, err = t.texts(ctx, `SELECT thread_id FROM turns WHERE id = $1`, ident(target.Turn))
			if err == nil && len(threads) == 0 {
				err = notFound("turn", target.Turn)
			}
		}
		if err != nil {
			return err
		}
		if running, err = t.markCancelled(ctx, threads, target.Turn); err != nil || target.Tree == "" {
			return err
		}
		return t.orphan(ctx, slices.DeleteFunc(threads, func(id string) bool { return id == target.Tree }))
	})
	if err != nil {
		return nil, err
	}
	return running, nil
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
		t.wake(r.Thread, tenant)
		if live {
			running = append(running, r)
		}
	}, `SELECT w.id, w.tenant, coalesce(w.owner, ''), m.id, coalesce(w.lease_until > :now, 0) AND m.status = 'running'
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
	// One statement, so parents and children go together.
	if _, err := t.exec(ctx, `DELETE FROM threads WHERE id IN (SELECT value FROM json_each($1))`, ids); err != nil {
		return err
	}
	if parent.thread == "" {
		return nil
	}
	if parent.canPark {
		return t.makeThreadReady(ctx, parent.thread)
	}
	if !unfinished || parent.orphaned {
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

// Events implements store.Store.
func (s *Store) Events(ctx context.Context, thread string, after int64, limit int) ([]model.Event, int64, error) {
	var events []model.Event
	var last, created int64
	e := model.Event{ThreadID: thread}
	found := false
	// One statement, so the page and the end of the log agree. An empty page
	// is one row without an event.
	err := s.reader().each(ctx, []any{&last, &e.Seq, &e.TurnID, &e.StepKey, &e.Type, &e.ID, fromJSON{&e.Data}, &created}, func() {
		found = true
		if e.Seq > 0 {
			e.Time = time.UnixMicro(created)
			events = append(events, e)
		}
	}, `SELECT t.last_seq, coalesce(e.seq, 0), coalesce(e.turn_id, ''), coalesce(e.step_key, ''),
		       coalesce(e.type, ''), coalesce(e.id, ''), e.data, coalesce(e.created_at, 0)
		FROM threads t LEFT JOIN events e ON e.thread_id = t.id AND e.seq > $2 AND $3 > 0
		WHERE t.id = $1 ORDER BY e.seq LIMIT max($3, 1)`, ident(thread), after, limit)
	if err != nil {
		return nil, 0, dbErr(ctx, err)
	}
	if !found {
		return nil, 0, notFound("thread", thread)
	}
	return events, last, nil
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
			WHERE id = (SELECT thread_id FROM turns WHERE id = $1)`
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
	err := s.reader().get(ctx, []any{&p.Tenant, &p.Runtime, &p.Settle, &p.Owned, &p.Owner, &p.LeaseExpired, &p.Idle, &p.Ready, &p.RuntimeVersion},
		`SELECT tenant, runtime, settle, owner IS NOT NULL, coalesce(owner, ''),
			owner IS NOT NULL AND coalesce(lease_until < :now, 0), idle, coalesce(ready_at <= :now, 0), `+headVersion+`
		FROM threads WHERE id = $1`, ident(thread))
	if errors.Is(err, sql.ErrNoRows) {
		return p, notFound("thread", thread)
	}
	return p, dbErr(ctx, err)
}
