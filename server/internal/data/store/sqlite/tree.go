package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/tree"
)

// TreeSize implements store.Fenced. Its index has only what is unfinished, so
// what a tree has done before costs nothing.
func (f *fenced) TreeSize(ctx context.Context) (liveChildren, liveThreads int, err error) {
	err = f.get(ctx, []any{&liveChildren, &liveThreads}, `SELECT count(DISTINCT thread_id) FILTER (WHERE parent_id = $1), 1 + count(DISTINCT thread_id)
		FROM turns WHERE root_id = $2 AND parent_id IS NOT NULL AND `+openTurn, f.thread.ID, f.thread.RootID)
	return liveChildren, liveThreads, err
}

// Spawn implements store.Fenced.
func (f *fenced) Spawn(ctx context.Context, c store.NewChild) (model.Thread, error) {
	if c.Key == "" {
		return model.Thread{}, fmt.Errorf("%w: a child needs a key", model.ErrInvalid)
	}
	if err := model.CheckAgent(c.Runtime, c.Bot); err != nil {
		return model.Thread{}, err
	}
	if err := f.check(ctx, c.Turn); err != nil {
		return model.Thread{}, err
	}
	var version any
	if c.Bot != "" {
		bot, err := f.readBot(ctx, c.Bot, 0)
		if err != nil {
			return model.Thread{}, err
		}
		c.Runtime, version = bot.Runtime, bot.Version
	}
	var used bool
	if err := f.get(ctx, []any{&used}, `SELECT EXISTS (SELECT 1 FROM threads
		WHERE parent_turn_id = $1 AND spawn_key = $2)`, c.Turn, c.Key); err != nil {
		return model.Thread{}, err
	}
	if used {
		return model.Thread{}, fmt.Errorf("%w: turn %s already spawned a child with key %q", model.ErrInvalid, c.Turn, c.Key)
	}
	// The child gets its first turn below, so its next one is number 2.
	child, err := f.getThread(ctx, `
		INSERT INTO threads (id, parent_id, root_id, depth, tenant, scope, labels, runtime, bot_name, bot_version,
			parent_turn_id, spawn_key, next_turn, ready_at, created_at)
		SELECT $7, id, root_id, depth + 1, tenant, scope, labels, $2, $5, $6, $3, $4, 2, :now, :now
		FROM threads WHERE id = $1
		RETURNING `+threadCols, f.thread.ID, key(c.Runtime), c.Turn, key(c.Key), optional{key(c.Bot)}, version, newID())
	if err != nil {
		return model.Thread{}, err
	}
	if _, err := f.insertTurn(ctx, home{child.ID, child.Scope.Tenant(), child.RootID, child.ParentID}, "", 1, c.Input, ""); err != nil {
		return model.Thread{}, err
	}
	if err := f.saveRefs(ctx, child.ID, c.Refs); err != nil {
		return model.Thread{}, err
	}
	f.did.Wake(child.ID, child.Scope.Tenant())
	return child, nil
}

// Children implements store.Fenced. The results are in the order of ids.
func (f *fenced) Children(ctx context.Context, ids []string) ([]model.ChildResult, error) {
	out := make([]model.ChildResult, len(ids))
	for i, id := range ids {
		r := model.ChildResult{ThreadID: id}
		err := f.get(ctx, []any{&r.Status, fromJSON{&r.Result}, &r.Error}, `SELECT t.status, t.result, t.error
			FROM threads c JOIN turns t ON t.thread_id = c.id
			WHERE c.id = $1 AND c.parent_id = $2 ORDER BY t.n LIMIT 1`, ident(id), f.thread.ID)
		if errors.Is(err, sql.ErrNoRows) {
			// It may be gone, and then the journal has it as the outcome of
			// a spawn by this thread.
			var deleted bool
			if err = f.get(ctx, []any{&deleted}, `SELECT
				EXISTS (SELECT 1 FROM steps s JOIN turns t ON t.id = s.turn_id
					WHERE t.thread_id = $1 AND s.kind = $3 AND s.value ->> 'thread_id' = $2)
				AND NOT EXISTS (SELECT 1 FROM threads WHERE id = $2)`,
				f.thread.ID, ident(id), string(model.KindSpawn)); err == nil && !deleted {
				return nil, fmt.Errorf("%w: %q is not a child of thread %s", model.ErrInvalid, id, f.thread.ID)
			}
			r = tree.DeletedResult(id)
		}
		if err != nil {
			return nil, err
		}
		out[i] = r
	}
	return out, nil
}

// CancelChildren implements store.Fenced. A child without an unfinished turn needs
// nothing: its first turn, which reports to the parent, has ended.
func (f *fenced) CancelChildren(ctx context.Context, turn string) error {
	if !f.tree {
		return errors.New("CancelChildren needs FencedTree, which locks the children")
	}
	if err := f.check(ctx, turn); err != nil {
		return err
	}
	children, err := f.texts(ctx, `SELECT id FROM threads WHERE parent_turn_id = $1
		AND EXISTS (SELECT 1 FROM turns WHERE thread_id = threads.id AND `+openTurn+`)`, turn)
	if err != nil {
		return err
	}
	running, err := f.markCancelled(ctx, children, "")
	if err != nil {
		return err
	}
	f.cancelled = f.cancelled || len(running) > 0
	return f.orphan(ctx, children)
}

// CancelledRunning implements store.Fenced.
func (f *fenced) CancelledRunning() bool { return f.cancelled }

// parentOf reads a child's parent.
func (t *txn) parentOf(ctx context.Context, child string) (tree.Parent, error) {
	var p tree.Parent
	err := t.get(ctx, []any{&p.Thread, &p.CanPark, &p.Orphaned, &p.Parked}, `SELECT coalesce(c.parent_id, ''), coalesce(s.can_park, 1), c.orphaned,
			EXISTS (SELECT 1 FROM turns WHERE thread_id = c.parent_id AND status = 'parked')
		FROM threads c LEFT JOIN turns s ON s.id = c.parent_turn_id
		WHERE c.id = $1`, child)
	return p, err
}

// tell gives a parent the news of its child. turn is the child's turn that has
// ended, if there is one.
func (t *txn) tell(ctx context.Context, parent, child, turn string, n tree.News) error {
	if n.Resume {
		if err := t.resume(ctx, parent); err != nil {
			return err
		}
	}
	if n.Signal {
		if _, err := t.exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload, created_at)
			SELECT parent_id, parent_turn_id, 'child_done', spawn_key, json_object('thread_id', id, 'turn_id', $2), :now
			FROM threads WHERE id = $1`, child, turn); err != nil {
			return err
		}
	}
	if n.Report == nil {
		return nil
	}
	// A key that was used must not stop the child from ending.
	if _, seen, err := t.submitted(ctx, parent, n.Report.Key); err != nil || seen {
		return err
	}
	_, err := t.queueTurn(ctx, parent, "", n.Report.Input, n.Report.Key)
	return err
}

// NotifyParent implements store.Fenced.
func (f *fenced) NotifyParent(ctx context.Context, turn string) error {
	if !f.tree {
		return errors.New("NotifyParent needs FencedTree, which locks the parent")
	}
	ended, err := f.Turn(ctx, turn)
	if err != nil || f.thread.ParentID == "" {
		return err
	}
	p, err := f.parentOf(ctx, f.thread.ID)
	if err != nil {
		return err
	}
	news, err := tree.Ended(p, ended.N, model.ChildResult{
		ThreadID: f.thread.ID, Status: ended.Status, Result: ended.Result, Error: ended.Error})
	if err != nil {
		return err
	}
	return f.tell(ctx, p.Thread, f.thread.ID, turn, news)
}
