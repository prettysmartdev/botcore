package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/tree"
)

// TreeSize implements store.Fenced. The first count stays true until the
// transaction ends, because only the lease holder spawns children. The second
// doesn't: another thread of the tree may be spawning one now. Its index has only
// what is unfinished, so what a tree has done before costs nothing.
func (f *fenced) TreeSize(ctx context.Context) (liveChildren, liveThreads int, err error) {
	err = f.QueryRow(ctx, `SELECT count(DISTINCT thread_id) FILTER (WHERE parent_id = $1), 1 + count(DISTINCT thread_id)
		FROM turns WHERE root_id = $2 AND parent_id IS NOT NULL AND `+openTurn,
		f.thread.ID, f.thread.RootID).Scan(&liveChildren, &liveThreads)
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
	var version *int
	if c.Bot != "" {
		bot, err := readBot(ctx, f.txn, c.Bot, 0)
		if err != nil {
			return model.Thread{}, err
		}
		c.Runtime, version = bot.Runtime, &bot.Version
	}
	// The child gets its first turn below, so its next one is number 2.
	child, err := scanThread(f.QueryRow(ctx, `
		INSERT INTO threads (parent_id, root_id, depth, tenant, scope, labels, runtime, bot_name, bot_version,
			parent_turn_id, spawn_key, next_turn, ready_at)
		SELECT id, root_id, depth + 1, tenant, scope, labels, $2, $5, $6, $3, $4, 2, clock_timestamp()
		FROM threads WHERE id = $1
		RETURNING `+threadCols, f.thread.ID, c.Runtime, c.Turn, c.Key, nullable(c.Bot), version))
	if isUnique(err, "threads_spawn_key") {
		return model.Thread{}, fmt.Errorf("%w: turn %s already spawned a child with key %q", model.ErrInvalid, c.Turn, c.Key)
	}
	if err != nil {
		return model.Thread{}, err
	}
	if _, err := insertTurn(ctx, f.txn, home{child.ID, child.Scope.Tenant(), child.RootID, child.ParentID}, "", 1, c.Input, ""); err != nil {
		return model.Thread{}, err
	}
	if err := saveRefs(ctx, f.txn, child.ID, c.Refs); err != nil {
		return model.Thread{}, err
	}
	f.did.Wake(child.ID, child.Scope.Tenant())
	return child, nil
}

// Children implements store.Fenced. The results are in the order of ids.
func (f *fenced) Children(ctx context.Context, ids []string) ([]model.ChildResult, error) {
	for _, id := range ids {
		if !isID(id) {
			return nil, f.notChild(id)
		}
	}
	rows, err := f.Query(ctx, `
		SELECT DISTINCT ON (c.id) c.id::text, t.status, t.result, t.error
		FROM threads c JOIN turns t ON t.thread_id = c.id
		WHERE c.id = ANY ($1::text[]::uuid[]) AND c.parent_id = $2
		ORDER BY c.id, t.n`, ids, f.thread.ID)
	if err != nil {
		return nil, err
	}
	results, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.ChildResult, error) {
		var r model.ChildResult
		err := row.Scan(&r.ThreadID, &r.Status, (*[]byte)(&r.Result), &r.Error)
		return r, err
	})
	if err != nil {
		return nil, err
	}
	found := map[string]model.ChildResult{}
	for _, r := range results {
		found[r.ThreadID] = r
	}
	if err := f.addDeleted(ctx, ids, found); err != nil {
		return nil, err
	}
	out := make([]model.ChildResult, len(ids))
	for i, id := range ids {
		r, ok := found[id]
		if !ok {
			return nil, f.notChild(id)
		}
		out[i] = r
	}
	return out, nil
}

// addDeleted adds a result for each id that is not found yet, has no thread,
// and is in the journal as the outcome of a spawn by this thread.
func (f *fenced) addDeleted(ctx context.Context, ids []string, found map[string]model.ChildResult) error {
	var missing []string
	for _, id := range ids {
		if _, ok := found[id]; !ok {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	rows, err := f.Query(ctx, `
		SELECT m.id FROM unnest($2::text[]) AS m (id)
		WHERE EXISTS (SELECT FROM steps s JOIN turns t ON t.id = s.turn_id
				WHERE t.thread_id = $1 AND s.kind = $3 AND s.value ->> 'thread_id' = m.id)
		  AND NOT EXISTS (SELECT FROM threads WHERE id = m.id::uuid)`,
		f.thread.ID, missing, string(model.KindSpawn))
	if err != nil {
		return err
	}
	deleted, err := pgx.CollectRows(rows, pgx.RowTo[string])
	for _, id := range deleted {
		found[id] = tree.DeletedResult(id)
	}
	return err
}

func (f *fenced) notChild(id string) error {
	return fmt.Errorf("%w: %q is not a child of thread %s", model.ErrInvalid, id, f.thread.ID)
}

// CancelChildren implements store.Fenced. A child without an unfinished turn isn't
// locked and needs nothing: its first turn, which reports to the parent, has ended.
func (f *fenced) CancelChildren(ctx context.Context, turn string) error {
	if !f.tree {
		return errors.New("CancelChildren needs FencedTree, which locks the children")
	}
	if err := f.check(ctx, turn); err != nil {
		return err
	}
	children, err := f.ids(ctx, `SELECT id::text FROM threads WHERE parent_turn_id = $1 AND id = ANY ($2::text[]::uuid[])`, turn, f.held)
	if err != nil {
		return err
	}
	running, err := markCancelled(ctx, f.txn, children, "")
	if err != nil {
		return err
	}
	f.cancelled = f.cancelled || len(running) > 0
	return orphan(ctx, f.txn, children)
}

// CancelledRunning implements store.Fenced.
func (f *fenced) CancelledRunning() bool { return f.cancelled }

// parentOf reads a child's parent. The caller has the child and the parent locked,
// so nobody can delete the parent or park its turn. The turn that spawned the child
// started, so its capabilities don't change.
func parentOf(ctx context.Context, t *txn, child string) (tree.Parent, error) {
	var p tree.Parent
	err := t.QueryRow(ctx, `SELECT coalesce(c.parent_id::text, ''), coalesce(s.can_park, true), c.orphaned,
			EXISTS (SELECT FROM turns WHERE thread_id = c.parent_id AND status = 'parked')
		FROM threads c LEFT JOIN turns s ON s.id = c.parent_turn_id
		WHERE c.id = $1`, child).Scan(&p.Thread, &p.CanPark, &p.Orphaned, &p.Parked)
	return p, err
}

// tell gives a parent, which the caller has locked, the news of its child. turn is
// the child's turn that has ended, if there is one.
func (t *txn) tell(ctx context.Context, parent, child, turn string, n tree.News) error {
	if n.Resume {
		if err := t.resume(ctx, parent); err != nil {
			return err
		}
	}
	if n.Signal {
		if _, err := t.Exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload)
			SELECT parent_id, parent_turn_id, 'child_done', spawn_key,
			       jsonb_build_object('thread_id', id, 'turn_id', $2::text)
			FROM threads WHERE id = $1`, child, turn); err != nil {
			return err
		}
	}
	if n.Report == nil {
		return nil
	}
	// A key that was used must not stop the child from ending.
	if _, seen, err := submitted(ctx, t, parent, n.Report.Key); err != nil || seen {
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
	p, err := parentOf(ctx, f.txn, f.thread.ID)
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
