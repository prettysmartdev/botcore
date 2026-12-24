package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// TreeSize implements store.Fenced.
func (f *fenced) TreeSize(ctx context.Context) (children, threads int, err error) {
	err = f.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM threads WHERE parent_id = $1),
		(SELECT count(*) FROM threads WHERE root_id = $2)`,
		f.thread.ID, f.thread.RootID).Scan(&children, &threads)
	return children, threads, err
}

// Spawn implements store.Fenced.
func (f *fenced) Spawn(ctx context.Context, c store.NewChild) (model.Thread, error) {
	if c.Runtime == "" || c.Key == "" {
		return model.Thread{}, fmt.Errorf("%w: a child needs a runtime and a key", model.ErrInvalid)
	}
	if err := f.check(ctx, c.Turn); err != nil {
		return model.Thread{}, err
	}
	// The child gets its first turn below, so its next one is number 2.
	child, err := scanThread(f.QueryRow(ctx, `
		INSERT INTO threads (parent_id, root_id, depth, tenant, scope, labels, runtime,
			parent_turn_id, spawn_key, next_turn, ready_at)
		SELECT id, root_id, depth + 1, tenant, scope, labels, $2, $3, $4, 2, clock_timestamp()
		FROM threads WHERE id = $1
		RETURNING `+threadCols, f.thread.ID, c.Runtime, c.Turn, c.Key))
	if isUnique(err, "threads_spawn_key") {
		return model.Thread{}, fmt.Errorf("%w: turn %s already spawned a child with key %q", model.ErrInvalid, c.Turn, c.Key)
	}
	if err != nil {
		return model.Thread{}, err
	}
	if _, err := insertTurn(ctx, f.txn, child.ID, 1, c.Input, ""); err != nil {
		return model.Thread{}, err
	}
	if err := saveRefs(ctx, f.txn, child.ID, c.Refs); err != nil {
		return model.Thread{}, err
	}
	f.wake(child.ID, child.Scope.Tenant())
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

func (f *fenced) notChild(id string) error {
	return fmt.Errorf("%w: %q is not a child of thread %s", model.ErrInvalid, id, f.thread.ID)
}

// CancelChildren implements store.Fenced.
func (f *fenced) CancelChildren(ctx context.Context, turn string) error {
	if !f.tree {
		// Locking a child after its parent could deadlock.
		return errors.New("CancelChildren needs FencedTree, which locks the children first")
	}
	if err := f.check(ctx, turn); err != nil {
		return err
	}
	rows, err := f.Query(ctx, `SELECT id::text FROM threads WHERE parent_turn_id = $1`, turn)
	if err != nil {
		return err
	}
	children, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	_, err = markCancelled(ctx, f.txn, children, "")
	return err
}

// NotifyParent implements store.Fenced. It locks the parent after the
// thread, which is the common order: deepest first.
func (f *fenced) NotifyParent(ctx context.Context, turn string) error {
	if err := f.check(ctx, turn); err != nil {
		return err
	}
	if f.thread.ParentID == "" {
		return nil
	}
	if _, err := f.Exec(ctx, `UPDATE threads SET `+makeReady+` WHERE id = $1`, f.thread.ParentID); err != nil {
		return err
	}
	if _, err := f.Exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload)
		SELECT parent_id, parent_turn_id, 'child_done', spawn_key,
		       jsonb_build_object('thread_id', id, 'turn_id', $2::text)
		FROM threads WHERE id = $1`, f.thread.ID, turn); err != nil {
		return err
	}
	// A child has its parent's scope, so the tenant is the same.
	f.wake(f.thread.ParentID, f.thread.Scope.Tenant())
	return nil
}
