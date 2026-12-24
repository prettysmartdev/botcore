package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// TreeSize implements store.Fenced. It locks the root, so both counts stay
// true until the transaction ends and a limit on them is exact: whoever
// else wants to spawn in the tree waits, and then counts our children too.
// The root comes last in the common lock order, so after TreeSize the
// transaction must not lock a thread it does not hold, as NotifyParent does.
func (f *fenced) TreeSize(ctx context.Context) (children, threads int, err error) {
	if f.thread.RootID != f.thread.ID {
		if _, err := f.Exec(ctx, `SELECT FROM threads WHERE id = $1 FOR UPDATE`, f.thread.RootID); err != nil {
			return 0, 0, err
		}
	}
	// A new statement, so it sees what the lock's last holder committed.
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
		found[id] = model.ChildResult{ThreadID: id, Status: model.TurnCancelled, Error: "the thread was deleted"}
	}
	return err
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
	if err := f.makeThreadReady(ctx, f.thread.ParentID); err != nil {
		return err
	}
	_, err := f.Exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload)
		SELECT parent_id, parent_turn_id, 'child_done', spawn_key,
		       jsonb_build_object('thread_id', id, 'turn_id', $2::text)
		FROM threads WHERE id = $1`, f.thread.ID, turn)
	return err
}
