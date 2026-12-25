package postgres

import (
	"context"
	"encoding/json"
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
	if (c.Runtime == "") == (c.Bot == "") || c.Key == "" {
		return model.Thread{}, fmt.Errorf("%w: a child needs a key and either a runtime or a bot", model.ErrInvalid)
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
		found[id] = deletedChild(id)
	}
	return err
}

func deletedChild(id string) model.ChildResult {
	return model.ChildResult{ThreadID: id, Status: model.TurnCancelled, Error: "the thread was deleted"}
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
	running, err := markCancelled(ctx, f.txn, children, "")
	if err != nil {
		return err
	}
	f.cancelled = f.cancelled || len(running) > 0
	return orphan(ctx, f.txn, children)
}

// CancelledRunning implements store.Fenced.
func (f *fenced) CancelledRunning() bool { return f.cancelled }

// parent is what a child needs to know to report to its parent.
type parent struct {
	thread   string // empty for a root
	canPark  bool   // whether the turn that spawned the child can park
	orphaned bool   // the child's mark
}

// parentOf reads a child's parent. The caller has the child locked, so
// nobody can delete the parent, and the turn that spawned the child
// started, so its capabilities don't change.
func parentOf(ctx context.Context, t *txn, child string) (parent, error) {
	var p parent
	err := t.QueryRow(ctx, `SELECT coalesce(c.parent_id::text, ''), coalesce(s.can_park, true), c.orphaned
		FROM threads c LEFT JOIN turns s ON s.id = c.parent_turn_id
		WHERE c.id = $1`, child).Scan(&p.thread, &p.canPark, &p.orphaned)
	return p, err
}

// resumeParent is for the end or the delete of a child. The parent's parked
// turn may join it whatever turn spawned it, and even if the child is orphaned.
// It locks the parent, so the caller must hold only deeper threads.
func (t *txn) resumeParent(ctx context.Context, p parent) error {
	if !p.canPark {
		// The child reports with a turn of its own, so only a parked turn needs
		// this. One that is about to park holds the lock, and we see it after.
		if _, err := lockThread(ctx, t, p.thread); err != nil {
			return err
		}
		var parked bool
		if err := t.QueryRow(ctx, `SELECT EXISTS (SELECT FROM turns WHERE thread_id = $1 AND status = 'parked')`,
			p.thread).Scan(&parked); err != nil || !parked {
			return err
		}
	}
	return t.resume(ctx, p.thread)
}

// reportChild queues a turn that brings a child's result to its parent. It
// locks the parent, so the caller must hold only deeper threads.
func reportChild(ctx context.Context, t *txn, parent string, r model.ChildResult) error {
	key := model.ChildKeyPrefix + r.ThreadID
	if _, err := lockThread(ctx, t, parent); err != nil {
		return err
	}
	// A key that was used must not stop the child from ending.
	if _, seen, err := submitted(ctx, t, parent, key); err != nil || seen {
		return err
	}
	text, err := json.Marshal(r)
	if err != nil {
		return err
	}
	_, err = t.queueTurn(ctx, parent, "", []model.Message{{Role: model.RoleChild, Text: string(text)}}, key)
	return err
}

// NotifyParent implements store.Fenced. It locks the parent after the
// thread, which is the common order: deepest first.
func (f *fenced) NotifyParent(ctx context.Context, turn string) error {
	ended, err := f.Turn(ctx, turn)
	if err != nil || f.thread.ParentID == "" {
		return err
	}
	p, err := parentOf(ctx, f.txn, f.thread.ID)
	if err != nil {
		return err
	}
	if err := f.resumeParent(ctx, p); err != nil {
		return err
	}
	if !p.canPark {
		// The spawn gave the child its first turn. Others are not its result.
		if ended.N != 1 || p.orphaned {
			return nil
		}
		return reportChild(ctx, f.txn, p.thread, model.ChildResult{
			ThreadID: f.thread.ID, Status: ended.Status, Result: ended.Result, Error: ended.Error})
	}
	_, err = f.Exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload)
		SELECT parent_id, parent_turn_id, 'child_done', spawn_key,
		       jsonb_build_object('thread_id', id, 'turn_id', $2::text)
		FROM threads WHERE id = $1`, f.thread.ID, turn)
	return err
}
