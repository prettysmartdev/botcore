package ops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/tree"
)

var treeSize = SQL(`SELECT count(DISTINCT thread_id) FILTER (WHERE parent_id = $1), 1 + count(DISTINCT thread_id)
	FROM turns WHERE root_id = $2 AND parent_id IS NOT NULL AND ` + OpenTurn)

// TreeSize implements store.Fenced. The first count stays true until the
// transaction ends, because only the lease holder spawns children. The second
// doesn't: another thread of the tree may be spawning one now. Its index has only
// what is unfinished, so what a tree has done before costs nothing.
func (f *Fenced) TreeSize(ctx context.Context) (liveChildren, liveThreads int, err error) {
	err = get(ctx, f.t, []any{&liveChildren, &liveThreads}, treeSize, f.thread.ID, f.thread.RootID)
	return liveChildren, liveThreads, err
}

// The child gets its first turn in the same transaction, so its next one is number 2.
var addChild = SQL(`INSERT INTO threads (id, parent_id, root_id, depth, tenant, scope, labels, runtime, bot_name, bot_version,
		parent_turn_id, spawn_key, next_turn, ready_at, created_at)
	SELECT $7, id, root_id, depth + 1, tenant, scope, labels, $2, $5, $6, $3, $4, 2, {now}, {now}
	FROM threads WHERE id = $1
	RETURNING ` + ThreadCols)

// Spawn implements store.Fenced.
func (f *Fenced) Spawn(ctx context.Context, c store.NewChild) (model.Thread, error) {
	if c.Key == "" {
		return model.Thread{}, fmt.Errorf("%w: a child needs a key", model.ErrInvalid)
	}
	if err := model.CheckAgent(c.Runtime, c.Bot); err != nil {
		return model.Thread{}, err
	}
	if err := f.Check(ctx, c.Turn); err != nil {
		return model.Thread{}, err
	}
	var version any
	if c.Bot != "" {
		bot, err := ReadBot(ctx, f.t, c.Bot, 0)
		if err != nil {
			return model.Thread{}, err
		}
		c.Runtime, version = bot.Runtime, bot.Version
	}
	var row ThreadRow
	err := get(ctx, f.t, row.Dst(), addChild, f.thread.ID, Key(c.Runtime), c.Turn, Key(c.Key), Optional(c.Bot), version, NewID())
	if f.t.Dialect().IsUnique(err, SpawnKeys) {
		return model.Thread{}, fmt.Errorf("%w: turn %s already spawned a child with key %q", model.ErrInvalid, c.Turn, c.Key)
	}
	if err != nil {
		return model.Thread{}, err
	}
	child := row.Thread()
	var first model.Turn
	at := home{child.ID, child.Scope.Tenant(), child.RootID, child.ParentID}
	if err := f.t.All(ctx, newTurn(f.t.Dialect(), &first, at, "", 1, c.Input, "", c.Trace)); err != nil {
		return model.Thread{}, err
	}
	if err := SaveRefs(ctx, f.t, child.ID, c.Refs); err != nil {
		return model.Thread{}, err
	}
	f.t.Did().Wake(child.ID, child.Scope.Tenant())
	return child, nil
}

var (
	// ChildResults has the results of the threads $1, and whose children these are. A
	// child's result is that of its first turn. The parent is no condition here, because
	// a database could then go through all children that it ever had.
	ChildResults = SQL(`SELECT CAST(c.id AS text), coalesce(CAST(c.parent_id AS text), ''), t.status, t.result, t.error
		FROM threads c JOIN turns t ON t.thread_id = c.id
		WHERE c.id {in $1} AND t.n = (SELECT min(n) FROM turns WHERE thread_id = c.id)`)
	// A child that is gone is in the journal as the outcome of a spawn by the thread.
	goneChildren = SQL(`SELECT CAST(m.id AS text) FROM ({rows $2}) m
		WHERE EXISTS (SELECT 1 FROM steps s JOIN turns t ON t.id = s.turn_id
				WHERE t.thread_id = $1 AND s.kind = $3 AND s.value ->> 'thread_id' = CAST(m.id AS text))
		  AND NOT EXISTS (SELECT 1 FROM threads WHERE id = m.id)`)
)

// Children implements store.Fenced. The results are in the order of ids.
func (f *Fenced) Children(ctx context.Context, ids []string) ([]model.ChildResult, error) {
	notChild := func(id string) error {
		return fmt.Errorf("%w: %q is not a child of thread %s", model.ErrInvalid, id, f.thread.ID)
	}
	if i := slices.IndexFunc(ids, func(id string) bool { return !model.IsID(id) }); i >= 0 {
		return nil, notChild(ids[i])
	}
	found := map[string]model.ChildResult{}
	var r model.ChildResult
	var parent string
	if err := each(ctx, f.t, []any{&r.ThreadID, &parent, &r.Status, JSON{&r.Result}, &r.Error}, func() {
		if parent == f.thread.ID {
			found[r.ThreadID] = r
		}
	}, ChildResults, ids); err != nil {
		return nil, err
	}
	missing := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { _, ok := found[id]; return ok })
	if len(missing) > 0 {
		var id string
		if err := each(ctx, f.t, []any{&id}, func() { found[id] = tree.DeletedResult(id) },
			goneChildren, f.thread.ID, missing, string(model.KindSpawn)); err != nil {
			return nil, err
		}
	}
	out := make([]model.ChildResult, len(ids))
	for i, id := range ids {
		r, ok := found[id]
		if !ok {
			return nil, notChild(id)
		}
		out[i] = r
	}
	return out, nil
}

// SpawnedBy says which turn has spawned each of the threads $1. That it is a certain
// one is no condition here, for the reason that ChildResults has.
var SpawnedBy = SQL(`SELECT CAST(id AS text), coalesce(CAST(parent_turn_id AS text), '') FROM threads WHERE id {in $1}`)

// CancelChildren implements store.Fenced. A child that isn't locked has no unfinished
// turn and needs nothing: its first turn, which reports to the parent, has ended.
func (f *Fenced) CancelChildren(ctx context.Context, turn string) error {
	if f.family == nil {
		return errors.New("CancelChildren needs FencedTree, which locks the children")
	}
	if err := f.Check(ctx, turn); err != nil {
		return err
	}
	locked, err := f.family(ctx)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(locked, func(id string) bool { return id != f.thread.ID }) {
		return nil // no child, as for most threads
	}
	var children []string
	var id, by string
	if err := each(ctx, f.t, []any{&id, &by}, func() {
		if by == f.own { // which is the turn, in the database's spelling
			children = append(children, id)
		}
	}, SpawnedBy, locked); err != nil || len(children) == 0 {
		return err
	}
	if _, err := MarkCancelled(ctx, f.t, children, ""); err != nil {
		return err
	}
	return Orphan(ctx, f.t, children)
}

// NotifyParent implements store.Fenced.
func (f *Fenced) NotifyParent(ctx context.Context, turn string) error {
	if f.family == nil {
		return errors.New("NotifyParent needs FencedTree, which locks the parent")
	}
	if f.thread.ParentID == "" {
		return f.Check(ctx, turn)
	}
	ended, err := f.Turn(ctx, turn)
	if err != nil {
		return err
	}
	p, err := parentOf(ctx, f.t, f.thread.ID)
	if err != nil {
		return err
	}
	news, err := tree.Ended(p, ended.N, model.ChildResult{
		ThreadID: f.thread.ID, Status: ended.Status, Result: ended.Result, Error: ended.Error})
	if err != nil {
		return err
	}
	return tell(ctx, f.t, p.Thread, f.thread.ID, turn, ended.Trace, news)
}

// MarkCancelled asks for the cancel of every open turn of the threads, or of just
// the one turn if it is set. The caller has the threads locked. A turn that was
// marked before gets no second signal, but its thread is made ready again and a live
// runner is reported again. Without a turn, steer signals that nobody took are
// cancelled too.
func MarkCancelled(ctx context.Context, t Tx, threads []string, turn string) ([]store.RunningTurn, error) {
	stmts := t.Dialect().MarkCancelled
	last := len(stmts) - 1
	for _, s := range stmts[:last] {
		if _, err := t.Do(ctx, s, threads, Optional(turn)); err != nil {
			return nil, err
		}
	}
	var running []store.RunningTurn
	var r store.RunningTurn
	var tenant string
	var live bool
	err := t.Each(ctx, []any{&r.Thread, &tenant, &r.Owner, &r.Turn, &r.Trace, &live}, func() {
		t.Did().Wake(r.Thread, tenant)
		if live {
			running = append(running, r)
			t.Did().Cancelled(r)
		}
	}, stmts[last], threads, Optional(turn))
	return running, err
}

var orphan = SQL(`UPDATE threads SET orphaned = TRUE WHERE id {in $1}`)

// Orphan marks children that were cancelled along with their parent's turn or tree.
// The caller has them locked.
func Orphan(ctx context.Context, t Tx, children []string) error {
	_, err := do(ctx, t, orphan, children)
	return err
}

var parentQuery = SQL(`SELECT coalesce(CAST(c.parent_id AS text), ''), coalesce(s.can_park, TRUE), c.orphaned,
		EXISTS (SELECT 1 FROM turns WHERE thread_id = c.parent_id AND ` + Parked + `)
	FROM threads c LEFT JOIN turns s ON s.id = c.parent_turn_id
	WHERE c.id = $1`)

// parentOf reads a child's parent. The caller has the child and the parent locked,
// so nobody can delete the parent or park its turn. The turn that spawned the child
// started, so its capabilities don't change.
func parentOf(ctx context.Context, r Reader, child string) (tree.Parent, error) {
	var p tree.Parent
	err := get(ctx, r, []any{&p.Thread, &p.CanPark, &p.Orphaned, &p.Parked}, parentQuery, child)
	return p, err
}

var tellDone = SQL(`INSERT INTO signals (thread_id, turn_id, kind, key, payload, created_at)
	SELECT parent_id, parent_turn_id, 'child_done', spawn_key, $2, {now} FROM threads WHERE id = $1`)

// tell gives a parent, which the caller has locked, the news of its child. turn is
// the child's turn that has ended, if there is one, and trace is that of the child's
// turn.
func tell(ctx context.Context, t Tx, parent, child, turn, trace string, n tree.News) error {
	if n.Resume {
		if err := Resume(ctx, t, parent); err != nil {
			return err
		}
	}
	if n.Signal {
		payload, err := json.Marshal(map[string]string{"thread_id": child, "turn_id": turn})
		if err != nil {
			return err
		}
		if _, err := do(ctx, t, tellDone, child, json.RawMessage(payload)); err != nil {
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
	_, err := QueueTurn(ctx, t, parent, "", n.Report.Input, n.Report.Key, trace)
	t.Did().Results++
	return err
}

var (
	firstTurnOpen = SQL(`SELECT count(*) > 0, coalesce(max(trace_context), '') FROM turns WHERE thread_id = $1 AND n = 1 AND ` + OpenTurn)
	forgetSubmits = SQL(`DELETE FROM inbox WHERE thread_id {in $1} AND decided_at IS NOT NULL`)
	// One statement, so parents and children go together.
	deleteThreads = SQL(`DELETE FROM threads WHERE id {in $1}`)
)

// Remove deletes the threads, which are top and all below it, leaves a deletion for
// each, and tells top's parent. A runner with a live lease hears of the delete with
// its next heartbeat and may use what the refs name until then, so the deletion waits
// for the lease's end. The caller has the threads and that parent locked, and counts
// the delete in the feed.
func Remove(ctx context.Context, t Tx, top string, ids []string) error {
	parent, err := parentOf(ctx, t, top)
	if err != nil {
		return err
	}
	var unfinished bool
	var trace string
	if err := get(ctx, t, []any{&unfinished, &trace}, firstTurnOpen, top); err != nil {
		return err
	}
	if _, err := t.Do(ctx, t.Dialect().LeaveDeletions, ids); err != nil {
		return err
	}
	for _, q := range []Query{forgetSubmits, deleteThreads} {
		if _, err := do(ctx, t, q, ids); err != nil {
			return err
		}
	}
	t.Did().Deleted = true
	news, err := tree.Deleted(parent, top, unfinished)
	if err != nil {
		return err
	}
	return tell(ctx, t, parent.Thread, top, "", trace, news)
}
