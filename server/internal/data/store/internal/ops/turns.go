package ops

import (
	"context"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// OpenTurn is true for a turn that has not ended. The text matches the predicate
// of the turns_open index.
const OpenTurn = `status IN ('queued', 'running', 'parked')`

// isOpen is OpenTurn for a turn that is looked for by its id. It has another form, so
// that Postgres doesn't take an index of the open turns for it: as long as its
// statistics are from a moment without any, it believes that those are empty, and
// reads all that there are.
const isOpen = `coalesce(status, '') IN ('queued', 'running', 'parked')`

// HeadOrder picks the turn a thread should work on: the running or parked one, else
// the oldest queued. The turns_one_active index allows only one running or parked
// turn.
const HeadOrder = `ORDER BY status = 'queued', n LIMIT 1`

// makeReady is the assignment that makes a thread ready now, unless it already was.
const makeReady = `ready_at = ` + readyNow

const readyNow = `CASE WHEN ready_at <= {now} THEN ready_at ELSE {now} END`

// ThreadCols are the columns of a thread.
const ThreadCols = `CAST(id AS text), scope, labels, runtime, coalesce(CAST(parent_id AS text), ''), CAST(root_id AS text),
	depth, last_seq, epoch, coalesce(owner, '')`

// ThreadRow is a thread as it is read.
type ThreadRow struct {
	thread model.Thread
	scope  string
}

// Dst is where ThreadCols go.
func (r *ThreadRow) Dst() []any {
	t := &r.thread
	return []any{&t.ID, &r.scope, JSON{&t.Labels}, &t.Runtime, &t.ParentID, &t.RootID, &t.Depth, &t.LastSeq, &t.Epoch, &t.Owner}
}

// Thread is what was read.
func (r *ThreadRow) Thread() model.Thread {
	t := r.thread
	t.Scope = model.ParseScope(r.scope)
	return t
}

// trace is the context of a turn's trace, or "".
const trace = `coalesce(trace_context, '')`

const turnCols = `CAST(id AS text), CAST(thread_id AS text), n, coalesce(key, ''), input, status, attempts,
	runtime_version, can_park, can_steer, epoch, cancel_requested, resume, result, error, ` + trace

// turnDst is where turnCols go.
func turnDst(t *model.Turn) []any {
	return []any{&t.ID, &t.ThreadID, &t.N, &t.Key, JSON{&t.Input}, &t.Status, &t.Attempts,
		&t.RuntimeVersion, &t.CanPark, &t.CanSteer, &t.Epoch, &t.CancelRequested, &t.Resume, JSON{&t.Result}, &t.Error, &t.Trace}
}

// readTurn reads one turn. Without one it is ErrNoRow.
func readTurn(ctx context.Context, r Reader, q Query, args ...any) (model.Turn, error) {
	var t model.Turn
	if err := get(ctx, r, turnDst(&t), q, args...); err != nil {
		return model.Turn{}, err
	}
	return t, nil
}

// home is the thread of a turn, and what the turn's row repeats of it.
type home struct{ thread, tenant, root, parent string }

var insertTurn = SQL(`INSERT INTO turns (id, thread_id, tenant, root_id, parent_id, n, key, input, trace_context, created_at)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, {now}) RETURNING ` + turnCols)

// newTurn is a statement that stores a queued turn and reads it into out. An empty
// id is a new one. The caller has the thread locked and has taken n from its
// next_turn.
func newTurn(d *Dialect, out *model.Turn, at home, id string, n int64, input []model.Message, key, trace string) Stmt {
	if id == "" {
		id = NewID()
	}
	return Stmt{Query: d.Text(insertTurn), Dst: turnDst(out),
		Args: []any{id, at.thread, at.tenant, at.root, Optional(at.parent), n, Optional(key), messages(input), Optional(trace)}}
}

// messages is input as it is stored: never null.
func messages(input []model.Message) []model.Message {
	if input == nil {
		return []model.Message{}
	}
	return input
}

// Parked is true for a parked turn. It repeats the predicate of the turns_one_active
// index, because SQLite uses the index only then, and else reads the thread's queue.
const Parked = `status = 'parked' AND status IN ('running', 'parked')`

const parkedTurn = `EXISTS (SELECT 1 FROM turns WHERE thread_id = $1 AND ` + Parked + `)`

var takeNumber = SQL(`UPDATE threads SET next_turn = next_turn + 1,
		ready_at = CASE WHEN ` + parkedTurn + ` THEN ready_at ELSE ` + readyNow + ` END
	WHERE id = $1
	RETURNING next_turn - 1, tenant, CAST(root_id AS text), coalesce(CAST(parent_id AS text), ''), ` + parkedTurn)

// QueueTurn stores a queued turn, makes its thread ready and wakes it. Behind a
// parked turn it only stores it, because its place comes when that one has ended. An
// empty id is a new one. The caller has the thread locked. What is in before runs
// together with the insert, which saves a round trip while the thread is locked.
func QueueTurn(ctx context.Context, t Tx, thread, id string, input []model.Message, key, trace string, before ...Stmt) (model.Turn, error) {
	var n int64
	at := home{thread: thread}
	var parked bool
	if err := get(ctx, t, []any{&n, &at.tenant, &at.root, &at.parent, &parked}, takeNumber, thread); err != nil {
		return model.Turn{}, err
	}
	var turn model.Turn
	if err := t.All(ctx, append(before, newTurn(t.Dialect(), &turn, at, id, n, input, key, trace))...); err != nil {
		return model.Turn{}, err
	}
	if !parked {
		t.Did().Wake(thread, at.tenant)
	}
	return turn, nil
}

var (
	wakeThread = SQL(`UPDATE threads SET ` + makeReady + ` WHERE id = $1 RETURNING tenant`)
	resumeTurn = SQL(`UPDATE turns SET resume = TRUE WHERE thread_id = $1 AND ` + Parked)
)

// Resume makes a thread ready and wakes it, for a reason that concerns its parked
// turn if it has one. The caller has the thread locked.
func Resume(ctx context.Context, t Tx, thread string) error {
	var tenant string
	if err := get(ctx, t, []any{&tenant}, wakeThread, thread); err != nil {
		return err
	}
	t.Did().Wake(thread, tenant)
	_, err := do(ctx, t, resumeTurn, thread)
	return err
}
