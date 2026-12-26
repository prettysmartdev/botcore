package ops

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Waits is true for a row of the inbox that nobody has decided yet. The text matches
// the predicate of the indexes.
const Waits = `decided_at IS NULL`

// Admission is what a submit is told before it adds anything.
type Admission struct {
	Scope model.Scope
	// First is set if the key was used: there is nothing to add.
	First *store.Submitted
}

// AdmitQuery reads all that admission needs, in one statement and without a lock, so
// on Postgres the transaction gets no id. $1 is the thread, $2 the limit on it, up to
// which this counts, and $3 the key or null.
//
// It asks for a key that isn't empty, which it never is, because the index on the
// keys of steer has only those. Without that a plan for any key can't use it.
var AdmitQuery = SQL(`SELECT t.scope,
	EXISTS (SELECT 1 FROM turns WHERE thread_id = t.id AND key = CAST($3 AS text))
		OR EXISTS (SELECT 1 FROM signals WHERE thread_id = t.id AND kind = 'steer' AND key = CAST($3 AS text) AND key <> ''),
	EXISTS (SELECT 1 FROM inbox WHERE thread_id = t.id AND ` + Waits + ` AND key = CAST($3 AS text)),
	coalesce((SELECT CAST(id AS text) FROM inbox WHERE thread_id = t.id AND ` + Waits + ` AND key = CAST($3 AS text) AND origin = 'app' ORDER BY seq LIMIT 1), ''),
	EXISTS (SELECT 1 FROM turns WHERE thread_id = t.id AND status = 'running' AND can_steer),
	` + openOnThread + ` + (SELECT count(*) FROM (SELECT 1 FROM inbox WHERE thread_id = $1 AND ` + Waits + ` LIMIT $2) waiting)
	FROM threads t WHERE t.id = $1`)

// openOnThread counts the input of the thread $1 that is in its queue and not done
// with. It stops at $2 of each kind, so it says whether there are that many.
const openOnThread = `(SELECT count(*) FROM (SELECT 1 FROM turns WHERE thread_id = $1 AND ` + OpenTurn + ` LIMIT $2) queued) +
	(SELECT count(*) FROM (SELECT 1 FROM signals WHERE thread_id = $1 AND kind = 'steer' AND used_at IS NULL AND NOT cancelled LIMIT $2) steered)`

// TenantQuery counts the turns of the tenant $1 that have not ended and its rows that
// wait, up to $2. A row goes from there to the turns in one commit, and this looks at
// both in one statement, so it counts each once. SQLite has no limit on a part of a
// union but in a query of its own, and Postgres leaves that out of its plan if it only
// passes a column on.
var TenantQuery = SQL(`SELECT count(*) FROM (
	SELECT one FROM (SELECT 1 AS one FROM turns WHERE tenant = $1 AND ` + OpenTurn + ` LIMIT $2) turned
	UNION ALL SELECT one FROM (SELECT 1 AS one FROM inbox WHERE tenant = $1 AND ` + Waits + ` LIMIT $2) waiting LIMIT $2) open`)

// Admit refuses what can be refused without a lock, and finds the first submit with
// the key. app is true for a submit in an app's transaction, which r is then.
func Admit(ctx context.Context, r Reader, thread string, in store.Submission, app bool) (out Admission, err error) {
	var scope, before string
	var used, waiting, steerable bool
	var open int
	err = get(ctx, r, []any{&scope, &used, &waiting, &before, &steerable, &open}, AdmitQuery,
		Ident(thread), in.MaxQueued, Optional(in.Key))
	if errors.Is(err, ErrNoRow) {
		return out, NotFound("thread", thread)
	}
	if err != nil {
		return out, err
	}
	if out.Scope = model.ParseScope(scope); in.Within != nil && !in.Within.Contains(out.Scope) {
		return out, NotFound("thread", thread)
	}
	if used {
		first, seen, err := submitted(ctx, r, thread, in.Key)
		if err == nil && !seen {
			err = NotFound("thread", thread) // deleted since then
		}
		out.First = &first
		return out, err
	}
	if app && before != "" {
		// That one is final. A row of the API isn't: its caller can still withdraw
		// it. So whoever repeats it adds a row, and the mover makes one turn of both.
		found, err := FindTurn(ctx, r, before)
		if errors.Is(err, model.ErrNotFound) || err == nil && found.Refused != nil {
			err = NotFound("thread", thread)
		}
		out.First = &store.Submitted{Turn: found.Turn, Steered: found.Steered}
		return out, err
	}
	if waiting {
		return out, nil // most likely a repeat, which is never busy
	}
	if in.MaxQueued > 0 && open >= in.MaxQueued {
		return out, threadFull(thread, in.MaxQueued)
	}
	if in.Room == nil || in.Mode == model.SubmitSteer && steerable {
		return out, nil
	}
	var failed error
	err = in.Room(ctx, out.Scope.Tenant(), func(ctx context.Context, most int) (n int, err error) {
		failed = get(ctx, r, []any{&n}, TenantQuery, out.Scope.Tenant(), max(most, 0))
		return n, r.Dialect().Err(ctx, failed)
	})
	if err == nil && app {
		// Room can go on without a count. A transaction with a failed statement can't.
		err = failed
	}
	return out, err
}

// threadFull is the error of input for a thread that has as much as it may.
func threadFull(thread string, most int) error {
	return fmt.Errorf("%w: thread %s already has as many turns that have not ended as it may, which is %d", model.ErrBusy, thread, most)
}

var submittedTurn = SQL(`SELECT ` + turnCols + ` FROM turns WHERE id = coalesce(
	(SELECT id FROM turns WHERE thread_id = $1 AND key = $2),
	(SELECT turn_id FROM signals WHERE thread_id = $1 AND kind = 'steer' AND key = $2 AND key <> ''))`)

// submitted finds what an earlier submit with the key stored, in one statement: a
// steer signal can become a turn at any time, and is found as that turn then.
func submitted(ctx context.Context, r Reader, thread, key string) (out store.Submitted, seen bool, err error) {
	out.Turn, err = readTurn(ctx, r, submittedTurn, thread, key)
	if errors.Is(err, ErrNoRow) {
		return store.Submitted{}, false, nil
	}
	out.Steered = out.Turn.Key != key
	return out, err == nil, err
}

var addRow = SQL(`INSERT INTO inbox (id, thread_id, tenant, scope, key, input, mode, origin, trace_context, created_at)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, {now})`)

// NewRow is a statement that adds a row to the inbox, and what the submit that adds
// it returns if the row waits.
func NewRow(d *Dialect, thread string, scope model.Scope, in store.Submission, origin string) (Stmt, store.Submitted) {
	id, input := NewID(), messages(in.Input)
	return Stmt{Query: d.Text(addRow), Args: []any{id, thread, scope.Tenant(), scope.Path(), Optional(in.Key), input,
			string(cmp.Or(in.Mode, model.SubmitQueue)), origin, Optional(in.Trace)}},
		store.Submitted{Turn: model.Turn{ID: id, ThreadID: thread, Key: in.Key, Input: input, Status: model.TurnPending, Trace: in.Trace}, Created: true}
}

// SubmitIn adds a row of an app in the app's transaction, or finds the first submit
// with the key.
func SubmitIn(ctx context.Context, t Tx, thread string, in store.Submission) (store.Submitted, error) {
	a, err := Admit(ctx, t, thread, in, true)
	if err != nil {
		return store.Submitted{}, err
	}
	if a.First != nil {
		return *a.First, nil
	}
	row, out := NewRow(t.Dialect(), thread, a.Scope, in, store.OriginApp)
	return out, t.All(ctx, row)
}

// FoundQuery reads what became of the submits with the ids $1, in one statement: a
// row goes from the inbox to the turns or the signals in one commit, and never back,
// so none is missed. Steer that nobody took is a signal and a turn with the same id,
// and then it is the turn that counts.
//
// It has the columns of a turn. For a row that led to none, these are its own.
var FoundQuery = SQL(`SELECT CAST(w.submit AS text), w.created, w.steered, w.refused, w.scope,
		CAST(coalesce(t.id, w.submit) AS text), CAST(w.thread_id AS text), coalesce(t.n, 0),
		coalesce(t.key, CASE WHEN t.id IS NULL THEN w.key END, ''),
		coalesce(t.input, w.input), coalesce(t.status, CASE WHEN w.refused = '' THEN 'pending' ELSE 'failed' END),
		coalesce(t.attempts, 0), coalesce(t.runtime_version, ''), coalesce(t.can_park, FALSE), coalesce(t.can_steer, FALSE),
		coalesce(t.epoch, 0), coalesce(t.cancel_requested, FALSE), coalesce(t.resume, FALSE), t.result, coalesce(t.error, w.error),
		coalesce(t.trace_context, w.trace_context, '')
	FROM (
		SELECT i.id AS submit, i.turn_id, i.thread_id, i.turn_id IS NULL AS created, EXISTS (SELECT 1 FROM signals s
				WHERE s.thread_id = i.thread_id AND s.kind = 'steer' AND s.key = i.key AND s.key <> '' AND s.turn_id = i.turn_id) AS steered,
			coalesce(i.refused, '') AS refused, i.scope, i.key, i.input, i.error, i.trace_context
			FROM inbox i WHERE i.id {in $1}
		UNION ALL SELECT o.id, o.id, o.thread_id, TRUE, FALSE, '', h.scope, NULL, NULL, '', NULL
			FROM turns o JOIN threads h ON h.id = o.thread_id WHERE o.id {in $1}
		UNION ALL SELECT g.submit_id, g.turn_id, g.thread_id, TRUE, TRUE, '', h.scope, NULL, NULL, '', NULL
			FROM signals g JOIN threads h ON h.id = g.thread_id WHERE g.submit_id {in $1}
				AND NOT EXISTS (SELECT 1 FROM turns WHERE id = g.submit_id)
	) w LEFT JOIN turns t ON t.id = w.turn_id`)

// FindTurns reads what became of submits, by their ids. Those that are nowhere are
// left out.
func FindTurns(ctx context.Context, r Reader, ids []string) (map[string]store.Found, error) {
	out := map[string]store.Found{}
	var f store.Found
	var id, refused, scope string
	err := each(ctx, r, append([]any{&id, &f.Created, &f.Steered, &refused, &scope}, turnDst(&f.Turn)...), func() {
		f.Turn.Refused, f.Scope, f.Refused = refused != "", model.ParseScope(scope), store.Refusal(refused, f.Turn.Error)
		out[id] = f
	}, FoundQuery, known(ids))
	return out, err
}

// FindTurn is FindTurns for one submit, which has to be there.
func FindTurn(ctx context.Context, r Reader, id string) (store.Found, error) {
	found, err := FindTurns(ctx, r, []string{id})
	if f, ok := found[id]; ok || err != nil {
		return f, err
	}
	return store.Found{}, NotFound("turn", id)
}

// Decisions is what store.Store's Decisions returns.
func Decisions(ctx context.Context, r Reader, ids []string) (map[string]store.Submitted, error) {
	found, err := FindTurns(ctx, r, ids)
	if err != nil {
		return nil, err
	}
	out := make(map[string]store.Submitted, len(ids))
	for _, id := range ids {
		f, ok := found[id]
		if !ok {
			f.Refused = fmt.Errorf("%w: there is no submit %q", model.ErrNotFound, id)
		}
		if f.Turn.Status != model.TurnPending {
			f.ID = id
			out[id] = f.Submitted
		}
	}
	return out, nil
}

var (
	// It locks the rows in their order, so those who do this at once don't wait for each
	// other in a circle.
	rowsOfNone = SQL(`SELECT CAST(id AS text), coalesce(key, ''), origin, tenant FROM inbox
		WHERE thread_id = $1 AND ` + Waits + ` ORDER BY seq LIMIT $2 {lock inbox}`)
	refuseRow = SQL(`UPDATE inbox SET decided_at = {now}, input = '[]', refused = $2, error = $3 WHERE id {in $1}`)
)

// RefuseRows refuses the first rows of a thread that is gone, which is what why says.
func RefuseRows(ctx context.Context, t Tx, thread string, limit int, why error) ([]store.Submitted, error) {
	var out []store.Submitted
	var ids []string
	var id, key, origin, tenant string
	if err := each(ctx, t, []any{&id, &key, &origin, &tenant}, func() {
		ids, out = append(ids, id), append(out, refusedRow(id, origin, tenant, thread, key, why))
	}, rowsOfNone, Ident(thread), limit); err != nil || len(ids) == 0 {
		return nil, err
	}
	_, err := do(ctx, t, refuseRow, ids, store.RefusedNotFound, why.Error())
	return out, err
}

// refusedRow is what became of a row of the inbox that was refused.
func refusedRow(id, origin, tenant, thread, key string, why error) store.Submitted {
	return store.Submitted{ID: id, Origin: origin, Tenant: tenant, Created: true, Refused: why, Turn: model.Turn{ID: id, ThreadID: thread, Key: key,
		Input: []model.Message{}, Status: model.TurnFailed, Refused: true, Error: why.Error()}}
}

// RowsQuery reads the first $3 rows of the thread $1, and with each whether its key
// was used, the running turn that takes steer, and how full the thread is.
//
// It locks the rows, although whoever has the thread is the only one to decide them:
// a submit that is withdrawn is deleted without having the thread.
var RowsQuery = SQL(`SELECT i.seq, CAST(i.id AS text), coalesce(i.key, ''), i.input, i.mode, i.origin, i.tenant, coalesce(i.trace_context, ''), i.cancel_requested,
		EXISTS (SELECT 1 FROM turns WHERE thread_id = $1 AND key = i.key)
			OR EXISTS (SELECT 1 FROM signals WHERE thread_id = $1 AND kind = 'steer' AND key = i.key AND key <> ''),
		coalesce((SELECT CAST(id AS text) FROM turns WHERE thread_id = $1 AND status = 'running' AND can_steer), ''),
		` + openOnThread + `
	FROM inbox i WHERE i.thread_id = $1 AND i.` + Waits + ` ORDER BY i.seq LIMIT $3 {lock i}`)

// inboxRow is a row that waits.
type inboxRow struct {
	seq             int64
	id, key, origin string
	tenant, trace   string
	input           []model.Message
	mode            model.SubmitMode
	cancelled, used bool
}

var (
	deleteRow = SQL(`DELETE FROM inbox WHERE seq = $1`)
	countOpen = SQL(`SELECT ` + openOnThread)
	readByID  = SQL(`SELECT ` + turnCols + ` FROM turns WHERE id = $1`)
	addSteer  = SQL(`INSERT INTO signals (thread_id, turn_id, kind, key, payload, submit_id, trace_context, created_at)
		VALUES ($1, $2, 'steer', $3, $4, $5, $6, {now})`)
)

// MoveRows decides the first rows of the thread that wait, in their order. It is the
// only way from a submit to a turn. maxQueued is how much input a thread may have, or
// 0. The caller has the thread locked, and this runs as a statement after that. So it
// sees what the last one to decide rows has done, and each row is decided once.
func MoveRows(ctx context.Context, t Tx, thread string, maxQueued, limit int) ([]store.Submitted, error) {
	var waiting []inboxRow
	var r inboxRow
	var steerable string // the running turn that takes steer
	var open int
	if err := each(ctx, t, []any{&r.seq, &r.id, &r.key, JSON{&r.input}, &r.mode, &r.origin, &r.tenant, &r.trace, &r.cancelled, &r.used, &steerable, &open},
		func() { waiting = append(waiting, r) }, RowsQuery, thread, maxQueued, limit); err != nil {
		return nil, err
	}
	var out []store.Submitted
	var running model.Turn
	used := map[string]bool{} // by the rows before
	for _, r := range waiting {
		d := store.Submitted{ID: r.id, Origin: r.origin, Tenant: r.tenant, Created: true}
		// The row, once it has led to something else.
		gone := Stmt{Query: t.Dialect().Text(deleteRow), Args: []any{r.seq}}
		var err error
		switch {
		case r.used || used[r.key]:
			if d, err = repeat(ctx, t, thread, r); err != nil {
				return nil, err
			}
			if r.cancelled && maxQueued > 0 {
				// That can have cancelled steer, which then has no place any more.
				if err := get(ctx, t, []any{&open}, countOpen, thread, maxQueued); err != nil {
					return nil, err
				}
			}
			d.Origin, d.Tenant = r.origin, r.tenant
			out = append(out, d)
			continue // the row stays, and leads to the first
		case r.mode == model.SubmitSteer && steerable != "" && !r.cancelled:
			if running.ID == "" {
				if running, err = readTurn(ctx, t, readByID, steerable); err != nil {
					return nil, err
				}
			}
			d.Turn, d.Steered = running, true
			if err := t.All(ctx, gone, Stmt{Query: t.Dialect().Text(addSteer),
				Args: []any{thread, steerable, Key(r.key), messages(r.input), r.id, Optional(r.trace)}}); err != nil {
				return nil, err
			}
		case r.origin == store.OriginAPI && maxQueued > 0 && open >= maxQueued && !r.cancelled:
			// Those that passed admission together with the one that got the last
			// place. The callers wait for this answer. An app's row is never refused:
			// the app has committed, and counts on the turn.
			full := threadFull(thread, maxQueued)
			if _, err := do(ctx, t, refuseRow, []string{r.id}, store.RefusedBusy, full.Error()); err != nil {
				return nil, err
			}
			out = append(out, refusedRow(r.id, r.origin, r.tenant, thread, r.key, full))
			continue // the key was not used
		default:
			if d.Turn, err = QueueTurn(ctx, t, thread, r.id, r.input, r.key, r.trace, gone); err != nil {
				return nil, err
			}
			if r.cancelled {
				// The engine ends it like any other that is cancelled in the queue.
				if _, err := MarkCancelled(ctx, t, []string{thread}, r.id); err != nil {
					return nil, err
				}
				d.Turn.CancelRequested = true
			}
		}
		open++
		if r.key != "" {
			used[r.key] = true
		}
		out = append(out, d)
	}
	return out, nil
}

var leadTo = SQL(`UPDATE inbox SET decided_at = {now}, input = '[]', turn_id = $2 WHERE seq = $1`)

// repeat decides a row whose key was used: it leads to the first input with that
// key. If it was cancelled, so is that input.
func repeat(ctx context.Context, t Tx, thread string, r inboxRow) (store.Submitted, error) {
	first, seen, err := submitted(ctx, t, thread, r.key)
	if err == nil && !seen {
		err = fmt.Errorf("the key of submit %s was used, and nothing has it", r.id)
	}
	if err != nil {
		return first, err
	}
	first.ID = r.id
	if _, err := do(ctx, t, leadTo, r.seq, first.Turn.ID); err != nil || !r.cancelled {
		return first, err
	}
	running, err := CancelInput(ctx, t, thread, r.id)
	if taken := (*store.SteerTakenError)(nil); errors.As(err, &taken) {
		return first, nil // too late, and there is nobody to tell
	}
	if len(running) > 0 {
		first.Running = &running[0]
	}
	if !first.Steered && !first.Turn.Status.Ended() {
		first.Turn.CancelRequested = true
	}
	return first, err
}
