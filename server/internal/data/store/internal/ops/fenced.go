package ops

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Fenced is store.Fenced but for Append, on a transaction that has the thread's row
// locked under a matching epoch and owner. Everything it changes is safe until the
// commit. It locks no thread itself.
type Fenced struct {
	t      Tx
	thread model.Thread
	// The last turn found to belong to the thread. A turn never moves, so one check
	// for a run of calls is enough.
	own string
	// family is nil unless the thread's parent and its children with unfinished turns
	// are locked too. It lists the locked threads, these children among them.
	family func(context.Context) ([]string, error)
}

// NewFenced is for a transaction that has the thread locked. family is nil, or for
// store.FencedTree lists the locked threads: what isn't locked can't be written to.
func NewFenced(t Tx, thread model.Thread, family func(context.Context) ([]string, error)) *Fenced {
	return &Fenced{t: t, thread: thread, family: family}
}

// Thread implements store.Fenced.
func (f *Fenced) Thread() model.Thread { return f.thread }

var headTurn = SQL(`SELECT ` + turnCols + ` FROM turns WHERE thread_id = $1 AND ` + OpenTurn + ` ` + HeadOrder)

// HeadTurn implements store.Fenced.
func (f *Fenced) HeadTurn(ctx context.Context) (*model.Turn, error) {
	t, err := readTurn(ctx, f.t, headTurn, f.thread.ID)
	if errors.Is(err, ErrNoRow) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

var ownTurn = SQL(`SELECT ` + turnCols + ` FROM turns WHERE id = $1 AND thread_id = $2`)

// Turn implements store.Fenced.
func (f *Fenced) Turn(ctx context.Context, id string) (model.Turn, error) {
	t, err := readTurn(ctx, f.t, ownTurn, Ident(id), f.thread.ID)
	if errors.Is(err, ErrNoRow) {
		return model.Turn{}, fmt.Errorf("%w: thread %s has no turn %q", model.ErrNotFound, f.thread.ID, id)
	}
	if err != nil {
		return model.Turn{}, err
	}
	f.own = t.ID
	return t, nil
}

var cancelledTurns = SQL(`SELECT ` + turnCols + ` FROM turns
	WHERE thread_id = $1 AND status = 'queued' AND cancel_requested ORDER BY n`)

// CancelledTurns implements store.Fenced.
func (f *Fenced) CancelledTurns(ctx context.Context) ([]model.Turn, error) {
	var out []model.Turn
	var t model.Turn
	err := each(ctx, f.t, turnDst(&t), func() { out = append(out, t) }, cancelledTurns, f.thread.ID)
	return out, err
}

// Check refuses a turn that is not the thread's.
func (f *Fenced) Check(ctx context.Context, turn string) error {
	if turn != "" && turn == f.own {
		return nil
	}
	_, err := f.Turn(ctx, turn)
	return err
}

// refused explains why an update of a turn's status found no row.
func (f *Fenced) refused(ctx context.Context, turn, what string) error {
	t, err := f.Turn(ctx, turn)
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: turn %s is %s, so it can't be %s", model.ErrInvalid, turn, t.Status, what)
}

var (
	startTurn = SQL(`UPDATE turns SET status = 'running', attempts = attempts + 1,
			runtime_version = $2, can_park = $3, can_steer = $4, epoch = $5,
			started_at = coalesce(started_at, {began})
		WHERE id = $1 AND ` + isOpen + ` RETURNING attempts, started_at = {began}, created_at, started_at, ` + trace)
	// Ready, so that the thread is claimable if this runner dies.
	startThread = SQL(`UPDATE threads SET idle = FALSE, ready_at = coalesce(ready_at, {now}) WHERE id = $1`)
)

// StartTurn implements store.Fenced.
func (f *Fenced) StartTurn(ctx context.Context, turn, runtimeVersion string, caps model.Capabilities) (out store.Start, err error) {
	if err := f.Check(ctx, turn); err != nil {
		return out, err
	}
	c := store.TurnChange{Turn: turn, Status: model.TurnRunning}
	// started_at is the statement's own time if it is this one that wrote it.
	err = get(ctx, f.t, []any{&out.Attempt, &out.First, Time{&out.QueuedAt}, Time{&out.StartedAt}, &c.Trace}, startTurn, turn, runtimeVersion, caps.Park, caps.Steer, f.thread.Epoch)
	if errors.Is(err, ErrNoRow) {
		return out, f.refused(ctx, turn, "started")
	}
	if f.t.Dialect().IsUnique(err, OneActiveTurn) {
		return out, fmt.Errorf("%w: turn %s can't start while another turn of thread %s is running or parked",
			model.ErrInvalid, turn, f.thread.ID)
	}
	if err != nil {
		return out, err
	}
	if _, err = do(ctx, f.t, startThread, f.thread.ID); err != nil {
		return out, err
	}
	c.Start = out
	f.changed(c)
	return out, nil
}

// Changes implements store.Fenced.
func (f *Fenced) Changes() store.Committed { return *f.t.Did() }

// changed notes what became of a turn.
func (f *Fenced) changed(c store.TurnChange) {
	c.Thread = f.thread
	did := f.t.Did()
	did.Turns = append(did.Turns, c)
}

var unstartTurn = SQL(`UPDATE turns SET status = 'queued', attempts = attempts - 1, handbacks = handbacks + 1, epoch = 0,
		runtime_version = CASE WHEN attempts > 1 OR ran THEN runtime_version ELSE '' END,
		started_at = CASE WHEN attempts > 1 OR ran THEN started_at END
	WHERE id = $1 AND thread_id = $2 AND status = 'running' AND epoch = $3 AND handbacks < $4
	  AND NOT EXISTS (SELECT 1 FROM steps WHERE turn_id = turns.id)
	RETURNING attempts + 1`)

// UnstartTurn implements store.Fenced.
func (f *Fenced) UnstartTurn(ctx context.Context, turn string, most int) (int, error) {
	var undone int
	err := get(ctx, f.t, []any{&undone}, unstartTurn, Ident(turn), f.thread.ID, f.thread.Epoch, most)
	if errors.Is(err, ErrNoRow) {
		return 0, nil
	}
	return undone, err
}

var uncountTurn = SQL(`UPDATE turns SET attempts = attempts - 1, handbacks = handbacks + 1, ran = TRUE, epoch = 0
	WHERE id = $1 AND thread_id = $2 AND status = 'running' AND epoch = $3 AND attempts > 0 AND handbacks < $4`)

// UncountTurn implements store.Fenced.
func (f *Fenced) UncountTurn(ctx context.Context, turn string, most int) error {
	_, err := do(ctx, f.t, uncountTurn, Ident(turn), f.thread.ID, f.thread.Epoch, most)
	return err
}

var parkTurn = SQL(`UPDATE turns SET status = 'parked', attempts = 0, handbacks = 0, resume = FALSE
	WHERE id = $1 AND coalesce(status, '') = 'running' RETURNING ` + trace)

// ParkTurn implements store.Fenced.
func (f *Fenced) ParkTurn(ctx context.Context, turn string) error {
	if err := f.Check(ctx, turn); err != nil {
		return err
	}
	c := store.TurnChange{Turn: turn, Status: model.TurnParked}
	err := get(ctx, f.t, []any{&c.Trace}, parkTurn, turn)
	if errors.Is(err, ErrNoRow) {
		return f.refused(ctx, turn, "parked")
	}
	if err == nil {
		f.changed(c)
	}
	return err
}

var endTurn = SQL(`UPDATE turns SET status = $2, result = $3, error = $4, ended_at = {now}
	WHERE id = $1 AND ` + isOpen + ` RETURNING started_at, ended_at, ` + trace)

// EndTurn implements store.Fenced.
func (f *Fenced) EndTurn(ctx context.Context, turn string, status model.TurnStatus, result json.RawMessage, errMsg string) error {
	if !status.Ended() {
		return fmt.Errorf("%w: %q is not a status a turn can end with", model.ErrInvalid, status)
	}
	if err := f.Check(ctx, turn); err != nil {
		return err
	}
	c := store.TurnChange{Turn: turn, Status: status, ErrorBytes: len(errMsg)}
	var started, ended time.Time
	err := get(ctx, f.t, []any{Time{&started}, Time{&ended}, &c.Trace}, endTurn, turn, string(status), result, errMsg)
	if errors.Is(err, ErrNoRow) {
		return f.refused(ctx, turn, "ended again")
	}
	if err == nil {
		if c.Ran = !started.IsZero(); c.Ran {
			c.Took = ended.Sub(started)
		}
		f.changed(c)
	}
	return err
}

var readStep = SQL(`SELECT kind, effect, state, attempts, epoch, text_end, value, error
	FROM steps WHERE turn_id = $1 AND key = $2`)

// Step implements store.Fenced.
func (f *Fenced) Step(ctx context.Context, turn, key string) (*model.Step, error) {
	if err := f.Check(ctx, turn); err != nil {
		return nil, err
	}
	s := model.Step{TurnID: turn, Key: key}
	err := get(ctx, f.t, []any{&s.Kind, &s.Effect, &s.State, &s.Attempts, &s.Epoch, &s.TextEnd, JSON{&s.Value}, &s.Error},
		readStep, turn, key)
	if errors.Is(err, ErrNoRow) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &s, nil
}

var putStep = SQL(`INSERT INTO steps (turn_id, key, kind, effect, state, attempts, epoch, text_end, value, error, created_at)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, {now})
	ON CONFLICT (turn_id, key) DO UPDATE SET kind = excluded.kind, effect = excluded.effect,
		state = excluded.state, attempts = excluded.attempts, epoch = excluded.epoch,
		text_end = excluded.text_end, value = excluded.value, error = excluded.error`)

// PutStep implements store.Fenced.
func (f *Fenced) PutStep(ctx context.Context, s model.Step) error {
	if err := f.Check(ctx, s.TurnID); err != nil {
		return err
	}
	_, err := do(ctx, f.t, putStep, s.TurnID, Key(s.Key), string(s.Kind), int(s.Effect), string(s.State),
		s.Attempts, s.Epoch, s.TextEnd, s.Value, s.Error)
	return err
}

// StepAge implements store.Fenced.
func (f *Fenced) StepAge(ctx context.Context, turn, key string) (time.Duration, error) {
	if err := f.Check(ctx, turn); err != nil {
		return 0, err
	}
	var us int64
	err := f.t.Get(ctx, []any{&us}, f.t.Dialect().StepAge, turn, key)
	if errors.Is(err, ErrNoRow) {
		return 0, fmt.Errorf("%w: turn %s has no step %q", model.ErrNotFound, turn, key)
	}
	return time.Duration(us) * time.Microsecond, err
}

// SaveRefs implements store.Fenced.
func (f *Fenced) SaveRefs(ctx context.Context, refs map[string]string) error {
	return SaveRefs(ctx, f.t, f.thread.ID, refs)
}

// Refs implements store.Fenced.
func (f *Fenced) Refs(ctx context.Context) (map[string]model.Ref, error) {
	return Refs(ctx, f.t, f.thread.ID)
}

var addJob = SQL(`INSERT INTO outbox (job_id, thread_id, turn_id, queue, kind, data, created_at)
	VALUES ($1, $2, $3, $4, $5, $6, {now})`)

// Outbox implements store.Fenced.
func (f *Fenced) Outbox(ctx context.Context, turn string, jobs []model.OutboxJob) error {
	if err := f.Check(ctx, turn); err != nil {
		return err
	}
	for _, j := range jobs {
		if _, err := do(ctx, f.t, addJob, NewID(), f.thread.ID, turn, j.Queue, j.Kind, j.Data); err != nil {
			return err
		}
		f.t.Did().Job(j.Queue)
	}
	return nil
}

var takeAnswer = SQL(`UPDATE signals SET used_at = coalesce(used_at, {now})
	WHERE turn_id = $1 AND key = $2 AND kind = 'answer' RETURNING payload`)

// TakeAnswer implements store.Fenced. It returns the answer again if it is asked
// again, so a rerun of the same step sees the same answer.
func (f *Fenced) TakeAnswer(ctx context.Context, turn, key string) (json.RawMessage, bool, error) {
	if err := f.Check(ctx, turn); err != nil {
		return nil, false, err
	}
	var answer json.RawMessage
	err := get(ctx, f.t, []any{JSON{&answer}}, takeAnswer, turn, key)
	if errors.Is(err, ErrNoRow) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return answer, true, nil
}

type steer struct {
	signal    int64
	key       string
	input     []model.Message
	cancelled bool
	id        string // of the turn that it becomes, if its submit has named one
	trace     string
}

var takeSteer = SQL(`UPDATE signals SET used_at = {now}
	WHERE turn_id = $1 AND kind = 'steer' AND used_at IS NULL AND (NOT cancelled OR CAST($2 AS boolean))
	RETURNING id, key, payload, cancelled, coalesce(CAST(submit_id AS text), ''), ` + trace)

// steers marks the turn's steer signals that nobody took as used, those that were
// cancelled only with all, and returns them, oldest first. Their ids are in the
// order of their submits, because a submit holds the thread's lock.
func (f *Fenced) steers(ctx context.Context, turn string, all bool) ([]steer, error) {
	if err := f.Check(ctx, turn); err != nil {
		return nil, err
	}
	var out []steer
	var s steer
	err := each(ctx, f.t, []any{&s.signal, &s.key, JSON{&s.input}, &s.cancelled, &s.id, &s.trace}, func() { out = append(out, s) },
		takeSteer, turn, all)
	// RETURNING promises no order.
	slices.SortFunc(out, func(a, b steer) int { return cmp.Compare(a.signal, b.signal) })
	return out, err
}

// TakeSteer implements store.Fenced.
func (f *Fenced) TakeSteer(ctx context.Context, turn string) ([]model.Message, error) {
	taken, err := f.steers(ctx, turn, false)
	var out []model.Message
	for _, s := range taken {
		out = append(out, s.input...)
	}
	return out, err
}

var (
	// Repeats from the inbox lead to where the input is.
	moveRepeats = SQL(`UPDATE inbox SET turn_id = $1
		WHERE thread_id = $2 AND key = $3 AND turn_id = $4 AND decided_at IS NOT NULL`)
	cancelTurn = SQL(`UPDATE turns SET cancel_requested = TRUE WHERE id = $1`)
)

// RequeueSteer implements store.Fenced.
func (f *Fenced) RequeueSteer(ctx context.Context, turn string) error {
	left, err := f.steers(ctx, turn, true)
	if err != nil {
		return err
	}
	for _, s := range left {
		t, err := QueueTurn(ctx, f.t, f.thread.ID, s.id, s.input, s.key, s.trace)
		if err != nil {
			return err
		}
		f.t.Did().Steered++
		if s.key != "" {
			if _, err := do(ctx, f.t, moveRepeats, t.ID, f.thread.ID, s.key, turn); err != nil {
				return err
			}
		}
		if s.cancelled {
			if _, err := do(ctx, f.t, cancelTurn, t.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

var settled = SQL(`UPDATE threads SET settle = EXISTS (SELECT 1 FROM turns
	WHERE thread_id = $1 AND ` + OpenTurn + ` AND cancel_requested) WHERE id = $1`)

// Settled implements store.Fenced.
func (f *Fenced) Settled(ctx context.Context) error {
	_, err := do(ctx, f.t, settled, f.thread.ID)
	return err
}

var isIdle = SQL(`SELECT idle FROM threads WHERE id = $1`)

// Idle implements store.Fenced.
func (f *Fenced) Idle(ctx context.Context) (idle bool, err error) {
	err = get(ctx, f.t, []any{&idle}, isIdle, f.thread.ID)
	return idle, err
}

var keepIdle = SQL(`UPDATE threads SET idle = TRUE, settle = FALSE,
		ready_at = CASE WHEN CAST($2 AS boolean) THEN coalesce(CASE WHEN idle THEN ready_at END, {now}) END
	WHERE id = $1`)

// KeepIdle implements store.Fenced.
func (f *Fenced) KeepIdle(ctx context.Context, ready bool) error {
	_, err := do(ctx, f.t, keepIdle, f.thread.ID, ready)
	return err
}

// Extend implements store.Fenced.
func (f *Fenced) Extend(ctx context.Context, ttl time.Duration) error {
	_, err := f.t.Do(ctx, f.t.Dialect().Extend, f.thread.ID, ttl.Microseconds())
	return err
}

var release = SQL(`UPDATE threads SET owner = NULL, lease_until = NULL, idle = FALSE, settle = o.cancelled,
		ready_at = CASE WHEN CAST($2 AS boolean) OR o.cancelled OR o.resumed THEN {now} END
	FROM (SELECT count(*) FILTER (WHERE cancel_requested) > 0 AS cancelled,
			count(*) FILTER (WHERE status = 'parked' AND resume) > 0 AS resumed
		FROM turns WHERE thread_id = $1 AND ` + OpenTurn + `) o
	WHERE id = $1 RETURNING ready_at IS NOT NULL`)

// Release implements store.Fenced.
func (f *Fenced) Release(ctx context.Context, ready bool) error {
	err := get(ctx, f.t, []any{&ready}, release, f.thread.ID, ready)
	if err == nil && ready {
		f.t.Did().Wake(f.thread.ID, f.thread.Scope.Tenant())
	}
	return err
}
