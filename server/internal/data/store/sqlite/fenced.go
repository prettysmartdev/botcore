package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// fenced is one transaction that has found the thread under a matching
// epoch and owner. It holds the write lock, so that stays true until the
// commit.
type fenced struct {
	*txn
	thread model.Thread
	// Whether it came from FencedTree. It makes no difference here, and is
	// checked so that a caller which works on SQLite works on Postgres.
	tree bool
	// The last turn found to belong to the thread. A turn never moves, so
	// one check for a run of calls is enough.
	own string
	// Whether CancelChildren has cancelled a turn that a runner has.
	cancelled bool
}

var _ store.Fenced = (*fenced)(nil)

// Fenced implements store.Store.
func (s *Store) Fenced(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.fenced(ctx, l, false, fn)
}

// FencedTree implements store.Store.
func (s *Store) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.fenced(ctx, l, true, fn)
}

func (s *Store) fenced(ctx context.Context, l model.Lease, tree bool, fn func(store.Fenced) error) error {
	return s.inTx(ctx, func(t *txn) error {
		// The lease's time is not checked: an owner whose lease ran out may
		// go on writing until somebody else claims the thread.
		thread, err := t.getThread(ctx, `SELECT `+threadCols+` FROM threads
			WHERE id = $1 AND epoch = $2 AND owner = $3`, ident(l.Thread), l.Epoch, l.Owner)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: %q no longer holds thread %q at epoch %d", model.ErrLeaseLost, l.Owner, l.Thread, l.Epoch)
		}
		if err != nil {
			return err
		}
		return fn(&fenced{txn: t, thread: thread, tree: tree})
	})
}

// Thread implements store.Fenced.
func (f *fenced) Thread() model.Thread { return f.thread }

// HeadTurn implements store.Fenced.
func (f *fenced) HeadTurn(ctx context.Context) (*model.Turn, error) {
	t, err := f.getTurn(ctx, `SELECT `+turnCols+` FROM turns
		WHERE thread_id = $1 AND `+openTurn+` `+headOrder, f.thread.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// Turn implements store.Fenced.
func (f *fenced) Turn(ctx context.Context, id string) (model.Turn, error) {
	t, err := f.getTurn(ctx, `SELECT `+turnCols+` FROM turns WHERE id = $1 AND thread_id = $2`, ident(id), f.thread.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Turn{}, fmt.Errorf("%w: thread %s has no turn %q", model.ErrNotFound, f.thread.ID, id)
	}
	if err != nil {
		return model.Turn{}, err
	}
	f.own = t.ID
	return t, nil
}

// CancelledTurns implements store.Fenced.
func (f *fenced) CancelledTurns(ctx context.Context) ([]model.Turn, error) {
	return f.eachTurn(ctx, `SELECT `+turnCols+` FROM turns
		WHERE thread_id = $1 AND status = 'queued' AND cancel_requested ORDER BY n`, f.thread.ID)
}

// check refuses a turn that is not the thread's.
func (f *fenced) check(ctx context.Context, turn string) error {
	if turn != "" && turn == f.own {
		return nil
	}
	_, err := f.Turn(ctx, turn)
	return err
}

// refused explains why an update of a turn's status found no row.
func (f *fenced) refused(ctx context.Context, turn, what string) error {
	t, err := f.Turn(ctx, turn)
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: turn %s is %s, so it can't be %s", model.ErrInvalid, turn, t.Status, what)
}

// StartTurn implements store.Fenced.
func (f *fenced) StartTurn(ctx context.Context, turn, runtimeVersion string, caps model.Capabilities) (int, error) {
	if err := f.check(ctx, turn); err != nil {
		return 0, err
	}
	var other bool
	if err := f.get(ctx, []any{&other}, `SELECT EXISTS (SELECT 1 FROM turns
		WHERE thread_id = $1 AND id <> $2 AND status IN ('running', 'parked'))`, f.thread.ID, turn); err != nil {
		return 0, err
	}
	if other {
		return 0, fmt.Errorf("%w: turn %s can't start while another turn of thread %s is running or parked",
			model.ErrInvalid, turn, f.thread.ID)
	}
	var attempts int
	err := f.get(ctx, []any{&attempts}, `UPDATE turns SET status = 'running', attempts = attempts + 1,
			runtime_version = $2, can_park = $3, can_steer = $4, epoch = $5,
			started_at = coalesce(started_at, :now)
		WHERE id = $1 AND `+openTurn+` RETURNING attempts`,
		turn, runtimeVersion, caps.Park, caps.Steer, f.thread.Epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, f.refused(ctx, turn, "started")
	}
	if err != nil {
		return 0, err
	}
	// Ready, so that the thread is claimable if this runner dies.
	_, err = f.exec(ctx, `UPDATE threads SET idle = 0, ready_at = coalesce(ready_at, :now) WHERE id = $1`, f.thread.ID)
	return attempts, err
}

// UnstartTurn implements store.Fenced.
func (f *fenced) UnstartTurn(ctx context.Context, turn string) (int, error) {
	var undone int
	err := f.get(ctx, []any{&undone}, `UPDATE turns SET status = 'queued', attempts = attempts - 1, epoch = 0,
			runtime_version = CASE WHEN attempts > 1 THEN runtime_version ELSE '' END,
			started_at = CASE WHEN attempts > 1 THEN started_at END
		WHERE id = $1 AND thread_id = $2 AND status = 'running' AND epoch = $3
		  AND NOT EXISTS (SELECT 1 FROM steps WHERE turn_id = turns.id)
		RETURNING attempts + 1`, ident(turn), f.thread.ID, f.thread.Epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return undone, err
}

// ParkTurn implements store.Fenced.
func (f *fenced) ParkTurn(ctx context.Context, turn string) error {
	if err := f.check(ctx, turn); err != nil {
		return err
	}
	n, err := f.exec(ctx, `UPDATE turns SET status = 'parked', attempts = 0, resume = 0
		WHERE id = $1 AND status = 'running'`, turn)
	if err == nil && n == 0 {
		return f.refused(ctx, turn, "parked")
	}
	return err
}

// EndTurn implements store.Fenced.
func (f *fenced) EndTurn(ctx context.Context, turn string, status model.TurnStatus, result json.RawMessage, errMsg string) error {
	if !status.Ended() {
		return fmt.Errorf("%w: %q is not a status a turn can end with", model.ErrInvalid, status)
	}
	if err := f.check(ctx, turn); err != nil {
		return err
	}
	n, err := f.exec(ctx, `UPDATE turns SET status = $2, result = $3, error = $4, ended_at = :now
		WHERE id = $1 AND `+openTurn, turn, string(status), raw(result), errMsg)
	if err == nil && n == 0 {
		return f.refused(ctx, turn, "ended again")
	}
	return err
}

// Step implements store.Fenced.
func (f *fenced) Step(ctx context.Context, turn, stepKey string) (*model.Step, error) {
	if err := f.check(ctx, turn); err != nil {
		return nil, err
	}
	s := model.Step{TurnID: turn, Key: stepKey}
	err := f.get(ctx, []any{&s.Kind, &s.Effect, &s.State, &s.Attempts, &s.Epoch, &s.TextEnd, fromJSON{&s.Value}, &s.Error},
		`SELECT kind, effect, state, attempts, epoch, text_end, value, error
		FROM steps WHERE turn_id = $1 AND key = $2`, turn, stepKey)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &s, nil
}

// PutStep implements store.Fenced.
func (f *fenced) PutStep(ctx context.Context, s model.Step) error {
	if err := f.check(ctx, s.TurnID); err != nil {
		return err
	}
	_, err := f.exec(ctx, `INSERT INTO steps (turn_id, key, kind, effect, state, attempts, epoch, text_end, value, error, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, :now)
		ON CONFLICT (turn_id, key) DO UPDATE SET kind = excluded.kind, effect = excluded.effect,
			state = excluded.state, attempts = excluded.attempts, epoch = excluded.epoch,
			text_end = excluded.text_end, value = excluded.value, error = excluded.error`,
		s.TurnID, key(s.Key), string(s.Kind), int(s.Effect), string(s.State), s.Attempts, s.Epoch, s.TextEnd, raw(s.Value), s.Error)
	return err
}

// StepAge implements store.Fenced.
func (f *fenced) StepAge(ctx context.Context, turn, stepKey string) (time.Duration, error) {
	if err := f.check(ctx, turn); err != nil {
		return 0, err
	}
	var us int64
	err := f.get(ctx, []any{&us}, `SELECT :now - created_at FROM steps WHERE turn_id = $1 AND key = $2`, turn, stepKey)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("%w: turn %s has no step %q", model.ErrNotFound, turn, stepKey)
	}
	return time.Duration(us) * time.Microsecond, err
}

// Append implements store.Fenced. An empty turn is allowed, for an event
// that belongs to the thread as a whole.
func (f *fenced) Append(ctx context.Context, turn, stepKey string, events ...model.NewEvent) (int64, error) {
	if turn != "" {
		if err := f.check(ctx, turn); err != nil {
			return 0, err
		}
	}
	var last int64
	if err := f.get(ctx, []any{&last}, `UPDATE threads SET last_seq = last_seq + $2 WHERE id = $1 RETURNING last_seq`,
		f.thread.ID, len(events)); err != nil {
		return 0, err
	}
	for i, e := range events {
		if _, err := f.exec(ctx, `INSERT INTO events (thread_id, seq, tenant, turn_id, step_key, type, id, data, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, :now)`, f.thread.ID, last-int64(len(events)-1-i),
			f.thread.Scope.Tenant(), optional{key(turn)}, stepKey, e.Type, e.ID, raw(e.Data)); err != nil {
			return 0, err
		}
		f.did.Events = true
	}
	return last, nil
}

// SaveRefs implements store.Fenced.
func (f *fenced) SaveRefs(ctx context.Context, refs map[string]string) error {
	return f.saveRefs(ctx, f.thread.ID, refs)
}

// Refs implements store.Fenced.
func (f *fenced) Refs(ctx context.Context) (map[string]model.Ref, error) {
	return f.refs(ctx, f.thread.ID)
}

// Outbox implements store.Fenced.
func (f *fenced) Outbox(ctx context.Context, turn string, jobs []model.OutboxJob) error {
	if err := f.check(ctx, turn); err != nil {
		return err
	}
	for _, j := range jobs {
		if _, err := f.exec(ctx, `INSERT INTO outbox (job_id, thread_id, turn_id, queue, kind, data, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, :now)`, newID(), f.thread.ID, turn, j.Queue, j.Kind, raw(j.Data)); err != nil {
			return err
		}
		f.did.Job(j.Queue)
	}
	return nil
}

// TakeAnswer implements store.Fenced. It returns the answer again if it is
// asked again, so a rerun of the same step sees the same answer.
func (f *fenced) TakeAnswer(ctx context.Context, turn, question string) (json.RawMessage, bool, error) {
	if err := f.check(ctx, turn); err != nil {
		return nil, false, err
	}
	var answer json.RawMessage
	err := f.get(ctx, []any{fromJSON{&answer}}, `UPDATE signals SET used_at = coalesce(used_at, :now)
		WHERE turn_id = $1 AND key = $2 AND kind = 'answer' RETURNING payload`, turn, question)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return answer, true, nil
}

type steer struct {
	key       string
	input     []model.Message
	cancelled bool
	id        string // of the turn that it becomes, if its submit has named one
}

// steers marks the turn's steer signals that nobody took as used, those that
// were cancelled only with all, and
// returns them, oldest first.
func (f *fenced) steers(ctx context.Context, turn string, all bool) ([]steer, error) {
	if err := f.check(ctx, turn); err != nil {
		return nil, err
	}
	const waiting = ` turn_id = $1 AND kind = 'steer' AND used_at IS NULL AND (NOT cancelled OR $2)`
	var out []steer
	var s steer
	if err := f.each(ctx, []any{&s.key, fromJSON{&s.input}, &s.cancelled, &s.id}, func() { out = append(out, s) },
		`SELECT key, payload, cancelled, coalesce(submit_id, '') FROM signals WHERE`+waiting+` ORDER BY id`, turn, all); err != nil {
		return nil, err
	}
	_, err := f.exec(ctx, `UPDATE signals SET used_at = :now WHERE`+waiting, turn, all)
	return out, err
}

// TakeSteer implements store.Fenced.
func (f *fenced) TakeSteer(ctx context.Context, turn string) ([]model.Message, error) {
	taken, err := f.steers(ctx, turn, false)
	var out []model.Message
	for _, s := range taken {
		out = append(out, s.input...)
	}
	return out, err
}

// RequeueSteer implements store.Fenced.
func (f *fenced) RequeueSteer(ctx context.Context, turn string) error {
	left, err := f.steers(ctx, turn, true)
	if err != nil {
		return err
	}
	for _, s := range left {
		t, err := f.queueTurn(ctx, f.thread.ID, s.id, s.input, s.key)
		if err != nil {
			return err
		}
		if s.key != "" {
			// Repeats from the inbox lead to where the input is.
			if _, err := f.exec(ctx, `UPDATE inbox SET turn_id = $1 WHERE thread_id = $2 AND key = $3 AND turn_id = $4 AND decided_at IS NOT NULL`,
				t.ID, f.thread.ID, s.key, turn); err != nil {
				return err
			}
		}
		if s.cancelled {
			if _, err := f.exec(ctx, `UPDATE turns SET cancel_requested = 1 WHERE id = $1`, t.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

// Settled implements store.Fenced.
func (f *fenced) Settled(ctx context.Context) error {
	_, err := f.exec(ctx, `UPDATE threads SET settle = EXISTS (SELECT 1 FROM turns
		WHERE thread_id = $1 AND `+openTurn+` AND cancel_requested) WHERE id = $1`, f.thread.ID)
	return err
}

// Idle implements store.Fenced.
func (f *fenced) Idle(ctx context.Context) (idle bool, err error) {
	err = f.get(ctx, []any{&idle}, `SELECT idle FROM threads WHERE id = $1`, f.thread.ID)
	return idle, err
}

// Hold implements store.Fenced.
func (f *fenced) Hold(ctx context.Context, ready bool) error {
	_, err := f.exec(ctx, `UPDATE threads SET idle = 1, settle = 0,
			ready_at = CASE WHEN $2 THEN coalesce(CASE WHEN idle THEN ready_at END, :now) END
		WHERE id = $1`, f.thread.ID, ready)
	return err
}

// Extend implements store.Fenced.
func (f *fenced) Extend(ctx context.Context, ttl time.Duration) error {
	f.clock.leases(ttl)
	_, err := f.exec(ctx, `UPDATE threads SET lease_until = :now + $2 WHERE id = $1`, f.thread.ID, ttl.Microseconds())
	return err
}

// Release implements store.Fenced.
func (f *fenced) Release(ctx context.Context, ready bool) error {
	err := f.get(ctx, []any{&ready}, `UPDATE threads SET owner = NULL, lease_until = NULL, idle = 0, settle = o.cancelled,
			ready_at = CASE WHEN $2 OR o.cancelled OR o.resumed THEN :now END
		FROM (SELECT coalesce(max(cancel_requested), 0) AS cancelled,
				coalesce(max(status = 'parked' AND resume), 0) AS resumed
			FROM turns WHERE thread_id = $1 AND `+openTurn+`) o
		WHERE id = $1 RETURNING ready_at IS NOT NULL`, f.thread.ID, ready)
	if err == nil && ready {
		f.did.Wake(f.thread.ID, f.thread.Scope.Tenant())
	}
	return err
}
