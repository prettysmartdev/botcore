package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// fenced is one transaction that has the thread's row locked under a
// matching epoch and owner. Everything it changes is safe until the commit.
// Only its Append stores events, and only Store.fenced makes one, in a
// transaction that has the feed's lock.
type fenced struct {
	*txn
	thread model.Thread
	// Whether the thread's children are locked too.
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
	return s.fenced(ctx, l, false, 0, fn)
}

// FencedTree implements store.Store. fn runs at most once: starting over
// because the tree grew, or because somebody has one of the threads, happens
// before it.
//
// Locking a thread gives the transaction an id. From then on it holds every feed
// up, so it shouldn't wait for the next thread. If it can't have all of them in a
// moment, it lets go of everything, and waitForTree waits in its place.
//
// But where others want the same threads all the time, somebody else has them
// again by the next try. So each try waits longer, and after treeTries one keeps
// its place in the line for as long as any other transaction would. The feeds
// wait for that one: late events do less harm than a result that isn't stored
// before the lease is over.
func (s *Store) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	until := time.Now().Add(s.treeTries)
	for wait := s.brief; ; wait *= 2 {
		err := s.fenced(ctx, l, true, max(min(wait, time.Until(until)), 0), fn)
		if errors.Is(err, errHeld) {
			err = errGrew // start over
			if left := time.Until(until); left > 0 {
				if e := s.waitForTree(ctx, l, left); e != nil {
					err = e
				}
			}
		}
		if !errors.Is(err, errGrew) {
			return err
		}
	}
}

// errHeld says that another transaction has a thread that FencedTree needs.
var errHeld = errors.New("a thread of the tree is locked")

// waitForTree waits until nobody has the thread or a child of it locked, or for
// about as long as it is told to, in a transaction that stores no events. No feed
// waits for that one.
func (s *Store) waitForTree(ctx context.Context, l model.Lease, most time.Duration) error {
	err := s.inTx(ctx, func(t *txn) error {
		if _, err := t.Exec(ctx, fmt.Sprintf(`SET LOCAL statement_timeout = %d`, max(most.Milliseconds(), 1))); err != nil {
			return err
		}
		_, _, err := lockOwn(ctx, t, l, true)
		return err
	})
	if waitedTooLong(ctx, err) {
		return nil
	}
	return err
}

// waitedTooLong reports whether the server ended a statement because of a limit
// on waiting for locks or on the statement.
func waitedTooLong(ctx context.Context, err error) bool {
	var pg *pgconn.PgError
	return ctx.Err() == nil && errors.As(err, &pg) && (isLockTimeout(err) || pg.Code == "57014")
}

// lockOwn locks the lease's thread and, with tree, its children before it.
func lockOwn(ctx context.Context, t *txn, l model.Lease, tree bool) (model.Thread, []string, error) {
	var children []string
	if tree {
		rows, err := t.Query(ctx, `SELECT id::text FROM threads WHERE parent_id = $1 ORDER BY id FOR UPDATE`, l.Thread)
		if err != nil {
			return model.Thread{}, nil, err
		}
		if children, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
			return model.Thread{}, nil, err
		}
	}
	// The lease's time is not checked: an owner whose lease ran out may
	// go on writing until somebody else claims the thread.
	thread, err := scanThread(t.QueryRow(ctx, `SELECT `+threadCols+` FROM threads
		WHERE id = $1 AND epoch = $2 AND owner = $3 FOR UPDATE`, l.Thread, l.Epoch, l.Owner))
	if errors.Is(err, pgx.ErrNoRows) {
		err = leaseLost(l)
	}
	return thread, children, err
}

// fenced is one try of Fenced or FencedTree. It gives up with errHeld if it can't
// have the threads of a tree in about the time brief. 0 is no such limit.
func (s *Store) fenced(ctx context.Context, l model.Lease, tree bool, brief time.Duration, fn func(store.Fenced) error) error {
	if !isID(l.Thread) {
		return leaseLost(l)
	}
	begin := s.begins.feed
	if brief > 0 {
		begin += ";\n	" + limitLocks(brief)
	}
	return s.inTxOf(ctx, pgx.TxOptions{BeginQuery: begin}, func(t *txn) error {
		thread, children, err := lockOwn(ctx, t, l, tree)
		if brief > 0 && waitedTooLong(ctx, err) {
			return errHeld
		}
		if err != nil {
			return err
		}
		if tree {
			// Another call of the same owner may have spawned a child
			// before we had the thread. Now none can. What follows may take
			// as long as in any other transaction.
			var grew bool
			limit := `current_setting('statement_timeout')`
			if brief > 0 {
				limit = `current_setting('botcore.statement_timeout')`
			}
			if err := t.QueryRow(ctx, `SELECT EXISTS (SELECT FROM threads
				WHERE parent_id = $1 AND id <> ALL ($2::text[]::uuid[])),
				set_config('statement_timeout', `+limit+`, true)`, l.Thread, children).Scan(&grew, nil); err != nil {
				if brief > 0 && waitedTooLong(ctx, err) {
					return errHeld
				}
				return err
			}
			if grew {
				return errGrew
			}
		}
		return fn(&fenced{txn: t, thread: thread, tree: tree})
	})
}

func leaseLost(l model.Lease) error {
	return fmt.Errorf("%w: %q no longer holds thread %q at epoch %d", model.ErrLeaseLost, l.Owner, l.Thread, l.Epoch)
}

// Thread implements store.Fenced.
func (f *fenced) Thread() model.Thread { return f.thread }

// HeadTurn implements store.Fenced.
func (f *fenced) HeadTurn(ctx context.Context) (*model.Turn, error) {
	t, err := scanTurn(f.QueryRow(ctx, `SELECT `+turnCols+` FROM turns
		WHERE thread_id = $1 AND `+openTurn+` `+headOrder, f.thread.ID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// Turn implements store.Fenced.
func (f *fenced) Turn(ctx context.Context, id string) (model.Turn, error) {
	if !isID(id) {
		return model.Turn{}, f.noTurn(id)
	}
	t, err := scanTurn(f.QueryRow(ctx, `SELECT `+turnCols+` FROM turns WHERE id = $1 AND thread_id = $2`, id, f.thread.ID))
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Turn{}, f.noTurn(id)
	}
	if err != nil {
		return model.Turn{}, err
	}
	f.own = t.ID
	return t, nil
}

// CancelledTurns implements store.Fenced.
func (f *fenced) CancelledTurns(ctx context.Context) ([]model.Turn, error) {
	rows, err := f.Query(ctx, `SELECT `+turnCols+` FROM turns
		WHERE thread_id = $1 AND status = 'queued' AND cancel_requested ORDER BY n`, f.thread.ID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.Turn, error) { return scanTurn(row) })
}

func (f *fenced) noTurn(id string) error {
	return fmt.Errorf("%w: thread %s has no turn %q", model.ErrNotFound, f.thread.ID, id)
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
	var attempts int
	err := f.QueryRow(ctx, `UPDATE turns SET status = 'running', attempts = attempts + 1,
			runtime_version = $2, can_park = $3, can_steer = $4, epoch = $5,
			started_at = coalesce(started_at, clock_timestamp())
		WHERE id = $1 AND `+openTurn+` RETURNING attempts`,
		turn, runtimeVersion, caps.Park, caps.Steer, f.thread.Epoch).Scan(&attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, f.refused(ctx, turn, "started")
	}
	if isUnique(err, "turns_one_active") {
		return 0, fmt.Errorf("%w: turn %s can't start while another turn of thread %s is running or parked",
			model.ErrInvalid, turn, f.thread.ID)
	}
	if err != nil {
		return 0, err
	}
	// Ready, so that the thread is claimable if this runner dies.
	_, err = f.Exec(ctx, `UPDATE threads SET idle = false, ready_at = coalesce(ready_at, clock_timestamp())
		WHERE id = $1`, f.thread.ID)
	return attempts, err
}

// UnstartTurn implements store.Fenced.
func (f *fenced) UnstartTurn(ctx context.Context, turn string) (int, error) {
	if !isID(turn) {
		return 0, nil
	}
	var undone int
	err := f.QueryRow(ctx, `UPDATE turns SET status = 'queued', attempts = attempts - 1, epoch = 0,
			runtime_version = CASE WHEN attempts > 1 THEN runtime_version ELSE '' END,
			started_at = CASE WHEN attempts > 1 THEN started_at END
		WHERE id = $1 AND thread_id = $2 AND status = 'running' AND epoch = $3
		  AND NOT EXISTS (SELECT FROM steps WHERE turn_id = turns.id)
		RETURNING attempts + 1`, turn, f.thread.ID, f.thread.Epoch).Scan(&undone)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return undone, err
}

// ParkTurn implements store.Fenced.
func (f *fenced) ParkTurn(ctx context.Context, turn string) error {
	if err := f.check(ctx, turn); err != nil {
		return err
	}
	tag, err := f.Exec(ctx, `UPDATE turns SET status = 'parked', attempts = 0, resume = false
		WHERE id = $1 AND status = 'running'`, turn)
	if err == nil && tag.RowsAffected() == 0 {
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
	if err := f.checkJSON(result); err != nil {
		return err
	}
	tag, err := f.Exec(ctx, `UPDATE turns SET status = $2, result = $3, error = $4, ended_at = clock_timestamp()
		WHERE id = $1 AND `+openTurn, turn, string(status), jsonArg(result), errMsg)
	if err == nil && tag.RowsAffected() == 0 {
		return f.refused(ctx, turn, "ended again")
	}
	return err
}

// Step implements store.Fenced.
func (f *fenced) Step(ctx context.Context, turn, key string) (*model.Step, error) {
	if err := f.check(ctx, turn); err != nil {
		return nil, err
	}
	s := model.Step{TurnID: turn, Key: key}
	err := f.QueryRow(ctx, `SELECT kind, effect, state, attempts, epoch, text_end, value, error
		FROM steps WHERE turn_id = $1 AND key = $2`, turn, key).
		Scan(&s.Kind, &s.Effect, &s.State, &s.Attempts, &s.Epoch, &s.TextEnd, (*[]byte)(&s.Value), &s.Error)
	if errors.Is(err, pgx.ErrNoRows) {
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
	if err := f.checkJSON(s.Value); err != nil {
		return err
	}
	_, err := f.Exec(ctx, `INSERT INTO steps (turn_id, key, kind, effect, state, attempts, epoch, text_end, value, error)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (turn_id, key) DO UPDATE SET kind = excluded.kind, effect = excluded.effect,
			state = excluded.state, attempts = excluded.attempts, epoch = excluded.epoch,
			text_end = excluded.text_end, value = excluded.value, error = excluded.error`,
		s.TurnID, s.Key, string(s.Kind), int16(s.Effect), string(s.State), s.Attempts, s.Epoch, s.TextEnd, jsonArg(s.Value), s.Error)
	return err
}

// StepAge implements store.Fenced.
func (f *fenced) StepAge(ctx context.Context, turn, key string) (time.Duration, error) {
	if err := f.check(ctx, turn); err != nil {
		return 0, err
	}
	var us int64
	err := f.QueryRow(ctx, `SELECT (extract(epoch FROM clock_timestamp() - created_at) * 1000000)::bigint
		FROM steps WHERE turn_id = $1 AND key = $2`, turn, key).Scan(&us)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("%w: turn %s has no step %q", model.ErrNotFound, turn, key)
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
	types, ids, data := make([]string, len(events)), make([]string, len(events)), make([]*string, len(events))
	for i, e := range events {
		if err := f.checkJSON(e.Data); err != nil {
			return 0, err
		}
		types[i], ids[i], data[i] = e.Type, e.ID, jsonArg(e.Data)
	}
	// The numbers come from the locked row and go back to it in the same
	// statement, so they have no gaps and nobody else can take them. The place
	// in the feed is this transaction's id, and never before that of the event
	// before: this transaction may have got its id while it waited for the
	// thread. Readers stop at this transaction's id until it has ended, so the
	// higher place is as safe.
	var last int64
	err := f.QueryRow(ctx, `
		WITH t AS (
			UPDATE threads SET last_seq = last_seq + $4::bigint,
				log_pos = greatest(log_pos, pg_current_xact_id()::text::bigint + (SELECT pos_offset FROM feed))
			WHERE id = $1 RETURNING id, last_seq, log_pos, tenant
		), added AS (
			INSERT INTO events (thread_id, seq, pos, tenant, turn_id, step_key, type, id, data)
			SELECT t.id, t.last_seq - $4::bigint + e.n, t.log_pos, t.tenant, $2::uuid, $3, e.type, e.id, e.data::jsonb
			FROM t, unnest($5::text[], $6::text[], $7::text[]) WITH ORDINALITY AS e (type, id, data, n)
		)
		SELECT last_seq FROM t`,
		f.thread.ID, nullable(turn), stepKey, len(events), types, ids, data).Scan(&last)
	return last, err
}

// SaveRefs implements store.Fenced.
func (f *fenced) SaveRefs(ctx context.Context, refs map[string]string) error {
	return saveRefs(ctx, f.txn, f.thread.ID, refs)
}

// Refs implements store.Fenced. A ref from the bot has log position 0.
func (f *fenced) Refs(ctx context.Context) (map[string]model.Ref, error) {
	defaults := map[string]string{}
	err := f.QueryRow(ctx, `SELECT b.refs FROM threads t
		JOIN bots b ON b.name = t.bot_name AND b.version = t.bot_version
		WHERE t.id = $1`, f.thread.ID).Scan(&defaults)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	refs := map[string]model.Ref{}
	for k, v := range defaults {
		refs[k] = model.Ref{Value: v}
	}
	rows, err := f.Query(ctx, `SELECT key, value, seq FROM refs WHERE thread_id = $1`, f.thread.ID)
	if err != nil {
		return nil, err
	}
	var key string
	var r model.Ref
	if _, err := pgx.ForEachRow(rows, []any{&key, &r.Value, &r.Seq}, func() error {
		refs[key] = r
		return nil
	}); err != nil {
		return nil, err
	}
	return refs, nil
}

// Outbox implements store.Fenced.
func (f *fenced) Outbox(ctx context.Context, turn string, jobs []model.OutboxJob) error {
	if err := f.check(ctx, turn); err != nil {
		return err
	}
	for _, j := range jobs {
		if err := f.checkJSON(j.Data); err != nil {
			return err
		}
		if _, err := f.Exec(ctx, `INSERT INTO outbox (thread_id, turn_id, queue, kind, data)
			VALUES ($1, $2, $3, $4, $5)`, f.thread.ID, turn, j.Queue, j.Kind, jsonArg(j.Data)); err != nil {
			return err
		}
	}
	return nil
}

// TakeAnswer implements store.Fenced. It returns the answer again if it is
// asked again, so a rerun of the same step sees the same answer.
func (f *fenced) TakeAnswer(ctx context.Context, turn, key string) (json.RawMessage, bool, error) {
	if err := f.check(ctx, turn); err != nil {
		return nil, false, err
	}
	var answer []byte
	err := f.QueryRow(ctx, `UPDATE signals SET used_at = coalesce(used_at, clock_timestamp())
		WHERE turn_id = $1 AND key = $2 AND kind = 'answer' RETURNING payload`, turn, key).Scan(&answer)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return answer, true, nil
}

// steers marks the turn's steer signals that nobody took as used, those that
// were cancelled only with all, and
// returns them, oldest first. Their ids are in the order of their submits,
// because a submit holds the thread's lock.
func (f *fenced) steers(ctx context.Context, turn string, all bool) ([]steer, error) {
	if err := f.check(ctx, turn); err != nil {
		return nil, err
	}
	rows, err := f.Query(ctx, `WITH taken AS (
			UPDATE signals SET used_at = clock_timestamp()
			WHERE turn_id = $1 AND kind = 'steer' AND used_at IS NULL AND (NOT cancelled OR $2)
			RETURNING id, key, payload, cancelled, submit_id
		) SELECT key, payload, cancelled, coalesce(submit_id::text, '') FROM taken ORDER BY id`, turn, all)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (steer, error) {
		var s steer
		err := row.Scan(&s.key, &s.input, &s.cancelled, &s.id)
		return s, err
	})
}

type steer struct {
	key       string
	input     []model.Message
	cancelled bool
	id        string // of the turn that it becomes, if its submit has named one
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
			if _, err := f.Exec(ctx, `UPDATE inbox SET turn_id = $1 WHERE thread_id = $2 AND key = $3 AND turn_id = $4 AND decided_at IS NOT NULL`,
				t.ID, f.thread.ID, s.key, turn); err != nil {
				return err
			}
		}
		if s.cancelled {
			if _, err := f.Exec(ctx, `UPDATE turns SET cancel_requested = true WHERE id = $1`, t.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

// Settled implements store.Fenced.
func (f *fenced) Settled(ctx context.Context) error {
	_, err := f.Exec(ctx, `UPDATE threads SET settle = EXISTS (SELECT FROM turns
		WHERE thread_id = $1 AND `+openTurn+` AND cancel_requested) WHERE id = $1`, f.thread.ID)
	return err
}

// Idle implements store.Fenced.
func (f *fenced) Idle(ctx context.Context) (idle bool, err error) {
	err = f.QueryRow(ctx, `SELECT idle FROM threads WHERE id = $1`, f.thread.ID).Scan(&idle)
	return idle, err
}

// Hold implements store.Fenced.
func (f *fenced) Hold(ctx context.Context, ready bool) error {
	_, err := f.Exec(ctx, `UPDATE threads SET idle = true, settle = false,
			ready_at = CASE WHEN $2::boolean THEN coalesce(CASE WHEN idle THEN ready_at END, clock_timestamp()) END
		WHERE id = $1`, f.thread.ID, ready)
	return err
}

// Extend implements store.Fenced.
func (f *fenced) Extend(ctx context.Context, ttl time.Duration) error {
	_, err := f.Exec(ctx, `UPDATE threads SET lease_until = clock_timestamp() + $2::bigint * interval '1 microsecond'
		WHERE id = $1`, f.thread.ID, ttl.Microseconds())
	return err
}

// Release implements store.Fenced.
func (f *fenced) Release(ctx context.Context, ready bool) error {
	err := f.QueryRow(ctx, `UPDATE threads SET owner = NULL, lease_until = NULL, idle = false, settle = o.cancelled,
			ready_at = CASE WHEN $2::boolean OR o.cancelled OR o.resumed THEN clock_timestamp() END
		FROM (SELECT coalesce(bool_or(cancel_requested), false) AS cancelled,
				coalesce(bool_or(status = 'parked' AND resume), false) AS resumed
			FROM turns WHERE thread_id = $1 AND `+openTurn+`) o
		WHERE id = $1 RETURNING ready_at IS NOT NULL`, f.thread.ID, ready).Scan(&ready)
	if err == nil && ready {
		f.wake(f.thread.ID, f.thread.Scope.Tenant())
	}
	return err
}
