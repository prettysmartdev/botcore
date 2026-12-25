package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// CreateThread implements store.Store.
func (s *Store) CreateThread(ctx context.Context, n store.NewThread) (model.Thread, error) {
	var out model.Thread
	if n.Scope.Tenant() == "" {
		return out, fmt.Errorf("%w: a thread needs a scope", model.ErrInvalid)
	}
	if n.Runtime == "" && n.Bot == "" {
		return out, fmt.Errorf("%w: a thread needs a runtime or a bot", model.ErrInvalid)
	}
	if n.Labels == nil {
		n.Labels = map[string]string{}
	}
	err := s.inTx(ctx, func(t *txn) error {
		var version *int
		if n.Bot != "" {
			bot, err := readBot(ctx, t, n.Bot, 0)
			if err != nil {
				return err
			}
			version = &bot.Version
			if n.Runtime == "" {
				n.Runtime = bot.Runtime
			}
		}
		var err error
		out, err = scanThread(t.QueryRow(ctx, `WITH new AS MATERIALIZED (SELECT gen_random_uuid() AS id)
			INSERT INTO threads (id, root_id, tenant, scope, labels, runtime, bot_name, bot_version)
			SELECT id, id, $1, $2, $3, $4, $5, $6 FROM new
			RETURNING `+threadCols,
			n.Scope.Tenant(), n.Scope.Path(), n.Labels, n.Runtime, nullable(n.Bot), version))
		return err
	})
	if err != nil {
		return model.Thread{}, err
	}
	return out, nil
}

// Answer implements store.Store.
func (s *Store) Answer(ctx context.Context, thread, turn, key string, answer json.RawMessage) (refused model.AnswerRefusal, err error) {
	if len(answer) == 0 {
		return "", fmt.Errorf("%w: the answer is empty, and it must be JSON", model.ErrInvalid)
	}
	err = s.acquire(ctx, want{rank: callersWrite, line: thread, begin: s.begins.plain}, func(t *txn, _ []model.Thread) error {
		if !isID(turn) {
			return notFound("turn", turn)
		}
		var status model.TurnStatus
		var state model.StepState
		var answered bool
		err := t.QueryRow(ctx, `SELECT t.status, s.state, EXISTS (SELECT FROM signals a WHERE a.turn_id = s.turn_id AND a.kind = 'answer' AND a.key = s.key)
			FROM steps s JOIN turns t ON t.id = s.turn_id
			WHERE s.turn_id = $1 AND s.key = $2 AND s.kind = $3 AND t.thread_id = $4`,
			turn, key, string(model.KindAsk), thread).Scan(&status, &state, &answered)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: turn %s of thread %s has not asked a question %q", model.ErrNotFound, turn, thread, key)
		}
		if err != nil {
			return err
		}
		if refused = store.RefusedAnswer(state, answered, status); refused != "" {
			return nil
		}
		if err := t.checkJSON(answer); err != nil {
			return err
		}
		if _, err := t.Exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload)
			VALUES ($1, $2, 'answer', $3, $4)`, thread, turn, key, jsonArg(answer)); err != nil {
			return err
		}
		return t.resume(ctx, thread)
	})
	return refused, err
}

// Cancel implements store.Store.
func (s *Store) Cancel(ctx context.Context, target store.CancelTarget) ([]store.RunningTurn, error) {
	set := 0
	for _, id := range []string{target.Turn, target.Thread, target.Tree} {
		if id != "" {
			set++
		}
	}
	if set != 1 {
		return nil, fmt.Errorf("%w: a cancel names one turn, one thread or one tree, not %d of them", model.ErrInvalid, set)
	}

	w := want{rank: callersWrite, line: target.Thread, begin: s.begins.plain}
	switch {
	case target.Tree != "":
		w.line, w.list = target.Tree, busyBelow
	case target.Turn != "":
		var err error
		if w.line, err = threadOf(ctx, s.pool, target.Turn); err != nil {
			return nil, dbErr(ctx, err)
		}
	}
	var running []store.RunningTurn
	err := s.acquire(ctx, w, func(t *txn, held []model.Thread) (err error) {
		if target.Turn != "" {
			running, err = cancelInput(ctx, t, w.line, target.Turn)
			return err
		}
		var ids, below []string
		for _, th := range held {
			if ids = append(ids, th.ID); th.ID != w.line {
				below = append(below, th.ID)
			}
		}
		if running, err = cancelThreads(ctx, t, ids); err != nil || len(below) == 0 {
			return err
		}
		return orphan(ctx, t, below)
	})
	if err != nil {
		return nil, err
	}
	return running, nil
}

// cancelThreads asks for the cancel of all that the threads have to do. What still
// waits in the inbox is marked, and cancelled when it is decided, however much that
// is. The caller has the threads locked.
func cancelThreads(ctx context.Context, t *txn, ids []string) ([]store.RunningTurn, error) {
	running, err := markCancelled(ctx, t, ids, "")
	if err != nil {
		return nil, err
	}
	_, err = t.Exec(ctx, `UPDATE inbox SET cancel_requested = true WHERE thread_id = ANY ($1::text[]::uuid[]) AND `+waits, ids)
	return running, err
}

// cancelInput asks for the cancel of the input that was submitted with the id,
// wherever it is: in the inbox, with a turn that takes steer, or in a turn. The
// caller has the thread locked.
func cancelInput(ctx context.Context, t *txn, thread, id string) ([]store.RunningTurn, error) {
	if steer, err := cancelSteer(ctx, t, id); err != nil || steer {
		return nil, err
	}
	tag, err := t.Exec(ctx, `UPDATE inbox SET cancel_requested = true WHERE id = $1 AND `+waits, id)
	if err != nil || tag.RowsAffected() > 0 {
		return nil, err
	}
	turn, err := turnOf(ctx, t, id)
	if err != nil {
		return nil, err
	}
	return markCancelled(ctx, t, []string{thread}, turn)
}

// threadOf returns the thread a turn belongs to, which never changes.
func threadOf(ctx context.Context, q querier, turn string) (thread string, err error) {
	if !isID(turn) {
		return "", notFound("turn", turn)
	}
	err = q.QueryRow(ctx, `SELECT coalesce(`+threadOfTurn+`::text, '')`, turn).Scan(&thread)
	if err == nil && thread == "" {
		return "", notFound("turn", turn)
	}
	return thread, err
}

// threadOfTurn is the thread of the turn $1. The turn can be one that is still
// in the inbox, or one whose input went to another turn.
const threadOfTurn = `coalesce((SELECT thread_id FROM turns WHERE id = $1),
	(SELECT thread_id FROM signals WHERE submit_id = $1), (SELECT thread_id FROM inbox WHERE id = $1))`

// turnOf returns the turn that has the input of the turn: itself, or if it was
// a repeat, that one.
func turnOf(ctx context.Context, t *txn, turn string) (id string, err error) {
	err = t.QueryRow(ctx, `SELECT coalesce((SELECT id FROM turns WHERE id = $1),
		(SELECT turn_id FROM inbox WHERE id = $1), $1)::text`, turn).Scan(&id)
	return id, err
}

// cancelSteer cancels the input of the turn, if that went to a running turn as
// steer. It is false if it did not, or has its own turn since. The caller has
// the thread locked.
func cancelSteer(ctx context.Context, t *txn, turn string) (bool, error) {
	var signal int64
	var to string
	var taken bool
	err := t.QueryRow(ctx, `SELECT s.id, s.turn_id::text, s.used_at IS NOT NULL FROM signals s
		WHERE s.id = (`+store.SteerSignal+`) AND NOT EXISTS (SELECT FROM turns WHERE id = $1)`, turn).Scan(&signal, &to, &taken)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err == nil && taken {
		err = store.SteerTaken(turn, to)
	}
	if err != nil {
		return false, err
	}
	_, err = t.Exec(ctx, `UPDATE signals SET cancelled = true WHERE id = $1`, signal)
	return true, err
}

// markCancelled asks for the cancel of every open turn of the threads, or
// of just the one turn if it is set. The caller has the threads locked. A
// turn that was marked before gets no second signal, but its thread is made
// ready again and a live runner is reported again. Without a turn, steer
// signals that nobody took are cancelled too.
func markCancelled(ctx context.Context, t *txn, threads []string, turn string) ([]store.RunningTurn, error) {
	rows, err := t.Query(ctx, `
		WITH marked AS (
			UPDATE turns SET cancel_requested = true
			WHERE thread_id = ANY ($1::text[]::uuid[]) AND `+openTurn+`
			  AND ($2::text IS NULL OR id = $2::text::uuid)
			RETURNING id, thread_id, n, status
		), signalled AS (
			INSERT INTO signals (thread_id, turn_id, kind)
			SELECT thread_id, id, 'cancel' FROM marked m
			WHERE NOT EXISTS (SELECT FROM signals s WHERE s.turn_id = m.id AND s.kind = 'cancel')
		), unsteered AS (
			UPDATE signals SET cancelled = true
			WHERE thread_id = ANY ($1::text[]::uuid[]) AND kind = 'steer' AND used_at IS NULL AND $2::text IS NULL
		), woken AS (
			UPDATE threads SET settle = true, `+makeReady+`
			WHERE id IN (SELECT thread_id FROM marked)
			RETURNING id, tenant, owner, coalesce(lease_until > clock_timestamp(), false) AS live
		)
		SELECT w.id::text, w.tenant, coalesce(w.owner, ''), m.id::text, w.live AND m.status = 'running'
		FROM woken w JOIN marked m ON m.thread_id = w.id
		ORDER BY w.id, m.n`, threads, nullable(turn))
	if err != nil {
		return nil, err
	}
	var running []store.RunningTurn
	var r store.RunningTurn
	var tenant string
	var live bool
	_, err = pgx.ForEachRow(rows, []any{&r.Thread, &tenant, &r.Owner, &r.Turn, &live}, func() error {
		t.did.Wake(r.Thread, tenant)
		if live {
			running = append(running, r)
			t.did.Cancelled(r)
		}
		return nil
	})
	return running, err
}

// orphan marks children that were cancelled along with their parent's turn
// or tree. The caller has them locked.
func orphan(ctx context.Context, t *txn, children []string) error {
	_, err := t.Exec(ctx, `UPDATE threads SET orphaned = true WHERE id = ANY ($1::text[]::uuid[])`, children)
	return err
}

// Delete implements store.Store. A spawn needs the lock of the parent, so no child
// can appear once a thread and all below it are locked.
func (s *Store) Delete(ctx context.Context, thread string, tree bool) error {
	w := want{rank: callersWrite, line: thread, begin: s.begins.plain, list: `SELECT id FROM threads WHERE id = $1`, parent: true}
	if tree {
		w.list = subtree
	}
	w.list += ` UNION ALL SELECT parent_id FROM threads WHERE id = $1 AND parent_id IS NOT NULL`
	return s.acquire(ctx, w, func(t *txn, held []model.Thread) error {
		if !tree {
			var children int
			if err := t.QueryRow(ctx, `SELECT count(*) FROM threads WHERE parent_id = $1`, thread).Scan(&children); err != nil {
				return err
			}
			if children > 0 {
				return fmt.Errorf("%w: thread %s has %d; delete the whole tree or delete them first", model.ErrHasChildren, thread, children)
			}
		}
		// All but the parent, which is there to be told.
		var ids []string
		top := held[slices.IndexFunc(held, func(th model.Thread) bool { return th.ID == thread })]
		for _, th := range held {
			if th.ID != top.ParentID {
				ids = append(ids, th.ID)
			}
		}
		return remove(ctx, t, thread, ids)
	})
}

// remove deletes the threads, which are top and all below it, leaves a
// deletion for each, and tells top's parent. A runner with a live lease
// hears of the delete with its next heartbeat and may use what the refs name
// until then, so the deletion waits for the lease's end. The caller has the
// threads and that parent locked.
func remove(ctx context.Context, t *txn, top string, ids []string) error {
	if err := removeRows(ctx, t, top, ids); err != nil {
		return err
	}
	// Last, because deletes wait for each other from here to the commit.
	_, err := t.Exec(ctx, `UPDATE feed SET deletes = deletes + 1`)
	t.did.Deleted = true
	return err
}

func removeRows(ctx context.Context, t *txn, top string, ids []string) error {
	parent, err := parentOf(ctx, t, top)
	if err != nil {
		return err
	}
	var unfinished bool
	if err := t.QueryRow(ctx, `SELECT EXISTS (SELECT FROM turns WHERE thread_id = $1 AND n = 1 AND `+openTurn+`)`,
		top).Scan(&unfinished); err != nil {
		return err
	}
	if _, err := t.Exec(ctx, `INSERT INTO deletions (thread_id, runtime, tenant, scope, refs, sent_until)
		SELECT t.id, t.runtime, t.tenant, t.scope,
			coalesce((SELECT jsonb_object_agg(d.key, jsonb_build_object('value', d.value, 'seq', 0))
				FROM bots b, jsonb_each_text(b.refs) d WHERE b.name = t.bot_name AND b.version = t.bot_version), '{}')
			|| coalesce((SELECT jsonb_object_agg(r.key, jsonb_build_object('value', r.value, 'seq', r.seq))
				FROM refs r WHERE r.thread_id = t.id), '{}'),
			t.lease_until -- null without an owner
		FROM threads t WHERE t.id = ANY ($1::text[]::uuid[])
		ORDER BY t.depth DESC, t.id`, ids); err != nil {
		return err
	}
	if _, err := t.Exec(ctx, `DELETE FROM inbox WHERE thread_id = ANY ($1::text[]::uuid[]) AND decided_at IS NOT NULL`, ids); err != nil {
		return err
	}
	// One statement, so parents and children go together.
	if _, err := t.Exec(ctx, `DELETE FROM threads WHERE id = ANY ($1::text[]::uuid[])`, ids); err != nil {
		return err
	}
	if parent.thread == "" {
		return nil
	}
	if err := t.resumeParent(ctx, parent); err != nil {
		return err
	}
	if parent.canPark || !unfinished || parent.orphaned {
		return nil
	}
	return reportChild(ctx, t, parent.thread, deletedChild(top))
}

// subtree selects the thread $1 and every thread below it. Nothing if there is no
// such thread.
const subtree = `SELECT id FROM (WITH RECURSIVE tree AS (
		SELECT id FROM threads WHERE id = $1
		UNION ALL
		SELECT c.id FROM threads c JOIN tree p ON c.parent_id = p.id
	) SELECT id FROM tree) below`

// busyBelow selects those of the thread $1 and all below it that have an unfinished
// turn or input that waits. A child can only be spawned by a turn that runs, so
// none appears below the others.
const busyBelow = subtree + ` WHERE EXISTS (SELECT FROM turns WHERE thread_id = below.id AND ` + openTurn + `)
	OR EXISTS (SELECT FROM inbox WHERE thread_id = below.id AND ` + waits + `)`

// ids runs a query for ids.
func (t *txn) ids(ctx context.Context, query string, args ...any) ([]string, error) {
	rows, err := t.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

const logCols = `coalesce(e.seq, 0), coalesce(e.turn_id::text, ''), coalesce(e.step_key, ''),
		       coalesce(e.type, ''), coalesce(e.id, ''), e.data, coalesce(e.created_at, to_timestamp(0))`

// Events implements store.Store.
func (s *Store) Events(ctx context.Context, thread string, after int64, limit int) ([]model.Event, int64, error) {
	if !isID(thread) {
		return nil, 0, notFound("thread", thread)
	}
	// One statement, so the page and the end of the log agree.
	var last int64
	events, found, err := s.events(ctx, thread, []any{&last}, `
		SELECT t.last_seq, `+logCols+`
		FROM threads t LEFT JOIN LATERAL (
			SELECT * FROM events WHERE thread_id = t.id AND seq > $2 ORDER BY seq LIMIT $3
		) e ON true
		WHERE t.id = $1 ORDER BY e.seq`, thread, after, max(limit, 0))
	if err == nil && !found {
		err = notFound("thread", thread)
	}
	return events, last, err
}

// EventsHeld implements store.Store.
func (s *Store) EventsHeld(ctx context.Context, l model.Lease, thread string, after int64, limit int) ([]model.Event, int64, error) {
	if !isID(l.Thread) {
		return nil, 0, leaseLost(l)
	}
	var target *string // null is no thread's id
	if isID(thread) {
		target = &thread
	}
	// One statement, so that the lease holds for what is read. It always
	// returns a row, which says what is missing.
	var held, there bool
	var last int64
	events, _, err := s.events(ctx, thread, []any{&held, &there, &last}, `
		SELECT held.id IS NOT NULL, t.id IS NOT NULL, coalesce(t.last_seq, 0), `+logCols+`
		FROM (SELECT 1) one
		LEFT JOIN threads held ON held.id = $1 AND held.epoch = $2 AND held.owner = $3
		LEFT JOIN threads t ON t.id = $4 AND (t.id = held.id OR t.id = held.parent_id OR t.parent_id = held.id)
		LEFT JOIN LATERAL (
			SELECT * FROM events WHERE thread_id = t.id AND seq > $5 ORDER BY seq LIMIT $6
		) e ON true
		ORDER BY e.seq`, l.Thread, l.Epoch, l.Owner, target, after, max(limit, 0))
	switch {
	case err != nil:
		return nil, 0, err
	case !held:
		return nil, 0, leaseLost(l)
	case !there:
		return nil, 0, notFound("thread", thread)
	}
	return events, last, nil
}

// events reads a page of a thread's log from a query for logCols, with other
// columns before them. A page without events is a row with the number 0. It
// reports whether there was a row.
func (s *Store) events(ctx context.Context, thread string, before []any, query string, args ...any) (events []model.Event, found bool, _ error) {
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, false, dbErr(ctx, err)
	}
	var e model.Event
	var data []byte
	tag, err := pgx.ForEachRow(rows, append(before, &e.Seq, &e.TurnID, &e.StepKey, &e.Type, &e.ID, &data, &e.Time), func() error {
		if e.Seq > 0 {
			e.ThreadID, e.Data = thread, slices.Clone(data)
			events = append(events, e)
		}
		return nil
	})
	if err != nil {
		return nil, false, dbErr(ctx, err)
	}
	return events, tag.RowsAffected() > 0, nil
}

// Locate implements store.Store.
func (s *Store) Locate(ctx context.Context, thread, turn string) (store.Place, error) {
	p, err := locate(ctx, s.pool, thread, turn)
	return p, dbErr(ctx, err)
}

func locate(ctx context.Context, q querier, thread, turn string) (store.Place, error) {
	what, id, query := "thread", thread, `SELECT scope, runtime FROM threads WHERE id = $1`
	if thread == "" && turn != "" {
		what, id, query = "turn", turn, `SELECT scope, runtime FROM threads
			WHERE id = `+threadOfTurn
	}
	if !isID(id) {
		return store.Place{}, notFound(what, id)
	}
	var scope string
	var p store.Place
	err := q.QueryRow(ctx, query, id).Scan(&scope, &p.Runtime)
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Place{}, notFound(what, id)
	}
	p.Scope = model.ParseScope(scope)
	return p, err
}

// Peek implements store.Store.
func (s *Store) Peek(ctx context.Context, thread string) (store.Peeked, error) {
	var p store.Peeked
	if !isID(thread) {
		return p, notFound("thread", thread)
	}
	var expired int64 // microseconds
	err := s.pool.QueryRow(ctx, `SELECT t.tenant, t.runtime, t.epoch, t.settle, t.owner IS NOT NULL, coalesce(t.owner, ''),
			t.owner IS NOT NULL AND coalesce(t.lease_until < clock_timestamp(), false),
			coalesce((extract(epoch FROM greatest(clock_timestamp() - t.lease_until, interval '0')) * 1000000)::bigint, 0), t.idle,
			coalesce(t.ready_at <= clock_timestamp(), false),
			coalesce(h.id::text, ''), coalesce(h.runtime_version, ''), coalesce(h.epoch = t.epoch AND h.epoch > 0, false),
			coalesce(h.attempts, 0), coalesce(h.cancel_requested, false)
		FROM threads t LEFT JOIN LATERAL (
			SELECT id, runtime_version, epoch, attempts, cancel_requested FROM turns WHERE thread_id = t.id AND `+openTurn+` `+headOrder+`
		) h ON true
		WHERE t.id = $1`, thread).
		Scan(&p.Tenant, &p.Runtime, &p.Epoch, &p.Settle, &p.Owned, &p.Owner, &p.LeaseExpired, &expired, &p.Idle, &p.Ready,
			&p.Head, &p.RuntimeVersion, &p.Accepted, &p.Attempts, &p.Cancelled)
	p.ExpiredFor = time.Duration(expired) * time.Microsecond
	if errors.Is(err, pgx.ErrNoRows) {
		return p, notFound("thread", thread)
	}
	return p, dbErr(ctx, err)
}
