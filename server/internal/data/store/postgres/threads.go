package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/driver"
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

// lockThread waits for the thread's row and returns its tenant.
func lockThread(ctx context.Context, t *txn, id string) (tenant string, err error) {
	if !isID(id) {
		return "", notFound("thread", id)
	}
	err = t.QueryRow(ctx, `SELECT tenant FROM threads WHERE id = $1 FOR UPDATE`, id).Scan(&tenant)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", notFound("thread", id)
	}
	return tenant, err
}

// Submit implements store.Store.
func (s *Store) Submit(ctx context.Context, thread string, in store.Submission) (store.Submitted, error) {
	var out store.Submitted
	err := s.inTx(ctx, func(t *txn) (err error) {
		out, err = submit(ctx, t, thread, in)
		return err
	})
	if err != nil {
		return store.Submitted{}, err
	}
	return out, nil
}

// SubmitIn implements store.Store.
func (s *Store) SubmitIn(ctx context.Context, tx driver.Tx, thread string, in store.Submission) (store.Submitted, error) {
	outer, ok := tx.Driver().(pgx.Tx)
	if !ok {
		return store.Submitted{}, fmt.Errorf("%w: the transaction is a %T, and on Postgres it must be a pgx.Tx", model.ErrInvalid, tx.Driver())
	}
	var out store.Submitted
	// A savepoint, so that a failure leaves the caller's transaction usable.
	err := pgx.BeginFunc(ctx, outer, func(sp pgx.Tx) (err error) {
		t := &txn{Tx: sp}
		if out, err = submit(ctx, t, thread, in); err != nil || s.queue == nil || !s.queue.Info().SharesTx {
			return err
		}
		return s.sendWakes(ctx, t)
	})
	if isUnique(err, "signals_steer_key") || isUnique(err, "turns_thread_id_key_key") {
		// Only under an isolation level above ours: another transaction used
		// the key after the caller's took its snapshot.
		err = fmt.Errorf("%w: the key was used at the same time; run the transaction again", model.ErrUnavailable)
	}
	if err != nil {
		return store.Submitted{}, dbErr(ctx, err)
	}
	return out, nil
}

// lockTenant makes submits for the tenant wait for each other until their
// transactions end, so that each counts the turns of those before it. The key
// has the table in it, because several installations can share a database, and
// not the schema's name, which a program's own search_path may not start with.
func lockTenant(ctx context.Context, t *txn, tenant string) error {
	_, err := t.Exec(ctx, `SELECT pg_advisory_xact_lock(
		hashtextextended('botcore tenant ' || 'threads'::regclass::oid::text || ' ' || $1::text, 0))`, tenant)
	return err
}

// checkTenant refuses one more turn for a tenant that has as many open ones as
// it may. The caller has the tenant locked. Those who end turns, and botcore
// where it stores turns itself, don't lock it. So the count can be too high by
// what is about to end, and never too low by a submit.
func checkTenant(ctx context.Context, t *txn, tenant string, most int) error {
	if most <= 0 {
		return nil
	}
	var full bool
	if err := t.QueryRow(ctx, `SELECT count(*) >= $2 FROM
		(SELECT FROM turns WHERE tenant = $1 AND `+openTurn+` LIMIT $2) open`, tenant, most).Scan(&full); err != nil {
		return err
	}
	if full {
		return fmt.Errorf("%w: the tenant already has as many turns that have not ended as it may, which is %d", model.ErrBusy, most)
	}
	return nil
}

func submit(ctx context.Context, t *txn, thread string, in store.Submission) (out store.Submitted, err error) {
	place, err := locate(ctx, t, thread, "")
	if err != nil {
		return out, err
	}
	if in.Within != nil && !in.Within.Contains(place.Scope) {
		return out, notFound("thread", thread)
	}
	tenant := place.Scope.Tenant()
	if in.MaxTenant > 0 {
		// Before the thread. Only submits lock tenants, so nobody who has a
		// thread waits for one, except a caller's transaction that submits for
		// several tenants.
		if err := lockTenant(ctx, t, tenant); err != nil {
			return out, err
		}
	}
	if _, err := lockThread(ctx, t, thread); err != nil {
		return out, err
	}
	if in.Key != "" {
		first, seen, err := submitted(ctx, t, thread, in.Key)
		if err != nil || seen {
			return first, err
		}
	}
	if in.MaxQueued > 0 {
		var open int
		if err := t.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM turns WHERE thread_id = $1 AND `+openTurn+`) +
			(SELECT count(*) FROM signals WHERE thread_id = $1 AND kind = 'steer' AND used_at IS NULL)`,
			thread).Scan(&open); err != nil {
			return out, err
		}
		if open >= in.MaxQueued {
			return out, fmt.Errorf("%w: thread %s already has %d turns that have not ended, and the most is %d",
				model.ErrBusy, thread, open, in.MaxQueued)
		}
	}
	if in.Steer {
		out.Turn, err = scanTurn(t.QueryRow(ctx, `SELECT `+turnCols+` FROM turns
			WHERE thread_id = $1 AND status = 'running' AND can_steer`, thread))
		if err == nil {
			out.Created, out.Steered = true, true
			if _, err := t.Exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload)
				VALUES ($1, $2, 'steer', $3, $4)`, thread, out.Turn.ID, in.Key, in.Input); err != nil {
				return out, err
			}
			// Changes nothing, and makes a transaction whose snapshot is older
			// than the signal fail when it locks the thread. It would submit
			// without seeing the signal's key, or that it counts as open.
			_, err := t.Exec(ctx, `UPDATE threads SET next_turn = next_turn WHERE id = $1`, thread)
			return out, err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return out, err
		}
	}
	if err := checkTenant(ctx, t, tenant, in.MaxTenant); err != nil {
		return out, err
	}
	out.Turn, err = t.queueTurn(ctx, thread, in.Input, in.Key)
	out.Created = true
	return out, err
}

// submitted finds what an earlier submit with the key stored. A steer
// signal that became a turn is found as that turn.
func submitted(ctx context.Context, t *txn, thread, key string) (store.Submitted, bool, error) {
	turn, err := scanTurn(t.QueryRow(ctx, `SELECT `+turnCols+` FROM turns
		WHERE thread_id = $1 AND key = $2`, thread, key))
	if !errors.Is(err, pgx.ErrNoRows) {
		return store.Submitted{Turn: turn}, err == nil, err
	}
	turn, err = scanTurn(t.QueryRow(ctx, `SELECT `+turnCols+` FROM turns
		WHERE id = (SELECT turn_id FROM signals WHERE thread_id = $1 AND kind = 'steer' AND key = $2)`, thread, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Submitted{}, false, nil
	}
	return store.Submitted{Turn: turn, Steered: true}, err == nil, err
}

// Answer implements store.Store.
func (s *Store) Answer(ctx context.Context, thread, turn, key string, answer json.RawMessage) (bool, error) {
	if len(answer) == 0 {
		return false, fmt.Errorf("%w: the answer is empty, and it must be JSON", model.ErrInvalid)
	}
	var first bool
	err := s.inTx(ctx, func(t *txn) error {
		if _, err := lockThread(ctx, t, thread); err != nil {
			return err
		}
		if !isID(turn) {
			return notFound("turn", turn)
		}
		var status model.TurnStatus
		var asked bool
		err := t.QueryRow(ctx, `SELECT t.status, s.state = $5 FROM steps s JOIN turns t ON t.id = s.turn_id
			WHERE s.turn_id = $1 AND s.key = $2 AND s.kind = $3 AND t.thread_id = $4`,
			turn, key, string(model.KindAsk), thread, string(model.StepBegun)).Scan(&status, &asked)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: turn %s of thread %s has not asked a question %q", model.ErrNotFound, turn, thread, key)
		}
		if err != nil || status.Ended() || !asked { // nobody would read the answer
			return err
		}
		if err := t.checkJSON(answer); err != nil {
			return err
		}
		tag, err := t.Exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload)
			VALUES ($1, $2, 'answer', $3, $4)
			ON CONFLICT (turn_id, key) WHERE kind = 'answer' DO NOTHING`,
			thread, turn, key, jsonArg(answer))
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		first = true
		return t.makeThreadReady(ctx, thread)
	})
	return first && err == nil, err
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

	var running []store.RunningTurn
	var err error
	if target.Tree != "" {
		err = s.inTree(ctx, target.Tree, func(t *txn, ids []string) (err error) {
			if running, err = markCancelled(ctx, t, ids, ""); err != nil {
				return err
			}
			return orphan(ctx, t, slices.DeleteFunc(ids, func(id string) bool { return id == target.Tree }))
		})
	} else {
		err = s.inTx(ctx, func(t *txn) (err error) {
			thread := target.Thread
			if target.Turn != "" {
				if thread, err = threadOf(ctx, t, target.Turn); err != nil {
					return err
				}
			}
			if _, err = lockThread(ctx, t, thread); err != nil {
				return err
			}
			running, err = markCancelled(ctx, t, []string{thread}, target.Turn)
			return err
		})
	}
	if err != nil {
		return nil, err
	}
	return running, nil
}

// threadOf returns the thread a turn belongs to, which never changes.
func threadOf(ctx context.Context, t *txn, turn string) (thread string, err error) {
	if !isID(turn) {
		return "", notFound("turn", turn)
	}
	err = t.QueryRow(ctx, `SELECT thread_id::text FROM turns WHERE id = $1`, turn).Scan(&thread)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", notFound("turn", turn)
	}
	return thread, err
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
		t.wake(r.Thread, tenant)
		if live {
			running = append(running, r)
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

// Delete implements store.Store.
func (s *Store) Delete(ctx context.Context, thread string, tree bool) error {
	if tree {
		return s.inTree(ctx, thread, func(t *txn, ids []string) error {
			return remove(ctx, t, thread, ids)
		})
	}
	return s.inTx(ctx, func(t *txn) error {
		if _, err := lockThread(ctx, t, thread); err != nil {
			return err
		}
		// A spawn needs the lock we hold, so no child can appear now.
		var children int
		if err := t.QueryRow(ctx, `SELECT count(*) FROM threads WHERE parent_id = $1`, thread).Scan(&children); err != nil {
			return err
		}
		if children > 0 {
			return fmt.Errorf("%w: thread %s has %d; delete the whole tree or delete them first", model.ErrHasChildren, thread, children)
		}
		return remove(ctx, t, thread, []string{thread})
	})
}

// remove deletes the threads, which are top and all below it, leaves a
// deletion for each, and tells top's parent. A runner with a live lease
// hears of the delete with its next heartbeat and may use what the refs name
// until then, so the deletion waits for the lease's end. The caller has the
// threads locked. The parent is locked last, which is the common order:
// deepest first.
func remove(ctx context.Context, t *txn, top string, ids []string) error {
	if err := removeRows(ctx, t, top, ids); err != nil {
		return err
	}
	// Last, because deletes wait for each other from here to the commit.
	_, err := t.Exec(ctx, `UPDATE feed SET deletes = deletes + 1`)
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
	// One statement, so parents and children go together.
	if _, err := t.Exec(ctx, `DELETE FROM threads WHERE id = ANY ($1::text[]::uuid[])`, ids); err != nil {
		return err
	}
	if parent.thread == "" {
		return nil
	}
	if parent.canPark {
		return t.makeThreadReady(ctx, parent.thread)
	}
	if !unfinished || parent.orphaned {
		return nil
	}
	return reportChild(ctx, t, parent.thread, deletedChild(top))
}

// errGrew says that a thread was spawned between listing threads and
// locking them. Locking it now would break the lock order, so the
// transaction starts over. The limits on a tree bound how often.
var errGrew = errors.New("the tree grew while it was being locked")

// inTree runs fn in a transaction that has the thread and every thread
// below it locked, deepest first. ids are all of them. While fn runs,
// nothing can be spawned in the tree, because a spawn locks the parent.
func (s *Store) inTree(ctx context.Context, thread string, fn func(t *txn, ids []string) error) error {
	if !isID(thread) {
		return notFound("thread", thread)
	}
	for {
		err := s.inTx(ctx, func(t *txn) error {
			listed, err := subtree(ctx, t, thread)
			if err != nil {
				return err
			}
			if _, err := t.Exec(ctx, `SELECT FROM threads WHERE id = ANY ($1::text[]::uuid[])
				ORDER BY depth DESC, id FOR UPDATE`, listed); err != nil {
				return err
			}
			// List again: some may be gone, and some may be new.
			ids, err := subtree(ctx, t, thread)
			if err != nil {
				return err
			}
			if len(ids) == 0 {
				return notFound("thread", thread)
			}
			for _, id := range ids {
				if !slices.Contains(listed, id) {
					return errGrew
				}
			}
			return fn(t, ids)
		})
		if !errors.Is(err, errGrew) {
			return err
		}
	}
}

// subtree lists a thread and every thread below it. Empty if there is no
// such thread.
func subtree(ctx context.Context, t *txn, thread string) ([]string, error) {
	rows, err := t.Query(ctx, `
		WITH RECURSIVE tree AS (
			SELECT id FROM threads WHERE id = $1
			UNION ALL
			SELECT c.id FROM threads c JOIN tree p ON c.parent_id = p.id
		) SELECT id::text FROM tree`, thread)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Events implements store.Store.
func (s *Store) Events(ctx context.Context, thread string, after int64, limit int) ([]model.Event, int64, error) {
	if !isID(thread) {
		return nil, 0, notFound("thread", thread)
	}
	// One statement, so the page and the end of the log agree.
	rows, err := s.pool.Query(ctx, `
		SELECT t.last_seq, coalesce(e.seq, 0), coalesce(e.turn_id::text, ''), coalesce(e.step_key, ''),
		       coalesce(e.type, ''), coalesce(e.id, ''), e.data, coalesce(e.created_at, t.created_at)
		FROM threads t LEFT JOIN LATERAL (
			SELECT * FROM events WHERE thread_id = t.id AND seq > $2 ORDER BY seq LIMIT $3
		) e ON true
		WHERE t.id = $1 ORDER BY e.seq`, thread, after, max(limit, 0))
	if err != nil {
		return nil, 0, dbErr(ctx, err)
	}
	var events []model.Event
	var last int64
	var e model.Event
	var data []byte
	tag, err := pgx.ForEachRow(rows, []any{&last, &e.Seq, &e.TurnID, &e.StepKey, &e.Type, &e.ID, &data, &e.Time}, func() error {
		if e.Seq > 0 { // else the thread is there and the page is empty
			e.ThreadID, e.Data = thread, slices.Clone(data)
			events = append(events, e)
		}
		return nil
	})
	if err != nil {
		return nil, 0, dbErr(ctx, err)
	}
	if tag.RowsAffected() == 0 {
		return nil, 0, notFound("thread", thread)
	}
	return events, last, nil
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
			WHERE id = (SELECT thread_id FROM turns WHERE id = $1)`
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
	err := s.pool.QueryRow(ctx, `SELECT tenant, runtime, settle, owner IS NOT NULL, coalesce(owner, ''),
			owner IS NOT NULL AND coalesce(lease_until < clock_timestamp(), false), idle,
			coalesce(ready_at <= clock_timestamp(), false), `+headVersion+`
		FROM threads WHERE id = $1`, thread).
		Scan(&p.Tenant, &p.Runtime, &p.Settle, &p.Owned, &p.Owner, &p.LeaseExpired, &p.Idle, &p.Ready, &p.RuntimeVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, notFound("thread", thread)
	}
	return p, dbErr(ctx, err)
}
