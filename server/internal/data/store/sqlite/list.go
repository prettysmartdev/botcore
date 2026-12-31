package sqlite

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// ListThreads implements store.Store.
func (s *Store) ListThreads(ctx context.Context, f model.ThreadFilter, after store.ThreadPlace, limit int) (store.ThreadPage, error) {
	page, err := store.ListThreads(f, after, limit, func(w store.ThreadWalk, after store.ThreadPlace, n int) ([]store.WalkedThread, error) {
		query, args := walkQuery(f, w, after, n)
		var out []store.WalkedThread
		var t store.WalkedThread
		err := s.reader().Each(ctx, []any{&t.Key, &t.ID, &t.Outside}, func() { out = append(out, t) }, query, args...)
		return out, err
	}, func(ids []string) ([]model.ThreadSummary, error) { return s.reader().summaries(ctx, ids) })
	return page, dbErr(ctx, err)
}

// KeyCheck implements store.Store.
func (s *Store) KeyCheck(ctx context.Context, check []byte) (stored []byte, err error) {
	err = s.keyCheck(ctx, check, &stored)
	if err != nil && ctx.Err() == nil {
		// The table isn't there. If it was something else, it is said now.
		if _, err := schema.MigrateSQLite(ctx, s.write); err != nil {
			return nil, dbErr(ctx, err)
		}
		err = s.keyCheck(ctx, check, &stored)
	}
	return stored, dbErr(ctx, err)
}

func (s *Store) keyCheck(ctx context.Context, check []byte, stored *[]byte) error {
	return s.inTx(ctx, func(t *txn) error {
		if len(check) > 0 {
			n, err := t.Do(ctx, `INSERT INTO installation (one, key_check) VALUES (1, $1) ON CONFLICT DO NOTHING`, check)
			if err != nil {
				return err
			}
			if n > 0 {
				if _, err := t.Do(ctx, emptyIDs); err != nil {
					return err
				}
			}
		}
		return t.Each(ctx, []any{stored}, func() {}, `SELECT key_check FROM installation`)
	})
}

// emptyIDs takes the identifiers from all names. They are made again with the key that
// the instance has, before somebody looks for one.
const emptyIDs = `UPDATE known_names SET id = NULL WHERE id IS NOT NULL`

// ReplaceKeyCheck implements store.Store.
func (s *Store) ReplaceKeyCheck(ctx context.Context, check []byte, alive time.Duration) (running int, err error) {
	err = s.inTx(ctx, func(t *txn) error {
		running = 0
		if err := t.Each(ctx, []any{&running}, func() {}, `SELECT count(*) FROM instances WHERE seen_at >= :now - $1`, alive.Microseconds()); err != nil {
			return err
		}
		if running > 0 {
			return nil
		}
		if _, err := t.Do(ctx, `INSERT INTO installation (one, key_check) VALUES (1, $1)
			ON CONFLICT (one) DO UPDATE SET key_check = excluded.key_check`, check); err != nil {
			return err
		}
		_, err := t.Do(ctx, emptyIDs)
		return err
	})
	return running, dbErr(ctx, err)
}

// walkQuery is what a walk asks. It reads the threads after a place from an index,
// in its order. The last column says whether a thread is outside of the scope. Such a
// thread counts towards n: to pass over it in the query would let one query read all
// threads there are.
func walkQuery(f model.ThreadFilter, w store.ThreadWalk, after store.ThreadPlace, n int) (string, []any) {
	var args []any
	var where []string
	bound := func(format string, with ...any) string {
		names := make([]any, len(with))
		for i, a := range with {
			args = append(args, a)
			names[i] = fmt.Sprintf("$%d", len(args))
		}
		return fmt.Sprintf(format, names...)
	}
	and := func(format string, with ...any) { where = append(where, bound(format, with...)) }
	outside := "0"
	cols, from, order := "'', id", "threads", "id"
	switch w {
	case store.WalkTurns:
		cols, from, order = "turns.tenant, turns.thread_id", "turns INDEXED BY turns_tenant", "turns.tenant, turns.thread_id"
		and("turns.status = %s", string(f.Status))
		where = append(where, "turns."+openTurn)
		if len(f.Under) > 0 {
			and("turns.tenant = %s", f.Under.Tenant())
		}
		if len(f.Under) > 1 {
			// From thread to thread, as on Postgres.
			next := func(after string) string {
				return `SELECT turns.thread_id FROM ` + from + ` WHERE ` + strings.Join(where, " AND ") + ` AND turns.thread_id > ` + after + ` ORDER BY turns.thread_id LIMIT 1`
			}
			first, end := f.Under.PathRange()
			return `WITH RECURSIVE walked (id, n) AS (
					SELECT (` + next(bound("%s", cmp.Or(after.ID, store.LowestID))) + `), 1
					UNION ALL SELECT (` + next("walked.id") + `), n + 1 FROM walked WHERE id IS NOT NULL AND n < ` + bound("%s", n) + `)
				SELECT ` + bound("%s", f.Under.Tenant()) + `, id, NOT coalesce(` +
				bound("(SELECT scope >= %s AND scope < %s FROM threads WHERE threads.id = walked.id)", first, end) + `, 0)
				FROM walked WHERE id IS NOT NULL`, args // in the order in which it found them
		}
		if after.ID != "" {
			and("(turns.tenant, turns.thread_id) > (%s, %s)", after.Key, after.ID)
		}
	case store.WalkScope:
		cols, order = "scope, id", "scope, id"
		first, end := f.Under.PathRange()
		and("scope >= %s AND scope < %s", first, end)
		if after.ID != "" {
			and("(scope, id) > (%s, %s)", after.Key, after.ID)
		}
	case store.WalkRuntime:
		and("runtime = %s", f.Runtime)
		if after.ID != "" {
			and("id > %s", after.ID)
		}
	default:
		first, last, _ := store.IDRange(f)
		and("id >= %s AND id <= %s", first, last)
		if after.ID != "" {
			and("id > %s", after.ID)
		}
		if len(f.Under) > 0 {
			first, end := f.Under.PathRange()
			outside = bound("NOT (scope >= %s AND scope < %s)", first, end)
		}
	}
	args = append(args, n)
	return fmt.Sprintf(`SELECT %s, %s FROM %s WHERE %s ORDER BY %s LIMIT $%d`, cols, outside, from, strings.Join(where, " AND "), order, len(args)), args
}

// headOf is a column of the head turn of a row of threads.
func headOf(col string) string {
	return `(SELECT ` + col + ` FROM turns WHERE thread_id = threads.id AND ` + openTurn + ` ` + headOrder + `)`
}

// summaryQuery reads the threads $1. Each part finds its rows through an index. The
// question is looked for among the steps of the head turn.
var summaryQuery = `SELECT id, scope, runtime, coalesce(bot_name, ''), coalesce(bot_version, 0),
		coalesce(` + headOf("status") + `, ''), (SELECT count(*) FROM turns WHERE thread_id = threads.id AND ` + openTurn + `),
		` + headVersion + `,
		EXISTS (SELECT 1 FROM steps WHERE turn_id = ` + headOf("turns.id") + ` AND kind = 'ask' AND state = 'begun'
			AND NOT EXISTS (SELECT 1 FROM signals WHERE turn_id = steps.turn_id AND key = steps.key AND kind = 'answer')),
		coalesce(owner, ''), owner IS NOT NULL AND coalesce(lease_until <= :lease, 1), created_at,
		max(created_at, coalesce((SELECT max(created_at) FROM turns WHERE thread_id = threads.id AND ` + openTurn + `), 0),
			coalesce((SELECT created_at FROM events WHERE thread_id = threads.id AND seq = threads.last_seq), 0))
	FROM threads WHERE id IN (SELECT value FROM json_each($1))`

func (c *conn) summaries(ctx context.Context, ids []string) ([]model.ThreadSummary, error) {
	var out []model.ThreadSummary
	var t model.ThreadSummary
	var scope string
	var head model.TurnStatus
	var created, active int64
	err := c.Each(ctx, []any{&t.ID, &scope, &t.Runtime, &t.Bot, &t.BotVersion, &head, &t.Unfinished, &t.RuntimeVersion,
		&t.QuestionOpen, &t.Owner, &t.LeaseExpired, &created, &active}, func() {
		t.Scope, t.Status = model.ParseScope(scope), model.StatusOfThread(head)
		t.CreatedAt, t.ActiveAt = time.UnixMicro(created), time.UnixMicro(active)
		out = append(out, t)
	}, summaryQuery, ids)
	return out, err
}

// seenLately is true for a runner that counts as connected. A time that lies ahead
// is from before the clock was set back.
const seenLately = `runners.seen_at BETWEEN :now - $1 AND :now + $1`

var runnerGone = store.RunnerGone.Microseconds()

// PutRunners implements store.Store.
func (s *Store) PutRunners(ctx context.Context, runners []store.RunnerSeen) error {
	if len(runners) == 0 {
		return nil
	}
	return s.inTx(ctx, func(t *txn) error {
		for _, r := range runners {
			var tenants any
			if r.Tenants != nil {
				tenants = r.Tenants
			}
			if _, err := t.Do(ctx, `INSERT INTO runners
					(owner, conn, instance, token_id, runner_id, runtimes, tenants, max_turns, protocol, connected_at, seen_at)
				VALUES ($2, $3, $4, $5, $6, $7, $8, $9, $10, :now - $11, :now)
				ON CONFLICT (owner) DO UPDATE SET conn = excluded.conn, instance = excluded.instance, token_id = excluded.token_id,
					runner_id = excluded.runner_id, runtimes = excluded.runtimes, tenants = excluded.tenants, max_turns = excluded.max_turns,
					protocol = excluded.protocol, seen_at = excluded.seen_at,
					connected_at = CASE WHEN runners.conn = excluded.conn THEN runners.connected_at ELSE excluded.connected_at END
				WHERE runners.conn = excluded.conn OR runners.connected_at < excluded.connected_at OR NOT (`+seenLately+`)`,
				runnerGone, ops.Key(r.Owner), r.Conn, r.Instance, r.Token, r.Name, list(r.Runtimes), tenants, r.MaxTurns, r.Protocol,
				r.For.Microseconds()); err != nil {
				return err
			}
		}
		return nil
	})
}

// RemoveRunners implements store.Store.
func (s *Store) RemoveRunners(ctx context.Context, conns []store.RunnerConn) error {
	if len(conns) == 0 {
		return nil
	}
	return s.inTx(ctx, func(t *txn) error {
		for _, c := range conns {
			if _, err := t.Do(ctx, `DELETE FROM runners WHERE owner = $1 AND conn = $2`, c.Owner, c.Conn); err != nil {
				return err
			}
		}
		return nil
	})
}

// runnersQuery reads the runners after the name $2, and counts the threads of each
// through threads_owner.
const runnersQuery = `SELECT owner, conn, instance, token_id, runner_id, runtimes, tenants, max_turns, protocol, connected_at, seen_at,
		(SELECT count(*) FROM threads WHERE threads.owner = runners.owner AND ` + heldNow + `)
	FROM runners WHERE owner > $2 AND ` + seenLately + ` ORDER BY owner LIMIT $3`

// ConnectedRunners implements store.Store.
func (s *Store) ConnectedRunners(ctx context.Context, after string, limit int) ([]model.ConnectedRunner, error) {
	var out []model.ConnectedRunner
	var r model.ConnectedRunner
	var runtimes json.RawMessage
	var connected, seen int64
	var bad error
	err := s.reader().Each(ctx, []any{&r.Owner, &r.Conn, &r.Instance, &r.Token, &r.Name, ops.JSON{To: &runtimes}, ops.JSON{To: &r.Tenants},
		&r.MaxTurns, &r.Protocol, &connected, &seen, &r.Held}, func() {
		r.Runtimes = nil
		if err := json.Unmarshal(runtimes, &r.Runtimes); err != nil {
			bad = err
		}
		r.ConnectedAt, r.SeenAt = time.UnixMicro(connected), time.UnixMicro(seen)
		out = append(out, r)
	}, runnersQuery, runnerGone, after, limit)
	if err == nil {
		err = bad
	}
	return out, dbErr(ctx, err)
}

// PurgeRunners implements store.Store. It only takes the write lock if there is
// something to delete.
func (s *Store) PurgeRunners(ctx context.Context) error {
	var some bool
	if err := s.reader().Get(ctx, []any{&some}, `SELECT EXISTS (SELECT 1 FROM runners WHERE NOT (`+seenLately+`))`, runnerGone); err != nil || !some {
		return dbErr(ctx, err)
	}
	return s.inTx(ctx, func(t *txn) error {
		_, err := t.Do(ctx, `DELETE FROM runners WHERE NOT (`+seenLately+`)`, runnerGone)
		return err
	})
}

// Beat implements store.Store.
func (s *Store) Beat(ctx context.Context, id, address string, alive time.Duration) ([]store.Instance, error) {
	if err := s.inTx(ctx, func(t *txn) error {
		if _, err := t.Do(ctx, `DELETE FROM instances WHERE seen_at < :now - $2 AND id <> $1`, id, (store.InstancesKept * alive).Microseconds()); err != nil {
			return err
		}
		_, err := t.Do(ctx, `INSERT INTO instances (id, address, seen_at) VALUES ($1, $2, :now)
			ON CONFLICT (id) DO UPDATE SET address = excluded.address, seen_at = excluded.seen_at`, id, address)
		return err
	}); err != nil {
		return nil, dbErr(ctx, err)
	}
	return s.Instances(ctx, alive)
}

// Instances implements store.Store.
func (s *Store) Instances(ctx context.Context, alive time.Duration) ([]store.Instance, error) {
	var out []store.Instance
	var i store.Instance
	var seen int64
	err := s.reader().Each(ctx, []any{&i.ID, &i.Address, &seen}, func() {
		i.Seen = time.UnixMicro(seen)
		out = append(out, i)
	}, `SELECT id, address, seen_at FROM instances WHERE seen_at >= :now - $1 ORDER BY id`, alive.Microseconds())
	return out, dbErr(ctx, err)
}

// Leave implements store.Store.
func (s *Store) Leave(ctx context.Context, id string) error {
	return dbErr(ctx, s.inTx(ctx, func(t *txn) error {
		_, err := t.Do(ctx, `DELETE FROM instances WHERE id = $1`, id)
		return err
	}))
}
