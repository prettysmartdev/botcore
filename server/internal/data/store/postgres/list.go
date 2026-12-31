package postgres

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// ListThreads implements store.Store.
func (s *Store) ListThreads(ctx context.Context, f model.ThreadFilter, after store.ThreadPlace, limit int) (store.ThreadPage, error) {
	return store.ListThreads(f, after, limit, func(w store.ThreadWalk, after store.ThreadPlace, n int) ([]store.WalkedThread, error) {
		var out []store.WalkedThread
		// The first query of two goes on within a scope, and the second with the
		// scopes after it.
		for _, q := range walkQueries(f, w, after, n) {
			rows, err := s.pool.Query(ctx, q.sql, q.args...)
			if err != nil {
				return nil, dbErr(ctx, err)
			}
			found, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (t store.WalkedThread, err error) {
				err = row.Scan(&t.Key, &t.ID, &t.Outside)
				return t, err
			})
			if err != nil {
				return nil, dbErr(ctx, err)
			}
			if out = append(out, found...); len(out) >= n {
				return out[:n], nil
			}
		}
		return out, nil
	}, func(ids []string) ([]model.ThreadSummary, error) { return s.summaries(ctx, ids) })
}

// KeyCheck implements store.Store.
func (s *Store) KeyCheck(ctx context.Context, check []byte) (stored []byte, err error) {
	err = s.keyCheck(ctx, check, &stored)
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "42P01" { // the table was lost
		if _, err := schema.MigratePostgres(ctx, s.pool); err != nil {
			return nil, dbErr(ctx, err)
		}
		err = s.keyCheck(ctx, check, &stored)
	}
	return stored, dbErr(ctx, err)
}

func (s *Store) keyCheck(ctx context.Context, check []byte, stored *[]byte) error {
	return s.inTx(ctx, func(t *txn) error {
		// One that stores another value at this moment is waited for, and then this
		// does nothing.
		if len(check) > 0 {
			n, err := t.Do(ctx, `INSERT INTO installation (key_check) VALUES ($1) ON CONFLICT DO NOTHING`, check)
			if err != nil {
				return err
			}
			if n > 0 {
				if _, err := t.Do(ctx, emptyIDs); err != nil {
					return err
				}
			}
		}
		// The lock waits for a ReplaceKeyCheck that has not committed yet.
		return t.Each(ctx, []any{stored}, func() {}, `SELECT key_check FROM installation FOR SHARE`)
	})
}

// emptyIDs takes the identifiers from all names. They are made again with the key that
// the instances have, before somebody looks for one.
const emptyIDs = `UPDATE known_names SET id = NULL WHERE id IS NOT NULL`

// ReplaceKeyCheck implements store.Store.
func (s *Store) ReplaceKeyCheck(ctx context.Context, check []byte, alive time.Duration) (running int, err error) {
	err = s.inTx(ctx, func(t *txn) error {
		running = 0
		// This locks the row first. An instance that starts now either has written
		// that it is alive before the next statement looks, or reads the check value
		// after its first sign of life, and waits for this lock then.
		if _, err := t.Do(ctx, `INSERT INTO installation (key_check) VALUES ($1)
			ON CONFLICT (one) DO UPDATE SET key_check = excluded.key_check`, check); err != nil {
			return err
		}
		if err := t.Each(ctx, []any{&running}, func() {}, `SELECT count(*) FROM instances
			WHERE seen_at >= clock_timestamp() - $1::bigint * interval '1 microsecond'`, alive.Microseconds()); err != nil {
			return err
		}
		if running > 0 {
			return errRefused
		}
		_, err := t.Do(ctx, emptyIDs)
		return err
	})
	if errors.Is(err, errRefused) {
		return running, nil
	}
	return running, dbErr(ctx, err)
}

// errRefused takes back a transaction that found a reason to change nothing.
var errRefused = errors.New("refused")

type query struct {
	sql  string
	args []any
}

// arg adds an argument and returns its name in the text.
func (q *query) arg(v any) string {
	q.args = append(q.args, v)
	return fmt.Sprintf("$%d", len(q.args))
}

// walkQueries are what a walk asks, one after the other. Each reads the threads
// after a place from an index, in its order. The last column says whether a thread is
// outside of the scope. Such a thread counts towards n: to pass over it in the query
// would let one query read all threads there are. A column has its table's name, or
// ORDER BY would take the text of the same name that the query returns.
func walkQueries(f model.ThreadFilter, w store.ThreadWalk, after store.ThreadPlace, n int) []query {
	var q query
	var where []string
	and := func(format string, args ...any) {
		for i, a := range args {
			args[i] = q.arg(a)
		}
		where = append(where, fmt.Sprintf(format, args...))
	}
	build := func(cols, from, order string) query {
		out := q
		out.sql = `SELECT ` + cols + ` FROM ` + from + ` WHERE ` + strings.Join(where, " AND ") + ` ORDER BY ` + order + ` LIMIT ` + out.arg(n)
		return out
	}
	switch w {
	case store.WalkTurns:
		and("turns.status = %s::text", string(f.Status))
		where = append(where, "turns."+openTurn)
		if len(f.Under) == 0 {
			if after.ID != "" {
				and("(turns.tenant, turns.thread_id) > (%s::text, %s::uuid)", after.Key, after.ID)
			}
			return []query{build("turns.tenant, turns.thread_id::text, false", "turns", "turns.tenant, turns.thread_id")}
		}
		and("turns.tenant = %s::text", f.Under.Tenant())
		if len(f.Under) == 1 {
			if after.ID != "" {
				and("turns.thread_id > %s::uuid", after.ID)
			}
			return []query{build("turns.tenant, turns.thread_id::text, false", "turns", "turns.thread_id")}
		}
		// From thread to thread, however many turns each one has. If one that is
		// outside could fill a page alone, pages would end there again and again, and
		// each would tell more of its id.
		next := func(after string) string {
			return `SELECT turns.thread_id FROM turns WHERE ` + strings.Join(where, " AND ") + ` AND turns.thread_id > ` + after + ` ORDER BY turns.thread_id LIMIT 1`
		}
		from, to := f.Under.PathRange()
		q.sql = `WITH RECURSIVE walked (id, n) AS (
				SELECT (` + next(q.arg(cmp.Or(after.ID, store.LowestID))+"::uuid") + `), 1
				UNION ALL SELECT (` + next("walked.id") + `), n + 1 FROM walked WHERE id IS NOT NULL AND n < ` + q.arg(n) + `)
			SELECT ` + q.arg(f.Under.Tenant()) + `::text, id::text, NOT coalesce(
				(SELECT scope ~>=~ ` + q.arg(from) + `::text AND scope ~<~ ` + q.arg(to) + `::text FROM threads WHERE threads.id = walked.id), false)
			FROM walked WHERE id IS NOT NULL ORDER BY walked.id`
		return []query{q}
	case store.WalkScope:
		const cols, order = "threads.scope, threads.id::text, false", "threads.scope USING ~<~, threads.id"
		from, to := f.Under.PathRange()
		if after.ID == "" || after.Key < from {
			and("threads.scope ~>=~ %s::text AND threads.scope ~<~ %s::text", from, to)
			return []query{build(cols, "threads", order)}
		}
		if after.Key >= to {
			return nil
		}
		and("threads.scope = %s::text AND threads.id > %s::uuid", after.Key, after.ID)
		same := build(cols, "threads", "threads.id")
		q, where = query{}, nil
		and("threads.scope ~>~ %s::text AND threads.scope ~<~ %s::text", after.Key, to)
		return []query{same, build(cols, "threads", order)}
	case store.WalkRuntime:
		and("threads.runtime = %s::text", f.Runtime)
	default:
		from, to, _ := store.IDRange(f)
		and("threads.id >= %s::uuid AND threads.id <= %s::uuid", from, to)
	}
	if after.ID != "" {
		and("threads.id > %s::uuid", after.ID)
	}
	outside := "false"
	if w == store.WalkIDs && len(f.Under) > 0 {
		from, to := f.Under.PathRange()
		outside = fmt.Sprintf("NOT (threads.scope ~>=~ %s::text AND threads.scope ~<~ %s::text)", q.arg(from), q.arg(to))
	}
	return []query{build("''::text, threads.id::text, "+outside, "threads", "threads.id")}
}

// summaryQuery reads the threads $1. Each part finds its rows through an index. The
// question is looked for among the steps of the head turn.
const summaryQuery = `SELECT threads.id::text, scope, runtime, coalesce(bot_name, ''), coalesce(bot_version, 0),
		coalesce(head.status, ''), open.n, coalesce(head.runtime_version, ''),
		EXISTS (SELECT FROM steps WHERE turn_id = head.id AND kind = 'ask' AND state = 'begun'
			AND NOT EXISTS (SELECT FROM signals WHERE turn_id = steps.turn_id AND key = steps.key AND kind = 'answer')),
		coalesce(owner, ''), owner IS NOT NULL AND coalesce(lease_until <= clock_timestamp(), true), threads.created_at,
		greatest(threads.created_at, open.last, (SELECT created_at FROM events WHERE thread_id = threads.id AND seq = threads.last_seq))
	FROM threads
	CROSS JOIN LATERAL (SELECT count(*) AS n, max(created_at) AS last FROM turns WHERE thread_id = threads.id AND ` + openTurn + `) open
	LEFT JOIN LATERAL (SELECT id, status, runtime_version FROM turns WHERE thread_id = threads.id AND ` + openTurn + ` ` + headOrder + `) head ON true
	WHERE threads.id = ANY ($1::uuid[])`

func (s *Store) summaries(ctx context.Context, ids []string) ([]model.ThreadSummary, error) {
	rows, err := s.pool.Query(ctx, summaryQuery, ids)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (t model.ThreadSummary, err error) {
		var scope string
		var head model.TurnStatus
		err = row.Scan(&t.ID, &scope, &t.Runtime, &t.Bot, &t.BotVersion, &head, &t.Unfinished, &t.RuntimeVersion,
			&t.QuestionOpen, &t.Owner, &t.LeaseExpired, &t.CreatedAt, &t.ActiveAt)
		t.Scope, t.Status = model.ParseScope(scope), model.StatusOfThread(head)
		return t, err
	})
	return out, dbErr(ctx, err)
}

// seenLately is true for a runner that counts as connected. A time that lies ahead
// is from before the clock was set back.
const seenLately = `runners.seen_at BETWEEN clock_timestamp() - $1::bigint * interval '1 microsecond'
	AND clock_timestamp() + $1::bigint * interval '1 microsecond'`

var runnerGone = store.RunnerGone.Microseconds()

// putRow is a row of runners as PutRunners passes it.
type putRow struct {
	Owner    string                 `json:"owner"`
	Conn     string                 `json:"conn"`
	Instance string                 `json:"instance"`
	Token    string                 `json:"token_id"`
	Name     string                 `json:"runner_id"`
	Runtimes []model.OfferedRuntime `json:"runtimes"`
	Tenants  []string               `json:"tenants"`
	MaxTurns int                    `json:"max_turns"`
	Protocol string                 `json:"protocol"`
	For      int64                  `json:"age"`
}

// PutRunners implements store.Store.
func (s *Store) PutRunners(ctx context.Context, runners []store.RunnerSeen) error {
	if len(runners) == 0 {
		return nil
	}
	in := make([]putRow, len(runners))
	for i, r := range runners {
		in[i] = putRow{Owner: r.Owner, Conn: r.Conn, Instance: r.Instance, Token: r.Token, Name: r.Name, Runtimes: r.Runtimes,
			Tenants: r.Tenants, MaxTurns: r.MaxTurns, Protocol: r.Protocol, For: r.For.Microseconds()}
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return err
	}
	// In the order of the owners, so that two instances don't wait for each other.
	_, err = s.pool.Exec(ctx, `INSERT INTO runners (owner, conn, instance, token_id, runner_id, runtimes, tenants, max_turns, protocol, connected_at, seen_at)
		SELECT owner, conn, instance, token_id, runner_id, coalesce(nullif(runtimes, 'null'), '[]'), tenants, max_turns, protocol,
			clock_timestamp() - age * interval '1 microsecond', clock_timestamp()
		FROM jsonb_to_recordset($2::jsonb) AS r (owner text, conn text, instance text, token_id text, runner_id text,
			runtimes jsonb, tenants text[], max_turns integer, protocol text, age bigint)
		ORDER BY owner
		ON CONFLICT (owner) DO UPDATE SET conn = excluded.conn, instance = excluded.instance, token_id = excluded.token_id,
			runner_id = excluded.runner_id, runtimes = excluded.runtimes, tenants = excluded.tenants, max_turns = excluded.max_turns,
			protocol = excluded.protocol, seen_at = excluded.seen_at,
			connected_at = CASE WHEN runners.conn = excluded.conn THEN runners.connected_at ELSE excluded.connected_at END
		WHERE runners.conn = excluded.conn OR runners.connected_at < excluded.connected_at OR NOT (`+seenLately+`)`,
		runnerGone, string(raw))
	return dbErr(ctx, err)
}

// RemoveRunners implements store.Store.
func (s *Store) RemoveRunners(ctx context.Context, conns []store.RunnerConn) error {
	if len(conns) == 0 {
		return nil
	}
	owners, names := make([]string, len(conns)), make([]string, len(conns))
	for i, c := range conns {
		owners[i], names[i] = c.Owner, c.Conn
	}
	// The rows are locked in the order in which PutRunners writes them.
	_, err := s.pool.Exec(ctx, `DELETE FROM runners WHERE owner IN (SELECT owner FROM runners
		WHERE (owner, conn) IN (SELECT * FROM unnest($1::text[], $2::text[])) ORDER BY owner FOR UPDATE)`, owners, names)
	return dbErr(ctx, err)
}

// runnersQuery reads the runners after the name $2, and counts the threads of each
// through threads_owner.
const runnersQuery = `SELECT owner, conn, instance, token_id, runner_id, runtimes, tenants, max_turns, protocol, connected_at, seen_at,
		(SELECT count(*) FROM threads WHERE threads.owner = runners.owner AND ` + heldNow + `)
	FROM runners WHERE owner > $2::text AND ` + seenLately + ` ORDER BY owner LIMIT $3`

// ConnectedRunners implements store.Store.
func (s *Store) ConnectedRunners(ctx context.Context, after string, limit int) ([]model.ConnectedRunner, error) {
	rows, err := s.pool.Query(ctx, runnersQuery, runnerGone, after, limit)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (r model.ConnectedRunner, err error) {
		err = row.Scan(&r.Owner, &r.Conn, &r.Instance, &r.Token, &r.Name, &r.Runtimes, &r.Tenants, &r.MaxTurns, &r.Protocol,
			&r.ConnectedAt, &r.SeenAt, &r.Held)
		return r, err
	})
	return out, dbErr(ctx, err)
}

// PurgeRunners implements store.Store. It leaves a row that somebody is writing.
func (s *Store) PurgeRunners(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM runners WHERE owner IN (SELECT owner FROM runners
		WHERE NOT (`+seenLately+`) FOR UPDATE SKIP LOCKED)`, runnerGone)
	return dbErr(ctx, err)
}

// Beat implements store.Store. The two statements are two transactions, so the
// second sees the rows of everybody who wrote theirs before it began.
func (s *Store) Beat(ctx context.Context, id, address string, alive time.Duration) ([]store.Instance, error) {
	if _, err := s.pool.Exec(ctx, `WITH old AS (
			DELETE FROM instances WHERE id IN (SELECT id FROM instances
				WHERE seen_at < clock_timestamp() - $3::bigint * interval '1 microsecond' AND id <> $1 FOR UPDATE SKIP LOCKED)
		)
		INSERT INTO instances (id, address, seen_at) VALUES ($1, $2, clock_timestamp())
		ON CONFLICT (id) DO UPDATE SET address = excluded.address, seen_at = excluded.seen_at`,
		id, address, (store.InstancesKept * alive).Microseconds()); err != nil {
		return nil, dbErr(ctx, err)
	}
	return s.Instances(ctx, alive)
}

// Instances implements store.Store.
func (s *Store) Instances(ctx context.Context, alive time.Duration) ([]store.Instance, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, address, seen_at FROM instances
		WHERE seen_at >= clock_timestamp() - $1::bigint * interval '1 microsecond' ORDER BY id`, alive.Microseconds())
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (i store.Instance, err error) {
		return i, row.Scan(&i.ID, &i.Address, &i.Seen)
	})
	return out, dbErr(ctx, err)
}

// Leave implements store.Store.
func (s *Store) Leave(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM instances WHERE id = $1`, id)
	return dbErr(ctx, err)
}
