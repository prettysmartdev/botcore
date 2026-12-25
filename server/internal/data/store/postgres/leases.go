package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// unowned is true for a thread that is in the index threads_runnable.
const unowned = `ready_at IS NOT NULL AND owner IS NULL AND NOT settle`

// The hash of a tenant's name. Tenants are looked at in its order, which has
// nothing to do with who they are.
const tenantHash = `hashtextextended(tenant, 0)`

// served is true for a row of threads that one of the offers can go on with.
const served = `EXISTS (SELECT FROM offers v, (SELECT ` + headVersion + ` AS version) head
	WHERE v.name = threads.runtime AND v.tenant IN ('', threads.tenant)
	  AND (v.version = '' OR head.version = '' OR v.version = head.version))`

// runnable gives the threads of the tenant c.tenant that can run here, the one
// that has been ready longest first and at most as many as the limit says. A
// thread that waits for a version of its runtime that nobody here has isn't one
// of them.
func runnable(limit string) string {
	return `SELECT r.* FROM (SELECT DISTINCT name FROM offers WHERE tenant IN ('', c.tenant)) o
		CROSS JOIN LATERAL (
			SELECT id, tenant, ready_at FROM threads
			WHERE runtime = o.name AND ` + tenantHash + ` = c.hash AND tenant = c.tenant
			  AND ` + unowned + ` AND ready_at <= statement_timestamp()
			  AND ` + served + `
			ORDER BY ready_at LIMIT ` + limit + `
		) r
		ORDER BY r.ready_at LIMIT ` + limit
}

// walk is a recursive query that goes from tenant to tenant in the order of
// their hashes. It takes one step for each tenant that has free threads of a
// runtime that is offered here, however many threads that are, and no more steps
// than are asked for. Its first row is the place where it begins.
func walk(name, from, while string) string {
	return name + ` (hash, tenant, step) AS (
		SELECT ` + from + `, '', 0
		UNION ALL
		SELECT n.hash, n.tenant, w.step + 1 FROM ` + name + ` w CROSS JOIN LATERAL (
			SELECT * FROM (
				SELECT t.* FROM (SELECT DISTINCT name FROM offers WHERE tenant = '') o CROSS JOIN LATERAL (
					SELECT ` + tenantHash + ` AS hash, tenant FROM threads
					WHERE runtime = o.name AND ` + unowned + ` AND (` + tenantHash + `, tenant) > (w.hash, w.tenant)
					ORDER BY ` + tenantHash + `, tenant LIMIT 1
				) t
				UNION ALL
				SELECT hash, tenant FROM own WHERE (hash, tenant) > (w.hash, w.tenant)
			) next ORDER BY hash, tenant LIMIT 1
		) n ` + while + `
	)`
}

// readyQuery is what Ready asks. The tenants whose threads it lists are drawn
// from those that come after a random place in the order of the hashes, $7, and
// begin again with the first after the last. It looks for $8 of them, more than
// it needs, so that with fewer than that all have the same chance.
//
// It takes the time from statement_timestamp, which can be used to search an
// index and clock_timestamp can't.
var readyQuery = `
	WITH RECURSIVE offers AS MATERIALIZED (
		SELECT DISTINCT name, version, tenant FROM unnest($1::text[], $2::text[], $6::text[]) AS o (name, version, tenant)
	), own AS MATERIALIZED ( -- tenants with threads for a runner that serves only them
		SELECT DISTINCT ` + tenantHash + ` AS hash, tenant FROM offers o
		WHERE tenant <> '' AND EXISTS (SELECT FROM threads
			WHERE runtime = o.name AND ` + tenantHash + ` = hashtextextended(o.tenant, 0) AND tenant = o.tenant AND ` + unowned + `)
	), ` + walk("after", "$7::bigint", "") + `, ` + walk("before", "-9223372036854775808", "WHERE n.hash <= $7::bigint") + `,
	chosen AS MATERIALIZED (
		SELECT hash, tenant, random() AS place FROM (
			SELECT * FROM (SELECT * FROM after WHERE step > 0) a
			UNION ALL
			SELECT * FROM (SELECT * FROM before WHERE step > 0) b
		) c
		WHERE EXISTS (` + runnable("1") + `)
		LIMIT $8
	), settling AS MATERIALIZED (
		SELECT id, tenant, ready_at FROM threads
		WHERE ` + claimable + ` AND settle
		ORDER BY ready_at LIMIT $3
	), lost AS MATERIALIZED (
		SELECT id, tenant, ready_at, ` + served + ` AS served FROM threads
		WHERE ` + claimable + ` AND owner IS NOT NULL AND NOT settle
	), engine AS (
		SELECT * FROM settling
		UNION ALL
		(SELECT id, tenant, ready_at FROM lost WHERE served ORDER BY ready_at LIMIT $3)
		UNION ALL
		(SELECT id, tenant, ready_at FROM lost WHERE NOT served ORDER BY random() LIMIT least($3, $9))
	), runnable AS MATERIALIZED (
		SELECT r.*, c.place
		FROM (SELECT * FROM chosen ORDER BY place) c CROSS JOIN LATERAL (` + runnable("$4") + `) r
		LIMIT $3
	), held AS MATERIALIZED (
		SELECT id, tenant, ready_at FROM threads
		WHERE owner = ANY ($5::text[]) AND (idle OR settle AND EXISTS (SELECT FROM turns
				WHERE thread_id = threads.id AND status = 'queued' AND cancel_requested)) AND ready_at <= clock_timestamp()
		  AND lease_until >= clock_timestamp()
		ORDER BY ready_at LIMIT $3
	)
	SELECT id::text, tenant FROM (
		SELECT 0 AS grp, 0 AS place, ready_at, id, tenant FROM engine
		UNION ALL
		SELECT 1, 0, ready_at, id, tenant FROM held
		UNION ALL
		SELECT 2, place, ready_at, id, tenant FROM runnable
	) listed
	ORDER BY grp, place, ready_at, id`

// readyArgs are its arguments.
func readyArgs(runtimes []store.RuntimeVersion, runners []string, limit, perTenant int) []any {
	names, versions, tenants := columns(runtimes)
	limit = max(limit, 0)
	return []any{names, versions, limit, max(perTenant, 0), runners, tenants, int64(rand.Uint64()), 2 * limit, store.ReadyUnserved}
}

// Ready implements store.Store. It only reads. A lock on a row, even for the time
// of the statement, would keep a runner from renewing a lease that has just run
// out. So two instances that look together may list the same threads, and a
// thread that somebody has locked is listed too: the claim decides. The groups
// exclude each other, so no thread is listed twice, unless its lease runs out in
// the middle, and looking at it twice does no harm.
func (s *Store) Ready(ctx context.Context, runtimes []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	rows, err := s.pool.Query(ctx, readyQuery, readyArgs(runtimes, runners, limit, perTenant)...)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	wakes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (driver.Wake, error) {
		var w driver.Wake
		err := row.Scan(&w.Thread, &w.Tenant)
		return w, err
	})
	return wakes, dbErr(ctx, err)
}

// columns are the fields of the runtimes as arrays.
func columns(runtimes []store.RuntimeVersion) (names, versions, tenants []string) {
	n := len(runtimes)
	names, versions, tenants = make([]string, n), make([]string, n), make([]string, n)
	for i, r := range runtimes {
		names[i], versions[i], tenants[i] = r.Name, r.Version, r.Tenant
	}
	return names, versions, tenants
}

// Claim implements store.Store.
func (s *Store) Claim(ctx context.Context, thread, owner string, ttl time.Duration) (*model.Lease, error) {
	if owner == "" {
		return nil, fmt.Errorf("%w: a claim needs an owner", model.ErrInvalid)
	}
	if !isID(thread) {
		return nil, nil
	}
	l := model.Lease{Thread: thread, Owner: owner}
	err := s.pool.QueryRow(ctx, `
		UPDATE threads SET owner = $2, epoch = epoch + 1, settle = false, idle = false,
			lease_until = clock_timestamp() + $3::bigint * interval '1 microsecond'
		WHERE id IN (SELECT id FROM threads WHERE id = $1 AND `+claimable+` FOR UPDATE SKIP LOCKED)
		RETURNING epoch`, thread, owner, ttl.Microseconds()).Scan(&l.Epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	return &l, nil
}

// Renew skips a thread that is locked and tries again a few times, because most
// transactions are over in a moment. That is all the time it may cost the other
// leases.
const (
	renewTries = 5
	renewPause = 20 * time.Millisecond
)

// Renew implements store.Store. A lease that ran out is still renewed if
// nobody else has claimed the thread.
func (s *Store) Renew(ctx context.Context, leases []model.Lease, ttl time.Duration) ([]store.LeaseState, error) {
	var ids []string
	var open []model.Lease // not renewed yet, and not known to be lost
	for _, l := range leases {
		if isID(l.Thread) {
			ids, open = append(ids, l.Thread), append(open, l)
		}
	}
	known := map[model.Lease]leaseRow{} // those that are not lost
	pause := backoff{renewPause, renewPause}
	for try := 1; len(open) > 0; try++ {
		done, err := s.renew(ctx, open, ttl)
		if err != nil {
			return nil, err
		}
		maps.Copy(known, done)
		open = slices.DeleteFunc(open, func(l model.Lease) bool { _, ok := done[l]; return ok })
		if len(open) == 0 {
			break
		}
		// The rest is lost or locked. This read doesn't wait for a lock.
		left, err := s.matching(ctx, open)
		if err != nil {
			return nil, err
		}
		open = open[:0]
		for l := range left {
			open = append(open, l)
		}
		if try == renewTries {
			maps.Copy(known, left)
			break
		}
		if len(open) > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(pause.next()):
			}
		}
	}

	// A second statement, so it sees a cancel that had a thread locked before.
	rows, err := s.pool.Query(ctx, `SELECT thread_id::text, id::text, epoch, cancel_requested FROM turns
		WHERE thread_id = ANY ($1::text[]::uuid[]) AND status = 'running'`, ids)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	running := map[string]model.Turn{}
	var t model.Turn
	if _, err := pgx.ForEachRow(rows, []any{&t.ThreadID, &t.ID, &t.Epoch, &t.CancelRequested}, func() error {
		running[t.ThreadID] = t
		return nil
	}); err != nil {
		return nil, dbErr(ctx, err)
	}

	states := make([]store.LeaseState, len(leases))
	for i, l := range leases {
		row, ok := known[l]
		if !ok {
			states[i] = store.LeaseState{Thread: l.Thread, Lost: true}
			continue
		}
		states[i] = store.LeaseState{Thread: l.Thread, NotRenewed: !row.extended, Waiting: row.waiting}
		t := running[l.Thread]
		if t.CancelRequested {
			states[i].CancelledTurn = t.ID
		}
		if t.Epoch == l.Epoch {
			states[i].RunningTurn = t.ID
		}
	}
	return states, nil
}

// leaseRow is what a heartbeat finds out about a lease that is not lost: whether
// it was extended, and whether the thread is held idle and has work.
type leaseRow struct{ extended, waiting bool }

// renew extends those of the leases that match and whose thread isn't locked,
// unless a turn waits for the owner to accept it. It returns all of these.
func (s *Store) renew(ctx context.Context, leases []model.Lease, ttl time.Duration) (map[model.Lease]leaseRow, error) {
	return s.collectLeases(ctx, leases, `
		WITH held AS MATERIALIZED (
			SELECT t.id, CASE
				WHEN t.idle THEN coalesce(t.ready_at > clock_timestamp() - $4::bigint * interval '1 microsecond', true)
				ELSE EXISTS (SELECT FROM turns WHERE thread_id = t.id AND status = 'running' AND epoch = t.epoch) END AS extend
			FROM threads t `+joinLeases+` FOR UPDATE OF t SKIP LOCKED
		)
		UPDATE threads t SET lease_until = CASE WHEN held.extend
			THEN clock_timestamp() + $4::bigint * interval '1 microsecond' ELSE t.lease_until END
		FROM held WHERE t.id = held.id
		RETURNING t.id::text, t.epoch, t.owner, held.extend, t.idle AND coalesce(t.ready_at <= clock_timestamp(), false)`, ttl.Microseconds())
}

// matching returns those of the leases that are not lost, as renew does.
func (s *Store) matching(ctx context.Context, leases []model.Lease) (map[model.Lease]leaseRow, error) {
	return s.collectLeases(ctx, leases, `SELECT t.id::text, t.epoch, t.owner, false,
		t.idle AND coalesce(t.ready_at <= clock_timestamp(), false) FROM threads t `+joinLeases)
}

// joinLeases keeps the rows of t that match a lease in the first three
// parameters of a statement.
const joinLeases = `JOIN unnest($1::text[]::uuid[], $2::bigint[], $3::text[]) AS l (id, epoch, owner)
	ON t.id = l.id AND t.epoch = l.epoch AND t.owner = l.owner`

func (s *Store) collectLeases(ctx context.Context, leases []model.Lease, query string, args ...any) (map[model.Lease]leaseRow, error) {
	ids, epochs, owners := make([]string, len(leases)), make([]int64, len(leases)), make([]string, len(leases))
	for i, l := range leases {
		ids[i], epochs[i], owners[i] = l.Thread, l.Epoch, l.Owner
	}
	rows, err := s.pool.Query(ctx, query, append([]any{ids, epochs, owners}, args...)...)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out := map[model.Lease]leaseRow{}
	var l model.Lease
	var row leaseRow
	_, err = pgx.ForEachRow(rows, []any{&l.Thread, &l.Epoch, &l.Owner, &row.extended, &row.waiting}, func() error {
		out[l] = row
		return nil
	})
	return out, dbErr(ctx, err)
}

// heldNow is true for a thread that takes one of its owner's slots.
const heldNow = `(lease_until > clock_timestamp() OR EXISTS (SELECT FROM turns
	WHERE thread_id = threads.id AND status = 'running' AND epoch = threads.epoch))`

// Held implements store.Store.
func (s *Store) Held(ctx context.Context, owner string) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM threads
		WHERE owner = $1 AND `+heldNow, owner).Scan(&n)
	return n, dbErr(ctx, err)
}

// HeldBy implements store.Store.
func (s *Store) HeldBy(ctx context.Context, owners []string) (map[string]int, error) {
	out := map[string]int{}
	rows, err := s.pool.Query(ctx, `SELECT owner, count(*) FROM threads
		WHERE owner = ANY ($1::text[]) AND `+heldNow+` GROUP BY owner`, owners)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	var owner string
	var n int
	_, err = pgx.ForEachRow(rows, []any{&owner, &n}, func() error { out[owner] = n; return nil })
	return out, dbErr(ctx, err)
}

// CancelledOf implements store.Store.
func (s *Store) CancelledOf(ctx context.Context, owners []string) ([]store.RunningTurn, error) {
	rows, err := s.pool.Query(ctx, `SELECT t.id::text, u.id::text, t.owner FROM threads t JOIN turns u ON u.thread_id = t.id
		WHERE t.owner = ANY ($1::text[]) AND u.status = 'running' AND u.epoch = t.epoch AND u.cancel_requested`, owners)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[store.RunningTurn])
	return out, dbErr(ctx, err)
}

// Now implements store.Store.
func (s *Store) Now(ctx context.Context) (time.Time, error) {
	var now time.Time
	err := s.pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now)
	return now, dbErr(ctx, err)
}
