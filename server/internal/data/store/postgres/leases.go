package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// What every runnable thread has. A tenant that has such threads, but none whose
// head turn can run here, adds no rows to the list.
const candidate = `ready_at <= clock_timestamp() AND owner IS NULL AND NOT settle AND runtime = ANY ($1::text[])`

// And one that a tenant needs for its threads to be worth a look.
const served = `EXISTS (SELECT FROM unnest($1::text[], $6::text[]) AS o (name, tenant)
	WHERE o.name = threads.runtime AND o.tenant IN ('', threads.tenant))`

// readyQuery is what Ready asks.
const readyQuery = `
	WITH engine AS MATERIALIZED (
		SELECT id, tenant, ready_at FROM threads
		WHERE ` + claimable + ` AND (settle OR owner IS NOT NULL)
		ORDER BY ready_at LIMIT $3
	), runnable AS MATERIALIZED (
		SELECT r.id, r.tenant, r.ready_at, tenants.place
		FROM (
			SELECT tenant, random() AS place
			FROM (SELECT DISTINCT tenant FROM threads WHERE ` + candidate + ` AND ` + served + `) d
			ORDER BY place
		) tenants
		CROSS JOIN LATERAL (
			SELECT id, tenant, ready_at FROM threads
			WHERE tenant = tenants.tenant AND ` + candidate + ` AND EXISTS (
				SELECT FROM unnest($1::text[], $2::text[], $6::text[]) AS o (name, version, tenant),
					(SELECT ` + headVersion + ` AS version) head
				WHERE o.name = threads.runtime AND o.tenant IN ('', threads.tenant)
				  AND (o.version = '' OR head.version = '' OR o.version = head.version))
			ORDER BY ready_at LIMIT $4
		) r
		LIMIT $3
	), held AS MATERIALIZED (
		SELECT id, tenant, ready_at FROM threads
		WHERE owner = ANY ($5::text[]) AND (idle OR settle) AND ready_at <= clock_timestamp()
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

// Ready implements store.Store. It only reads. A lock on a row, even for the time
// of the statement, would keep a runner from renewing a lease that has just run
// out. So two instances that look together may list the same threads, and a
// thread that somebody has locked is listed too: the claim decides. The groups
// exclude each other, so no thread is listed twice, unless its lease runs out in
// the middle, and looking at it twice does no harm.
func (s *Store) Ready(ctx context.Context, runtimes []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	names, versions, tenants := columns(runtimes)
	rows, err := s.pool.Query(ctx, readyQuery, names, versions, max(limit, 0), max(perTenant, 0), runners, tenants)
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
	renewed := map[model.Lease]bool{}
	standing := map[model.Lease]bool{} // not renewed, and not lost
	waits := map[string]bool{}
	for try := 1; len(open) > 0; try++ {
		done, err := s.renew(ctx, open, ttl)
		if err != nil {
			return nil, err
		}
		for l, waiting := range done {
			renewed[l], waits[l.Thread] = true, waiting
		}
		open = slices.DeleteFunc(open, func(l model.Lease) bool { return renewed[l] })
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
			for l, waiting := range left {
				standing[l], waits[l.Thread] = true, waiting
			}
			break
		}
		if len(open) > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(renewPause):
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
		states[i] = store.LeaseState{Thread: l.Thread, Lost: !renewed[l] && !standing[l], NotRenewed: standing[l]}
		if states[i].Lost {
			continue
		}
		states[i].Waiting = waits[l.Thread]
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

// renew extends those of the leases that match and whose thread isn't locked. It
// returns them, and whether each has work waiting.
func (s *Store) renew(ctx context.Context, leases []model.Lease, ttl time.Duration) (map[model.Lease]bool, error) {
	return s.collectLeases(ctx, leases, `
		WITH held AS MATERIALIZED (
			SELECT t.id FROM threads t `+joinLeases+` FOR UPDATE OF t SKIP LOCKED
		)
		UPDATE threads SET lease_until = clock_timestamp() + $4::bigint * interval '1 microsecond'
		WHERE id IN (SELECT id FROM held)
		RETURNING id::text, epoch, owner, idle AND coalesce(ready_at <= clock_timestamp(), false)`, ttl.Microseconds())
}

// matching returns those of the leases that are not lost, as renew does.
func (s *Store) matching(ctx context.Context, leases []model.Lease) (map[model.Lease]bool, error) {
	return s.collectLeases(ctx, leases, `SELECT t.id::text, t.epoch, t.owner,
		t.idle AND coalesce(t.ready_at <= clock_timestamp(), false) FROM threads t `+joinLeases)
}

// joinLeases keeps the rows of t that match a lease in the first three
// parameters of a statement.
const joinLeases = `JOIN unnest($1::text[]::uuid[], $2::bigint[], $3::text[]) AS l (id, epoch, owner)
	ON t.id = l.id AND t.epoch = l.epoch AND t.owner = l.owner`

func (s *Store) collectLeases(ctx context.Context, leases []model.Lease, query string, args ...any) (map[model.Lease]bool, error) {
	ids, epochs, owners := make([]string, len(leases)), make([]int64, len(leases)), make([]string, len(leases))
	for i, l := range leases {
		ids[i], epochs[i], owners[i] = l.Thread, l.Epoch, l.Owner
	}
	rows, err := s.pool.Query(ctx, query, append([]any{ids, epochs, owners}, args...)...)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out := map[model.Lease]bool{}
	var l model.Lease
	var waiting bool
	_, err = pgx.ForEachRow(rows, []any{&l.Thread, &l.Epoch, &l.Owner, &waiting}, func() error {
		out[l] = waiting
		return nil
	})
	return out, dbErr(ctx, err)
}

// Held implements store.Store.
func (s *Store) Held(ctx context.Context, owner string) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM threads
		WHERE owner = $1 AND lease_until > clock_timestamp()`, owner).Scan(&n)
	return n, dbErr(ctx, err)
}

// HeldBy implements store.Store.
func (s *Store) HeldBy(ctx context.Context, owners []string) (map[string]int, error) {
	out := map[string]int{}
	rows, err := s.pool.Query(ctx, `SELECT owner, count(*) FROM threads
		WHERE owner = ANY ($1::text[]) AND lease_until > clock_timestamp() GROUP BY owner`, owners)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	var owner string
	var n int
	_, err = pgx.ForEachRow(rows, []any{&owner, &n}, func() error { out[owner] = n; return nil })
	return out, dbErr(ctx, err)
}
