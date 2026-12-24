package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Ready implements store.Store. The row locks last for the statement: they
// keep two instances that sweep together from listing the same threads. The
// groups exclude each other, so no thread is listed twice, unless its lease
// runs out in the middle, and looking at it twice does no harm. The held
// group takes no locks: nobody is going to claim those.
func (s *Store) Ready(ctx context.Context, runtimes []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	names, versions := make([]string, len(runtimes)), make([]string, len(runtimes))
	for i, r := range runtimes {
		names[i], versions[i] = r.Name, r.Version
	}
	// What every runnable thread has. A tenant that has such threads, but
	// none whose head turn can run here, adds no rows below.
	const candidate = `ready_at <= clock_timestamp() AND owner IS NULL AND NOT settle AND runtime = ANY ($1::text[])`
	rows, err := s.pool.Query(ctx, `
		WITH engine AS MATERIALIZED (
			SELECT id, tenant, ready_at FROM threads
			WHERE `+claimable+` AND (settle OR owner IS NOT NULL)
			ORDER BY ready_at LIMIT $3
			FOR UPDATE SKIP LOCKED
		), runnable AS MATERIALIZED (
			SELECT r.id, r.tenant, r.ready_at, tenants.place
			FROM (
				SELECT tenant, random() AS place
				FROM (SELECT DISTINCT tenant FROM threads WHERE `+candidate+`) d
				ORDER BY place
			) tenants
			CROSS JOIN LATERAL (
				SELECT id, tenant, ready_at FROM threads
				WHERE tenant = tenants.tenant AND `+candidate+` AND EXISTS (
					SELECT FROM unnest($1::text[], $2::text[]) AS o (name, version),
						(SELECT `+headVersion+` AS version) head
					WHERE o.name = threads.runtime
					  AND (o.version = '' OR head.version = '' OR o.version = head.version))
				ORDER BY ready_at LIMIT $4
				FOR UPDATE SKIP LOCKED
			) r
			LIMIT $3
		), held AS MATERIALIZED (
			SELECT id, tenant, ready_at FROM threads
			WHERE owner = ANY ($5::text[]) AND idle AND ready_at <= clock_timestamp()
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
		ORDER BY grp, place, ready_at, id`, names, versions, max(limit, 0), max(perTenant, 0), runners)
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

// Renew implements store.Store. A lease that ran out is still renewed if
// nobody else has claimed the thread.
func (s *Store) Renew(ctx context.Context, leases []model.Lease, ttl time.Duration) ([]store.LeaseState, error) {
	var ids, owners []string
	var epochs []int64
	for _, l := range leases {
		if isID(l.Thread) {
			ids, owners, epochs = append(ids, l.Thread), append(owners, l.Owner), append(epochs, l.Epoch)
		}
	}
	// The inner select takes the locks in the common order. An update on
	// its own would take them in any order.
	rows, err := s.pool.Query(ctx, `
		WITH held AS MATERIALIZED (
			SELECT t.id FROM threads t
			JOIN unnest($1::text[]::uuid[], $2::bigint[], $3::text[]) AS l (id, epoch, owner)
			  ON t.id = l.id AND t.epoch = l.epoch AND t.owner = l.owner
			ORDER BY t.depth DESC, t.id FOR UPDATE OF t
		), locked AS MATERIALIZED (
			-- Reads all of held, so every lock is taken before any update.
			SELECT coalesce(array_agg(id), '{}') AS ids FROM held
		)
		UPDATE threads SET lease_until = clock_timestamp() + $4::bigint * interval '1 microsecond'
		WHERE id = ANY ((SELECT ids FROM locked)::uuid[])
		RETURNING id::text, epoch, owner, idle AND coalesce(ready_at <= clock_timestamp(), false)`, ids, epochs, owners, ttl.Microseconds())
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	renewed := map[model.Lease]bool{}
	waits := map[string]bool{}
	var l model.Lease
	var waiting bool
	if _, err := pgx.ForEachRow(rows, []any{&l.Thread, &l.Epoch, &l.Owner, &waiting}, func() error {
		renewed[l], waits[l.Thread] = true, waiting
		return nil
	}); err != nil {
		return nil, dbErr(ctx, err)
	}

	// A second statement, so it sees a cancel the first one waited for.
	rows, err = s.pool.Query(ctx, `SELECT thread_id::text, id::text, epoch, cancel_requested FROM turns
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
		states[i] = store.LeaseState{Thread: l.Thread, Lost: !renewed[l]}
		if !renewed[l] {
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

// Held implements store.Store.
func (s *Store) Held(ctx context.Context, owner string) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM threads
		WHERE owner = $1 AND lease_until > clock_timestamp()`, owner).Scan(&n)
	return n, dbErr(ctx, err)
}
