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
// keep two instances that sweep together from listing the same threads.
func (s *Store) Ready(ctx context.Context, runtimes []string, limit, perTenant int) ([]driver.Wake, error) {
	const match = claimable + ` AND (runtime = ANY ($1::text[]) OR settle OR owner IS NOT NULL)`
	rows, err := s.pool.Query(ctx, `
		SELECT r.id::text, r.tenant
		FROM (
			SELECT tenant FROM (SELECT DISTINCT tenant FROM threads WHERE `+match+`) d
			ORDER BY random()
		) tenants
		CROSS JOIN LATERAL (
			SELECT id, tenant FROM threads
			WHERE tenant = tenants.tenant AND `+match+`
			ORDER BY ready_at LIMIT $3
			FOR UPDATE SKIP LOCKED
		) r
		LIMIT $2`, runtimes, max(limit, 0), max(perTenant, 0))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (driver.Wake, error) {
		var w driver.Wake
		err := row.Scan(&w.Thread, &w.Tenant)
		return w, err
	})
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
		UPDATE threads SET owner = $2, epoch = epoch + 1, settle = false,
			lease_until = clock_timestamp() + $3::bigint * interval '1 microsecond'
		WHERE id IN (SELECT id FROM threads WHERE id = $1 AND `+claimable+` FOR UPDATE SKIP LOCKED)
		RETURNING epoch`, thread, owner, ttl.Microseconds()).Scan(&l.Epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, dbErr(err)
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
		RETURNING id::text, epoch, owner`, ids, epochs, owners, ttl.Microseconds())
	if err != nil {
		return nil, dbErr(err)
	}
	renewed := map[model.Lease]bool{}
	var l model.Lease
	if _, err := pgx.ForEachRow(rows, []any{&l.Thread, &l.Epoch, &l.Owner}, func() error {
		renewed[l] = true
		return nil
	}); err != nil {
		return nil, dbErr(err)
	}

	// A second statement, so it sees a cancel the first one waited for.
	rows, err = s.pool.Query(ctx, `SELECT thread_id::text, id::text FROM turns
		WHERE thread_id = ANY ($1::text[]::uuid[]) AND status = 'running' AND cancel_requested`, ids)
	if err != nil {
		return nil, err
	}
	cancelled := map[string]string{}
	var thread, turn string
	if _, err := pgx.ForEachRow(rows, []any{&thread, &turn}, func() error {
		cancelled[thread] = turn
		return nil
	}); err != nil {
		return nil, err
	}

	states := make([]store.LeaseState, len(leases))
	for i, l := range leases {
		states[i] = store.LeaseState{Thread: l.Thread, Lost: !renewed[l]}
		if renewed[l] {
			states[i].CancelledTurn = cancelled[l.Thread]
		}
	}
	return states, nil
}

// Held implements store.Store.
func (s *Store) Held(ctx context.Context, owner string) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM threads
		WHERE owner = $1 AND lease_until > clock_timestamp()`, owner).Scan(&n)
	return n, err
}
