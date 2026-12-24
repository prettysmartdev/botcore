package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// offered is true for a row of threads or deletions that one of the runtimes in
// the JSON array $1 can have, at some version. The sets don't depend on the row,
// so SQLite builds each once. A runner token can name thousands of pairs, and
// going through those for each row would take seconds.
const offered = `((runtime, '') IN (SELECT value ->> 'Name', value ->> 'Tenant' FROM json_each($1))
	OR (runtime, tenant) IN (SELECT value ->> 'Name', value ->> 'Tenant' FROM json_each($1)))`

// Ready implements store.Store. It is a plain read: a thread that somebody
// is claiming may be listed, and then the claim finds nothing. One statement
// sees one state, and the groups exclude each other, so no thread is listed
// twice.
func (s *Store) Ready(ctx context.Context, runtimes []store.RuntimeVersion, runners []string, limit, perTenant int) ([]driver.Wake, error) {
	// What every runnable thread has. A tenant that has such threads, but
	// none whose head turn can run here, adds no rows below.
	const candidate = `ready_at <= :now AND owner IS NULL AND NOT settle AND ` + offered
	const versions = `(SELECT value ->> 'Name', value ->> 'Tenant', value ->> 'Version' FROM json_each($1))`
	var out []driver.Wake
	var w driver.Wake
	err := s.reader().each(ctx, []any{&w.Thread, &w.Tenant}, func() { out = append(out, w) }, `
		WITH engine AS MATERIALIZED (
			SELECT id, tenant, ready_at FROM threads
			WHERE `+claimable+` AND (settle OR owner IS NOT NULL)
			ORDER BY ready_at LIMIT $2
		), tenants AS MATERIALIZED ( -- so that each tenant gets one number
			SELECT tenant, random() AS place
			FROM (SELECT DISTINCT tenant FROM threads WHERE `+candidate+`)
		), ranked AS MATERIALIZED (
			SELECT id, tenant, ready_at, row_number() OVER (PARTITION BY tenant ORDER BY ready_at, id) AS rank
			FROM threads
			WHERE `+candidate+` AND EXISTS (
				SELECT 1 FROM (SELECT `+headVersion+` AS version) head
				WHERE head.version = ''
				   OR (runtime, '', '') IN `+versions+` OR (runtime, '', head.version) IN `+versions+`
				   OR (runtime, tenant, '') IN `+versions+` OR (runtime, tenant, head.version) IN `+versions+`)
		), runnable AS MATERIALIZED (
			SELECT id, tenant, ready_at, place FROM ranked JOIN tenants USING (tenant)
			WHERE rank <= $3
			ORDER BY place, ready_at, id LIMIT $2
		), held AS MATERIALIZED (
			SELECT id, tenant, ready_at FROM threads
			WHERE owner IN (SELECT value FROM json_each($4)) AND (idle OR settle) AND ready_at <= :now
			  AND lease_until >= :now
			ORDER BY ready_at LIMIT $2
		)
		SELECT id, tenant FROM (
			SELECT 0 AS grp, 0 AS place, ready_at, id, tenant FROM engine
			UNION ALL
			SELECT 1, 0, ready_at, id, tenant FROM held
			UNION ALL
			SELECT 2, place, ready_at, id, tenant FROM runnable
		)
		ORDER BY grp, place, ready_at, id`, list(runtimes), max(limit, 0), max(perTenant, 0), list(runners))
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	return out, nil
}

// Claim implements store.Store. No other writer runs meanwhile, so a plain
// update is enough.
func (s *Store) Claim(ctx context.Context, thread, owner string, ttl time.Duration) (*model.Lease, error) {
	if owner == "" {
		return nil, fmt.Errorf("%w: a claim needs an owner", model.ErrInvalid)
	}
	l := &model.Lease{Thread: thread, Owner: owner}
	err := s.inTx(ctx, func(t *txn) error {
		err := t.get(ctx, []any{&l.Epoch}, `UPDATE threads SET owner = $2, epoch = epoch + 1, settle = 0, idle = 0,
				lease_until = :now + $3
			WHERE id = $1 AND `+claimable+` RETURNING epoch`, ident(thread), key(owner), ttl.Microseconds())
		if errors.Is(err, sql.ErrNoRows) {
			l = nil
			return nil
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return l, nil
}

// Renew implements store.Store. A lease that ran out is still renewed if
// nobody else has claimed the thread.
func (s *Store) Renew(ctx context.Context, leases []model.Lease, ttl time.Duration) ([]store.LeaseState, error) {
	states := make([]store.LeaseState, len(leases))
	if len(leases) == 0 {
		return states, nil
	}
	err := s.inTx(ctx, func(t *txn) error {
		for i, l := range leases {
			st := store.LeaseState{Thread: l.Thread}
			err := t.get(ctx, []any{&st.Waiting}, `UPDATE threads SET lease_until = :now + $4
				WHERE id = $1 AND epoch = $2 AND owner = $3
				RETURNING idle AND coalesce(ready_at <= :now, 0)`, ident(l.Thread), l.Epoch, l.Owner, ttl.Microseconds())
			if errors.Is(err, sql.ErrNoRows) {
				states[i] = store.LeaseState{Thread: l.Thread, Lost: true}
				continue
			}
			if err != nil {
				return err
			}
			var turn string
			var epoch int64
			var cancelled bool
			err = t.get(ctx, []any{&turn, &epoch, &cancelled}, `SELECT id, epoch, cancel_requested FROM turns
				WHERE thread_id = $1 AND status = 'running'`, l.Thread)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if cancelled {
				st.CancelledTurn = turn
			}
			if epoch == l.Epoch {
				st.RunningTurn = turn
			}
			states[i] = st
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return states, nil
}

// Held implements store.Store.
func (s *Store) Held(ctx context.Context, owner string) (int, error) {
	var n int
	err := s.reader().get(ctx, []any{&n}, `SELECT count(*) FROM threads WHERE owner = $1 AND lease_until > :now`, owner)
	return n, dbErr(ctx, err)
}

// HeldBy implements store.Store.
func (s *Store) HeldBy(ctx context.Context, owners []string) (map[string]int, error) {
	out := map[string]int{}
	var owner string
	var n int
	c := s.reader()
	err := c.each(ctx, []any{&owner, &n}, func() { out[owner] = n }, `SELECT owner, count(*) FROM threads
		WHERE owner IN (SELECT value FROM json_each($1)) AND lease_until > :now GROUP BY owner`, owners)
	return out, dbErr(ctx, err)
}
