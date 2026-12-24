package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// TakeDeletions implements store.Store.
func (s *Store) TakeDeletions(ctx context.Context, runtimes []store.RuntimeVersion, redelivery time.Duration, limit int) ([]model.Deletion, error) {
	names, _, tenants := columns(runtimes)
	rows, err := s.pool.Query(ctx, `
		WITH due AS MATERIALIZED (
			SELECT id FROM deletions
			WHERE runtime = ANY ($1::text[]) AND EXISTS (SELECT FROM unnest($1::text[], $4::text[]) AS o (name, tenant)
				WHERE o.name = deletions.runtime AND o.tenant IN ('', deletions.tenant))
			  AND (sent_until IS NULL OR sent_until < clock_timestamp())
			ORDER BY id LIMIT $3
			FOR UPDATE SKIP LOCKED
		), taken AS (
			UPDATE deletions SET take = gen_random_uuid()::text, takes = takes + 1,
				sent_until = clock_timestamp() + ($2::bigint << least(takes, $5)) * interval '1 microsecond'
			WHERE id IN (SELECT id FROM due)
			RETURNING id, take, thread_id, runtime, scope, refs
		)
		SELECT id, take, thread_id::text, runtime, scope, refs FROM taken ORDER BY id`,
		names, redelivery.Microseconds(), max(limit, 0), tenants, store.MaxDoublings)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.Deletion, error) {
		var d model.Deletion
		var scope string
		err := row.Scan(&d.ID, &d.Take, &d.Thread, &d.Runtime, &scope, &d.Refs)
		d.Scope = model.ParseScope(scope)
		return d, err
	})
	return out, dbErr(ctx, err)
}

// DeletionDone implements store.Store.
func (s *Store) DeletionDone(ctx context.Context, id int64, take string, by *model.Serves) error {
	if model.CheckText(take) != nil {
		return nil // no take has such a name
	}
	query, args := `DELETE FROM deletions WHERE id = $1 AND take = $2`, []any{id, take}
	if by != nil {
		query += ` AND runtime = ANY ($3::text[]) AND tenant = ANY ($4::text[])`
		args = append(args, by.Runtimes, by.Tenants)
	}
	_, err := s.pool.Exec(ctx, query, args...)
	return dbErr(ctx, err)
}
