package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// TakeDeletions implements store.Store.
func (s *Store) TakeDeletions(ctx context.Context, runtimes []string, redelivery time.Duration, limit int) ([]model.Deletion, error) {
	rows, err := s.pool.Query(ctx, `
		WITH due AS MATERIALIZED (
			SELECT id FROM deletions
			WHERE runtime = ANY ($1::text[]) AND (sent_until IS NULL OR sent_until < clock_timestamp())
			ORDER BY id LIMIT $3
			FOR UPDATE SKIP LOCKED
		), taken AS (
			UPDATE deletions SET sent_until = clock_timestamp() + $2::bigint * interval '1 microsecond'
			WHERE id IN (SELECT id FROM due)
			RETURNING id, thread_id, runtime, scope, refs
		)
		SELECT id, thread_id::text, runtime, scope, refs FROM taken ORDER BY id`,
		runtimes, redelivery.Microseconds(), max(limit, 0))
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.Deletion, error) {
		var d model.Deletion
		var scope string
		err := row.Scan(&d.ID, &d.Thread, &d.Runtime, &scope, &d.Refs)
		d.Scope = model.ParseScope(scope)
		return d, err
	})
	return out, dbErr(ctx, err)
}

// DeletionDone implements store.Store.
func (s *Store) DeletionDone(ctx context.Context, id int64) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM deletions WHERE id = $1`, id)
	return dbErr(ctx, err)
}
