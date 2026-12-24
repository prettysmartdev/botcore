package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// TakeOutbox implements store.Store.
func (s *Store) TakeOutbox(ctx context.Context, queues []string, redelivery time.Duration, limit int) ([]model.OutboxEntry, error) {
	rows, err := s.pool.Query(ctx, `
		WITH due AS MATERIALIZED (
			SELECT id FROM outbox
			WHERE queue = ANY ($1::text[]) AND (sent_until IS NULL OR sent_until < clock_timestamp())
			ORDER BY id LIMIT $3
			FOR UPDATE SKIP LOCKED
		), taken AS (
			UPDATE outbox SET attempts = attempts + 1, sent_until = clock_timestamp() + $2::bigint * interval '1 microsecond'
			WHERE id IN (SELECT id FROM due)
			RETURNING id, job_id, thread_id, turn_id, attempts, queue, kind, data
		)
		SELECT job_id::text, thread_id::text, coalesce(turn_id::text, ''), attempts, queue, kind, data FROM taken ORDER BY id`,
		queues, redelivery.Microseconds(), max(limit, 0))
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.OutboxEntry, error) {
		var e model.OutboxEntry
		err := row.Scan(&e.ID, &e.Thread, &e.Turn, &e.Attempts, &e.Queue, &e.Kind, (*[]byte)(&e.Data))
		return e, err
	})
	return out, dbErr(ctx, err)
}

// OutboxDone implements store.Store.
func (s *Store) OutboxDone(ctx context.Context, id string, send func(driver.Tx) error) error {
	if !isID(id) {
		return nil
	}
	return s.inTx(ctx, func(t *txn) error {
		tag, err := t.Exec(ctx, `DELETE FROM outbox WHERE job_id = $1`, id)
		if err != nil || tag.RowsAffected() == 0 || send == nil {
			return err
		}
		return send(driverTx{t.Tx})
	})
}

// OutboxRetry implements store.Store.
func (s *Store) OutboxRetry(ctx context.Context, id string, wait time.Duration) error {
	if !isID(id) {
		return nil
	}
	_, err := s.pool.Exec(ctx, `UPDATE outbox SET sent_until = clock_timestamp() + $2::bigint * interval '1 microsecond'
		WHERE job_id = $1`, id, wait.Microseconds())
	return dbErr(ctx, err)
}

// OutboxReturn implements store.Store.
func (s *Store) OutboxReturn(ctx context.Context, e model.OutboxEntry) error {
	if !isID(e.ID) {
		return nil
	}
	_, err := s.pool.Exec(ctx, `UPDATE outbox SET sent_until = NULL, attempts = attempts - 1
		WHERE job_id = $1 AND attempts = $2`, e.ID, e.Attempts)
	return dbErr(ctx, err)
}
