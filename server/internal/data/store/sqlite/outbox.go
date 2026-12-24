package sqlite

import (
	"cmp"
	"context"
	"database/sql"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// TakeOutbox implements store.Store.
func (s *Store) TakeOutbox(ctx context.Context, queues []string, redelivery time.Duration, limit int) ([]model.OutboxEntry, error) {
	type row struct {
		n int64
		model.OutboxEntry
	}
	var taken []row
	err := s.inTx(ctx, func(t *txn) error {
		var r row
		return t.each(ctx, []any{&r.n, &r.ID, &r.Thread, &r.Turn, &r.Attempts, &r.Queue, &r.Kind, fromJSON{&r.Data}}, func() {
			taken = append(taken, r)
		}, `UPDATE outbox SET attempts = attempts + 1, sent_until = :now + $2
			WHERE id IN (SELECT id FROM outbox
				WHERE queue IN (SELECT value FROM json_each($1)) AND (sent_until IS NULL OR sent_until < :now)
				ORDER BY id LIMIT $3)
			RETURNING id, job_id, thread_id, coalesce(turn_id, ''), attempts, queue, kind, data`,
			list(queues), redelivery.Microseconds(), max(limit, 0))
	})
	if err != nil {
		return nil, err
	}
	// RETURNING promises no order.
	slices.SortFunc(taken, func(a, b row) int { return cmp.Compare(a.n, b.n) })
	var out []model.OutboxEntry
	for _, r := range taken {
		out = append(out, r.OutboxEntry)
	}
	return out, nil
}

// OutboxDone implements store.Store.
func (s *Store) OutboxDone(ctx context.Context, id string, send func(driver.Tx) error) error {
	return s.inTx(ctx, func(t *txn) error {
		n, err := t.exec(ctx, `DELETE FROM outbox WHERE job_id = $1`, ident(id))
		if err != nil || n == 0 || send == nil {
			return err
		}
		return send(driverTx{t.q.(*sql.Tx)})
	})
}

// OutboxRetry implements store.Store.
func (s *Store) OutboxRetry(ctx context.Context, id string, wait time.Duration) error {
	return s.inTx(ctx, func(t *txn) error {
		_, err := t.exec(ctx, `UPDATE outbox SET sent_until = :now + $2 WHERE job_id = $1`, ident(id), wait.Microseconds())
		return err
	})
}

// OutboxReturn implements store.Store.
func (s *Store) OutboxReturn(ctx context.Context, e model.OutboxEntry) error {
	return s.inTx(ctx, func(t *txn) error {
		_, err := t.exec(ctx, `UPDATE outbox SET sent_until = NULL, attempts = attempts - 1
			WHERE job_id = $1 AND attempts = $2`, ident(e.ID), e.Attempts)
		return err
	})
}
