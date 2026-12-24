package sqlite

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// TakeDeletions implements store.Store.
func (s *Store) TakeDeletions(ctx context.Context, runtimes []string, redelivery time.Duration, limit int) ([]model.Deletion, error) {
	var out []model.Deletion
	err := s.inTx(ctx, func(t *txn) error {
		var d model.Deletion
		var scope string
		return t.each(ctx, []any{&d.ID, &d.Thread, &d.Runtime, &scope, fromJSON{&d.Refs}}, func() {
			d.Scope = model.ParseScope(scope)
			out = append(out, d)
		}, `UPDATE deletions SET sent_until = :now + $2
			WHERE id IN (SELECT id FROM deletions
				WHERE runtime IN (SELECT value FROM json_each($1)) AND (sent_until IS NULL OR sent_until < :now)
				ORDER BY id LIMIT $3)
			RETURNING id, thread_id, runtime, scope, refs`,
			list(runtimes), redelivery.Microseconds(), max(limit, 0))
	})
	if err != nil {
		return nil, err
	}
	// RETURNING promises no order.
	slices.SortFunc(out, func(a, b model.Deletion) int { return cmp.Compare(a.ID, b.ID) })
	return out, nil
}

// DeletionDone implements store.Store.
func (s *Store) DeletionDone(ctx context.Context, id int64) error {
	return s.inTx(ctx, func(t *txn) error {
		_, err := t.exec(ctx, `DELETE FROM deletions WHERE id = $1`, id)
		return err
	})
}

// list makes a nil slice an empty JSON array and not null.
func list[T any](v []T) []T {
	if v == nil {
		return []T{}
	}
	return v
}
