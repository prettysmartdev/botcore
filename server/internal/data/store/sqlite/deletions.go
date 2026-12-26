package sqlite

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// TakeDeletions implements store.Store.
func (s *Store) TakeDeletions(ctx context.Context, runtimes []store.RuntimeVersion, redelivery time.Duration, limit int) ([]model.Deletion, error) {
	var out []model.Deletion
	err := s.inTx(ctx, func(t *txn) error {
		var d model.Deletion
		var scope string
		return t.Each(ctx, []any{&d.ID, &d.Take, &d.Thread, &d.Runtime, &scope, ops.JSON{To: &d.Refs}}, func() {
			d.Scope = model.ParseScope(scope)
			out = append(out, d)
		}, `UPDATE deletions SET take = lower(hex(randomblob(16))), takes = takes + 1, sent_until = :now + ($2 << min(takes, $4))
			WHERE id IN (SELECT id FROM deletions
				WHERE `+offered+` AND (sent_until IS NULL OR sent_until < :now)
				ORDER BY id LIMIT $3)
			RETURNING id, take, thread_id, runtime, scope, refs`,
			list(runtimes), redelivery.Microseconds(), max(limit, 0), store.MaxDoublings)
	})
	if err != nil {
		return nil, err
	}
	// RETURNING promises no order.
	slices.SortFunc(out, func(a, b model.Deletion) int { return cmp.Compare(a.ID, b.ID) })
	return out, nil
}

// DeletionDone implements store.Store.
func (s *Store) DeletionDone(ctx context.Context, id int64, take string, by *model.Serves) error {
	return s.inTx(ctx, func(t *txn) error {
		query, args := `DELETE FROM deletions WHERE id = $1 AND take = $2`, []any{id, ops.Ident(take)}
		if by != nil {
			query += ` AND runtime IN (SELECT value FROM json_each($3)) AND tenant IN (SELECT value FROM json_each($4))`
			args = append(args, list(by.Runtimes), list(by.Tenants))
		}
		_, err := t.Do(ctx, query, args...)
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
