package sqlite

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// fenced is one transaction that has found the thread under a matching epoch and
// owner; see ops.Fenced. It holds the write lock, so that stays true until the
// commit.
type fenced struct {
	*ops.Fenced
	*txn
	// Whether it came from FencedTree. It makes no difference here, and is
	// checked so that a caller which works on SQLite works on Postgres.
	tree bool
}

var _ store.Fenced = (*fenced)(nil)

// Fenced implements store.Store.
func (s *Store) Fenced(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.fenced(ctx, l, false, fn)
}

// FencedTree implements store.Store.
func (s *Store) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.fenced(ctx, l, true, fn)
}

func (s *Store) fenced(ctx context.Context, l model.Lease, tree bool, fn func(store.Fenced) error) error {
	return s.inTx(ctx, func(t *txn) error {
		// The lease's time is not checked: an owner whose lease ran out may
		// go on writing until somebody else claims the thread.
		thread, err := t.getThread(ctx, `SELECT `+threadCols+` FROM threads
			WHERE id = $1 AND epoch = $2 AND owner = $3`, ops.Ident(l.Thread), l.Epoch, l.Owner)
		if errors.Is(err, ops.ErrNoRow) {
			return fmt.Errorf("%w: %q no longer holds thread %q at epoch %d", model.ErrLeaseLost, l.Owner, l.Thread, l.Epoch)
		}
		if err != nil {
			return err
		}
		return fn(&fenced{Fenced: ops.NewFenced(t, thread), txn: t, tree: tree})
	})
}

// Append implements store.Fenced. An empty turn is allowed, for an event
// that belongs to the thread as a whole.
func (f *fenced) Append(ctx context.Context, turn, stepKey string, events ...model.NewEvent) (int64, error) {
	if turn != "" {
		if err := f.Check(ctx, turn); err != nil {
			return 0, err
		}
	}
	var last int64
	if err := f.Get(ctx, []any{&last}, `UPDATE threads SET last_seq = last_seq + $2 WHERE id = $1 RETURNING last_seq`,
		f.Thread().ID, len(events)); err != nil {
		return 0, err
	}
	for i, e := range events {
		if _, err := f.Do(ctx, `INSERT INTO events (thread_id, seq, tenant, turn_id, step_key, type, id, data, created_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, :now)`, f.Thread().ID, last-int64(len(events)-1-i),
			f.Thread().Scope.Tenant(), ops.Optional(turn), stepKey, e.Type, e.ID, e.Data); err != nil {
			return 0, err
		}
		f.did.Events = true
	}
	return last, nil
}

// Extend implements store.Fenced. The clock has to know how long leases last.
func (f *fenced) Extend(ctx context.Context, ttl time.Duration) error {
	f.clock.leases(ttl)
	return f.Fenced.Extend(ctx, ttl)
}
