package postgres

import (
	"context"
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// fenced is one transaction that has the thread's row locked under a matching epoch
// and owner; see ops.Fenced. Only its Append stores events, and only Store.fenced
// makes one, in a transaction that has the append lock.
type fenced struct {
	*ops.Fenced
	*txn
}

var _ store.Fenced = (*fenced)(nil)

// Fenced implements store.Store.
func (s *Store) Fenced(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.fenced(ctx, l, "", fn)
}

// FencedTree implements store.Store.
func (s *Store) FencedTree(ctx context.Context, l model.Lease, fn func(store.Fenced) error) error {
	return s.fenced(ctx, l, family, fn)
}

// family selects the thread $1, its parent and its children with unfinished turns,
// each once. Most threads have no children, and then it doesn't look at turns: with
// statistics from a quiet moment, Postgres would read all unfinished ones.
const family = `SELECT id FROM threads WHERE id = $1
	UNION SELECT parent_id FROM threads WHERE id = $1 AND parent_id IS NOT NULL
	UNION SELECT u.thread_id FROM threads p JOIN turns u ON u.root_id = p.root_id AND u.parent_id = p.id
		WHERE p.id = $1 AND (SELECT EXISTS (SELECT FROM threads WHERE parent_id = $1)) AND ` + openTurn

// fenced is Fenced, and with a list of threads to lock it is FencedTree.
func (s *Store) fenced(ctx context.Context, l model.Lease, tree string, fn func(store.Fenced) error) error {
	w := want{rank: runnersWrite, line: l.Thread, begin: s.begins.appending, list: tree, parent: tree != "", lease: &l}
	return s.acquire(ctx, w, func(t *txn, own *model.Thread, held []model.Thread) error {
		var locked func(context.Context) ([]string, error)
		if tree != "" {
			locked = func(context.Context) (ids []string, _ error) {
				for _, th := range held {
					ids = append(ids, th.ID)
				}
				return ids, nil
			}
		}
		return fn(&fenced{ops.NewFenced(t, *own, locked), t})
	})
}

func leaseLost(l model.Lease) error {
	return fmt.Errorf("%w: %q no longer holds thread %q at epoch %d", model.ErrLeaseLost, l.Owner, l.Thread, l.Epoch)
}

// Append implements store.Fenced. An empty turn is allowed, for an event
// that belongs to the thread as a whole.
func (f *fenced) Append(ctx context.Context, turn, stepKey string, events ...model.NewEvent) (int64, error) {
	if turn != "" {
		if err := f.Check(ctx, turn); err != nil {
			return 0, err
		}
	}
	types, ids, data := make([]string, len(events)), make([]string, len(events)), make([]*string, len(events))
	for i, e := range events {
		if err := f.checkJSON(e.Data); err != nil {
			return 0, err
		}
		types[i], ids[i], data[i] = e.Type, e.ID, jsonArg(e.Data)
	}
	// The numbers come from the locked row and go back to it in the same
	// statement, so they have no gaps and nobody else can take them. The place
	// in the feed is this transaction's id, and never before that of the event
	// before: this transaction may have got its id while it waited for the
	// thread. Readers stop at this transaction's id until it has ended, so the
	// higher place is as safe.
	var last int64
	err := f.QueryRow(ctx, `
		WITH t AS (
			UPDATE threads SET last_seq = last_seq + $4::bigint,
				log_pos = greatest(log_pos, pg_current_xact_id()::text::bigint + (SELECT pos_offset FROM feed))
			WHERE id = $1 RETURNING id, last_seq, log_pos, tenant
		), added AS (
			INSERT INTO events (thread_id, seq, pos, tenant, turn_id, step_key, type, id, data)
			SELECT t.id, t.last_seq - $4::bigint + e.n, t.log_pos, t.tenant, $2::uuid, $3, e.type, e.id, e.data::jsonb
			FROM t, unnest($5::text[], $6::text[], $7::text[]) WITH ORDINALITY AS e (type, id, data, n)
		)
		SELECT last_seq FROM t`,
		f.Thread().ID, nullable(turn), stepKey, len(events), types, ids, data).Scan(&last)
	if len(events) > 0 {
		f.did.StoredFor(f.Thread().Scope.Tenant())
	}
	return last, err
}
