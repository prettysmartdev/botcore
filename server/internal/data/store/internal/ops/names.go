package ops

import (
	"context"
	"sync/atomic"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// nameThread gives the names of a new thread their identifiers, if the database can't.
func nameThread(ctx context.Context, t Tx, th model.Thread) error {
	if name := t.Dialect().NameThread; name != nil {
		return name(ctx, t, th)
	}
	return nil
}

// Names lists the names of tenants and runtimes with their identifiers. It needs its
// PageKey.
type Names struct {
	// PageKey reads the installation's key, as store.Store's PageKey.
	PageKey func(context.Context) ([]byte, error)
	// ids makes the identifiers. Nil until the first one is needed.
	ids atomic.Pointer[model.NameIDs]
}

// Known is what store.Store's KnownNames returns. query asks for the names, and is
// each store's own, because each needs another one to use its indexes.
func (n *Names) Known(ctx context.Context, r Reader, inTx InTx, f store.NameFilter, query string, args []any) ([]model.KnownName, error) {
	ids := n.ids.Load()
	if ids == nil {
		key, err := n.PageKey(ctx)
		if err != nil {
			return nil, err
		}
		n.ids.CompareAndSwap(nil, model.NewNameIDs(key))
		ids = n.ids.Load()
	}
	if len(f.IDs) > 0 {
		if err := n.storeIDs(ctx, r, inTx, f.Kind); err != nil {
			return nil, err
		}
	}
	var out []model.KnownName
	var name string
	err := r.Each(ctx, []any{&name}, func() { out = append(out, model.KnownName{ID: ids.Of(f.Kind, name), Name: name}) }, query, args...)
	return out, r.Dialect().Err(ctx, err)
}

var (
	missingIDs = SQL(`SELECT name FROM known_names WHERE kind = $1 AND id IS NULL ORDER BY name LIMIT $2`)
	// Two that do this at once lock the names in the same order.
	lockMissingIDs = SQL(`SELECT name FROM known_names WHERE kind = $1 AND id IS NULL ORDER BY name LIMIT $2 {lock known_names}`)
	storeID        = SQL(`UPDATE known_names SET id = $3 WHERE kind = $1 AND name = $2`)
)

// missingAtOnce is how many names one transaction gives their identifiers.
const missingAtOnce = 1000

// storeIDs gives those names their identifiers that have none yet, before somebody looks
// for some. They are stored with a new thread, so there are only such names if the key of
// the installation was lost meanwhile, or on SQLite, if an instance of an older version
// created the thread. A migration does the same for all names.
func (n *Names) storeIDs(ctx context.Context, r Reader, inTx InTx, kind model.NameKind) error {
	for {
		missing := false
		if err := each(ctx, r, []any{new(string)}, func() { missing = true }, missingIDs, string(kind), 1); err != nil || !missing {
			return r.Dialect().Err(ctx, err)
		}
		key, err := n.PageKey(ctx) // the one that the database has now, as in a migration
		if err != nil {
			return err
		}
		ids := model.NewNameIDs(key)
		if err := inTx(ctx, func(t Tx) error {
			var name string
			var stmts []Stmt
			if err := each(ctx, t, []any{&name}, func() {
				stmts = append(stmts, Stmt{Query: t.Dialect().Text(storeID), Args: []any{string(kind), Key(name), ids.Of(kind, name)}})
			}, lockMissingIDs, string(kind), missingAtOnce); err != nil || len(stmts) == 0 {
				return err
			}
			return t.All(ctx, stmts...)
		}); err != nil {
			return err
		}
	}
}
