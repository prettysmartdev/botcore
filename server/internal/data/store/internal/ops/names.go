package ops

import (
	"context"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Known is what store.Store's KnownNames returns. query asks for the names, and is
// each store's own, because each needs another one to use its indexes.
func Known(ctx context.Context, ids *model.NameIDs, r Reader, inTx InTx, f store.NameFilter, query string, args []any) ([]model.KnownName, error) {
	if len(f.IDs) > 0 {
		if err := storeIDs(ctx, ids, r, inTx, f.Kind); err != nil {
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
	// Two that do this at once lock the names in the same order. Each time begins after the
	// last name of the one before, and so reads none of what that has left in the index.
	lockMissingIDs = SQL(`SELECT name FROM known_names WHERE kind = $1 AND id IS NULL AND name > $3 ORDER BY name LIMIT $2 {lock known_names}`)
	storeID        = SQL(`UPDATE known_names SET id = $3 WHERE kind = $1 AND name = $2`)
)

// missingAtOnce is how many names one transaction gives their identifiers.
const missingAtOnce = 1000

// storeIDs gives those names their identifiers that have none yet, before somebody looks
// for some. A name is stored without one, by the database, in the transaction that
// creates its first thread: only an instance has the key that makes identifiers. So a
// name that was committed before this began has its identifier when this returns.
//
// Several instances can do this at once. All have the same key, which each has checked
// against the database before it works, so all store the same identifiers. They lock the
// names in the same order, and one that waited for another finds its names done and
// skips them. A transaction that creates a thread meanwhile only adds names, and waits
// for nothing here.
func storeIDs(ctx context.Context, ids *model.NameIDs, r Reader, inTx InTx, kind model.NameKind) error {
	last := ""
	for {
		missing := false
		if err := each(ctx, r, []any{new(string)}, func() { missing = true }, missingIDs, string(kind), 1); err != nil || !missing {
			return r.Dialect().Err(ctx, err)
		}
		next := ""
		if err := inTx(ctx, func(t Tx) error {
			name := ""
			var stmts []Stmt
			if err := each(ctx, t, []any{&name}, func() {
				stmts = append(stmts, Stmt{Query: t.Dialect().Text(storeID), Args: []any{string(kind), Key(name), ids.Of(kind, name)}})
			}, lockMissingIDs, string(kind), missingAtOnce, Key(last)); err != nil || len(stmts) == 0 {
				next = "" // what is left was stored meanwhile, before this place
				return err
			}
			next = name
			return t.All(ctx, stmts...)
		}); err != nil {
			return err
		}
		last = next
	}
}
