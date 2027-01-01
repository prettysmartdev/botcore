package ops

import (
	"context"
	"slices"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Known is what store.Store's KnownNames returns. query asks for the names and their
// identifiers, and is each store's own, because each needs another one to use its indexes.
func Known(ctx context.Context, r Reader, query string, args []any) (out []model.KnownName, err error) {
	var n model.KnownName
	err = r.Each(ctx, []any{&n.Name, &n.ID}, func() { out = append(out, n) }, query, args...)
	return out, r.Dialect().Err(ctx, err)
}

// NameIDs is store.Store's NameIDs. find reads the names and identifiers of the kind $1 for
// the names $2, and add stores those that are missing, in the order of their names.
func NameIDs(ctx context.Context, r Reader, inTx InTx, kind model.NameKind, names []string, adds bool, find, add string) (map[string]string, error) {
	out := make(map[string]string, len(names))
	read := func() error {
		found, err := Known(ctx, r, find, []any{string(kind), names})
		for _, n := range found {
			out[n.Name] = n.ID
		}
		return err
	}
	if err := read(); err != nil || !adds || len(out) == len(names) {
		return out, err
	}
	missing := slices.DeleteFunc(slices.Clone(names), func(n string) bool { _, ok := out[n]; return ok })
	slices.Sort(missing) // two that do this at once wait for each other in one direction only
	if err := inTx(ctx, func(t Tx) error { _, err := t.Do(ctx, add, string(kind), missing); return err }); err != nil {
		return nil, r.Dialect().Err(ctx, err)
	}
	return out, read() // another one's, where somebody was faster
}
