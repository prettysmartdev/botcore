package sqlite

import (
	"context"
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// nameThread implements ops.Dialect.NameThread. A trigger has stored the names if they
// are new, but SQLite has nothing to make identifiers with.
func nameThread(ctx context.Context, t ops.Tx, th model.Thread) error {
	names := map[model.NameKind]string{model.NameTenant: th.Scope.Tenant(), model.NameRuntime: th.Runtime}
	var kind string
	var missing []model.NameKind
	if err := t.Each(ctx, []any{&kind}, func() { missing = append(missing, model.NameKind(kind)) }, `SELECT kind FROM known_names
		WHERE id IS NULL AND (kind = 'tenant' AND name = $1 OR kind = 'runtime' AND name = $2)`,
		ops.Key(names[model.NameTenant]), ops.Key(names[model.NameRuntime])); err != nil || len(missing) == 0 {
		return err
	}
	var pageKey []byte // the one that the database has now
	if err := t.Each(ctx, []any{&pageKey}, func() {}, schema.PageKeyQuery); err != nil || pageKey == nil {
		return err
	}
	ids := model.NewNameIDs(pageKey)
	for _, kind := range missing {
		if _, err := t.Do(ctx, `UPDATE known_names SET id = $3 WHERE kind = $1 AND name = $2`, string(kind), ops.Key(names[kind]), ids.Of(kind, names[kind])); err != nil {
			return err
		}
	}
	return nil
}

// namesQuery is what a list of names asks.
func namesQuery(f store.NameFilter, after string, limit int) (string, []any) {
	if f.Tenant != "" {
		query, args := `SELECT runtime FROM known_runtimes WHERE tenant = $1 AND runtime > $2`, []any{f.Tenant, after, limit}
		if f.Name != "" {
			args = append(args, f.Name)
			query += fmt.Sprintf(` AND runtime = $%d`, len(args))
		}
		if len(f.IDs) > 0 {
			args = append(args, f.IDs)
			query += fmt.Sprintf(` AND runtime IN (SELECT name FROM known_names INDEXED BY known_names_id
				WHERE kind = 'runtime' AND id IN (SELECT value FROM json_each($%d)))`, len(args))
		}
		return query + ` ORDER BY runtime LIMIT $3`, args
	}
	from, where, args := `known_names`, `kind = $1 AND name > $2`, []any{string(f.Kind), after, limit}
	if f.Name != "" {
		args = append(args, f.Name)
		where += fmt.Sprintf(` AND name = $%d`, len(args))
	}
	if len(f.IDs) > 0 {
		args = append(args, f.IDs)
		from += ` INDEXED BY known_names_id` // SQLite would rather read all names than sort a few
		where += fmt.Sprintf(` AND id IN (SELECT value FROM json_each($%d))`, len(args))
	}
	return `SELECT name FROM ` + from + ` WHERE ` + where + ` ORDER BY name LIMIT $3`, args
}

// KnownNames implements store.Store.
func (s *Store) KnownNames(ctx context.Context, f store.NameFilter, after string, limit int) ([]model.KnownName, error) {
	query, args := namesQuery(f, after, limit)
	return s.names.Known(ctx, s.reader(), s.opsTx, f, query, args)
}
