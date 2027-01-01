package sqlite

import (
	"context"
	"fmt"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// namesQuery is what a list of names asks.
func namesQuery(f store.NameFilter, after string, limit int) (string, []any) {
	if f.Tenant != "" {
		query, args := `SELECT runtime, coalesce((SELECT id FROM known_names WHERE kind = 'runtime' AND name = runtime), '') FROM known_runtimes WHERE tenant = $1 AND runtime > $2`, []any{f.Tenant, after, limit}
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
	return `SELECT name, id FROM ` + from + ` WHERE ` + where + ` ORDER BY name LIMIT $3`, args
}

// KnownNames implements store.Store.
func (s *Store) KnownNames(ctx context.Context, f store.NameFilter, after string, limit int) ([]model.KnownName, error) {
	query, args := namesQuery(f, after, limit)
	return ops.Known(ctx, s.reader(), query, args)
}

var (
	findIDs = `SELECT name, id FROM known_names WHERE kind = $1 AND name IN (SELECT value FROM json_each($2))`
	addIDs  = `INSERT INTO known_names (kind, name, id) SELECT $1, value, ` + schema.NewIDSQLite("$1") + `
		FROM json_each($2) WHERE true ON CONFLICT (kind, name) DO NOTHING`
)

// NameIDs implements store.Store.
func (s *Store) NameIDs(ctx context.Context, kind model.NameKind, names []string, add bool) (map[string]string, error) {
	return ops.NameIDs(ctx, s.reader(), s.opsTx, kind, names, add, findIDs, addIDs)
}
