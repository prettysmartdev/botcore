package postgres

import (
	"context"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// idOfRuntime reads the identifier for one row after the other. With a join, Postgres would
// rather go through all runtimes that there are.
const idOfRuntime = `coalesce((SELECT id FROM known_names WHERE kind = 'runtime' AND name = runtime), '')`

// namesQuery is what a list of names asks. The plan is made for the parameters that
// there are.
func namesQuery(f store.NameFilter, after string, limit int) query {
	var q query
	if f.Tenant != "" {
		q.sql = `SELECT runtime, ` + idOfRuntime + ` FROM known_runtimes WHERE tenant_key = ` + schema.TenantKeyPostgres(q.arg(f.Tenant)+"::text") + ` AND runtime > ` + q.arg(after)
		if f.Name != "" {
			q.sql += ` AND runtime = ` + q.arg(f.Name)
		}
		if len(f.IDs) > 0 {
			q.sql += ` AND runtime = ANY (ARRAY(SELECT name FROM known_names WHERE kind = 'runtime' AND id = ANY (` + q.arg(f.IDs) + `::text[])))`
		}
		q.sql += ` ORDER BY runtime LIMIT ` + q.arg(limit)
		return q
	}
	where := `kind = ` + q.arg(string(f.Kind)) + ` AND name > ` + q.arg(after)
	if f.Name != "" {
		where += ` AND name = ` + q.arg(f.Name)
	}
	if len(f.IDs) > 0 {
		where += ` AND id = ANY (` + q.arg(f.IDs) + `::text[])`
	}
	q.sql = `SELECT name, id FROM known_names WHERE ` + where + ` ORDER BY name LIMIT ` + q.arg(limit)
	return q
}

// KnownNames implements store.Store.
func (s *Store) KnownNames(ctx context.Context, f store.NameFilter, after string, limit int) ([]model.KnownName, error) {
	q := namesQuery(f, after, limit)
	return ops.Known(ctx, s.reader(), q.sql, q.args)
}

var (
	findIDs = `SELECT name, id FROM known_names WHERE kind = $1 AND name = ANY ($2::text[])`
	addIDs  = `INSERT INTO known_names (kind, name, id) SELECT $1::text, name, ` + schema.NewIDPostgres("$1::text") + `
		FROM unnest($2::text[]) WITH ORDINALITY u (name, n) ORDER BY n ON CONFLICT (kind, name) DO NOTHING`
)

// NameIDs implements store.Store.
func (s *Store) NameIDs(ctx context.Context, kind model.NameKind, names []string, add bool) (map[string]string, error) {
	return ops.NameIDs(ctx, s.reader(), s.opsTx, kind, names, add, findIDs, addIDs)
}
