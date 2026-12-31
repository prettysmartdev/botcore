package postgres

import (
	"context"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// namesQuery is what a list of names asks. The plan is made for the parameters that
// there are.
func namesQuery(f store.NameFilter, after string, limit int) query {
	var q query
	if f.Tenant != "" {
		q.sql = `SELECT runtime FROM known_runtimes WHERE tenant_key = ` + schema.TenantKeyPostgres(q.arg(f.Tenant)+"::text") + ` AND runtime > ` + q.arg(after)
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
	q.sql = `SELECT name FROM known_names WHERE ` + where + ` ORDER BY name LIMIT ` + q.arg(limit)
	return q
}

// KnownNames implements store.Store.
func (s *Store) KnownNames(ctx context.Context, ids *model.NameIDs, f store.NameFilter, after string, limit int) ([]model.KnownName, error) {
	q := namesQuery(f, after, limit)
	return ops.Known(ctx, ids, s.reader(), s.opsTx, f, q.sql, q.args)
}
