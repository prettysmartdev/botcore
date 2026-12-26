package sqlite

import (
	"context"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

const tokenCols = `id, kind, name, hash, scope, verbs, runtimes, tenants, spawns, created_at, coalesce(revoked_at, 0)`

// tokens reads tokens from a query for tokenCols.
func (c *conn) tokens(ctx context.Context, query string, args ...any) ([]model.Token, error) {
	var out []model.Token
	var t model.Token
	var scope string
	var created, revoked int64
	err := c.Each(ctx, []any{&t.ID, &t.Kind, &t.Name, &t.Hash, &scope, ops.JSON{To: &t.Grant.Verbs},
		ops.JSON{To: &t.Serves.Runtimes}, ops.JSON{To: &t.Serves.Tenants}, ops.JSON{To: &t.Serves.Spawns}, &created, &revoked}, func() {
		t.Grant.Scope, t.CreatedAt, t.RevokedAt = nil, time.UnixMicro(created), time.Time{}
		if scope != "" {
			t.Grant.Scope = model.ParseScope(scope)
		}
		if revoked != 0 {
			t.RevokedAt = time.UnixMicro(revoked)
		}
		out = append(out, t)
	}, query, args...)
	return out, err
}

// CreateToken implements store.Store.
func (s *Store) CreateToken(ctx context.Context, t model.Token) (model.Token, error) {
	scope := ""
	if len(t.Grant.Scope) > 0 {
		scope = t.Grant.Scope.Path()
	}
	return s.changeToken(ctx, t.ID, `INSERT INTO tokens (id, kind, name, hash, scope, verbs, runtimes, tenants, spawns, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, :now) RETURNING `+tokenCols,
		string(t.Kind), t.Name, t.Hash, scope, list(t.Grant.Verbs), list(t.Serves.Runtimes), list(t.Serves.Tenants), list(t.Serves.Spawns))
}

// RevokeToken implements store.Store.
func (s *Store) RevokeToken(ctx context.Context, id string) (model.Token, error) {
	return s.changeToken(ctx, id, `UPDATE tokens SET revoked_at = coalesce(revoked_at, :now)
		WHERE id = $1 RETURNING `+tokenCols)
}

// changeToken runs a statement that returns the token it changed. Its first
// argument is the token's id.
func (s *Store) changeToken(ctx context.Context, id, query string, args ...any) (model.Token, error) {
	var out []model.Token
	err := s.inTx(ctx, func(t *txn) (err error) {
		out, err = t.tokens(ctx, query, append([]any{ops.Ident(id)}, args...)...)
		return err
	})
	return oneToken(id, out, err)
}

// Token implements store.Store.
func (s *Store) Token(ctx context.Context, id string) (model.Token, error) {
	out, err := s.reader().tokens(ctx, `SELECT `+tokenCols+` FROM tokens WHERE id = $1`, ops.Ident(id))
	return oneToken(id, out, dbErr(ctx, err))
}

func oneToken(id string, found []model.Token, err error) (model.Token, error) {
	if err != nil {
		return model.Token{}, err
	}
	if len(found) == 0 {
		return model.Token{}, ops.NotFound("token", id)
	}
	return found[0], nil
}

// Tokens implements store.Store.
func (s *Store) Tokens(ctx context.Context) ([]model.Token, error) {
	out, err := s.reader().tokens(ctx, `SELECT `+tokenCols+` FROM tokens ORDER BY created_at, id`)
	return out, dbErr(ctx, err)
}

// GoodTokens implements store.Store.
func (s *Store) GoodTokens(ctx context.Context, ids []string) ([]string, error) {
	out, err := s.reader().texts(ctx, `SELECT id FROM tokens WHERE id IN (SELECT value FROM json_each($1)) AND revoked_at IS NULL`, list(ids))
	return out, dbErr(ctx, err)
}
