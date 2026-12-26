package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

const tokenCols = `id, kind, name, hash, scope, verbs, runtimes, tenants, spawns, created_at, revoked_at`

func scanToken(row pgx.Row) (model.Token, error) {
	var t model.Token
	var scope string
	var revoked *time.Time
	err := row.Scan(&t.ID, &t.Kind, &t.Name, &t.Hash, &scope, &t.Grant.Verbs, &t.Serves.Runtimes, &t.Serves.Tenants, &t.Serves.Spawns,
		&t.CreatedAt, &revoked)
	if scope != "" {
		t.Grant.Scope = model.ParseScope(scope)
	}
	if revoked != nil {
		t.RevokedAt = *revoked
	}
	return t, err
}

// CreateToken implements store.Store.
func (s *Store) CreateToken(ctx context.Context, t model.Token) (model.Token, error) {
	scope := ""
	if len(t.Grant.Scope) > 0 {
		scope = t.Grant.Scope.Path()
	}
	out, err := scanToken(s.pool.QueryRow(ctx, `INSERT INTO tokens (id, kind, name, hash, scope, verbs, runtimes, tenants, spawns)
		VALUES ($1, $2, $3, $4, $5, coalesce($6::text[], '{}'), coalesce($7::text[], '{}'), coalesce($8::text[], '{}'), coalesce($9::text[], '{}'))
		RETURNING `+tokenCols, t.ID, string(t.Kind), t.Name, t.Hash, scope, t.Grant.Verbs, t.Serves.Runtimes, t.Serves.Tenants, t.Serves.Spawns))
	return out, dbErr(ctx, err)
}

// Token implements store.Store.
func (s *Store) Token(ctx context.Context, id string) (model.Token, error) {
	return s.token(ctx, id, `SELECT `+tokenCols+` FROM tokens WHERE id = $1`)
}

// RevokeToken implements store.Store.
func (s *Store) RevokeToken(ctx context.Context, id string) (model.Token, error) {
	return s.token(ctx, id, `UPDATE tokens SET revoked_at = coalesce(revoked_at, clock_timestamp())
		WHERE id = $1 RETURNING `+tokenCols)
}

func (s *Store) token(ctx context.Context, id, query string) (model.Token, error) {
	t, err := scanToken(s.pool.QueryRow(ctx, query, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return model.Token{}, ops.NotFound("token", id)
	}
	return t, dbErr(ctx, err)
}

// Tokens implements store.Store.
func (s *Store) Tokens(ctx context.Context) ([]model.Token, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+tokenCols+` FROM tokens ORDER BY created_at, id`)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.Token, error) { return scanToken(row) })
	return out, dbErr(ctx, err)
}

// GoodTokens implements store.Store.
func (s *Store) GoodTokens(ctx context.Context, ids []string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT id FROM tokens WHERE id = ANY ($1::text[]) AND revoked_at IS NULL`, ids)
	if err != nil {
		return nil, dbErr(ctx, err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	return out, dbErr(ctx, err)
}
