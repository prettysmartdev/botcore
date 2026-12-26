package command

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Tokens are the operations on tokens. They need no running instance, because
// they work on the database alone.
type Tokens struct {
	st    store.Store
	log   *slog.Logger
	close func() error
}

// OpenTokens opens the configured database. The caller closes it.
func OpenTokens(ctx context.Context, cfg config.Config, log *slog.Logger) (*Tokens, error) {
	db, err := openDatabase(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Tokens{st: db.Store, log: log, close: db.Close}, nil
}

// Close closes the database.
func (t *Tokens) Close() error { return t.close() }

// NewToken describes a token to create. A service token has the grant, and a
// runner token names runtimes and tenants.
type NewToken struct {
	Kind     string
	Name     string
	Scope    []string
	Verbs    []string
	Runtimes []string
	Tenants  []string
	// Spawns are runtimes that a runner's turns may start children on, besides
	// Runtimes.
	Spawns []string
}

// Create stores a new token and returns it. The secret is not stored, so nobody
// can read it again.
func (t *Tokens) Create(ctx context.Context, id Identity, n NewToken) (stored model.Token, token string, _ *Error) {
	if e := id.admin("creating a token"); e != nil {
		return model.Token{}, "", e
	}
	tok := model.Token{Kind: model.TokenKind(n.Kind), Name: n.Name, Grant: Grant{Scope: n.Scope},
		Serves: model.Serves{Runtimes: n.Runtimes, Tenants: n.Tenants, Spawns: n.Spawns}}
	for _, v := range n.Verbs {
		tok.Grant.Verbs = append(tok.Grant.Verbs, Verb(v))
	}
	if err := tok.Check(); err != nil {
		return model.Token{}, "", errorFrom(ctx, t.log, "create token", err)
	}
	tok.ID, token = newToken()
	sum := sha256.Sum256([]byte(token))
	tok.Hash = hex.EncodeToString(sum[:])
	stored, err := t.st.CreateToken(ctx, tok)
	if err != nil {
		return model.Token{}, "", errorFrom(ctx, t.log, "create token", err)
	}
	return stored, token, nil
}

// List returns every token, oldest first, with those that were revoked.
func (t *Tokens) List(ctx context.Context, id Identity) ([]model.Token, *Error) {
	if e := id.admin("listing tokens"); e != nil {
		return nil, e
	}
	all, err := t.st.Tokens(ctx)
	return all, errorFrom(ctx, t.log, "list tokens", err)
}

// Revoke ends a token for good. Every instance refuses it within tokenTTL, and
// ends the streams of its runners.
func (t *Tokens) Revoke(ctx context.Context, id Identity, name string) (model.Token, *Error) {
	if e := id.admin("revoking a token"); e != nil {
		return model.Token{}, e
	}
	tok, err := t.st.RevokeToken(ctx, name)
	if errors.Is(err, model.ErrNotFound) {
		// Without the text that was given: it may be a whole token.
		return model.Token{}, &Error{Code: CodeNotFound, Message: "there is no token with this id",
			Fix: "\"botcore token list\" shows the ids"}
	}
	return tok, errorFrom(ctx, t.log, "revoke token", err)
}
