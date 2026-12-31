package command

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"

	"github.com/prettysmartdev/botcore/server/internal/data/config"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	tokenform "github.com/prettysmartdev/botcore/server/token"
)

// Tokens are the operations on tokens. They need no running instance, because
// they work on the database alone.
type Tokens struct {
	st    store.Store
	log   *slog.Logger
	close func() error
	// install has the installation key, or none.
	install *installation
}

// OpenTokens opens the configured database. The caller closes it.
func OpenTokens(ctx context.Context, cfg config.Config, log *slog.Logger) (*Tokens, error) {
	db, err := openDatabase(ctx, cfg)
	if err != nil {
		return nil, err
	}
	// The commands for tokens need no installation key. With one, a runner token that
	// is added also hears the identifiers of its runtimes.
	install, err := newInstallation(cfg.InstallationKey)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Tokens{st: db.Store, log: log, close: db.Close, install: install}, nil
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

func (n NewToken) token() model.Token {
	tok := model.Token{Kind: model.TokenKind(n.Kind), Name: n.Name, Grant: Grant{Scope: n.Scope},
		Serves: model.Serves{Runtimes: n.Runtimes, Tenants: n.Tenants, Spawns: n.Spawns}}
	for _, v := range n.Verbs {
		tok.Grant.Verbs = append(tok.Grant.Verbs, Verb(v))
	}
	return tok
}

// Create stores a new token and returns it. The secret is not stored, so nobody
// can read it again.
func (t *Tokens) Create(ctx context.Context, id Identity, n NewToken) (stored model.Token, token string, _ *Error) {
	if e := id.admin("creating a token"); e != nil {
		return model.Token{}, "", e
	}
	tok := n.token()
	if err := tok.Check(); err != nil {
		return model.Token{}, "", errorFrom(ctx, t.log, "create token", err)
	}
	tok.ID, token = tokenform.New()
	tok.Hash = tokenform.Hash(token)
	stored, err := t.st.CreateToken(ctx, tok)
	if err != nil {
		return model.Token{}, "", errorFrom(ctx, t.log, "create token", err)
	}
	return stored, token, nil
}

// Added is what Add came to.
type Added string

const (
	TokenAdded  Added = "added"
	TokenExists Added = "exists" // the same one, from before
	// TokenConflict: the id has another hash, kind or grant. Nothing was changed.
	TokenConflict Added = "conflict"
	// TokenRevoked: it was stored before and revoked, which can't be undone.
	TokenRevoked Added = "revoked"
	TokenFailed  Added = "failed" // for any other reason
)

// Add stores a token that was made elsewhere, of which it gets the id and the hash
// only. A repeat changes nothing and says that it exists, also with another name. With
// every other outcome than these two there is an error.
func (t *Tokens) Add(ctx context.Context, id Identity, n NewToken, tokenID, hash string) (model.Token, Added, *Error) {
	if e := id.admin("adding a token"); e != nil {
		return model.Token{}, TokenFailed, e
	}
	tok := n.token()
	tok.ID, tok.Hash = tokenID, hash
	for _, err := range []error{tokenform.CheckID(tokenID), tokenform.CheckHash(hash)} {
		if err != nil {
			return model.Token{}, TokenFailed, &Error{Code: CodeInvalid, Message: err.Error()}
		}
	}
	if err := tok.Check(); err != nil {
		return model.Token{}, TokenFailed, errorFrom(ctx, t.log, "add token", err)
	}
	found, err := t.st.Token(ctx, tokenID)
	if errors.Is(err, model.ErrNotFound) {
		stored, failed := t.st.CreateToken(ctx, tok)
		if failed == nil {
			return stored, TokenAdded, nil
		}
		// Somebody may have added it just now. Then that decides.
		if found, err = t.st.Token(ctx, tokenID); err != nil {
			err = failed
		}
	}
	switch {
	case err != nil:
		return model.Token{}, TokenFailed, errorFrom(ctx, t.log, "add token", err)
	case found.Hash != tok.Hash || !sameUse(found, tok):
		return model.Token{}, TokenConflict, &Error{Code: CodeInvalid, Message: "there is another token with this id, with another secret, kind or grant",
			Fix: "make a new token with an id of its own"}
	case !found.RevokedAt.IsZero():
		return model.Token{}, TokenRevoked, &Error{Code: CodeInvalid, Message: "this token was revoked, and that can't be undone",
			Fix: "make a new token"}
	}
	return found, TokenExists, nil
}

// RuntimeIDs returns the identifiers that the metrics and the traces have for runtimes
// with these names, in the same order. A runtime needs no thread for that. They are made
// with the installation key: without one there are none, and with another one than the
// database's it fails with an error that is ErrWrongKey. It stores nothing, so a command
// asks before it changes anything.
func (t *Tokens) RuntimeIDs(ctx context.Context, id Identity, names []string) ([]string, *Error) {
	if e := id.admin("asking for the identifiers of any runtime"); e != nil {
		return nil, e
	}
	if len(names) == 0 || t.install == nil || t.install.key == nil {
		return nil, nil
	}
	if err := t.install.compare(ctx, t.st); err != nil {
		if errors.Is(err, ErrWrongKey) {
			return nil, &Error{Code: CodeInvalid, Message: err.Error(), wrongKey: true}
		}
		return nil, errorFrom(ctx, t.log, "read the identifiers of runtimes", err)
	}
	out := make([]string, len(names))
	for i, name := range names {
		out[i] = t.install.key.ids.Runtime(name)
	}
	return out, nil
}

// sameUse reports whether two tokens allow the same.
func sameUse(a, b model.Token) bool {
	return a.Kind == b.Kind && slices.Equal(a.Grant.Scope, b.Grant.Scope) && sameSet(a.Grant.Verbs, b.Grant.Verbs) &&
		sameSet(a.Serves.Runtimes, b.Serves.Runtimes) && sameSet(a.Serves.Tenants, b.Serves.Tenants) && sameSet(a.Serves.Spawns, b.Serves.Spawns)
}

func sameSet[T cmp.Ordered](a, b []T) bool {
	set := func(all []T) []T { return slices.Compact(slices.Sorted(slices.Values(all))) }
	return slices.Equal(set(a), set(b))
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
