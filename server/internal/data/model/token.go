package model

import (
	"fmt"
	"slices"
	"time"
)

// TokenKind says what a token is for.
type TokenKind string

const (
	// TokenService makes client calls within its grant.
	TokenService TokenKind = "service"
	// TokenRunner runs the threads of its tenants on its runtimes.
	TokenRunner TokenKind = "runner"
	// TokenAdmin may do everything, for every tenant.
	TokenAdmin TokenKind = "admin"
)

// Token is a stored token, without its secret. All of it but RevokedAt stays
// as it was created.
type Token struct {
	ID   string
	Kind TokenKind
	// Name is for people.
	Name string
	// Hash is of the whole token, in hex.
	Hash string
	// Grant is the most that a service token allows.
	Grant Grant
	// Serves is what a runner token names.
	Serves    Serves
	CreatedAt time.Time
	RevokedAt time.Time // zero if it was not revoked
}

// Serves names the runtimes and tenants of a runner. The zero Serves is no
// work at all.
type Serves struct {
	Runtimes []string
	Tenants  []string
	// Spawns are runtimes that its turns may start children on, besides
	// Runtimes. It doesn't run them.
	Spawns []string
}

// Allows reports whether a thread of the runtime and the tenant is among them.
func (s Serves) Allows(runtime, tenant string) bool {
	return slices.Contains(s.Runtimes, runtime) && slices.Contains(s.Tenants, tenant)
}

// MaySpawn reports whether a turn may start a child on the runtime. The child's
// tenant is its parent's.
func (s Serves) MaySpawn(runtime string) bool {
	return slices.Contains(s.Runtimes, runtime) || slices.Contains(s.Spawns, runtime)
}

// maxNames is how many runtimes to run, tenants, and runtimes to spawn on a
// runner token may name. Every look for work goes through them.
const maxNames = 100

// Check refuses a token that has not exactly what its kind needs.
func (t Token) Check() error {
	if len(t.Name) > 200 {
		return fmt.Errorf("%w: a token's name can have at most 200 bytes", ErrInvalid)
	}
	granted := len(t.Grant.Scope)+len(t.Grant.Verbs) > 0
	serves := len(t.Serves.Runtimes)+len(t.Serves.Tenants)+len(t.Serves.Spawns) > 0
	if granted && t.Kind != TokenService {
		return fmt.Errorf("%w: only a service token has a scope and verbs, and this is a token of kind %q", ErrInvalid, t.Kind)
	}
	if serves && t.Kind != TokenRunner {
		return fmt.Errorf("%w: only a runner token names runtimes and tenants, and this is a token of kind %q", ErrInvalid, t.Kind)
	}
	switch t.Kind {
	case TokenAdmin:
		return nil
	case TokenService:
		return t.Grant.Check()
	case TokenRunner:
		if len(t.Serves.Runtimes) == 0 || len(t.Serves.Tenants) == 0 {
			return fmt.Errorf("%w: a runner token names at least one runtime and one tenant", ErrInvalid)
		}
		if len(t.Serves.Runtimes) > maxNames || len(t.Serves.Tenants) > maxNames {
			return fmt.Errorf("%w: a runner token names at most %d runtimes and %d tenants", ErrInvalid, maxNames, maxNames)
		}
		if len(t.Serves.Spawns) > maxNames {
			return fmt.Errorf("%w: a runner token names at most %d runtimes to spawn on", ErrInvalid, maxNames)
		}
		if slices.Contains(t.Serves.Runtimes, "") || slices.Contains(t.Serves.Spawns, "") {
			return fmt.Errorf("%w: a runtime's name is empty", ErrInvalid)
		}
		for _, tenant := range t.Serves.Tenants {
			if _, err := NewScope([]string{tenant}); err != nil {
				return err
			}
		}
		return nil
	}
	return fmt.Errorf("%w: %q is not a kind of token; they are service, runner and admin", ErrInvalid, t.Kind)
}
