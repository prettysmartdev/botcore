package model

import (
	"fmt"
	"slices"
	"strings"
)

// Scope is a thread's ordered path of tenancy tiers. The first tier is the
// tenant.
type Scope []string

// NewScope checks the tiers.
func NewScope(tiers []string) (Scope, error) {
	if len(tiers) == 0 {
		return nil, fmt.Errorf("%w: a scope needs at least one tier, the tenant", ErrInvalid)
	}
	for _, t := range tiers {
		if t == "" || strings.ContainsAny(t, "/\x00") || len(t) > 128 {
			return nil, fmt.Errorf("%w: scope tier %q must be 1 to 128 bytes without '/'", ErrInvalid, t)
		}
	}
	return Scope(append([]string(nil), tiers...)), nil
}

// Tenant is the first tier.
func (s Scope) Tenant() string {
	if len(s) == 0 {
		return ""
	}
	return s[0]
}

// Path is the stored form, such as "acme/eng/u17/".
func (s Scope) Path() string { return strings.Join(s, "/") + "/" }

// ParseScope reads the stored form.
func ParseScope(path string) Scope {
	return Scope(strings.Split(strings.TrimSuffix(path, "/"), "/"))
}

// Contains reports whether t is this scope or lies below it. It compares whole
// tiers, so acme/eng doesn't contain acme/engineering. An empty scope contains
// nothing: whoever forgets to set one gets no access, and not all of it.
func (s Scope) Contains(t Scope) bool {
	return len(s) > 0 && len(t) >= len(s) && slices.Equal(s, t[:len(s)])
}

// PathRange is Contains for stored paths: t.Path() is at least from and less
// than to, compared byte by byte, exactly if s contains t. An index on the path
// can answer that, and there is no pattern in which a tier's % or _ could mean
// something.
func (s Scope) PathRange() (from, to string) {
	from = s.Path()
	// The byte after the slash that ends every tier.
	return from, strings.TrimSuffix(from, "/") + "0"
}

// String is the path without the slash at its end, for messages.
func (s Scope) String() string { return strings.Join(s, "/") }
