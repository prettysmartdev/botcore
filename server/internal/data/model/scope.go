package model

import (
	"fmt"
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

// Covers reports whether other is at or below s. It compares whole tiers, so
// "acme/eng" doesn't cover "acme/engineering".
func (s Scope) Covers(other Scope) bool {
	return len(s) > 0 && strings.HasPrefix(other.Path(), s.Path())
}
