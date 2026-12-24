package model

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
)

// Verb is something a grant allows. No verb includes another.
type Verb string

const (
	// VerbRead allows to read threads and bots.
	VerbRead Verb = "read"
	// VerbWrite allows to create, submit to, cancel and delete threads.
	VerbWrite Verb = "write"
	// VerbDecide allows to answer the questions of agents.
	VerbDecide Verb = "decide"
)

// Verbs lists every verb.
var Verbs = []Verb{VerbRead, VerbWrite, VerbDecide}

// Grant is what a caller may do: a scope to stay within, and verbs. The zero
// Grant allows nothing.
type Grant struct {
	Scope Scope
	Verbs []Verb
}

// Check refuses a grant that has no scope or no verb, or one that nobody
// knows. Without a scope it would be unclear whether nothing or everything was
// meant.
func (g Grant) Check() error {
	if len(g.Scope) == 0 {
		return fmt.Errorf("%w: a grant needs a scope to stay within, at least the tenant", ErrInvalid)
	}
	if _, err := NewScope(g.Scope); err != nil {
		return err
	}
	if err := CheckText(g.Scope.Path()); err != nil {
		return err
	}
	if len(g.Verbs) == 0 {
		return fmt.Errorf("%w: a grant needs at least one of the verbs read, write and decide", ErrInvalid)
	}
	for _, v := range g.Verbs {
		if !slices.Contains(Verbs, v) {
			return fmt.Errorf("%w: %q is not a verb; they are read, write and decide", ErrInvalid, v)
		}
	}
	return nil
}

// Has reports whether the grant has the verb.
func (g Grant) Has(v Verb) bool { return slices.Contains(g.Verbs, v) }

// Allows reports whether the grant allows the verb on a thread of that scope.
func (g Grant) Allows(v Verb, s Scope) bool { return g.Has(v) && g.Scope.Contains(s) }

// Contains reports whether n is this grant or a narrower one: its scope lies
// within this one's, and it has no other verbs.
func (g Grant) Contains(n Grant) bool {
	return g.Scope.Contains(n.Scope) && !slices.ContainsFunc(n.Verbs, func(v Verb) bool { return !g.Has(v) })
}

// String is the grant's form in the Botcore-Grant header, such as
// "read,write;acme/eng". The tiers are percent-encoded.
func (g Grant) String() string {
	verbs, tiers := make([]string, len(g.Verbs)), make([]string, len(g.Scope))
	for i, v := range g.Verbs {
		verbs[i] = string(v)
	}
	for i, t := range g.Scope {
		tiers[i] = url.PathEscape(t)
	}
	return strings.Join(verbs, ",") + ";" + strings.Join(tiers, "/")
}

// ParseGrant reads what String wrote. It is strict, so that two grants that a
// proxy joined, or a tier that was not encoded, are an error and not some other
// grant.
func ParseGrant(text string) (Grant, error) {
	bad := func(why string) (Grant, error) {
		return Grant{}, fmt.Errorf("%w: the grant %q %s; want it as in \"read,write;acme/eng\", with each tier percent-encoded",
			ErrInvalid, text, why)
	}
	verbs, path, ok := strings.Cut(text, ";")
	if !ok {
		return bad("has no semicolon")
	}
	var g Grant
	if verbs != "" {
		for v := range strings.SplitSeq(verbs, ",") {
			g.Verbs = append(g.Verbs, Verb(v))
		}
	}
	if strings.ContainsFunc(path, func(r rune) bool { return r <= ' ' || r > '~' || r == ';' || r == ',' }) {
		return bad("has a scope with characters that must be encoded")
	}
	if path != "" {
		for t := range strings.SplitSeq(path, "/") {
			tier, err := url.PathUnescape(t)
			if err != nil {
				return bad("has a scope that is not encoded correctly")
			}
			g.Scope = append(g.Scope, tier)
		}
	}
	return g, g.Check()
}
