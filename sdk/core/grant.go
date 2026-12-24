package core

import (
	"net/url"
	"strings"
)

// Verb is something a grant allows. No verb includes another.
type Verb string

const (
	// Read allows to read threads and bots.
	Read Verb = "read"
	// Write allows to create, submit to, cancel and delete threads.
	Write Verb = "write"
	// Decide allows to answer the questions of agents.
	Decide Verb = "decide"
)

// Grant is what a call may do: a scope to stay within, and verbs. An app builds
// one from its own login. It can only narrow what the app's token allows.
type Grant struct {
	Scope Scope
	Verbs []Verb
}

// String is the grant as botcore's header Botcore-Grant has it, such as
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
