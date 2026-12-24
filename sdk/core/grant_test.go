package core

import "testing"

// botcore's own tests read the same strings.
func TestGrantString(t *testing.T) {
	for want, g := range map[string]Grant{
		"read,write;acme/eng":           {Scope: Scope{"acme", "eng"}, Verbs: []Verb{Read, Write}},
		"decide;a%20b/%C3%BC/x%3By%2Cz": {Scope: Scope{"a b", "ü", "x;y,z"}, Verbs: []Verb{Decide}},
		"read;50%25%2F":                 {Scope: Scope{"50%/"}, Verbs: []Verb{Read}},
		";":                             {}, // which botcore refuses
	} {
		if got := g.String(); got != want {
			t.Errorf("%+v is %q; want %q", g, got, want)
		}
	}
}
