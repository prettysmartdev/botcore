package model_test

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

func TestContains(t *testing.T) {
	outer := model.Scope{"acme", "eng"}
	for _, tc := range []struct {
		in   model.Scope
		want bool
	}{
		{model.Scope{"acme", "eng"}, true},
		{model.Scope{"acme", "eng", "u1"}, true},
		{model.Scope{"acme", "engineering"}, false},
		{model.Scope{"acme", "en"}, false},
		{model.Scope{"acme", "sales"}, false},
		{model.Scope{"acme"}, false},
		{model.Scope{"acm", "eng"}, false},
		{nil, false},
	} {
		if got := outer.Contains(tc.in); got != tc.want {
			t.Errorf("%q contains %q: %v; want %v", outer, tc.in, got, tc.want)
		}
		from, to := outer.PathRange()
		if p := tc.in.Path(); len(tc.in) > 0 && (p >= from && p < to) != tc.want {
			t.Errorf("the range of %q has %q: %v; want %v", outer, p, !tc.want, tc.want)
		}
	}
	for _, s := range []model.Scope{nil, {}, {"acme"}} {
		if (model.Scope{}).Contains(s) || model.Scope(nil).Contains(s) {
			t.Errorf("an empty scope contains %q", s)
		}
	}
	// A wildcard is a tier like any other.
	for _, w := range []string{"%", "_", "a%", "acm_", "*"} {
		if (model.Scope{w}).Contains(model.Scope{"acme"}) {
			t.Errorf("%q contains acme", w)
		}
	}
}

func TestGrant(t *testing.T) {
	g := model.Grant{Scope: model.Scope{"acme", "eng"}, Verbs: []model.Verb{model.VerbRead, model.VerbWrite}}
	if !g.Allows(model.VerbRead, model.Scope{"acme", "eng", "u"}) || g.Allows(model.VerbDecide, g.Scope) || g.Allows(model.VerbRead, model.Scope{"acme"}) {
		t.Error("Allows mixes up verbs or scopes")
	}
	for _, tc := range []struct {
		n    model.Grant
		want bool
	}{
		{g, true},
		{model.Grant{Scope: model.Scope{"acme", "eng", "u"}, Verbs: []model.Verb{model.VerbRead}}, true},
		{model.Grant{Scope: model.Scope{"acme"}, Verbs: []model.Verb{model.VerbRead}}, false},
		{model.Grant{Scope: model.Scope{"acme", "engineering"}, Verbs: []model.Verb{model.VerbRead}}, false},
		{model.Grant{Scope: g.Scope, Verbs: []model.Verb{model.VerbRead, model.VerbDecide}}, false},
	} {
		if got := g.Contains(tc.n); got != tc.want {
			t.Errorf("%q contains %q: %v; want %v", g, tc.n, got, tc.want)
		}
	}
	if (model.Grant{}).Allows(model.VerbRead, model.Scope{"acme"}) || (model.Grant{}).Contains(g) {
		t.Error("the zero Grant allows something")
	}
}

func TestParseGrant(t *testing.T) {
	for _, g := range []model.Grant{
		{Scope: model.Scope{"acme"}, Verbs: []model.Verb{model.VerbRead}},
		{Scope: model.Scope{"acme", "eng", "u17"}, Verbs: model.Verbs},
		{Scope: model.Scope{"a b", "ü", "50%", "x;y,z", "..", "\n", "+", "日本"}, Verbs: []model.Verb{model.VerbDecide}},
	} {
		text := g.String()
		if strings.ContainsFunc(text, func(r rune) bool { return r <= ' ' || r > '~' }) {
			t.Errorf("%q can't be a header", text)
		}
		if back, err := model.ParseGrant(text); err != nil || !reflect.DeepEqual(back, g) {
			t.Errorf("%q came back as %+v, %v", text, back, err)
		}
	}
	if got := (model.Grant{Scope: model.Scope{"acme", "eng"}, Verbs: []model.Verb{"read", "write"}}).String(); got != "read,write;acme/eng" {
		t.Errorf("the header is %q", got)
	}
	// What encodeURIComponent leaves alone and Go's escape doesn't.
	if g, err := model.ParseGrant("read;a!'()*b%40%3A%24%26%2B%3D"); err != nil || g.Scope[0] != "a!'()*b@:$&+=" {
		t.Errorf("an encoding from TypeScript gave %q, %v", g.Scope, err)
	}
	for _, text := range []string{
		"", ";", "read", "read;", ";acme", "acme;read", "read;acme/", "read;/acme", "read;acme//eng", "read; acme", " read;acme",
		"read,;acme", "read, write;acme", "READ;acme", "admin;acme", "*;acme", "read;a%", "read;a%zz", "read;a%2Fb", "read;a%00b",
		"read;a%FFb", "read;ü", "read;acme;eng", "read;acme, write;acme", "read;acme,write;other",
	} {
		if g, err := model.ParseGrant(text); !errors.Is(err, model.ErrInvalid) {
			t.Errorf("%q was read as %+v, %v; want ErrInvalid", text, g, err)
		}
	}
}

func FuzzParseGrant(f *testing.F) {
	f.Add("read,write;acme/eng")
	f.Add("read;a%25b")
	f.Fuzz(func(t *testing.T, text string) {
		g, err := model.ParseGrant(text)
		if err != nil {
			return
		}
		if back, err := model.ParseGrant(g.String()); err != nil || !reflect.DeepEqual(back, g) {
			t.Errorf("%q gave %+v and then %+v, %v", text, g, back, err)
		}
	})
}

func TestTokenCheck(t *testing.T) {
	grant := model.Grant{Scope: model.Scope{"acme"}, Verbs: []model.Verb{model.VerbRead}}
	serves := model.Serves{Runtimes: []string{"r"}, Tenants: []string{"acme"}}
	for _, tok := range []model.Token{
		{Kind: model.TokenAdmin}, {Kind: model.TokenService, Grant: grant}, {Kind: model.TokenRunner, Serves: serves},
		{Kind: model.TokenRunner, Serves: model.Serves{Runtimes: serves.Runtimes, Tenants: serves.Tenants, Spawns: []string{"s"}}},
	} {
		if err := tok.Check(); err != nil {
			t.Errorf("%+v: %v", tok, err)
		}
	}
	many := make([]string, 101)
	for i := range many {
		many[i] = "s"
	}
	for name, tok := range map[string]model.Token{
		"no kind":              {},
		"an unknown kind":      {Kind: "root"},
		"no grant":             {Kind: model.TokenService},
		"no scope":             {Kind: model.TokenService, Grant: model.Grant{Verbs: grant.Verbs}},
		"no verbs":             {Kind: model.TokenService, Grant: model.Grant{Scope: grant.Scope}},
		"an unknown verb":      {Kind: model.TokenService, Grant: model.Grant{Scope: grant.Scope, Verbs: []model.Verb{"admin"}}},
		"a service's runtimes": {Kind: model.TokenService, Grant: grant, Serves: serves},
		"nothing to run":       {Kind: model.TokenRunner},
		"no tenant":            {Kind: model.TokenRunner, Serves: model.Serves{Runtimes: serves.Runtimes}},
		"no runtime":           {Kind: model.TokenRunner, Serves: model.Serves{Tenants: serves.Tenants}},
		"an empty runtime":     {Kind: model.TokenRunner, Serves: model.Serves{Runtimes: []string{""}, Tenants: serves.Tenants}},
		"a scope as a tenant":  {Kind: model.TokenRunner, Serves: model.Serves{Runtimes: serves.Runtimes, Tenants: []string{"acme/eng"}}},
		"a runner's grant":     {Kind: model.TokenRunner, Serves: serves, Grant: grant},
		"an admin's grant":     {Kind: model.TokenAdmin, Grant: grant},
		"too many tenants":     {Kind: model.TokenRunner, Serves: model.Serves{Runtimes: serves.Runtimes, Tenants: make([]string, 101)}},
		"only spawns":          {Kind: model.TokenRunner, Serves: model.Serves{Spawns: []string{"s"}}},
		"an empty spawn":       {Kind: model.TokenRunner, Serves: model.Serves{Runtimes: serves.Runtimes, Tenants: serves.Tenants, Spawns: []string{""}}},
		"too many spawns":      {Kind: model.TokenRunner, Serves: model.Serves{Runtimes: serves.Runtimes, Tenants: serves.Tenants, Spawns: many}},
		"an admin's spawns":    {Kind: model.TokenAdmin, Serves: model.Serves{Spawns: []string{"s"}}},
		"a service's spawns":   {Kind: model.TokenService, Grant: grant, Serves: model.Serves{Spawns: []string{"s"}}},
		"a long name":          {Kind: model.TokenAdmin, Name: strings.Repeat("x", 201)},
	} {
		if err := tok.Check(); !errors.Is(err, model.ErrInvalid) {
			t.Errorf("a token with %s: %v; want ErrInvalid", name, err)
		}
	}
}
