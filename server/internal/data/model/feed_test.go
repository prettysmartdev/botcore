package model

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func TestSelectorCheck(t *testing.T) {
	deep := Selector{Thread: "t"}
	for range maxSelectorDepth + 1 {
		deep = Selector{AnyOf: []Selector{deep}}
	}
	many := Selector{}
	for range MaxSelectorParts + 1 {
		many.AnyOf = append(many.AnyOf, Selector{Thread: "t"})
	}
	for name, tc := range map[string]struct {
		s  Selector
		ok bool
	}{
		"thread":       {Selector{Thread: "t"}, true},
		"tree":         {Selector{Tree: "t"}, true},
		"under":        {Selector{Under: Scope{"acme", "eng"}}, true},
		"mix":          {Selector{AnyOf: []Selector{{Thread: "t"}, {Under: Scope{"acme"}}}}, true},
		"nothing":      {Selector{}, false},
		"two":          {Selector{Thread: "t", Tree: "t"}, false},
		"bad tier":     {Selector{Under: Scope{"acme/eng"}}, false},
		"empty tier":   {Selector{Under: Scope{""}}, false},
		"empty inside": {Selector{AnyOf: []Selector{{Thread: "t"}, {}}}, false},
		"too deep":     {deep, false},
		"too many":     {many, false},
	} {
		if err := tc.s.Check(); (err == nil) != tc.ok || err != nil && !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v; want ok=%v", name, err, tc.ok)
		}
	}
}

func TestSelectorParts(t *testing.T) {
	a, b, c := Selector{Thread: "a"}, Selector{Tree: "b"}, Selector{Under: Scope{"acme"}}
	mix := Selector{AnyOf: []Selector{a, {AnyOf: []Selector{b, c}}}}
	if got := mix.Parts(); !reflect.DeepEqual(got, []Selector{a, b, c}) {
		t.Errorf("parts %+v", got)
	}
	if got := mix.Threads(); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Errorf("threads %v", got)
	}
}

func TestScopeCovers(t *testing.T) {
	eng := Scope{"acme", "eng"}
	for _, tc := range []struct {
		other Scope
		want  bool
	}{
		{Scope{"acme", "eng"}, true},
		{Scope{"acme", "eng", "u17"}, true},
		{Scope{"acme", "engineering"}, false},
		{Scope{"acme"}, false},
	} {
		if got := eng.Covers(tc.other); got != tc.want {
			t.Errorf("%v covers %v: %v", eng, tc.other, got)
		}
	}
	if (Scope{}).Covers(eng) {
		t.Error("an empty scope covers something")
	}
}

func TestCursor(t *testing.T) {
	const id = "00000000-0000-4000-8000-00000000000a"
	for _, c := range []Cursor{{}, {Generation: 7, At: Position{N: 42}}, {Generation: 1, At: Position{N: 2, Thread: id, Seq: 3}}} {
		if got, err := ParseCursor(c.String()); err != nil || got != c {
			t.Errorf("%+v is %q and comes back as %+v, %v", c, c, got, err)
		}
	}
	for _, s := range []string{"", "1", "1.", "x.1", "-1.2", "1.2.3", "1.2.3.nobody", "1.2.3." + id + ".4", "1.99999999999999999999", strings.Repeat("1", 300)} {
		if _, err := ParseCursor(s); !errors.Is(err, ErrInvalid) {
			t.Errorf("%q: %v; want ErrInvalid", s, err)
		}
	}
}

func TestPositionOrder(t *testing.T) {
	in := []Position{{}, {N: 1}, {N: 1, Thread: "a", Seq: 9}, {N: 1, Thread: "b", Seq: 1}, {N: 1, Thread: "b", Seq: 2}, {N: 2}}
	for i := range in {
		for j := range in {
			if got := in[i].Before(in[j]); got != (i < j) {
				t.Errorf("%+v before %+v: %v", in[i], in[j], got)
			}
		}
	}
}
