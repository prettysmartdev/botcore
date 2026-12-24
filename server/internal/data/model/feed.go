package model

import (
	"fmt"
	"strconv"
	"strings"
)

// Selector says which threads a subscription covers. It is a rule and not a
// list, so a thread created later is covered at once. The zero value covers
// nothing and is not valid. Exactly one field is set.
type Selector struct {
	// Thread is one thread.
	Thread string
	// Tree is the root of a tree: that thread and all below it.
	Tree string
	// Under is every thread at or below a path of tiers.
	Under Scope
	// AnyOf is every thread that one of the selectors covers.
	AnyOf []Selector
}

// MaxSelectorParts is how many threads, trees and scopes one selector may
// name.
const MaxSelectorParts = 100

// maxSelectorDepth is how deep an AnyOf may be nested.
const maxSelectorDepth = 4

// Check refuses a selector that is not well formed. It doesn't say whether
// the caller may read what the selector covers: see Parts.
func (s Selector) Check() error {
	if err := s.check(maxSelectorDepth); err != nil {
		return err
	}
	if n := len(s.Parts()); n > MaxSelectorParts {
		return fmt.Errorf("%w: a selector names %d threads, trees and scopes, and the most is %d", ErrInvalid, n, MaxSelectorParts)
	}
	return nil
}

func (s Selector) check(depth int) error {
	set := 0
	for _, is := range []bool{s.Thread != "", s.Tree != "", len(s.Under) > 0, len(s.AnyOf) > 0} {
		if is {
			set++
		}
	}
	if set != 1 {
		return fmt.Errorf("%w: a selector is one of a thread, a tree, a scope with at least its first tier, or any of several selectors", ErrInvalid)
	}
	if len(s.Under) > 0 {
		_, err := NewScope(s.Under)
		return err
	}
	if len(s.AnyOf) > 0 && depth == 0 {
		return fmt.Errorf("%w: the selector is nested too deep", ErrInvalid)
	}
	for _, p := range s.AnyOf {
		if err := p.check(depth - 1); err != nil {
			return err
		}
	}
	return nil
}

// Parts are the threads, trees and scopes the selector is made of, without
// AnyOf. Whoever may read each of them may read what the selector covers. A
// part has one field set:
//
//   - Under: the scope itself is what must be allowed.
//   - Thread and Tree: the scope of that thread is. Everything in a tree is at
//     or below its root's scope, so that is enough for the whole tree.
func (s Selector) Parts() []Selector {
	if len(s.AnyOf) == 0 {
		return []Selector{s}
	}
	var out []Selector
	for _, p := range s.AnyOf {
		out = append(out, p.Parts()...)
	}
	return out
}

// Threads are the ids of the threads that the selector names itself, roots of
// trees included.
func (s Selector) Threads() []string {
	var out []string
	for _, p := range s.Parts() {
		if id := p.Thread + p.Tree; id != "" { // only one is set
			out = append(out, id)
		}
	}
	return out
}

// Position is a place in feed order. What the numbers mean is the store's
// business: others may only compare positions and hand them back. The zero
// value is before every event.
type Position struct {
	// N is the transaction on Postgres, and the row on SQLite.
	N int64
	// Thread and Seq order what one transaction stored. They are empty for a
	// place between two transactions.
	Thread string
	Seq    int64
}

// Before reports whether p comes before q.
func (p Position) Before(q Position) bool {
	if p.N != q.N {
		return p.N < q.N
	}
	if p.Thread != q.Thread {
		return p.Thread < q.Thread
	}
	return p.Seq < q.Seq
}

// Cursor is where a reader is: it has read everything up to and including
// At. A position means something in one generation of the store only.
type Cursor struct {
	Generation int64
	At         Position
}

// String is the form that clients keep. It holds no character that needs
// escaping in a URL or a header.
func (c Cursor) String() string {
	s := strconv.FormatInt(c.Generation, 10) + "." + strconv.FormatInt(c.At.N, 10)
	if c.At.Thread != "" {
		s += "." + strconv.FormatInt(c.At.Seq, 10) + "." + c.At.Thread
	}
	return s
}

// ParseCursor reads what String wrote.
func ParseCursor(s string) (Cursor, error) {
	bad := fmt.Errorf("%w: %q is not a cursor", ErrInvalid, s)
	if len(s) > 200 {
		return Cursor{}, fmt.Errorf("%w: that is not a cursor", ErrInvalid)
	}
	parts := strings.Split(s, ".")
	if len(parts) != 2 && len(parts) != 4 {
		return Cursor{}, bad
	}
	var numbers [3]int64
	for i, p := range parts[:min(len(parts), 3)] {
		n, err := strconv.ParseInt(p, 10, 64)
		if err != nil || n < 0 {
			return Cursor{}, bad
		}
		numbers[i] = n
	}
	c := Cursor{Generation: numbers[0], At: Position{N: numbers[1], Seq: numbers[2]}}
	if len(parts) == 4 {
		if !IsID(parts[3]) {
			return Cursor{}, bad
		}
		c.At.Thread = parts[3]
	}
	return c, nil
}

// IsID reports whether s has the form of the ids the stores hand out: a UUID
// in lower case with hyphens.
func IsID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range []byte(s) {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				return false
			}
		}
	}
	return true
}

// EarlyText is a piece of a step's text that isn't stored yet. The same text
// follows in the log.
type EarlyText struct {
	Thread  string
	Turn    string
	Step    string
	Attempt int
	Offset  int64 // in bytes
	Text    string
}

// NoThread is the error for an id that no thread has. It has the words that the
// stores use, so that an answer doesn't tell where it comes from.
func NoThread(id string) error { return fmt.Errorf("%w: there is no thread %q", ErrNotFound, id) }
