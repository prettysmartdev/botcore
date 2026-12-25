package store

import (
	"math"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// TurnPlace is where a list of a thread's turns goes on. The zero value is the
// start, which is the newest turn.
type TurnPlace struct {
	// N is the turn to go on after, by its number. The next one has a lower one.
	N int64
	// Step has the list go on within the turn N instead, after the step with this
	// key. It has no other turn then.
	Step string
}

// TurnPage is a part of a list of turns.
type TurnPage struct {
	Turns []TurnEntry
	// Next is where the list goes on. Nil at its end.
	Next *TurnPlace
}

// TurnEntry is a turn in a list.
type TurnEntry struct {
	model.TurnSummary
	// More is where the steps go on. Nil if there are no more.
	More *TurnPlace
}

// Span returns the numbers of the first and the last turn that can come next.
func (p TurnPlace) Span() (newest, oldest int64) {
	switch {
	case p.Step != "":
		return p.N, p.N
	case p.N == 0:
		return math.MaxInt64, 0
	}
	return p.N - 1, 0
}

// KeyBytes is about how many bytes of keys a page of turns has at most. Keys can be
// long, and a page can have 10,000 steps. A store keeps the first step that goes
// beyond it, so that the page knows of more, and leaves
// out the steps after that. It doesn't have the database read or send them all.
const KeyBytes = 1 << 20

// PageOfTurns makes a page of what was found: one turn more than the limit, and of
// each turn one step more than steps, if there are that many. It ends early at the
// step that goes beyond KeyBytes, but has at least one.
func PageOfTurns(found []model.TurnSummary, limit, steps int) (page TurnPage) {
	size := 0
	for i, t := range found {
		if i == limit || size > KeyBytes {
			page.Next = &TurnPlace{N: found[i-1].N}
			break
		}
		n := 0
		for n < min(steps, len(t.Steps)) {
			if size += len(t.Steps[n].Key); size > KeyBytes && (i > 0 || n > 0) {
				break
			}
			n++
		}
		full := n < min(steps, len(t.Steps))
		if !full && len(t.Steps) > steps {
			size += len(t.Steps[steps].Key) // which the store has counted too
		}
		if full && n == 0 {
			page.Next = &TurnPlace{N: found[i-1].N}
			break
		}
		e := TurnEntry{TurnSummary: t}
		if n < len(t.Steps) {
			e.Steps = t.Steps[:n]
			e.More = &TurnPlace{N: t.N, Step: e.Steps[n-1].Key}
		}
		page.Turns = append(page.Turns, e)
		if full {
			if i+1 < len(found) {
				page.Next = &TurnPlace{N: t.N}
			}
			break
		}
	}
	return page
}
