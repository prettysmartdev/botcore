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

// PageOfTurns makes a page of what was found: one turn more than
// the limit, and of each turn one step more than steps, if there are that many.
func PageOfTurns(found []model.TurnSummary, limit, steps int) (page TurnPage) {
	for i, t := range found {
		if i == limit {
			page.Next = &TurnPlace{N: found[i-1].N}
			break
		}
		e := TurnEntry{TurnSummary: t}
		if len(t.Steps) > steps {
			e.Steps = t.Steps[:steps]
			e.More = &TurnPlace{N: t.N, Step: e.Steps[steps-1].Key}
		}
		page.Turns = append(page.Turns, e)
	}
	return page
}
