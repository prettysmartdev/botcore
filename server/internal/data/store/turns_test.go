package store

import (
	"fmt"
	"strings"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// Where a page ends that would have too many bytes of keys.
func TestPageOfTurnsLongKeys(t *testing.T) {
	const half = KeyBytes / 2
	turn := func(n int64, keys ...int) model.TurnSummary {
		out := model.TurnSummary{N: n}
		for i, long := range keys {
			out.Steps = append(out.Steps, model.StepSummary{Key: fmt.Sprint(i) + strings.Repeat("k", long-1)})
		}
		return out
	}
	for what, tc := range map[string]struct {
		found []model.TurnSummary
		want  string // the steps of each turn, + if there are more, and the turn to go on after
	}{
		"just fits":            {[]model.TurnSummary{turn(9, half), turn(8, half)}, "1 1 "},
		"in the second":        {[]model.TurnSummary{turn(9, half), turn(8, half, 1), turn(7)}, "1 1+ after 8"},
		"at the second":        {[]model.TurnSummary{turn(9, half, half), turn(8, 1), turn(7)}, "2 after 9"},
		"in the last":          {[]model.TurnSummary{turn(9, half, half, 1)}, "2+ "},
		"one that is too long": {[]model.TurnSummary{turn(9, KeyBytes+1, 1), turn(8)}, "1+ after 9"},
		"one more than fits":   {[]model.TurnSummary{turn(9, half, 1, 1, half), turn(8), turn(7)}, "3+ after 9"},
		"no steps after":       {[]model.TurnSummary{turn(9, half, half), turn(8), turn(7)}, "2 0 0 "},
	} {
		got, page := "", PageOfTurns(tc.found, 10, 3)
		for _, one := range page.Turns {
			got += fmt.Sprint(len(one.Steps))
			if one.More != nil {
				got += "+"
				if last := one.Steps[len(one.Steps)-1].Key; one.More.N != one.N || one.More.Step != last {
					t.Errorf("%s: the steps go on at the turn %d", what, one.More.N)
				}
			}
			got += " "
		}
		if page.Next != nil {
			got += fmt.Sprint("after ", page.Next.N)
		}
		if got != tc.want {
			t.Errorf("%s: %q; want %q", what, got, tc.want)
		}
	}
}
