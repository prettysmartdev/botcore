// Package script has what a scripted agent does in one turn, and the checks on
// what of it reached the outside world. The kill tests and the chaos demo both
// judge by these.
package script

import (
	"fmt"
	"slices"
	"strings"
)

// Script is what an agent does in one turn. The names of the actions and marks
// begin with the script's own, so no two scripts share one.
type Script struct {
	Name string
	// Prompt is the script in the language of cmd/fakeagent.
	Prompt string
	// Acts are the actions in the order of the script. Those of Together
	// happen at the same time.
	Acts, Together []string
}

// Mark is the name of one of the script's marks.
func (s Script) Mark(what string) string { return s.Name + "/" + what }

// Alternating writes a file, acts, and does so again a few times. It writes the
// file of an action before it acts.
func Alternating(name string) Script {
	acts := make([]string, 4)
	for i := range acts {
		acts[i] = fmt.Sprintf("%s/%d", name, i)
	}
	return Steps(name, acts)
}

// Steps is a script that does these actions one after the other. Before each it
// writes the action's file, and after each it leaves the mark after-N, where N
// counts from 0. Its last mark is "last".
func Steps(name string, acts []string) Script {
	s := Script{Name: name, Acts: slices.Clone(acts)}
	lines := []string{"# " + name}
	for i, act := range acts {
		lines = append(lines, "write "+File(act)+" done", "act "+act, "say did "+act, fmt.Sprintf("mark %s/after-%d", name, i), "sleep 100")
	}
	s.Prompt = strings.Join(append(lines, "mark "+s.Mark("last")), "\n")
	return s
}

// File is the name of the file that goes with an action.
func File(act string) string { return strings.ReplaceAll(act, "/", "-") + ".txt" }

// Check says whether the actions that arrived can come from one run of the
// script, and from a whole one if the turn is done.
func (s Script) Check(arrived func(act string) bool, done bool) error {
	missing := ""
	for _, act := range s.Acts {
		switch there := arrived(act); {
		case !there && done:
			return fmt.Errorf("the turn %s is done without the action %s", s.Name, act)
		case !there:
			missing = act
		case missing != "" && !(slices.Contains(s.Together, missing) && slices.Contains(s.Together, act)):
			return fmt.Errorf("the action %s arrived without %s, which comes before it", act, missing)
		}
	}
	return nil
}

// Twice returns the first of the ids that is there for the second time, with
// the places of both.
func Twice(ids []string) (id string, first, second int, found bool) {
	seen := map[string]int{}
	for i, id := range ids {
		if at, twice := seen[id]; twice {
			return id, at, i, true
		}
		seen[id] = i
	}
	return "", 0, 0, false
}
