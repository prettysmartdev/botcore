//go:build unix

package killtest

import (
	"fmt"
	"slices"
	"strings"
)

// script is what an agent does in one turn. The names of the actions and marks
// begin with the script's own, so no two scripts share one.
type script struct {
	name   string
	prompt string
	// acts are the actions in the order of the script. Those of together
	// happen at the same time.
	acts, together []string
}

func (s script) mark(what string) string { return s.name + "/" + what }

// alternating writes a file, acts, and does so again a few times. It writes the
// file of an action before it acts.
func alternating(name string) script {
	s := script{name: name}
	lines := []string{"# " + name}
	for i := range 4 {
		act := fmt.Sprintf("%s/%d", name, i)
		s.acts = append(s.acts, act)
		lines = append(lines, "write "+file(act)+" done", "act "+act, "say did "+act, fmt.Sprintf("mark %s/after-%d", name, i), "sleep 100")
	}
	s.prompt = strings.Join(append(lines, "mark "+s.mark("last")), "\n")
	return s
}

// parallel acts once, then makes five calls at once, then acts again.
func parallel(name string) script {
	s := script{name: name}
	for i := range 5 {
		s.together = append(s.together, fmt.Sprintf("%s/p%d", name, i))
	}
	first, last := name+"/first", name+"/then"
	s.acts = slices.Concat([]string{first}, s.together, []string{last})
	s.prompt = strings.Join([]string{
		"# " + name, "say begins " + name, "write " + file(first) + " x", "act " + first, "mark " + s.mark("after-0"),
		"sleep 60", "par 40 " + strings.Join(s.together, " "), "sleep 100", "act " + last, "mark " + s.mark("last"),
	}, "\n")
	return s
}

// after is a short script that also fails unless these files are in the clone.
func after(name string, files ...string) script {
	lines := []string{"# " + name}
	for _, f := range files {
		lines = append(lines, "need "+f)
	}
	act := name + "/act"
	return script{name: name, acts: []string{act}, prompt: strings.Join(append(lines, "act "+act, "say done "+act), "\n")}
}

func file(act string) string { return strings.ReplaceAll(act, "/", "-") + ".txt" }

// check says whether the actions that arrived can come from one run of the
// script, and from a whole one if it is done.
func (s script) check(l *ledger, done bool) error {
	missing := ""
	for _, act := range s.acts {
		switch arrived := l.arrived(act); {
		case !arrived && done:
			return fmt.Errorf("the turn %s is done without the action %s", s.name, act)
		case !arrived:
			missing = act
		case missing != "" && !(slices.Contains(s.together, missing) && slices.Contains(s.together, act)):
			return fmt.Errorf("the action %s arrived without %s, which comes before it", act, missing)
		}
	}
	return nil
}
