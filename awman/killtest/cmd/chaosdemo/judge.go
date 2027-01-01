//go:build unix

package main

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/prettysmartdev/botcore/awman/killtest/internal/script"
)

// turnResult is what became of one turn of the job.
type turnResult struct {
	Name string
	// Victim is what was killed during the turn, or empty.
	Victim string
	// Acts are the turn's outside actions, in the order of its script.
	Acts []string
	// Status and Error are those of the turn's end in the thread's log, and Ends
	// is how many ends the log has.
	Status, Error string
	Ends          int
	// Logged are the actions whose call the thread's log has.
	Logged []string
	// Journal says that the turn had the journal. Returned are then the actions whose
	// result the log has, too.
	Journal  bool
	Returned []string
}

// outcome is everything that the demo judges at its end.
type outcome struct {
	Turns   []turnResult
	Records []record
	// Sandboxes are those that still run.
	Sandboxes []string
}

// counts says how often each action reached the ledger, from the job and from
// the retry loop.
func counts(records []record) (job, loop map[string]int) {
	job, loop = map[string]int{}, map[string]int{}
	for _, r := range records {
		if r.Kind != "act" {
			continue
		}
		if id, ok := strings.CutPrefix(r.ID, loopPrefix); ok {
			loop[id]++
		} else {
			job[r.ID]++
		}
	}
	return job, loop
}

// The two things that the job can say of an action.
const (
	saysDone    = "done"
	saysUnknown = "unknown"
)

// says is what the job knows of one of the turn's actions, from botcore's log
// alone. With the journal, a call is done if its result is stored, and nothing else
// is: also a turn that is done can have one that was cut off.
//
// Without it, a turn that is done did them all. Of any other turn, the calls before
// the last one in the log have returned, because the script makes them one
// after the other. The last one was cut off, and what comes after it may have
// begun without the log knowing: all of those are unknown, and nobody may count
// them as done or as not done.
func (t turnResult) says(act string) string {
	if t.Journal {
		if slices.Contains(t.Returned, act) {
			return saysDone
		}
		return saysUnknown
	}
	if t.Status == "done" {
		return saysDone
	}
	last := -1
	for _, a := range t.Logged {
		last = max(last, slices.Index(t.Acts, a))
	}
	if i := slices.Index(t.Acts, act); i >= 0 && i < last {
		return saysDone
	}
	return saysUnknown
}

// knownFault names a fault of awman that a turn's error shows, or nothing. Such a
// turn has failed and is reported as failed.
func knownFault(t turnResult) string {
	switch {
	case t.Status == "done":
		return ""
	case strings.Contains(t.Error, "cleanup_timeout"):
		return "awman failed this turn by itself after its agent had ended (cleanup_timeout). awman 0.15.3 did that to about one finished turn in some hundreds, and nobody has measured it with 0.16"
	case strings.Contains(t.Error, "without pushing its work"):
		return "awman was killed after the agent's end and before its push, and called the command done: awman #211 (restart marks unpushed work as done). botcore fails the turn because its work is not on the branch"
	}
	return ""
}

// answerLost says that nobody can have got the answer to a turn's second action: the
// agent, or the runner that stores it, died before the ledger gave one. awman and
// botcore can die while the agent and the runner go on, and get it.
func (t turnResult) answerLost(act string) bool {
	return (t.Victim == sandbox || t.Victim == runner || t.Victim == machine) && slices.Index(t.Acts, act) == 1
}

// problems lists what makes the demo fail. An empty list means that the job
// kept its promise in this run.
func problems(o outcome) []string {
	var out []string
	job, loop := counts(o.Records)
	for _, id := range ordered(o) {
		if n := job[id]; n > 1 {
			out = append(out, fmt.Sprintf("the action %s of the job reached the ledger %d times", id, n))
		}
	}
	lastPlain := -1
	for i, t := range o.Turns {
		if !t.Journal {
			lastPlain = i
		}
	}
	for i, t := range o.Turns {
		switch {
		case t.Ends == 0:
			out = append(out, fmt.Sprintf("the turn %s never ended", t.Name))
			continue
		case t.Ends > 1:
			out = append(out, fmt.Sprintf("the turn %s ended %d times", t.Name, t.Ends))
		}
		for _, act := range t.Acts {
			if t.says(act) == saysDone && job[act] == 0 {
				out = append(out, fmt.Sprintf("the job says that the action %s of the turn %s is done, and it never reached the ledger", act, t.Name))
			}
			if t.Journal && t.says(act) == saysDone && t.answerLost(act) {
				out = append(out, fmt.Sprintf("the job says that the action %s of the turn %s is done, although its call was cut off", act, t.Name))
			}
			if t.Journal && t.Status == "done" && !slices.Contains(t.Logged, act) {
				out = append(out, fmt.Sprintf("the turn %s is done, and its agent never asked for the action %s", t.Name, act))
			}
		}
		s := script.Script{Name: t.Name, Acts: t.Acts}
		if err := s.Check(func(act string) bool {
			// With the journal, the turn goes on after a call that was cut off, and that
			// one may have been cut off before it arrived.
			return job[act] > 0 || t.Journal && slices.Contains(t.Logged, act) && t.says(act) == saysUnknown
		}, false); err != nil {
			out = append(out, err.Error())
		}
		// That is what the journal is for, whatever was killed and whoever is at fault.
		if t.Journal {
			if t.Status != "done" {
				out = append(out, fmt.Sprintf("the turn %s has the journal, so it has to be done, and it is %s: %s", t.Name, t.Status, t.Error))
			}
			// The turn goes on after any loss, so only a call that was cut off shows that
			// it lost its sandbox. Nothing may do that when nothing was killed.
			if t.Victim == "" && t.Status == "done" {
				for _, act := range t.Acts {
					if slices.Contains(t.Logged, act) && t.says(act) == saysUnknown {
						out = append(out, fmt.Sprintf("the action %s of the turn %s was cut off although nothing was killed", act, t.Name))
					}
				}
			}
			if t.Victim != "" && len(t.Acts) > 1 && loop[t.Acts[1]] < 2 {
				out = append(out, notRepeated(t))
			}
			continue
		}
		// The sandbox and the runner go on without botcore, so its death may not
		// cost the turn: a turn that is lost here is lost work.
		if t.Status != "done" && t.Victim == botcore && knownFault(t) == "" {
			out = append(out, fmt.Sprintf("the turn %s is %s although only botcore was killed: %s", t.Name, t.Status, t.Error))
		}
		// The retry loop died during the turn's second action, too.
		if t.Victim != "" && len(t.Acts) > 1 && loop[t.Acts[1]] < 2 {
			out = append(out, notRepeated(t))
		}
		if t.Status != "done" && t.Victim == "" && knownFault(t) == "" {
			out = append(out, fmt.Sprintf("the turn %s is %s although nothing was killed: %s", t.Name, t.Status, t.Error))
		}
		if i == lastPlain && t.Status != "done" {
			out = append(out, fmt.Sprintf("the thread did not go on: its last turn, %s, is %s", t.Name, t.Status))
		}
	}
	for _, s := range o.Sandboxes {
		out = append(out, "a sandbox is still running: "+s)
	}
	repeated := false
	for _, n := range loop {
		repeated = repeated || n > 1
	}
	if !repeated {
		out = append(out, "the retry loop repeated no action, so this run does not show what the job is compared with")
	}
	return out
}

func notRepeated(t turnResult) string {
	return fmt.Sprintf("the retry loop did not repeat the action %s, so its kill did not land where the job's did", t.Acts[1])
}

// ordered lists the actions as the table has them: those of the turns in their
// order, and then what else reached the ledger for the job.
func ordered(o outcome) []string {
	var ids []string
	for _, t := range o.Turns {
		ids = append(ids, t.Acts...)
	}
	for _, r := range o.Records {
		if r.Kind == "act" && !strings.HasPrefix(r.ID, loopPrefix) && !slices.Contains(ids, r.ID) {
			ids = append(ids, r.ID)
		}
	}
	return ids
}

// table prints how often each action reached the ledger, and what the job says
// of it.
func table(w io.Writer, o outcome) {
	job, loop := counts(o.Records)
	tw := tabwriter.NewWriter(w, 0, 0, 3, ' ', 0)
	fmt.Fprintln(tw, "ACTION\tJOB\tRETRY LOOP\tTHE JOB SAYS")
	for _, t := range o.Turns {
		for _, act := range t.Acts {
			says := t.says(act)
			if says == saysUnknown {
				says = "unknown: its turn was cut off"
				if t.Journal {
					says = "unknown: its call was cut off"
				}
			}
			again := ""
			if loop[act] > 1 {
				again = "  repeated"
			}
			fmt.Fprintf(tw, "%s\t%d\t%d%s\t%s\n", act, job[act], loop[act], again, says)
		}
	}
	_ = tw.Flush()
}

// summary says in a few lines what the table shows, of the turns without the journal
// and of those with it.
func summary(w io.Writer, o outcome) {
	job, loop := counts(o.Records)
	for _, journal := range []bool{false, true} {
		turns := slices.DeleteFunc(slices.Clone(o.Turns), func(t turnResult) bool { return t.Journal != journal })
		if len(turns) == 0 {
			continue
		}
		if journal {
			fmt.Fprintln(w, "With the journal:")
		} else {
			fmt.Fprintln(w, "Without the journal:")
		}
		summaryOf(w, turns, job, loop)
	}
}

func summaryOf(w io.Writer, turns []turnResult, job, loop map[string]int) {
	all, arrived, unknown, twice, looped, repeats := 0, 0, 0, 0, 0, 0
	by := map[string]int{}
	for _, t := range turns {
		by[t.Status]++
		for _, act := range t.Acts {
			all++
			if job[act] > 0 {
				arrived++
			}
			if job[act] > 1 {
				twice++
			}
			if t.says(act) == saysUnknown {
				unknown++
			}
			if loop[act] > 0 {
				looped++
			}
			if loop[act] > 1 {
				repeats++
			}
		}
	}
	var how []string
	for _, status := range []string{"done", "failed", "interrupted", "cancelled"} {
		if n := by[status]; n > 0 {
			how = append(how, fmt.Sprintf("%d %s", n, status))
		}
		delete(by, status)
	}
	for status, n := range by {
		how = append(how, fmt.Sprintf("%d %q", n, status))
	}
	fmt.Fprintf(w, "  The job:        %d of its %d actions reached the ledger, %d of them more than once. %d count as unknown.\n", arrived, all, twice, unknown)
	fmt.Fprintf(w, "  The retry loop: %d of the %d actions reached the ledger, %d of them more than once.\n", looped, all, repeats)
	fmt.Fprintf(w, "  The turns:      %d, %s.\n", len(turns), strings.Join(how, ", "))
}
