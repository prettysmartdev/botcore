//go:build unix

package main

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
)

// acts makes the ledger's records of these actions. One with the prefix of the
// retry loop is the loop's.
func acts(ids ...string) []record {
	var out []record
	for i, id := range ids {
		out = append(out, record{Seq: i + 1, Kind: "act", ID: id, At: time.Unix(int64(i), 0)})
	}
	return out
}

// good is a run in which the runner died during the second action of a turn.
func good() outcome {
	return outcome{
		Turns: []turnResult{
			{Name: "first", Acts: []string{"first/1", "first/2"}, Status: "done", Ends: 1, Logged: []string{"first/1", "first/2"}},
			{Name: "runner", Victim: runner, Acts: []string{"runner/1", "runner/2", "runner/3"}, Status: "failed", Error: "the turn lost its runner", Ends: 1,
				Logged: []string{"runner/1", "runner/2"}},
			{Name: "last", Acts: []string{"last/1"}, Status: "done", Ends: 1, Logged: []string{"last/1"}},
		},
		Records: acts("first/1", "retry:first/1", "first/2", "retry:first/2", "runner/1", "retry:runner/1", "runner/2", "retry:runner/2",
			"retry:runner/2", "retry:runner/3", "last/1", "retry:last/1"),
	}
}

// journal is a run in which the runner died during the second action of a turn with
// the journal: the turn went on with the next one, and is done.
func journal() outcome {
	all := []string{"aw-runner/1", "aw-runner/2", "aw-runner/3"}
	o := good()
	o.Turns = append(o.Turns, turnResult{Name: "aw-runner", Victim: runner, Acts: all, Status: "done", Ends: 1, Logged: all,
		Journal: true, Returned: []string{"aw-runner/1", "aw-runner/3"}})
	o.Records = append(o.Records, acts("aw-runner/1", "retry:aw-runner/1", "aw-runner/2", "retry:aw-runner/2", "retry:aw-runner/2", "aw-runner/3", "retry:aw-runner/3")...)
	return o
}

func TestJournal(t *testing.T) {
	o := journal()
	if wrong := problems(o); len(wrong) != 0 {
		t.Fatalf("a good run has problems: %q", wrong)
	}
	last := o.Turns[3]
	for act, want := range map[string]string{"aw-runner/1": saysDone, "aw-runner/2": saysUnknown, "aw-runner/3": saysDone} {
		if got := last.says(act); got != want {
			t.Errorf("of %s the job says %s, and should say %s", act, got, want)
		}
	}
	without := func(o *outcome, id string) {
		o.Records = slices.DeleteFunc(o.Records, func(r record) bool { return r.ID == id })
	}
	for _, tc := range []struct {
		name   string
		change func(*outcome, *turnResult)
		want   string // nothing if it is no problem
	}{
		{"the turn failed", func(_ *outcome, t *turnResult) { t.Status, t.Error = "failed", "the turn lost its runner" },
			"the turn aw-runner has the journal, so it has to be done, and it is failed: the turn lost its runner"},
		{"the turn failed by a known fault", func(_ *outcome, t *turnResult) { t.Status, t.Error = "failed", "cleanup_timeout" },
			"it has to be done, and it is failed: cleanup_timeout"},
		{"the turn ended twice", func(_ *outcome, t *turnResult) { t.Ends = 2 }, "the turn aw-runner ended 2 times"},
		{"the turn never ended", func(_ *outcome, t *turnResult) { t.Ends = 0 }, "the turn aw-runner never ended"},
		{"the cut-off action was repeated", func(o *outcome, _ *turnResult) { o.Records = append(o.Records, acts("aw-runner/2")...) },
			"the action aw-runner/2 of the job reached the ledger 2 times"},
		{"the cut-off action counts as done", func(_ *outcome, t *turnResult) { t.Returned = t.Acts },
			"the action aw-runner/2 of the turn aw-runner is done, although its call was cut off"},
		{"awman was killed, and the agent still got the answer", func(_ *outcome, t *turnResult) { t.Victim, t.Returned = awman, t.Acts }, ""},
		{"the cut-off call never arrived", func(o *outcome, _ *turnResult) { without(o, "aw-runner/2") }, ""},
		{"a call that returned never arrived", func(o *outcome, _ *turnResult) { without(o, "aw-runner/3") },
			"the action aw-runner/3 of the turn aw-runner is done, and it never reached the ledger"},
		{"an action was left out", func(o *outcome, t *turnResult) {
			t.Logged, t.Returned = t.Acts[:2], t.Acts[:1]
			without(o, "aw-runner/3")
		}, "the turn aw-runner is done, and its agent never asked for the action aw-runner/3"},
		{"the retry loop repeats nothing at the kill", func(o *outcome, _ *turnResult) {
			without(o, "retry:aw-runner/2")
			o.Records = append(o.Records, acts("retry:aw-runner/2")...)
		}, "the retry loop did not repeat the action aw-runner/2"},
		{"a call was cut off and nothing was killed", func(_ *outcome, t *turnResult) { t.Victim = "" },
			"the action aw-runner/2 of the turn aw-runner was cut off although nothing was killed"},
		{"nothing was killed or cut off", func(_ *outcome, t *turnResult) { t.Victim, t.Returned = "", t.Acts }, ""},
		{"the plain thread does not go on", func(o *outcome, _ *turnResult) { o.Turns = slices.Delete(o.Turns, 2, 3) },
			"the thread did not go on: its last turn, runner, is failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := journal()
			tc.change(&o, &o.Turns[3])
			wrong := strings.Join(problems(o), "\n")
			if tc.want == "" && wrong != "" || !strings.Contains(wrong, tc.want) {
				t.Errorf("the problems are %q, and should have %q", wrong, tc.want)
			}
		})
	}
}

// What the log has of a call with the journal: that it was asked for, and later that
// its result is stored.
func TestReadJournal(t *testing.T) {
	event := func(turn, id, title, status string) core.Event {
		b, _ := json.Marshal(map[string]string{"id": id, "title": title, "status": status})
		return core.Event{Turn: core.TurnID(turn), Type: "tool_call", Data: b}
	}
	tn := &turn{id: "t", turnResult: turnResult{Journal: true, Acts: []string{"aw-x/1", "aw-x/2", "aw-x/3"}}}
	read([]core.Event{
		event("t", "aw-x/1", "shell …", "in_progress"), event("t", "aw-x/1", "", "completed"),
		event("t", "aw-x/2", "shell …", "in_progress"), event("t", "aw-x/3", "shell …", "in_progress"),
		event("t", "aw-x/3", "", "failed"), event("other", "aw-x/2", "", "completed"),
	}, tn)
	if !slices.Equal(tn.Logged, tn.Acts) || !slices.Equal(tn.Returned, []string{"aw-x/1"}) {
		t.Errorf("logged are %q and returned are %q", tn.Logged, tn.Returned)
	}
}

func TestProblems(t *testing.T) {
	if wrong := problems(good()); len(wrong) != 0 {
		t.Fatalf("a good run has problems: %q", wrong)
	}
	for _, tc := range []struct {
		name   string
		change func(*outcome)
		want   string
	}{
		{"an action of the job arrives twice", func(o *outcome) { o.Records = append(o.Records, acts("runner/1")...) },
			"the action runner/1 of the job reached the ledger 2 times"},
		{"an action of a cut-off turn arrives twice", func(o *outcome) { o.Records = append(o.Records, acts("runner/2")...) },
			"the action runner/2 of the job reached the ledger 2 times"},
		{"an action arrives that no turn has", func(o *outcome) { o.Records = append(o.Records, acts("other", "other")...) },
			"the action other of the job reached the ledger 2 times"},
		{"a turn ends twice", func(o *outcome) { o.Turns[1].Ends = 2 }, "the turn runner ended 2 times"},
		{"a turn never ends", func(o *outcome) { o.Turns[1].Ends = 0 }, "the turn runner never ended"},
		{"a sandbox is left", func(o *outcome) { o.Sandboxes = []string{"the process group 7"} }, "a sandbox is still running: the process group 7"},
		{"a turn is done without one of its actions", func(o *outcome) { o.Records = o.Records[:len(o.Records)-2] },
			"the job says that the action last/1 of the turn last is done, and it never reached the ledger"},
		{"the log has a call that never arrived", func(o *outcome) { o.Records = append(o.Records[:4:4], o.Records[5:]...) },
			"the job says that the action runner/1 of the turn runner is done, and it never reached the ledger"},
		{"a later action arrives without an earlier one", func(o *outcome) { o.Records = append(o.Records[:4:4], append(o.Records[5:], acts("runner/3")...)...) },
			"the action runner/2 arrived without runner/1, which comes before it"},
		{"a turn fails and nothing was killed", func(o *outcome) { o.Turns[0].Status, o.Turns[0].Error = "failed", "it broke" },
			"the turn first is failed although nothing was killed: it broke"},
		{"the thread does not go on", func(o *outcome) { o.Turns = o.Turns[:2] }, "the thread did not go on: its last turn, runner, is failed"},
		{"the retry loop repeats nothing", func(o *outcome) { o.Records = append(o.Records[:8:8], o.Records[9:]...) },
			"the retry loop repeated no action"},
		{"the retry loop repeats nothing at one kill", func(o *outcome) {
			o.Turns = slices.Insert(o.Turns, 2, turnResult{Name: "sandbox", Victim: sandbox, Acts: []string{"sandbox/1", "sandbox/2"}, Status: "failed", Ends: 1})
			o.Records = append(o.Records, acts("sandbox/1", "retry:sandbox/1", "sandbox/2", "retry:sandbox/2")...)
		}, "the retry loop did not repeat the action sandbox/2"},
		{"the turn is lost in which botcore dies", func(o *outcome) { o.Turns[1].Victim = botcore },
			"the turn runner is failed although only botcore was killed: the turn lost its runner"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := good()
			tc.change(&o)
			wrong := problems(o)
			if !strings.Contains(strings.Join(wrong, "\n"), tc.want) {
				t.Errorf("the problems are %q, and %q is not among them", wrong, tc.want)
			}
		})
	}
}

// A turn that awman failed by itself is no problem of botcore's, and it
// is never done either.
func TestKnownFault(t *testing.T) {
	o := good()
	fails := turnResult{Name: "last", Acts: []string{"last/1"}, Status: "failed", Ends: 1, Logged: []string{"last/1"},
		Error: "the agent's command failed in awman (cleanup_timeout)"}
	next := turnResult{Name: "last-2", Acts: []string{"last-2/1"}, Status: "done", Ends: 1, Logged: []string{"last-2/1"}}
	o.Turns = append(o.Turns[:2], fails, next)
	o.Records = append(o.Records, acts("last-2/1", "retry:last-2/1")...)
	if wrong := problems(o); len(wrong) != 0 {
		t.Errorf("a turn that awman failed by itself counts against the job: %q", wrong)
	}
	if knownFault(fails) == "" || fails.says("last/1") != saysUnknown {
		t.Errorf("the turn is not reported as what it is: %q, %s", knownFault(fails), fails.says("last/1"))
	}
	// If no turn after it is done, nobody has seen the thread go on.
	o.Turns = o.Turns[:3]
	if wrong := problems(o); len(wrong) != 1 || !strings.Contains(wrong[0], "did not go on") {
		t.Errorf("the problems are %q", wrong)
	}
	other := turnResult{Status: "failed", Error: "the agent finished without pushing its work"}
	if knownFault(other) == "" {
		t.Error("the turn of an awman that was killed before its push is not known")
	}
	if knownFault(turnResult{Status: "done", Error: "cleanup_timeout"}) != "" || knownFault(turnResult{Status: "failed", Error: "lost its runner"}) != "" {
		t.Error("a turn without a known fault has one")
	}
}

// What the job says of an action comes from the log alone, and a call that was
// cut off is never done.
func TestSays(t *testing.T) {
	cut := turnResult{Acts: []string{"a/1", "a/2", "a/3", "a/4"}, Status: "failed", Logged: []string{"a/1", "a/2"}}
	for act, want := range map[string]string{"a/1": saysDone, "a/2": saysUnknown, "a/3": saysUnknown, "a/4": saysUnknown} {
		if got := cut.says(act); got != want {
			t.Errorf("of %s the job says %s, and should say %s", act, got, want)
		}
	}
	cut.Logged = nil
	if cut.says("a/1") != saysUnknown {
		t.Error("an action of a cut-off turn without a log is not unknown")
	}
	cut.Status = "done"
	if cut.says("a/4") != saysDone {
		t.Error("an action of a turn that is done is not done")
	}
}

func TestCalled(t *testing.T) {
	for data, want := range map[string]bool{`{"title":"first/1"}`: true, `{"title":"act first/1 now"}`: true, `{"title":"first/12"}`: false,
		`{"title":"first/12 first/1"}`: true, `{"title":"first/2"}`: false, `first/1`: true} {
		if got := called(data, "first/1"); got != want {
			t.Errorf("called(%s) is %v", data, got)
		}
	}
}

func TestTable(t *testing.T) {
	var out bytes.Buffer
	table(&out, good())
	summary(&out, good())
	for _, want := range []string{"runner/2", "repeated", "unknown: its turn was cut off", "5 of its 6 actions reached the ledger, 0 of them more than once. 2 count as unknown",
		"6 of the 6 actions reached the ledger, 1 of them more than once", "3, 2 done, 1 failed", "Without the journal:"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("the table lacks %q:\n%s", want, out.String())
		}
	}
}
