package tree_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/tree"
)

func TestCheckSpawn(t *testing.T) {
	limits := model.TreeLimits{Depth: 4, Children: 64, Threads: 256}
	for _, tc := range []struct {
		name                     string
		limits                   model.TreeLimits
		depth, children, threads int
		ok                       bool
	}{
		{"a root alone", limits, 0, 0, 1, true},
		{"onto the last level", limits, 2, 0, 3, true},
		{"below the last level", limits, 3, 0, 4, false},
		{"the last child", limits, 0, 63, 64, true},
		{"one child too many", limits, 0, 64, 65, false},
		{"the last thread", limits, 1, 0, 255, true},
		{"one thread too many", limits, 1, 0, 256, false},
		{"every limit at its edge", limits, 2, 63, 255, true},
		{"no children at all", model.TreeLimits{Depth: 1, Children: 64, Threads: 256}, 0, 0, 1, false},
		{"a limit that was lowered", limits, 5, 80, 300, false},
	} {
		err := tree.CheckSpawn(tc.limits, tc.depth, tc.children, tc.threads)
		if tc.ok && err != nil || !tc.ok && !errors.Is(err, model.ErrLimit) {
			t.Errorf("%s: got %v; want allowed=%v", tc.name, err, tc.ok)
		}
	}
}

func TestEndCancelsChildren(t *testing.T) {
	for _, tc := range []struct {
		was, end model.TurnStatus
		// what is wanted of a turn that can park, and of one that can't
		park, stay bool
	}{
		{model.TurnRunning, model.TurnDone, true, false},
		{model.TurnRunning, model.TurnFailed, true, true},
		{model.TurnRunning, model.TurnCancelled, true, true},
		{model.TurnParked, model.TurnDone, true, false},
		{model.TurnParked, model.TurnFailed, true, true},
		{model.TurnParked, model.TurnCancelled, true, true},
		{model.TurnQueued, model.TurnDone, false, false},
		{model.TurnQueued, model.TurnFailed, false, false},
		{model.TurnQueued, model.TurnCancelled, false, false},
	} {
		if got := tree.EndCancelsChildren(tc.was, tc.end, true); got != tc.park {
			t.Errorf("%s to %s of a turn that can park: %v", tc.was, tc.end, got)
		}
		if got := tree.EndCancelsChildren(tc.was, tc.end, false); got != tc.stay {
			t.Errorf("%s to %s of a turn that can't park: %v", tc.was, tc.end, got)
		}
	}
}

// Every combination of what the news for a parent depends on. The wanted values are
// the lines of a table: the first that fits holds.
func TestNews(t *testing.T) {
	type line struct {
		thread, canPark, parked, orphaned, first string // y, n, or empty for either
		resume, signal, report                   bool
	}
	ended := []line{
		{thread: "n"},
		{canPark: "y", resume: true, signal: true},
		{parked: "y", orphaned: "n", first: "y", resume: true, report: true},
		{parked: "y", resume: true},
		{orphaned: "n", first: "y", report: true},
		{},
	}
	deleted := []line{
		{thread: "n"},
		{canPark: "y", resume: true},
		{parked: "y", orphaned: "n", first: "y", resume: true, report: true},
		{parked: "y", resume: true},
		{orphaned: "n", first: "y", report: true},
		{},
	}
	fits := func(want string, is bool) bool { return want == "" || (want == "y") == is }
	both := []bool{false, true}
	result := model.ChildResult{ThreadID: "c", Status: model.TurnFailed, Result: json.RawMessage(`7`), Error: "it broke"}
	for _, there := range both {
		for _, canPark := range both {
			for _, parked := range both {
				for _, orphaned := range both {
					for _, first := range both {
						p := tree.Parent{CanPark: canPark, Parked: parked, Orphaned: orphaned}
						if there {
							p.Thread = "p"
						}
						check := func(what string, lines []line, r model.ChildResult, got tree.News, err error) {
							t.Helper()
							var want tree.News
							for _, l := range lines {
								if fits(l.thread, there) && fits(l.canPark, canPark) && fits(l.parked, parked) &&
									fits(l.orphaned, orphaned) && fits(l.first, first) {
									want = tree.News{Resume: l.resume, Signal: l.signal}
									if l.report {
										text, _ := json.Marshal(r)
										want.Report = &tree.Report{Key: "child/c", Input: []model.Message{{Role: model.RoleChild, Text: string(text)}}}
									}
									break
								}
							}
							if err != nil || !reflect.DeepEqual(got, want) {
								t.Errorf("%s of a child of %+v, first %v: got %+v, %v; want %+v", what, p, first, got, err, want)
							}
						}
						n := int64(2)
						if first {
							n = 1
						}
						got, err := tree.Ended(p, n, result)
						check("the end", ended, result, got, err)
						got, err = tree.Deleted(p, "c", first)
						check("the delete", deleted, tree.DeletedResult("c"), got, err)
					}
				}
			}
		}
	}
	want := `{"thread_id":"c","status":"cancelled","error":"the thread was deleted"}`
	if got, err := json.Marshal(tree.DeletedResult("c")); err != nil || string(got) != want {
		t.Errorf("the result of a deleted child: %s, %v; want %s", got, err, want)
	}
}
