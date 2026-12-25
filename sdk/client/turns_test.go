package client_test

import (
	"errors"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/client"
	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

func TestListTurns(t *testing.T) {
	c, s := setup(t)
	at := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	full := wire.TurnSummary{ID: "c", Status: "parked", Attempts: 2, RuntimeVersion: "v1", QuestionOpen: true, Created: at, Started: at.Add(time.Second),
		Ended: at.Add(time.Minute), MoreSteps: "more", Steps: []wire.StepSummary{
			{Key: "a", Effect: "once", Status: "unknown", Attempts: 3, Began: at}, {Key: "b", Status: "running", Attempts: 1, Began: at}}}
	odd := wire.TurnSummary{ID: "b", Status: "new", Created: at, Steps: []wire.StepSummary{{Key: "x", Effect: "new", Status: "new", Began: at}}}
	rest := func(key, more string) []wire.TurnSummary {
		return []wire.TurnSummary{{ID: "c", Status: "parked", Created: at, MoreSteps: more, Steps: []wire.StepSummary{{Key: key, Effect: "pure", Status: "done", Attempts: 1, Began: at}}}}
	}
	s.SetTurns([]wire.TurnSummary{full, odd, {ID: "a", Status: "queued", Created: at}},
		map[string][]wire.TurnSummary{"more": rest("d", "last"), "last": rest("e", "")})
	want := client.TurnSummary{ID: "c", Status: client.TurnParked, Attempts: 2, RuntimeVersion: "v1", QuestionOpen: true, Created: at, Started: at.Add(time.Second),
		Ended: at.Add(time.Minute), MoreSteps: "more", Steps: []client.StepSummary{
			{Key: "a", Effect: client.Once, Status: client.StepUnknown, Attempts: 3, Began: at}, {Key: "b", Status: client.StepRunning, Attempts: 1, Began: at}}}

	s.FailNext("ListTurns", wiretest.ErrUnreachable) // repeating it is safe
	page, err := c.ListTurns(t.Context(), "t", client.PageOptions{Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	equal(t, "the first page", page, client.TurnPage{Turns: []client.TurnSummary{want}, Next: "1"})
	if page, err = c.ListTurns(t.Context(), "t", client.PageOptions{Page: page.Next}); err != nil || len(page.Turns) != 2 || page.Next != "" {
		t.Fatalf("the last page: %+v, %v", page, err)
	}
	// What the SDK doesn't know is empty, and so is what has not come.
	equal(t, "a turn with odd names", page.Turns[0], client.TurnSummary{ID: "b", Created: at, Steps: []client.StepSummary{{Key: "x", Began: at}}})
	equal(t, "queries", s.TurnQueries(), []wiretest.TurnQuery{{Thread: "t", Limit: 1}, {Thread: "t", Page: "1"}})

	var ids, keys string
	for turn, err := range c.AllTurns(t.Context(), "t") {
		if err != nil || turn.MoreSteps != "" {
			t.Fatal(turn, err)
		}
		ids += string(turn.ID)
		for _, st := range turn.Steps {
			keys += st.Key
		}
	}
	if ids != "cba" || keys != "abdex" {
		t.Errorf("all turns are %q with the steps %q; want cba with abdex", ids, keys)
	}
	s.FailNext("ListTurns", core.ErrNotFound)
	n := 0
	for _, err := range c.AllTurns(t.Context(), "t") {
		if n++; !errors.Is(err, core.ErrNotFound) {
			t.Errorf("got %v", err)
		}
	}
	if n != 1 {
		t.Errorf("a list that failed went on %d times", n)
	}
}
