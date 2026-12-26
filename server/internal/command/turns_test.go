package command

import (
	"fmt"
	"testing"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// The pages of a list of turns are bounded, those of a turn's steps too, and a page
// token works for its own thread alone. Who may call it at all is in clientOps.
func TestListTurnsPages(t *testing.T) {
	r := newAccessRig(t)
	c := r.app.Commands
	_, secret := r.create(NewToken{Kind: "runner", Runtimes: []string{"agent"}, Tenants: []string{"acme"}})
	runner := r.identify(secret)
	lease, first := r.heldBy(runner, "one")
	thread := lease.Thread
	lease.Owner = runner.owner("one")
	if err := r.st.Fenced(t.Context(), lease, func(f store.Fenced) error {
		for i := range 2*turnSteps + 50 {
			if err := f.PutStep(t.Context(), model.Step{TurnID: first, Key: fmt.Sprintf("s%04d", i), Kind: model.KindStep,
				Effect: model.EffectOnce, State: model.StepDone, Attempts: 1}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for range turnsPage {
		r.submit(thread)
	}
	id := r.identify(testToken, "read;acme")
	page, e := c.ListTurns(t.Context(), id, thread, 0, "")
	if e != nil || len(page.Turns) != turnsPage || page.Next == "" {
		t.Fatalf("the first page has %d turns and goes on with %q, %v", len(page.Turns), page.Next, e)
	}
	last, e := c.ListTurns(t.Context(), id, thread, 0, page.Next)
	if e != nil || len(last.Turns) != 1 || last.Next != "" || last.Turns[0].ID != first {
		t.Fatalf("the last page is %+v, %v; want the first turn", last, e)
	}
	turn := last.Turns[0]
	for i, want := range []int{turnSteps, turnSteps, 50} {
		if len(turn.Steps) != want || turn.Steps[0].Key != fmt.Sprintf("s%04d", i*turnSteps) || (turn.More == "") != (i == 2) {
			t.Fatalf("part %d of the steps has %d; want %d", i, len(turn.Steps), want)
		}
		if turn.More != "" {
			rest, e := c.ListTurns(t.Context(), id, thread, 0, turn.More)
			if e != nil || len(rest.Turns) != 1 || rest.Next != "" {
				t.Fatalf("the steps after part %d: %+v, %v", i, rest, e)
			}
			turn = rest.Turns[0]
		}
	}
	if all, e := c.ListTurns(t.Context(), id, thread, 1<<30, ""); e != nil || len(all.Turns) != turnsPage+1 {
		t.Errorf("a big limit gives %d turns, %v", len(all.Turns), e)
	}

	other := r.thread("agent", "acme")
	threads, e := c.ListThreads(t.Context(), id, model.ThreadFilter{}, 1, "")
	if e != nil || threads.Next == "" {
		t.Fatal(threads, e)
	}
	of := listOf("turns", thread)
	for what, tc := range map[string]struct {
		thread, page string
		limit        int
	}{
		"no thread":                 {},
		"a limit below zero":        {thread: thread, limit: -1},
		"a token of another thread": {thread: other, page: page.Next},
		"steps of another thread":   {thread: other, page: last.Turns[0].More},
		"a token of another list":   {thread: thread, page: threads.Next},
		"no token":                  {thread: thread, page: "%"},
		"no number":                 {thread: thread, page: sealed(t, c, pagePlace{Of: of, ID: "x"})},
		"no turn's number":          {thread: thread, page: sealed(t, c, pagePlace{Of: of, ID: "-1"})},
	} {
		_, e := c.ListTurns(t.Context(), id, tc.thread, tc.limit, tc.page)
		code(t, what, e, CodeInvalid)
	}
	// A token gives nothing to who may not see the thread.
	_, e = c.ListTurns(t.Context(), r.identify(testToken, "read;other"), thread, 0, page.Next)
	code(t, "a token for another grant", e, CodeNotFound)
}
