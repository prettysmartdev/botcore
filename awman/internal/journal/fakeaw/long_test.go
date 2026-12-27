package fakeaw_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/prettysmartdev/botcore/awman/internal/journal"
	"github.com/prettysmartdev/botcore/awman/internal/journal/fakeaw"
	"github.com/prettysmartdev/botcore/awman/internal/journal/journaltest"
)

// A long run with many calls at the same time goes through as fast as its tools
// allow, and so does the rerun, which asks for all of it at once and does nothing
// again. No request is refused for coming too fast.
func TestLongRunAndItsRerun(t *testing.T) {
	const steps, parallel = 17, 64
	l, err := journal.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() { _ = journaltest.NewService(t.TempDir(), nil).Serve(l) }()

	run := func(o fakeaw.Options) (what map[string]int) {
		t.Helper()
		what = map[string]int{}
		moments := make(chan fakeaw.Moment)
		counted := make(chan struct{})
		go func() {
			defer close(counted)
			for m := range moments {
				if what[m.What]++; m.What == fakeaw.Refused {
					t.Errorf("%s was refused: %v", m.Key, m.Err)
				}
			}
		}()
		o.On = func(m fakeaw.Moment) { moments <- m }
		answer, err := fakeaw.Run(t.Context(), o, "go")
		close(moments)
		<-counted
		if err != nil || answer != "done" {
			t.Fatalf("got %q, %v", answer, err)
		}
		return what
	}
	asked := 0
	o := fakeaw.Options{
		URL: "http://" + l.Addr().String(), Token: "a-token-of-a-long-run", Parallel: true,
		Tools: []fakeaw.Tool{{Name: "x", Effect: fakeaw.Once, Run: func(context.Context, fakeaw.Call) (fakeaw.Result, error) { return fakeaw.Returns("ok"), nil }}},
		Model: func(context.Context, []fakeaw.Message) ([]fakeaw.Event, error) {
			if asked++; asked > steps {
				return fakeaw.Answer("done"), nil
			}
			var calls []fakeaw.Call
			for i := range parallel {
				calls = append(calls, fakeaw.Call{fmt.Sprintf("c%d-%d", asked, i), "x", "{}"})
			}
			return fakeaw.Answer("", calls...), nil
		},
	}
	const all = steps*parallel + steps + 1
	if what := run(o); what[fakeaw.Stored] != all {
		t.Errorf("the run has %v, want %d calls stored", what, all)
	}
	if what := run(o); what[fakeaw.Replayed] != all || len(what) != 1 {
		t.Errorf("the rerun has %v, want %d calls replayed", what, all)
	}
}
