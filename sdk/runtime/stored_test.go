package runtime_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// What a step returns is what is stored of it.

// If the text of a step can't be stored, the step isn't either. A Once step has
// done its work, so that is what it stores and what every run gets: never a
// failure now and a success on a rerun.
func TestTextThatIsNotStored(t *testing.T) {
	for name, refusal := range map[string]error{
		"refused":     &core.Error{Code: core.CodeInvalid, Message: "too much text"},
		"a fault":     &core.Error{Code: core.CodeInternal, Message: "too much text"},
		"unavailable": &core.Error{Code: core.CodeUnavailable, Message: "too much text"},
	} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				s := wiretest.InMemory(wiretest.Hooks{})
				s.FailNext("StreamText", slices.Repeat([]error{refusal}, 10_000)...)
				a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
					calls := 0
					step := func(key string, e runtime.Effect) error {
						_, err := tn.Step(ctx, key, e, func(_ context.Context, s *runtime.Step) (any, error) {
							calls++
							s.Text("hello")
							s.Emit("paid", "", 1)
							s.SetRef("a", "b")
							s.Send("mail", "", 1)
							return "paid", nil
						})
						return err
					}
					for key, e := range map[string]runtime.Effect{"pure": runtime.Pure, "idempotent": runtime.Idempotent} {
						if err := step(key, e); !errors.Is(err, refusal) {
							t.Errorf("the %s step returned %v", key, err)
						}
					}
					calls = 0
					for range 2 {
						var se *runtime.StepError
						if err := step("once", runtime.Once); !errors.As(err, &se) || se.Message != "the work was done, but what came of it can't be stored: too much text" {
							t.Errorf("the once step returned %v", err)
						}
					}
					if calls != 1 {
						t.Errorf("the work of the once step was done %d times", calls)
					}
					return nil
				}}
				start(t, s, a)
				s.Assign(assignment("turn", 10*time.Second))
				wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
				equal(t, "commits", s.Commits(), []wire.Commit{{Turn: "turn", Key: "once", Result: wire.Result{
					Failed: true, Error: "the work was done, but what came of it can't be stored: too much text",
				}}})
				wantDone(t, s)
			})
		})
	}
}

// What came of a Once step can't be encoded, and the turn has to stop meanwhile. The
// work is known to be done, so a rerun hears the same and not that nobody knows.
func TestBrokenResultWhileTheTurnStops(t *testing.T) {
	s := wiretest.New(t, wiretest.Hooks{})
	message := make(chan string, 1)
	a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "pay", runtime.Once, func(ctx context.Context, st *runtime.Step) (any, error) {
			st.Text("paid")
			s.Cancel("th", "turn")
			<-ctx.Done()
			return make(chan int), nil
		})
		var se *runtime.StepError
		if !errors.As(err, &se) {
			t.Errorf("the step returned %v", err)
			se = &runtime.StepError{}
		}
		message <- se.Message
		return ctx.Err()
	}}
	start(t, s, a)
	s.Assign(assignment("turn", longTTL))
	wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
	equal(t, "commits", s.Commits(), []wire.Commit{{Turn: "turn", Key: "pay", Result: wire.Result{Failed: true, Error: <-message}}})
	if n := len(s.Texts()); n != 1 {
		t.Errorf("%d pieces of text were stored, want the one before the failure", n)
	}
}
