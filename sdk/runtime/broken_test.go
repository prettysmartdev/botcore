package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// broken is a value whose encoding panics.
type broken struct{}

func (broken) MarshalJSON() ([]byte, error) { panic("no such field") }

// failure is an error whose methods panic on a nil pointer. One that is returned
// as an error by mistake isn't nil.
type failure struct{ cause error }

func (f *failure) Error() string { return f.cause.Error() }
func (f *failure) Unwrap() error { return f.cause }

// mute is an error that has a text, and breaks when somebody looks at its cause.
type mute struct{}

func (mute) Error() string { return "mute" }
func (mute) Unwrap() error { panic("no cause") }

// odd is an error that breaks when somebody asks whether it is one of another type.
type odd struct{}

func (odd) Error() string { return "odd" }
func (odd) As(any) bool   { panic("no type") }

// The methods of what a runtime hands over are its own code, wherever they are
// called. A panic in one fails the turn, and the runner's other turns go on.
func TestBrokenValuesFailOnlyTheirTurn(t *testing.T) {
	const nilPointer = "panic: runtime error: invalid memory address or nil pointer dereference"
	for name, tc := range map[string]struct {
		open error
		run  func(tn runtime.Turn) error
		want string
	}{
		"a result":              {nil, func(tn runtime.Turn) error { tn.SetResult(broken{}); return nil }, "encoding the turn's result: panic: no such field"},
		"a job":                 {nil, func(tn runtime.Turn) error { tn.Send("mail", "", broken{}); return nil }, `encoding a job for queue "mail": panic: no such field`},
		"an error":              {nil, func(runtime.Turn) error { var f *failure; return f }, nilPointer},
		"the cause of an error": {nil, func(runtime.Turn) error { return mute{} }, "panic: no cause"},
		"the type of an error":  {nil, func(runtime.Turn) error { return odd{} }, "panic: no type"},
		"an error of Open":      {(*failure)(nil), nil, "opening the instance: " + nilPointer},
	} {
		t.Run(name, func(t *testing.T) {
			s := wiretest.New(t, wiretest.Hooks{})
			running, finish := make(chan struct{}), make(chan struct{})
			b := &box{
				open: func(_ context.Context, th runtime.Thread) error {
					if th.ID == "broken" {
						return tc.open
					}
					return nil
				},
				run: func(_ context.Context, _ core.ThreadID, tn runtime.Turn) error {
					if tn.ID() == "b1" {
						return tc.run(tn)
					}
					close(running)
					<-finish
					return nil
				},
			}
			start(t, s, b)
			s.Assign(on("other", 1, "o1", longTTL))
			<-running
			s.Assign(on("broken", 1, "b1", longTTL))
			wiretest.Wait(t, "the broken turn to end", func() bool { return len(s.Ends()) == 1 })
			close(finish)
			wiretest.Wait(t, "the other turn to end", func() bool { return len(s.Ends()) == 2 })
			equal(t, "ends", s.Ends(), []wire.End{{Turn: "b1", Status: wire.TurnFailed, Error: tc.want}, {Turn: "o1", Status: wire.TurnDone}})
		})
	}
}

// A runtime can run its steps on goroutines of its own, where nothing would
// recover from a panic.
func TestBrokenValuesFailTheirStep(t *testing.T) {
	for name, tc := range map[string]struct {
		fn   runtime.StepFunc
		want string
	}{
		"a result": {func(context.Context, *runtime.Step) (any, error) { return broken{}, nil }, "encoding the result of step"},
		"an event": {func(_ context.Context, s *runtime.Step) (any, error) { s.Emit("x", "", broken{}); return 1, nil }, `encoding event "x": panic: no such field`},
		"a job":    {func(_ context.Context, s *runtime.Step) (any, error) { s.Send("mail", "", broken{}); return 1, nil }, `encoding a job for queue "mail": panic: no such field`},
		"an error": {func(context.Context, *runtime.Step) (any, error) { return nil, (*failure)(nil) }, "panic: runtime error: "},
	} {
		t.Run(name, func(t *testing.T) {
			s := runTurn(t, wiretest.Hooks{}, func(ctx context.Context, tn runtime.Turn) error {
				var wg sync.WaitGroup
				for key, e := range map[string]runtime.Effect{"pure": runtime.Pure, "idempotent": runtime.Idempotent, "once": runtime.Once} {
					wg.Go(func() {
						_, err := tn.Step(ctx, key, e, tc.fn)
						if err == nil || !strings.Contains(err.Error(), tc.want) {
							t.Errorf("the %s step returned %v, want %s", key, err, tc.want)
						}
						var se *runtime.StepError
						if errors.As(err, &se) != (e == runtime.Once) {
							t.Errorf("the %s step returned %T", key, err)
						}
					})
				}
				wg.Wait()
				return nil
			})
			if c := s.Commits(); len(c) != 1 || c[0].Key != "once" || !strings.Contains(c[0].Result.Error, tc.want) {
				t.Errorf("commits %+v, want only the failure of the once step", c)
			}
			wantDone(t, s)
		})
	}
}

// The methods of a result can add to the turn while it is encoded.
func TestJobSentByTheResult(t *testing.T) {
	s := runTurn(t, wiretest.Hooks{}, func(_ context.Context, tn runtime.Turn) error {
		tn.SetResult(sender{tn})
		return nil
	})
	equal(t, "ends", s.Ends(), []wire.End{{
		Turn: "turn", Status: wire.TurnDone, Result: json.RawMessage(`"sent"`), Outbox: []wire.Job{{Queue: "mail", Data: json.RawMessage("1")}},
	}})
}

type sender struct{ turn runtime.Turn }

func (s sender) MarshalJSON() ([]byte, error) {
	s.turn.Send("mail", "", 1)
	return []byte(`"sent"`), nil
}
