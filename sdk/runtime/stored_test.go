package runtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// What a step returns is what is stored of it.

// paid is the result of a step that adds one of everything.
func paid(calls *int) runtime.StepFunc {
	return func(_ context.Context, s *runtime.Step) (any, error) {
		*calls++
		s.Text("hello")
		s.Emit("paid", "", 1)
		s.SetRef("a", "b")
		s.Send("mail", "", 1)
		return "paid", nil
	}
}

func paidCommit() wire.Commit {
	return wire.Commit{
		Turn: "turn", Key: "pay", Result: wire.Result{Value: json.RawMessage(`"paid"`)},
		Events: []wire.NewEvent{{Type: "paid", Data: json.RawMessage("1")}}, Refs: map[string]string{"a": "b"},
		Outbox: []wire.Job{{Queue: "mail", Data: json.RawMessage("1")}},
	}
}

// If botcore refuses the text of a step, the step isn't stored either. A Once step
// has done its work, so that is what it stores and what every run gets: never a
// failure now and a success on a rerun.
func TestTextThatIsRefused(t *testing.T) {
	refusal := &core.Error{Code: core.CodeInvalid, Message: "too much text"}
	const failure = "the work was done, but what came of it can't be stored: too much text"
	s := wiretest.New(t, wiretest.Hooks{Text: func(wiretest.Text) error { return refusal }})
	a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
		calls := 0
		for key, e := range map[string]runtime.Effect{"pure": runtime.Pure, "idempotent": runtime.Idempotent} {
			if _, err := tn.Step(ctx, key, e, paid(&calls)); !errors.Is(err, refusal) {
				t.Errorf("the %s step returned %v", key, err)
			}
		}
		calls = 0
		for range 2 {
			var se *runtime.StepError
			if _, err := tn.Step(ctx, "pay", runtime.Once, paid(&calls)); !errors.As(err, &se) || se.Message != failure {
				t.Errorf("the once step returned %v", err)
			}
		}
		if calls != 1 {
			t.Errorf("the work of the once step was done %d times", calls)
		}
		return nil
	}}
	start(t, s, a)
	s.Assign(assignment("turn", longTTL))
	wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
	equal(t, "commits", s.Commits(), []wire.Commit{{Turn: "turn", Key: "pay", Result: wire.Result{Failed: true, Error: failure}}})
	wantDone(t, s)
}

// Whatever passes is waited for once the work of a Once step is done, for longer than
// a lease lasts too. A fault that doesn't pass costs the text and not the result.
func TestFaultAfterAOnceStep(t *testing.T) {
	fault := func(err error, n int) []error { return slices.Repeat([]error{err}, n) }
	for _, tc := range []struct {
		name, method string
		faults       []error
		texts        int
	}{
		{"one fault, text", "StreamText", fault(core.ErrInternal, 1), 1},
		{"one fault, result", "CommitStep", fault(core.ErrInternal, 1), 1},
		{"unavailable for a while, text", "StreamText", fault(core.ErrUnavailable, 30), 1},
		{"unavailable for a while, result", "CommitStep", fault(core.ErrUnavailable, 30), 1},
		{"no answer for a while, text", "StreamText", fault(wiretest.ErrUnreachable, 30), 1},
		{"no answer for a while, result", "CommitStep", fault(wiretest.ErrUnreachable, 30), 1},
		{"a lasting fault, text", "StreamText", fault(core.ErrInternal, 10_000), 0},
		{"unavailable for good, text", "StreamText", fault(core.ErrUnavailable, 10_000), 0},
		{"no answer for good, text", "StreamText", fault(wiretest.ErrUnreachable, 10_000), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				s := wiretest.InMemory(wiretest.Hooks{})
				s.FailNext(tc.method, tc.faults...)
				a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
					calls := 0
					for range 2 {
						if v, err := tn.Step(ctx, "pay", runtime.Once, paid(&calls)); err != nil || string(v) != `"paid"` {
							t.Errorf("the step returned %s, %v", v, err)
						}
					}
					if calls != 1 {
						t.Errorf("the work was done %d times", calls)
					}
					return nil
				}}
				start(t, s, a)
				s.Assign(assignment("turn", 10*time.Second))
				time.Sleep(3 * time.Minute)
				wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
				equal(t, "commits", s.Commits(), []wire.Commit{paidCommit()})
				if n := len(s.Texts()); n != tc.texts {
					t.Errorf("%d pieces of text were stored, want %d", n, tc.texts)
				}
				wantDone(t, s)
			})
		})
	}
}

// While the turn has to stop, the last text gets a few seconds and not a minute: the
// result has to be stored before the runner gives up. The runner says what is missing.
func TestLastTextWhileTheTurnStops(t *testing.T) {
	for name, tc := range map[string]struct {
		stops  bool // the runner does, and otherwise the turn is cancelled
		hangs  bool // the call for the text has no answer at all
		status wire.Status
	}{
		"cancelled": {false, false, wire.TurnCancelled}, "cancelled, and the call hangs": {false, true, wire.TurnCancelled},
		"the runner stops": {true, false, wire.TurnDone}, "the runner stops, and the call hangs": {true, true, wire.TurnDone},
	} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				over, sending := make(chan struct{}), make(chan struct{})
				defer close(over)
				first := sync.OnceFunc(func() { close(sending) })
				s := wiretest.InMemory(wiretest.Hooks{Text: func(wiretest.Text) error {
					first()
					if tc.hangs {
						<-over
					}
					return core.ErrUnavailable
				}})
				a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
					calls := 0
					v, err := tn.Step(ctx, "pay", runtime.Once, paid(&calls))
					if err != nil || string(v) != `"paid"` {
						t.Errorf("the step returned %s, %v", v, err)
					}
					if tc.stops {
						return nil
					}
					return ctx.Err()
				}}
				log := &entries{}
				stop := start(t, s, a, func(c *runtime.Config) { c.Logger = slog.New(log) })
				s.Assign(assignment("turn", longTTL))
				<-sending
				time.Sleep(10 * time.Second) // it goes on for that long, as nothing has to stop
				if len(s.Commits()) != 0 {
					t.Error("the step was stored without its text at once")
				}
				begun := time.Now()
				if tc.stops {
					stop()
				} else {
					s.Cancel("th", "turn")
				}
				wiretest.Wait(t, "the end of the turn", func() bool { return len(s.Ends()) == 1 })
				if took := time.Since(begun); took < 4*time.Second || took > 8*time.Second {
					t.Errorf("the end came after %v, want about 5s", took)
				}
				equal(t, "commits", s.Commits(), []wire.Commit{paidCommit()})
				if got := s.Ends()[0].Status; got != tc.status {
					t.Errorf("the turn ended as %v, want %v", got, tc.status)
				}
				if !log.has(slog.LevelError, "a step is stored without the last of its text") {
					t.Error("the runner's log doesn't say that text is missing")
				}
			})
		})
	}
}

// entries is a log that keeps what is written to it.
type entries struct {
	mu  sync.Mutex
	all []slog.Record
}

func (l *entries) has(level slog.Level, message string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(l.all, func(r slog.Record) bool { return r.Level == level && r.Message == message })
}

func (l *entries) Enabled(context.Context, slog.Level) bool { return true }
func (l *entries) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.all = append(l.all, r)
	return nil
}
func (l *entries) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *entries) WithGroup(string) slog.Handler      { return l }

// botcore has stored the result, and its answers get lost for longer than a lease lasts.
func TestStoredWithoutAnAnswer(t *testing.T) {
	for name, own := range map[string]error{"a result": nil, "a failure": errors.New("card declined")} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				var stored []wire.Commit
				s := wiretest.InMemory(wiretest.Hooks{Commit: func(c wire.Commit) error {
					if stored = append(stored, c); len(stored) <= 30 {
						return wiretest.ErrUnreachable
					}
					return nil
				}})
				a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
					v, err := tn.Step(ctx, "pay", runtime.Once, func(context.Context, *runtime.Step) (any, error) { return "paid", own })
					var se *runtime.StepError
					if failed := errors.As(err, &se); failed != (own != nil) || !failed && (err != nil || string(v) != `"paid"`) {
						t.Errorf("the step returned %s, %v", v, err)
					}
					return nil
				}}
				start(t, s, a)
				s.Assign(assignment("turn", 10*time.Second))
				time.Sleep(3 * time.Minute)
				wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
				if len(stored) != 31 || stored[0].Result.Failed != (own != nil) {
					t.Errorf("botcore got %d commits, the first %+v", len(stored), stored[0])
				}
				wantDone(t, s)
			})
		})
	}
}

// The failure of a step can't be stored, and is a part of the turn's error then. That is
// stored too, so the address of botcore must not be in it.
func TestFailureThatIsNotStoredHasNoAddress(t *testing.T) {
	bubble(t, func(t *testing.T) {
		s := wiretest.InMemory(wiretest.Hooks{Commit: func(wire.Commit) error { return core.ErrInternal }})
		a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
			_, err := tn.Step(ctx, "pay", runtime.Once, func(context.Context, *runtime.Step) (any, error) {
				return nil, &wire.TransportError{Err: errors.New("dial tcp 10.1.2.3:8443: connection refused")}
			})
			if !errors.Is(err, core.ErrOutcomeUnknown) {
				t.Errorf("the step returned %v, want an unknown outcome", err)
			}
			return err
		}}
		start(t, s, a)
		s.Assign(assignment("turn", 10*time.Second))
		time.Sleep(3 * time.Minute)
		wiretest.Wait(t, "the turn to end", func() bool { return len(s.Ends()) == 1 })
		if end := s.Ends()[0]; strings.Contains(end.Error, "10.1.2.3") || !strings.Contains(end.Error, wire.Unreached) {
			t.Errorf("the turn ends as %+v, want %q in the place of the address", end, wire.Unreached)
		}
	})
}

// moody is an error of an unreachable botcore whose text can't be read while it is logged.
type moody struct {
	*wire.TransportError
	logging *bool
}

func (m moody) Unwrap() error { return m.TransportError }
func (m moody) Error() string {
	if *m.logging {
		panic("not now")
	}
	return m.TransportError.Error()
}

// reading is a log that reads the errors that it gets, as those that write text do.
type reading struct {
	entries
	logging bool
	said    []string
}

func (l *reading) Handle(ctx context.Context, r slog.Record) error {
	l.logging = true
	defer func() { l.logging = false }()
	r.Attrs(func(a slog.Attr) bool {
		if err, ok := a.Value.Any().(error); ok {
			_ = l.entries.Handle(ctx, r)
			l.said = append(l.said, r.Message+": "+err.Error())
		}
		return true
	})
	return nil
}
func (l *reading) WithAttrs([]slog.Attr) slog.Handler { return l }

// What is stored of a step that couldn't reach botcore has no address in it, and neither
// has what the turn gets. So the runner's log has it, whether the failure is stored or not.
func TestAddressIsLogged(t *testing.T) {
	const message = "a step failed because botcore couldn't be reached"
	for _, tc := range []struct {
		name          string
		commit        error
		broken        bool
		commits, said int
	}{
		{"stored", nil, false, 1, 1},
		{"not stored", core.ErrInternal, false, 0, 1},
		{"an error that breaks in the log", nil, true, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				s := wiretest.InMemory(wiretest.Hooks{Commit: func(wire.Commit) error { return tc.commit }})
				log := &reading{}
				unreached := &wire.TransportError{Err: errors.New("dial tcp 10.1.2.3:8443: connection refused")}
				a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
					_, _ = tn.Step(ctx, "pay", runtime.Once, func(context.Context, *runtime.Step) (any, error) {
						if tc.broken {
							return nil, moody{unreached, &log.logging}
						}
						return nil, fmt.Errorf("asking botcore: %w", unreached)
					})
					return nil
				}}
				stop := start(t, s, a, func(c *runtime.Config) { c.Logger = slog.New(log) })
				s.Assign(assignment("turn", longTTL))
				time.Sleep(3 * time.Minute)
				wiretest.Wait(t, "the turn to end", func() bool { return len(s.Ends()) == 1 })
				stop()
				wantDone(t, s)
				if tc.commits == 1 {
					equal(t, "commits", s.Commits(), []wire.Commit{{Turn: "turn", Key: "pay", Result: wire.Result{Failed: true, Error: wire.Unreached}}})
				}
				if !log.has(slog.LevelWarn, message) {
					t.Error("the runner's log doesn't say that botcore couldn't be reached")
				}
				said := 0
				for _, line := range log.said {
					if strings.HasPrefix(line, message) && strings.Contains(line, "10.1.2.3:8443") {
						said++
					}
				}
				if said != tc.said {
					t.Errorf("the address is in the log %d times, want %d: %q", said, tc.said, log.said)
				}
			})
		})
	}
}

// The machine was suspended while the last text was on its way. If botcore takes the
// text, the thread is still this runner's, and the step is stored. Otherwise no failure
// is, as for any other that comes to light then.
func TestSuspendedDuringTheLastText(t *testing.T) {
	for name, answer := range map[string]error{"stored": nil, "refused": core.ErrInvalid} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				var suspend func()
				s := wiretest.InMemory(wiretest.Hooks{Text: func(wiretest.Text) error { suspend(); return answer }})
				a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
					suspend = func() { runtime.Suspend(tn, 2*longTTL) }
					calls := 0
					_, err := tn.Step(ctx, "pay", runtime.Once, paid(&calls))
					if answer != nil && (!errors.Is(err, core.ErrOutcomeUnknown) || !strings.HasPrefix(err.Error(), `the work of step "pay" was done, but `)) {
						t.Errorf("the step returned %v, want an unknown outcome of work that was done", err)
					}
					return err
				}}
				start(t, s, a)
				s.Assign(assignment("turn", longTTL))
				wiretest.Wait(t, "the thread to be given up", func() bool { return len(s.Saves()) == 1 })
				if answer != nil {
					if len(s.Commits()) != 0 {
						t.Errorf("stored %+v", s.Commits())
					}
					wantDropped(t, s)
					return
				}
				equal(t, "commits", s.Commits(), []wire.Commit{paidCommit()})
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
