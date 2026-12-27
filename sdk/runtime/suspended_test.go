package runtime_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
	"github.com/prettysmartdev/botcore/sdk/runtime"
)

// The clock that timers go by can stand still while the machine is suspended. In every
// other way these turns go on as if nothing had happened.
func TestSuspendedMachine(t *testing.T) {
	own := errors.New("the connection to the model broke")
	broken := func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "pay", runtime.Once, func(context.Context, *runtime.Step) (any, error) {
			runtime.Suspend(tn, 2*longTTL)
			return nil, own
		})
		return err
	}
	for _, tc := range []struct {
		name string
		run  func(ctx context.Context, tn runtime.Turn) error
		want []wire.End // none means that the turn is dropped
	}{
		{"the turn fails at once", func(_ context.Context, tn runtime.Turn) error {
			runtime.Suspend(tn, 2*longTTL)
			return own
		}, nil},
		{"the turn fails after a heartbeat", func(ctx context.Context, tn runtime.Turn) error {
			runtime.Suspend(tn, 2*longTTL)
			// Not for a minute: the runner takes the stand-in's stream for dead then, as
			// it is silent, and the next offer could get lost with it.
			return errors.Join(wire.Sleep(ctx, longTTL/2), own)
		}, nil},
		{"a once step breaks", broken, nil},
		// The runtime goes on as a rerun would.
		{"a once step breaks, and the runtime handles that", func(ctx context.Context, tn runtime.Turn) error {
			for range 2 {
				var stored *runtime.StepError
				if err := broken(ctx, tn); !errors.Is(err, core.ErrOutcomeUnknown) || errors.As(err, &stored) {
					t.Errorf("the step returned %v, want an unknown outcome", err)
				}
			}
			return nil
		}, []wire.End{{Turn: "turn", Status: wire.TurnDone}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				s := wiretest.InMemory(wiretest.Hooks{})
				a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
					if tn.ID() == "next" {
						return own
					}
					return tc.run(ctx, tn)
				}}
				start(t, s, a)
				s.Assign(assignment("turn", longTTL))
				wiretest.Wait(t, "the thread to be given up", func() bool { return len(s.Saves()) == 1 })
				if tc.want == nil {
					wantDropped(t, s)
				} else {
					equal(t, "ends", s.Ends(), tc.want)
				}
				if len(s.Commits()) != 0 {
					t.Errorf("stored %+v", s.Commits())
				}
				// That was then.
				next := on("th", 5, "next", longTTL)
				s.Assign(next)
				wiretest.Wait(t, "the next turn to end", func() bool { return len(s.Ends()) == len(tc.want)+1 })
				equal(t, "end", s.Ends()[len(tc.want)], wire.End{Turn: "next", Status: wire.TurnFailed, Error: own.Error()})
			})
		})
	}
}

// A step can tell that the machine was suspended, before it makes a result of that.
func TestInterruptedStep(t *testing.T) {
	bubble(t, func(t *testing.T) {
		s := wiretest.InMemory(wiretest.Hooks{})
		var got []bool
		a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
			_, err := tn.Step(ctx, "work", runtime.Pure, func(_ context.Context, s *runtime.Step) (any, error) {
				got = append(got, s.Interrupted())
				runtime.Suspend(tn, 2*longTTL)
				got = append(got, s.Interrupted())
				return 1, nil
			})
			return err
		}}
		start(t, s, a)
		s.Assign(assignment("turn", longTTL))
		wiretest.Wait(t, "the turn to end", func() bool { return len(s.Ends()) == 1 })
		equal(t, "interrupted", got, []bool{false, true})
	})
}

// While nothing gets through, a call can hang for longer than the lease, and so can Open.
func TestCallsPastTheLease(t *testing.T) {
	step := func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "work", runtime.Pure, func(context.Context, *runtime.Step) (any, error) { return 1, nil })
		return err
	}
	wrapped := func(ctx context.Context, tn runtime.Turn) error {
		if err := step(ctx, tn); err == nil {
			t.Error("the step worked")
		}
		return errors.New("the agent gave up")
	}
	once := func(ctx context.Context, tn runtime.Turn) error {
		_, err := tn.Step(ctx, "pay", runtime.Once, func(_ context.Context, s *runtime.Step) (any, error) {
			s.Text("paid")
			return 1, nil
		})
		var stored *runtime.StepError
		if err == nil || errors.As(err, &stored) {
			t.Errorf("the step returned %v, want an error that claims no outcome", err)
		}
		return err
	}
	for _, tc := range []struct {
		name, hang string
		run        func(ctx context.Context, tn runtime.Turn) error
	}{
		{"beginning a step", "begin", step},
		{"storing a step", "commit", step},
		{"and the runtime makes an error of its own of that", "commit", wrapped},
		{"storing a once step", "commit", once},
		{"storing the last text of a once step", "text", once},
		{"opening the instance", "open", step},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				over := make(chan struct{})
				defer close(over)
				hang := func(what string) error {
					if what == tc.hang {
						<-over
					}
					return nil
				}
				s := wiretest.InMemory(wiretest.Hooks{
					Begin: func(wire.Begin) (wire.Outcome, error) {
						return wire.Outcome{Decision: wire.Run, Attempt: 1}, hang("begin")
					},
					Commit:    func(wire.Commit) error { return hang("commit") },
					Text:      func(wiretest.Text) error { return hang("text") },
					Heartbeat: func([]wire.Lease) ([]wire.LeaseState, error) { <-over; return nil, nil },
				})
				back := make(chan struct{})
				a := &agent{run: func(ctx context.Context, tn runtime.Turn) error {
					defer close(back)
					return tc.run(ctx, tn)
				}}
				if tc.hang == "open" {
					a.open = func(ctx context.Context) error {
						defer close(back)
						<-ctx.Done()
						return errors.New("no box")
					}
				}
				stop := start(t, s, a, warm)
				s.Assign(assignment("turn", longTTL))
				<-back
				stop()
				if len(s.Ends()) != 0 || len(s.Saves()) != 0 || len(s.Commits()) != 0 {
					t.Errorf("ends %+v, saves %+v and commits %+v, want none", s.Ends(), s.Saves(), s.Commits())
				}
			})
		})
	}
}

// A turn that can't be replayed fails with its own error, because it would only fail later
// otherwise, with less of a reason.
func TestFailureWithoutReplay(t *testing.T) {
	own := errors.New("the connection to the agent broke")
	for name, e := range map[string]runtime.Effect{"pure": runtime.Pure, "once": runtime.Once} {
		t.Run(name, func(t *testing.T) {
			bubble(t, func(t *testing.T) {
				s := wiretest.InMemory(wiretest.Hooks{})
				start(t, s, &agent{forgetful: true, run: func(ctx context.Context, tn runtime.Turn) error {
					_, err := tn.Step(ctx, "work", e, func(context.Context, *runtime.Step) (any, error) {
						runtime.Suspend(tn, 2*longTTL)
						return nil, own
					})
					return err
				}})
				s.Assign(assignment("turn", longTTL))
				wiretest.Wait(t, "the turn to end", func() bool { return len(s.Ends()) == 1 })
				if end := s.Ends()[0]; end.Status != wire.TurnFailed || !strings.Contains(end.Error, own.Error()) {
					t.Errorf("the turn ends as %+v, want failed", end)
				}
				if want := e == runtime.Once; (len(s.Commits()) == 1) != want {
					t.Errorf("commits %+v, want the failure stored: %v", s.Commits(), want)
				}
			})
		})
	}
}

// The thread of a dropped turn is given back when the instance is closed, and not before.
// Until then, nobody renews its lease.
func TestHandBackWhileCloseHangs(t *testing.T) {
	bubble(t, func(t *testing.T) {
		s := wiretest.InMemory(wiretest.Hooks{})
		closing, closed := make(chan struct{}), make(chan struct{})
		start(t, s, slowToClose{&agent{run: func(_ context.Context, tn runtime.Turn) error {
			runtime.Suspend(tn, 2*longTTL)
			return errors.New("no box")
		}}, func() { close(closing); <-closed }})
		s.Assign(assignment("turn", longTTL))
		<-closing
		beats := s.Calls("Heartbeat")
		_ = wire.Sleep(t.Context(), 2*longTTL)
		if n := s.Calls("Heartbeat") - beats; n != 0 || len(s.Saves()) != 0 {
			t.Errorf("%d heartbeats and saves %+v while the instance closes, want none", n, s.Saves())
		}
		close(closed)
		wiretest.Wait(t, "the thread to be given back", func() bool { return len(s.Saves()) == 1 })
		wantDropped(t, s)
	})
}

type slowToClose struct {
	*agent
	wait func()
}

func (r slowToClose) Open(ctx context.Context, th runtime.Thread) (runtime.Session, error) {
	s, err := r.agent.Open(ctx, th)
	return slowSession{s, r.wait}, err
}

type slowSession struct {
	runtime.Session
	wait func()
}

func (s slowSession) Close() error { s.wait(); return s.Session.Close() }

// Somebody else can have the thread by the time that it is given back.
func TestHandBackRefused(t *testing.T) {
	bubble(t, func(t *testing.T) {
		s := wiretest.InMemory(wiretest.Hooks{SaveRefs: func(l wire.Lease, _ wire.Save) error {
			if l.Epoch == 4 {
				return core.ErrLeaseLost
			}
			return nil
		}})
		a := &agent{run: func(_ context.Context, tn runtime.Turn) error {
			if tn.ID() == "next" {
				return nil
			}
			runtime.Suspend(tn, 2*longTTL)
			return errors.New("no box")
		}}
		start(t, s, a)
		s.Assign(assignment("turn", longTTL))
		wiretest.Wait(t, "the instance to close", func() bool { return a.closed.Load() == 1 })
		_ = wire.Sleep(t.Context(), longTTL/2)
		wantDropped(t, s) // and it isn't tried again
		s.Assign(on("th", 5, "next", longTTL))
		wiretest.Wait(t, "the next turn to end", func() bool { return len(s.Ends()) == 1 })
		equal(t, "ends", s.Ends(), []wire.End{{Turn: "next", Status: wire.TurnDone}})
	})
}

// A step that the runtime didn't wait for is told to stop, and stores nothing once the
// thread is given back.
func TestStepLeftRunning(t *testing.T) {
	bubble(t, func(t *testing.T) {
		s := wiretest.InMemory(wiretest.Hooks{})
		back, result := make(chan struct{}), make(chan error, 1)
		start(t, s, &agent{run: func(ctx context.Context, tn runtime.Turn) error {
			begun := make(chan struct{})
			go func() {
				_, err := tn.Step(ctx, "slow", runtime.Pure, func(ctx context.Context, _ *runtime.Step) (any, error) {
					close(begun)
					<-ctx.Done()
					<-back
					return 1, nil
				})
				result <- err
			}()
			<-begun
			runtime.Suspend(tn, 2*longTTL)
			return errors.New("another step failed")
		}})
		s.Assign(assignment("turn", longTTL))
		wiretest.Wait(t, "the thread to be given back", func() bool { return len(s.Saves()) == 1 })
		_ = wire.Sleep(t.Context(), time.Second) // until the runner has let go
		close(back)
		if err := <-result; err == nil || len(s.Commits()) != 0 {
			t.Errorf("the step returned %v and stored %+v, want an error and nothing", err, s.Commits())
		}
		wantDropped(t, s)
	})
}
