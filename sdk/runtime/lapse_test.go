package runtime

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
	"github.com/prettysmartdev/botcore/sdk/internal/wire/wiretest"
)

// These tests are of the moment after a process has stood still, when the lease is
// long over and the timer of the self-stop hasn't run yet. The timer mostly comes
// first, so that moment can't be set up from outside.

// lapseTTL is so long that no timer goes off during a test.
const lapseTTL = time.Hour

// suspended has accepted a turn, and then stood still for d.
func suspended(t *testing.T, d time.Duration) (*hold, *turn) {
	t.Helper()
	conn := wire.New(wire.Options{Handler: http.NotFoundHandler(), Token: "secret"})
	h := newHold(t.Context(), t.Context(), t.Context(), conn, wire.Offer{TTL: lapseTTL}, slog.New(slog.DiscardHandler))
	t.Cleanup(h.release)
	h.runtime.Replay = true
	h.accepted(lapseTTL, time.Now())
	h.extended, h.day = h.extended.Add(-d), h.day.Add(-d)
	return h, newTurn(h, conn.Telemetry(), wire.Assignment{Turn: wire.TurnInfo{ID: "turn"}})
}

func conclude(h *hold, tn *turn, err error) *wire.End {
	h.unrely()
	return tn.conclude(err)
}

func wantDropped(t *testing.T, tn *turn, end *wire.End) {
	t.Helper()
	if end != nil {
		t.Errorf("the turn ends as %+v, want it dropped", *end)
	}
	if tn.status != wire.StatusLost {
		t.Errorf("the turn's span says %q, want lost", tn.status)
	}
	if !tn.dropped && !errors.Is(context.Cause(tn.hold.owned), core.ErrLeaseLost) {
		t.Error("the thread is neither given back nor lost")
	}
}

func TestLapsedLease(t *testing.T) {
	own := errors.New("the model didn't answer")
	t.Run("a failure is not stored", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL*2/3)
		wantDropped(t, tn, conclude(h, tn, own))
	})
	t.Run("a result that can't be encoded is a failure too", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL)
		tn.SetResult(func() {})
		wantDropped(t, tn, conclude(h, tn, nil))
	})
	t.Run("a finished turn is stored", func(t *testing.T) {
		h, tn := suspended(t, 2*lapseTTL)
		if end := conclude(h, tn, nil); end == nil || end.Status != wire.TurnDone {
			t.Errorf("the turn ends as %+v, want done", end)
		}
	})
	t.Run("a cancelled turn ends", func(t *testing.T) {
		h, tn := suspended(t, 2*lapseTTL)
		h.cancelTurn("turn")
		if end := conclude(h, tn, own); end == nil || end.Status != wire.TurnCancelled {
			t.Errorf("the turn ends as %+v, want cancelled", end)
		}
	})
	t.Run("a failure while the lease stands is stored", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL/2)
		if end := conclude(h, tn, own); end == nil || end.Status != wire.TurnFailed || end.Error != own.Error() {
			t.Errorf("the turn ends as %+v, want failed", end)
		}
	})
	t.Run("a heartbeat doesn't overtake the self-stop", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL)
		h.renewed(time.Now())
		if tn.ctx.Err() == nil {
			t.Error("the turn goes on")
		}
		wantDropped(t, tn, conclude(h, tn, own))
	})
	t.Run("a heartbeat before the end of the turn", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL)
		h.unrely()
		h.renewed(time.Now())
		wantDropped(t, tn, conclude(h, tn, own))
	})
	t.Run("a once step that broke has an unknown outcome", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL)
		for _, cause := range []error{own, context.Canceled} {
			err := tn.stepFailed(&Step{turn: tn, key: "pay", once: true}, cause)
			want := `step "pay" broke after its runner had stood still, so its outcome is unknown: ` + cause.Error()
			if !errors.Is(err, core.ErrOutcomeUnknown) || err.Error() != want {
				t.Errorf("the step failed with %v, want %s", err, want)
			}
		}
		wantDropped(t, tn, conclude(h, tn, own))
	})
	t.Run("a runtime that can't replay", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL)
		h.runtime.Replay = false
		tn.unanswered.Store(true)
		if (&Step{turn: tn}).Interrupted() {
			t.Error("its step is told that it was interrupted, and nothing would run again")
		}
		if end := conclude(h, tn, own); end == nil || end.Status != wire.TurnFailed || end.Error != own.Error() {
			t.Errorf("the turn ends as %+v, want failed", end)
		}
	})
}

// lapsing is a runtime whose Open or RunTurn fails, both after its machine was
// suspended. It writes down what happens to it.
type lapsing struct {
	h     *hold
	opens bool
	calls []string
}

func (l *lapsing) note(call string) { l.calls = append(l.calls, call) }

func (l *lapsing) fail() error {
	l.h.mu.Lock()
	defer l.h.mu.Unlock()
	l.h.day = l.h.day.Add(-2 * lapseTTL)
	return errors.New("no box")
}

func (*lapsing) Name() string               { return "agent" }
func (*lapsing) Capabilities() Capabilities { return Capabilities{Replay: true} }

func (l *lapsing) Open(context.Context, Thread) (Session, error) {
	l.note("open")
	if !l.opens {
		return nil, l.fail()
	}
	return l, nil
}

func (l *lapsing) RunTurn(context.Context, Turn) error { l.note("run"); return l.fail() }
func (l *lapsing) Close() error                        { l.note("close"); return nil }
func (l *lapsing) Pause(context.Context) (map[string]string, error) {
	l.note("pause")
	return nil, nil
}

// The thread of a dropped turn is given back once the instance is closed, without a
// pause, and as one whose run counts, also if it ended in Open.
func TestHandBack(t *testing.T) {
	for name, tc := range map[string]struct {
		opens bool
		want  string
	}{
		"open fails": {false, "open save"},
		"run fails":  {true, "open run close save"},
	} {
		t.Run(name, func(t *testing.T) {
			rt := &lapsing{opens: tc.opens}
			s := wiretest.InMemory(wiretest.Hooks{SaveRefs: func(wire.Lease, wire.Save) error { rt.note("save"); return nil }})
			r, err := newRunner(Config{Handler: s.Handler, Token: "secret", Runtimes: []Runtime{rt}, Logger: slog.New(slog.DiscardHandler)})
			if err != nil {
				t.Fatal(err)
			}
			h := newHold(t.Context(), t.Context(), t.Context(), r.conn, wire.Offer{TTL: lapseTTL}, r.log)
			t.Cleanup(h.release)
			rt.h, h.runtime = h, wire.RuntimeInfo{Name: "agent", Replay: true}
			h.accepted(lapseTTL, time.Now())
			session, next, back, stay := r.turn(h, nil, wire.Assignment{Thread: wire.ThreadInfo{Runtime: "agent"}, Turn: wire.TurnInfo{ID: "turn"}})
			if session != nil || next != nil || back != (handBack{}) || stay {
				t.Errorf("the runner goes on with %v, %v, %v, %v, want nothing", session, next, back, stay)
			}
			if got := strings.Join(rt.calls, " "); got != tc.want {
				t.Errorf("calls = %s, want %s", got, tc.want)
			}
			if saves := s.Saves(); len(saves) != 1 || !saves[0].Release || saves[0].Unstarted != "" || saves[0].Stopped != "" || saves[0].Refs != nil {
				t.Errorf("saves = %+v, want one release", saves)
			}
		})
	}
}

// The timer of the self-stop can run late.
func TestLateSelfStop(t *testing.T) {
	t.Run("after the lease was extended", func(t *testing.T) {
		h, _ := suspended(t, 0)
		h.expired()
		if h.owned.Err() != nil {
			t.Error("the lease stands, and the runner stopped")
		}
	})
	t.Run("after the turn has returned", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL)
		h.unrely()
		h.expired()
		if end := tn.conclude(nil); h.owned.Err() != nil || end == nil || end.Status != wire.TurnDone {
			t.Errorf("the turn ends as %+v, want done", end)
		}
	})
	for name, stop := range map[string]func(*hold){
		"by the timer":     (*hold).expired,
		"by the heartbeat": func(h *hold) { h.renewed(time.Now()) },
	} {
		t.Run("the turn can't return in between, "+name, func(t *testing.T) {
			h, _ := suspended(t, lapseTTL)
			free := func() bool {
				if !h.mu.TryLock() {
					return false
				}
				h.mu.Unlock()
				return true
			}
			lose := h.lose
			h.lose = func(cause error) {
				if free() {
					t.Error("the runner stops the turn without the lock, so the turn can return meanwhile")
				}
				lose(cause)
			}
			logged := 0
			h.log = slog.New(onLog{slog.DiscardHandler, func() {
				if logged++; !free() {
					t.Error("the runner logs with the lock held, and the log can be slow")
				}
			}})
			stop(h)
			h.lose = lose
			if h.owned.Err() == nil || logged != 1 {
				t.Errorf("the self-stop left the lease with %v and logged %d times", h.owned.Err(), logged)
			}
		})
	}
}

// onLog calls a function for each line that is logged.
type onLog struct {
	slog.Handler
	fn func()
}

func (l onLog) Enabled(context.Context, slog.Level) bool { l.fn(); return false }

// The clock that timers go by can stand still while the machine is suspended.
func TestLapsedLeaseOnASuspendedMachine(t *testing.T) {
	own := errors.New("the connection to the model broke")
	t.Run("a failure is not stored", func(t *testing.T) {
		h, tn := suspended(t, 0)
		Suspend(tn, lapseTTL)
		wantDropped(t, tn, conclude(h, tn, own))
	})
	t.Run("also after a heartbeat, for this turn", func(t *testing.T) {
		h, tn := suspended(t, 0)
		Suspend(tn, lapseTTL)
		h.renewed(time.Now())
		if tn.ctx.Err() != nil {
			t.Error("the turn was stopped because of the time of day")
		}
		wantDropped(t, tn, conclude(h, tn, own))
	})
	t.Run("the next turn can fail", func(t *testing.T) {
		h, tn := suspended(t, 0)
		Suspend(tn, lapseTTL)
		h.renewed(time.Now())
		h.accepted(lapseTTL, time.Now())
		if end := conclude(h, newTurn(h, tn.telemetry, wire.Assignment{Turn: wire.TurnInfo{ID: "next"}}), own); end == nil || end.Status != wire.TurnFailed {
			t.Errorf("the turn ends as %+v, want failed", end)
		}
	})
}
