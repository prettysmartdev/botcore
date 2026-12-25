package runtime

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"testing"
	"time"
	"unsafe"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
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
	h := newHold(t.Context(), t.Context(), conn, wire.Offer{TTL: lapseTTL}, slog.New(slog.DiscardHandler))
	t.Cleanup(h.release)
	h.accepted(lapseTTL, time.Now())
	h.extended = h.extended.Add(-d)
	return h, newTurn(h, wire.TurnInfo{ID: "turn"})
}

// asleep moves the time of day of a time back by d, and leaves the clock that timers
// go by, as if the machine had been suspended for d since then.
func asleep(at time.Time, d time.Duration) time.Time {
	// The first field of a Time with both clocks: 33 bits of seconds, 30 of nanoseconds.
	*(*uint64)(unsafe.Pointer(&at)) -= uint64(d/time.Second) << 30
	return at
}

func conclude(h *hold, tn *turn, err error) *wire.End {
	h.unrely()
	return tn.conclude(err)
}

func wantLost(t *testing.T, h *hold, end *wire.End) {
	t.Helper()
	if end != nil {
		t.Errorf("the turn ends as %+v, want it dropped", *end)
	}
	if cause := context.Cause(h.owned); !errors.Is(cause, core.ErrLeaseLost) {
		t.Errorf("the thread ended with %v, want a lost lease", cause)
	}
	if h.depart() {
		t.Error("the thread would be paused and released")
	}
}

func TestLapsedLease(t *testing.T) {
	own := errors.New("the model didn't answer")
	t.Run("a failure is not stored", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL*2/3)
		wantLost(t, h, conclude(h, tn, own))
	})
	t.Run("a result that can't be encoded is a failure too", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL)
		tn.SetResult(func() {})
		wantLost(t, h, conclude(h, tn, nil))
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
		wantLost(t, h, conclude(h, tn, own))
	})
	t.Run("a heartbeat before the end of the turn", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL)
		h.unrely()
		h.renewed(time.Now())
		wantLost(t, h, conclude(h, tn, own))
	})
	t.Run("a once step that broke is not stored as failed", func(t *testing.T) {
		h, tn := suspended(t, lapseTTL)
		if err := tn.stepFailed(&Step{turn: tn, key: "pay"}, Once, own); err != own {
			t.Errorf("the step failed with %v, want %v", err, own)
		}
		if err := tn.stepFailed(&Step{turn: tn, key: "pay"}, Once, context.Canceled); err != context.Canceled {
			t.Errorf("the step failed with %v, want %v", err, context.Canceled)
		}
		wantLost(t, h, conclude(h, tn, own))
	})
}

// The clock that timers go by can stand still while the machine is suspended.
func TestLapsedLeaseOnASuspendedMachine(t *testing.T) {
	own := errors.New("the connection to the model broke")
	t.Run("a failure is not stored", func(t *testing.T) {
		h, tn := suspended(t, 0)
		h.extended = asleep(h.extended, lapseTTL)
		if d := time.Since(h.extended); d > lapseTTL/2 {
			t.Fatalf("%v have gone by on the clock of the timers", d)
		}
		wantLost(t, h, conclude(h, tn, own))
	})
	t.Run("also after a heartbeat, for this turn", func(t *testing.T) {
		h, tn := suspended(t, 0)
		h.extended = asleep(h.extended, lapseTTL)
		h.renewed(time.Now())
		if tn.ctx.Err() != nil {
			t.Error("the turn was stopped because of the time of day")
		}
		wantLost(t, h, conclude(h, tn, own))
	})
	t.Run("the next turn can fail", func(t *testing.T) {
		h, _ := suspended(t, 0)
		h.extended = asleep(h.extended, lapseTTL)
		h.renewed(time.Now())
		h.accepted(lapseTTL, time.Now())
		if end := conclude(h, newTurn(h, wire.TurnInfo{ID: "next"}), own); end == nil || end.Status != wire.TurnFailed {
			t.Errorf("the turn ends as %+v, want failed", end)
		}
	})
}
