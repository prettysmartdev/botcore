package runtime

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// maxGrace bounds how long a stopping runner may still store what it finished.
const maxGrace = 5 * time.Second

// hold is a thread this runner owns.
type hold struct {
	lease wire.Lease
	ttl   time.Duration
	calls *wire.Held
	log   *slog.Logger

	// owned lasts as long as the lease can be trusted. Finished work is stored
	// under it, so that a cancel or a stopping runner doesn't throw it away.
	owned context.Context
	lose  context.CancelCauseFunc
	// work ends with owned, or earlier when the runner stops. Turns run under
	// it.
	work context.Context

	// expiry is the self-stop: it fires when the lease has gone unrenewed for
	// two thirds of its length, before botcore would give it to someone else.
	expiry *time.Timer
	undo   func() bool

	mu     sync.Mutex
	turn   core.TurnID
	cancel context.CancelCauseFunc
	parked bool
}

func newHold(ctx context.Context, conn *wire.Conn, a wire.Assignment, log *slog.Logger) *hold {
	h := &hold{lease: a.Lease, ttl: a.TTL, calls: conn.Held(a.Lease, a.TTL), log: log}
	h.owned, h.lose = context.WithCancelCause(context.WithoutCancel(ctx))
	work, stop := context.WithCancelCause(h.owned)
	h.work = work
	h.expiry = time.AfterFunc(h.trust(), func() {
		if h.owned.Err() == nil {
			log.Warn("the lease could not be renewed in time, stopping the work")
		}
		h.lose(core.ErrLeaseLost)
	})
	h.undo = context.AfterFunc(ctx, func() {
		stop(context.Cause(ctx))
		h.expiry.Reset(min(maxGrace, h.ttl/3))
	})
	return h
}

// trust is how long after a renewal the runner relies on the lease.
func (h *hold) trust() time.Duration { return h.ttl * 2 / 3 }

// renewed notes that a heartbeat sent at the given time worked. The lease
// counts from when it was sent, as the answer may have taken a while.
func (h *hold) renewed(sent time.Time) {
	h.expiry.Reset(max(h.trust()-time.Since(sent), 0))
}

// release frees what the hold uses. It tells botcore nothing.
func (h *hold) release() {
	h.undo()
	h.expiry.Stop()
	h.lose(context.Canceled)
}

func (h *hold) setTurn(id core.TurnID, cancel context.CancelCauseFunc) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.turn, h.cancel = id, cancel
}

// cancelTurn cancels a turn if it is the one running.
func (h *hold) cancelTurn(id core.TurnID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if id != "" && id == h.turn {
		h.cancel(core.ErrCancelled)
	}
}

// park notes that botcore parked the turn and released the lease.
func (h *hold) park() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.parked = true
	h.cancel(core.ErrParked)
}

// renewable reports whether the lease should be in the next heartbeat.
func (h *hold) renewable() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.parked && h.owned.Err() == nil
}

// cancelled handles a cancel notice from the work stream.
func (r *runner) cancelled(th core.ThreadID, turn core.TurnID) {
	r.mu.Lock()
	h := r.held[th]
	r.mu.Unlock()
	if h != nil {
		h.cancelTurn(turn)
	}
}

// heartbeats renews all leases together, three times per lease length, until
// ctx ends.
func (r *runner) heartbeats(ctx context.Context) {
	last := time.Now()
	for {
		holds, every := r.renewable()
		if len(holds) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-r.wake:
				last = time.Now()
				continue
			}
		}
		due := time.NewTimer(time.Until(last.Add(every)))
		select {
		case <-ctx.Done():
			due.Stop()
			return
		case <-r.wake:
			due.Stop()
		case <-due.C:
			// Read again: the timer may have been started a while ago.
			if holds, every = r.renewable(); len(holds) > 0 {
				last = time.Now()
				r.beat(ctx, holds, every)
			}
		}
	}
}

func (r *runner) renewable() (holds []*hold, every time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, h := range r.held {
		if !h.renewable() {
			continue
		}
		holds = append(holds, h)
		if every == 0 || h.ttl/3 < every {
			every = h.ttl / 3
		}
	}
	return holds, every
}

func (r *runner) beat(ctx context.Context, holds []*hold, limit time.Duration) {
	leases := make([]wire.Lease, len(holds))
	for i, h := range holds {
		leases[i] = h.lease
	}
	sent := time.Now()
	states, err := r.conn.Heartbeat(ctx, limit, r.hello.RunnerID, leases)
	if err != nil {
		if ctx.Err() == nil {
			r.log.Warn("heartbeat failed", "error", err)
		}
		return
	}
	byThread := make(map[core.ThreadID]wire.LeaseState, len(states))
	for _, s := range states {
		byThread[s.Thread] = s
	}
	for _, h := range holds {
		s, ok := byThread[h.lease.Thread]
		switch {
		case !ok:
			// Nothing says it was renewed, so don't count on it.
			h.log.Warn("heartbeat answer left out the lease")
		case s.Lost:
			h.lose(core.ErrLeaseLost)
		default:
			h.renewed(sent)
			h.cancelTurn(s.Cancelled)
		}
	}
}
