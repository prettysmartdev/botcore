package runtime

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/sdk/core"
	"github.com/prettysmartdev/botcore/sdk/internal/wire"
)

// phase is what a hold is doing.
type phase int

const (
	// busy: a turn runs, or the next one is being asked for.
	busy phase = iota
	// idle: the instance is open and waits for a turn.
	idle
	// leaving: the thread is being given up. Its lease is still renewed while
	// the instance is paused.
	leaving
	// gone: the lease was handed back, so there is nothing left to renew.
	gone
)

// hold is a thread this runner owns. One goroutine, in serve, does everything
// with it, one thing after the other. The rest of the runner only signals it.
type hold struct {
	lease   wire.Lease
	ttl     time.Duration
	runtime wire.RuntimeInfo
	calls   *wire.Held
	log     *slog.Logger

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

	wake  chan struct{} // a turn may be waiting
	leave chan struct{} // closed to make an idle hold give the thread up
	// closed is closed when the instance is. before is the same of the hold this
	// runner had on the thread earlier, or nil.
	closed, before chan struct{}

	mu        sync.Mutex
	phase     phase
	waiting   bool // a wake arrived and hasn't been looked at
	idleSince time.Time
	turn      core.TurnID
	cancel    context.CancelCauseFunc
	// taken are the turns this hold ran or runs.
	taken map[core.TurnID]bool
	// stray is a turn that a heartbeat named as running here and that was not
	// taken then: the answer that carried it never arrived.
	stray core.TurnID
	// unsure is set when a call that can start a turn failed, so that one may
	// have started without this hold knowing.
	unsure bool
}

// newHold takes on a thread. ctx ends when the runner stops, and grace when it
// can't wait any longer for its instances.
func newHold(ctx, grace context.Context, conn *wire.Conn, a wire.Assignment, log *slog.Logger) *hold {
	h := &hold{
		lease: a.Lease, ttl: a.TTL, calls: conn.Held(a.Lease, a.TTL), log: log,
		wake: make(chan struct{}, 1), leave: make(chan struct{}), closed: make(chan struct{}),
		taken: make(map[core.TurnID]bool),
	}
	h.owned, h.lose = context.WithCancelCause(grace)
	work, stop := context.WithCancelCause(h.owned)
	h.work = work
	h.expiry = time.AfterFunc(h.trust(), func() {
		if h.owned.Err() == nil {
			log.Warn("the lease could not be renewed in time, stopping the work")
		}
		h.lose(core.ErrLeaseLost)
	})
	h.undo = context.AfterFunc(ctx, func() {
		if errors.Is(context.Cause(ctx), wire.ErrCrashed) {
			h.lose(core.ErrLeaseLost)
			return
		}
		stop(context.Cause(ctx))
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
	h.taken[id] = true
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
	h.phase = gone
	h.cancel(core.ErrParked)
}

// handedBack notes that the lease is not to be renewed any more.
func (h *hold) handedBack() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.phase = gone
}

// rest marks the hold as idle since the given time.
func (h *hold) rest(since time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.phase, h.idleSince = idle, since
}

// woke notes that a turn may be waiting. It can come at any time, also just
// before the hold learns that it has become idle.
func (h *hold) woke() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.waiting = true
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

// runs notes the turn that botcore says is running under the lease. If the hold
// never got it, it has to ask for it.
func (h *hold) runs(id core.TurnID) {
	h.mu.Lock()
	stray := id != "" && !h.taken[id]
	if stray {
		h.stray = id
	}
	h.mu.Unlock()
	if stray {
		h.woke()
	}
}

// missed returns the turn that started here without the hold getting it, if it
// knows of one.
func (h *hold) missed() core.TurnID {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.taken[h.stray] {
		return ""
	}
	return h.stray
}

func (h *hold) setUnsure(unsure bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.unsure = unsure
}

func (h *hold) isUnsure() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.unsure
}

// resume makes an idle hold busy, to ask for its next turn. It reports false if
// the hold was told to leave first.
func (h *hold) resume() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.phase != idle {
		return false
	}
	h.phase, h.waiting = busy, false
	return true
}

// depart begins to give the thread up. It reports false if there is nothing to
// give up, because the lease is gone already.
func (h *hold) depart() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.phase == gone || h.owned.Err() != nil {
		return false
	}
	h.phase = leaving
	return true
}

// renewable reports whether the lease should be in the next heartbeat.
func (h *hold) renewable() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.phase != gone && h.owned.Err() == nil
}

// makeRoom gives the thread back that has been idle the longest, if the runner
// holds as many as it may. So a full runner always has a slot for a thread that
// needs one. Threads that are on their way out don't count: their slots are
// about to be free. An idle thread that has a turn waiting, or that may have, is
// left alone.
func (r *runner) makeRoom() {
	r.mu.Lock()
	defer r.mu.Unlock()
	count := 0
	var oldest *hold // stays locked, so that it can't find something to do
	for _, h := range r.held {
		h.mu.Lock()
		if h.owned.Err() == nil && (h.phase == busy || h.phase == idle) {
			count++
			if h.phase == idle && !h.waiting && !h.unsure && (oldest == nil || h.idleSince.Before(oldest.idleSince)) {
				h, oldest = oldest, h
			}
		}
		if h != nil {
			h.mu.Unlock()
		}
	}
	if oldest == nil {
		return
	}
	defer oldest.mu.Unlock()
	if count >= r.hello.MaxTurns {
		oldest.phase = leaving
		close(oldest.leave)
	}
}

// holding returns the hold on a thread, or nil.
func (r *runner) holding(th core.ThreadID) *hold {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.held[th]
}

// cancelled handles a cancel notice from the work stream.
func (r *runner) cancelled(th core.ThreadID, turn core.TurnID) {
	if h := r.holding(th); h != nil {
		h.cancelTurn(turn)
	}
}

// woken handles a wake notice from the work stream.
func (r *runner) woken(th core.ThreadID) {
	if h := r.holding(th); h != nil {
		h.woke()
	}
}

// heartbeats renews all leases together, three times per lease length, until
// ctx ends. If one could not be extended, it tries again after a quarter of the
// usual time: with a whole one, the self-stop would come first.
func (r *runner) heartbeats(ctx context.Context) {
	last := time.Now()
	for {
		holds, every := r.renewable()
		if len(holds) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-r.taken:
				last = time.Now()
				continue
			}
		}
		due := time.NewTimer(time.Until(last.Add(every)))
		select {
		case <-ctx.Done():
			due.Stop()
			return
		case <-r.taken:
			due.Stop()
		case <-due.C:
			// Read again: the timer may have been started a while ago.
			if holds, every = r.renewable(); len(holds) > 0 {
				last = time.Now()
				if !r.beat(ctx, holds, every) {
					last = last.Add(-every * 3 / 4)
				}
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

// beat sends one heartbeat. It reports false if a lease stands that was not
// extended.
func (r *runner) beat(ctx context.Context, holds []*hold, limit time.Duration) (extended bool) {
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
		return true
	}
	byThread := make(map[core.ThreadID]wire.LeaseState, len(states))
	for _, s := range states {
		byThread[s.Thread] = s
	}
	extended = true
	for _, h := range holds {
		s, ok := byThread[h.lease.Thread]
		switch {
		case !ok:
			// Nothing says it was renewed, so don't count on it.
			h.log.Warn("heartbeat answer left out the lease")
		case s.Lost:
			// If the thread was given up while the heartbeat was on its way,
			// this is no news, and must not cut the last call short.
			if h.renewable() {
				h.lose(core.ErrLeaseLost)
			}
		default:
			if s.NotRenewed {
				h.log.Warn("the lease was not extended, because something else is writing to the thread")
				extended = false
			} else {
				h.renewed(sent)
			}
			h.cancelTurn(s.Cancelled)
			if s.Waiting {
				h.woke()
			}
			h.runs(s.Running)
		}
	}
	return extended
}
