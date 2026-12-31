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
	// busy: a turn runs, or it is being accepted or ended, or the next one is
	// being asked for.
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
	runtime wire.RuntimeInfo
	calls   *wire.Held
	log     *slog.Logger
	// rush is how long the last text of a step may take once its turn has to stop.
	rush time.Duration

	// owned lasts until the thread is lost or given up. Finished work is stored
	// under it, so that a cancel or a stopping runner doesn't throw it away.
	owned context.Context
	lose  context.CancelCauseFunc
	// work ends with owned, or earlier when the runner stops. Turns run under
	// it.
	work context.Context
	// taking ends with work, or earlier when the runner only lets the turns finish
	// that it has. New ones are accepted and asked for under it.
	taking context.Context

	// expiry is the self-stop: it fires when the lease has gone unrenewed for
	// two thirds of its length, before botcore would give it to someone else. It
	// is for the runtime's code, which may do things that botcore can't refuse. So
	// it is off while none runs and the hold only talks to botcore. Then botcore
	// says whether the lease still stands.
	expiry *time.Timer
	undo   func()

	wake  chan struct{} // a turn may be waiting
	leave chan struct{} // closed to make an idle hold give the thread up
	// closed is closed when the instance is. before is the same of the hold this
	// runner had on the thread earlier, or nil.
	closed, before chan struct{}

	mu        sync.Mutex
	ttl       time.Duration
	extended  time.Time // when the call was sent that extended the lease last
	day       time.Time // the same by the time of day alone
	relied    bool      // the self-stop is on
	armed     bool      // its timer runs, or has run out
	gap       bool      // it went on too long without that once during this turn, by the time of day
	phase     phase
	waiting   bool // a wake arrived and hasn't been looked at
	idleSince time.Time
	turn      core.TurnID
	cancel    context.CancelCauseFunc
	// accepting is a turn that is being accepted, and cancelled the same if a
	// notice says that it was cancelled: that can overtake the answer.
	accepting, cancelled core.TurnID
}

// newHold takes on a thread that a turn was offered of. ctx ends when the runner takes no
// more turns, turns when it doesn't wait any longer for those that run, and grace when
// it can't wait any longer for its instances.
func newHold(ctx, turns, grace context.Context, conn *wire.Conn, o wire.Offer, log *slog.Logger) *hold {
	h := &hold{
		lease: o.Lease, ttl: o.TTL, calls: conn.Held(o.Lease, o.TTL), log: log,
		wake: make(chan struct{}, 1), leave: make(chan struct{}), closed: make(chan struct{}),
	}
	h.calls.LogTo(log)
	h.owned, h.lose = context.WithCancelCause(grace)
	work, stop := context.WithCancelCause(h.owned)
	h.work = work
	h.expiry = time.AfterFunc(time.Hour, h.expired)
	h.expiry.Stop()
	taking, full := context.WithCancelCause(work)
	h.taking = taking
	undoTaking := context.AfterFunc(ctx, func() {
		cause := context.Cause(ctx)
		if errors.Is(cause, wire.ErrCrashed) {
			// This callback can beat the runner's turn-cancellation relay.
			// Fence ownership before waking idle, or giveUp could Pause a
			// crashed instance while the other callback is still pending.
			h.lose(core.ErrLeaseLost)
			return
		}
		full(cause)
	})
	undoWork := context.AfterFunc(turns, func() {
		if errors.Is(context.Cause(turns), wire.ErrCrashed) {
			h.lose(core.ErrLeaseLost)
			return
		}
		stop(context.Cause(turns))
	})
	h.undo = func() { undoTaking(); undoWork() }
	return h
}

// expired is what the timer of the self-stop runs. It can come late, when the lease
// has been extended or the turn has returned.
func (h *hold) expired() {
	h.mu.Lock()
	stopped := h.armed && h.left() <= 0 && h.selfStop()
	h.mu.Unlock()
	h.logSelfStop(stopped)
}

// selfStop reports whether there was anything to stop. It is called with mu held, so that
// a turn that returns is either stopped before that or not at all.
func (h *hold) selfStop() bool {
	defer h.lose(core.ErrLeaseLost)
	return h.owned.Err() == nil
}

// logSelfStop is called without mu, because the app's log can be slow.
func (h *hold) logSelfStop(stopped bool) {
	if stopped {
		h.log.Warn("the lease could not be renewed in time, stopping the work")
	}
}

// left is for how long the runner relies on the lease now. Called with mu held.
func (h *hold) left() time.Duration { return h.ttl*2/3 - time.Since(h.extended) }

// extend notes when the call was sent that extended the lease. Called with mu held.
func (h *hold) extend(sent time.Time) {
	h.extended, h.day = sent, sent.Round(0) // Round takes the clock of the timers out
}

// arm starts the timer of the self-stop. Called with mu held.
func (h *hold) arm() {
	h.armed = true
	h.expiry.Reset(max(h.left(), 0))
}

// overdue reports whether the lease has gone unextended for longer than the runner
// relies on it, by either clock. The one that timers go by can stand still while the
// machine is suspended, and then only the time of day tells. That one can also be
// set, so nothing is stopped because of it. Called with mu held.
func (h *hold) overdue() bool {
	return h.left() <= 0 || time.Now().Round(0).Sub(h.day) >= h.ttl*2/3
}

// lapsed reports whether the lease may have run out since the turn was accepted. When a
// process that stood still goes on, everything is late at once, and the timer of the
// self-stop can be the last to run. After a machine was suspended, a heartbeat may have
// extended the lease again before that.
func (h *hold) lapsed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.gap || h.overdue()
}

// renewed notes that a heartbeat sent at the given time worked. The lease
// counts from when it was sent, as the answer may have taken a while.
func (h *hold) renewed(sent time.Time) {
	h.mu.Lock()
	stopped := h.renew(sent)
	h.mu.Unlock()
	h.logSelfStop(stopped)
}

// renew reports whether it has stopped the work. Called with mu held.
func (h *hold) renew(sent time.Time) (stopped bool) {
	if !sent.After(h.extended) {
		return false
	}
	if h.armed && h.left() <= 0 {
		// The self-stop is due. It mustn't depend on which of the two came first.
		return h.selfStop()
	}
	h.gap = h.gap || h.overdue()
	h.extend(sent)
	if h.relied {
		h.arm()
	}
	return false
}

// accepted notes that botcore has started a turn, with a call sent at the given
// time, and turns the self-stop on.
func (h *hold) accepted(ttl time.Duration, sent time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ttl > 0 {
		h.ttl = ttl
	}
	h.extend(sent)
	h.relied, h.gap = true, false
	h.arm()
}

// rely turns the self-stop on, because the instance is about to be used again or
// left open. If the lease was not extended for too long, it counts from the next
// heartbeat that works: if the thread is lost, that one says so.
func (h *hold) rely() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.relied = true
	if h.left() > 0 {
		h.arm()
	}
}

// unrely turns the self-stop off: from now on nothing runs, and only botcore says
// whether the thread is lost.
func (h *hold) unrely() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.relied, h.armed = false, false
	h.expiry.Stop()
}

func (h *hold) isRelied() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.relied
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
	if id == h.cancelled {
		cancel(core.ErrCancelled)
	}
	h.accepting, h.cancelled = "", ""
}

// setAccepting notes the turn that the hold tries to accept.
func (h *hold) setAccepting(id core.TurnID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.accepting, h.cancelled = id, ""
}

// cancelTurn cancels a turn if it is the one running, or about to.
func (h *hold) cancelTurn(id core.TurnID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case id == "":
	case id == h.accepting:
		h.cancelled = id
	case id == h.turn:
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

// every is how often the lease has to be renewed.
func (h *hold) every() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ttl / 3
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
// about to be free. An idle thread that has a turn waiting is left alone.
func (r *runner) makeRoom() {
	r.mu.Lock()
	defer r.mu.Unlock()
	count := 0
	var oldest *hold // stays locked, so that it can't find something to do
	for _, h := range r.held {
		h.mu.Lock()
		if h.owned.Err() == nil && (h.phase == busy || h.phase == idle) {
			count++
			if h.phase == idle && !h.waiting && (oldest == nil || h.idleSince.Before(oldest.idleSince)) {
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
		if e := h.every(); every == 0 || e < every {
			every = e
		}
	}
	return holds, every
}

// beat sends one heartbeat. It reports false if a lease stands that was not
// extended and that something here relies on.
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
			switch {
			case !s.NotRenewed:
				h.renewed(sent)
			case h.isRelied():
				h.log.Warn("the lease was not extended, because something else is writing to the thread or a turn has waited for too long")
				extended = false
			}
			h.cancelTurn(s.Cancelled)
			if s.Waiting {
				h.woke()
			}
		}
	}
	return extended
}
