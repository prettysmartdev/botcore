package engine

import (
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/pace"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/engine/dispatch"
	"github.com/prettysmartdev/botcore/server/internal/engine/turn"
)

// offers remembers which turns were offered here, and which runners didn't
// accept one. A turn that nobody accepted counts nothing, so it is offered again
// for as long as it takes. A runner that has let it go gets it last, and if only
// such runners are here, the turn waits a moment before each new offer, so that
// another instance with another runner can have it.
//
// It is only about the order. The store decides who owns a thread, so an instance
// that knows nothing of this does no harm.
type offers struct {
	// due is called when a pause is over.
	due func()

	mu   sync.Mutex
	out  map[string]offered // by thread
	past map[string]*passed // by thread
	// unsent has the runners that a thread was claimed for and that were offered
	// nothing, because botcore failed at it.
	unsent map[string]unsent // by thread
	swept  time.Time
}

// offered is an offer that a runner got from here, and that nobody here has
// heard of since.
type offered struct {
	lease model.Lease
	turn  string
	at    time.Time
}

type unsent struct {
	runner string
	at     time.Time
}

// passed is a turn that runners were offered and didn't accept.
type passed struct {
	turn    string
	runners map[string]bool
	times   int
	last    time.Time
	pausing bool // somebody will look when the pause is over
}

const (
	maxPause = 10 * time.Second
	// keepOffers is how long any of this is remembered.
	keepOffers = 6 * maxPause
)

// offerPause is the pause before a turn is offered to the same runners again.
var offerPause = pace.Backoff{First: 100 * time.Millisecond, Most: maxPause}

func newOffers(due func()) *offers {
	return &offers{due: due, out: map[string]offered{}, past: map[string]*passed{}, unsent: map[string]unsent{}}
}

// made notes an offer.
func (o *offers) made(of *turn.Offer) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	if now.Sub(o.swept) > maxPause {
		o.swept = now
		maps.DeleteFunc(o.out, func(_ string, of offered) bool { return now.Sub(of.at) > keepOffers })
		maps.DeleteFunc(o.past, func(_ string, p *passed) bool { return now.Sub(p.last) > keepOffers })
		maps.DeleteFunc(o.unsent, func(_ string, u unsent) bool { return now.Sub(u.at) > keepOffers })
	}
	delete(o.unsent, of.Lease.Thread)
	o.out[of.Lease.Thread] = offered{of.Lease, of.Turn, now}
}

// failed notes that a thread was or may have been claimed for a runner, which was
// then offered nothing.
func (o *offers) failed(thread, runner string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.unsent[thread] = unsent{runner, time.Now()}
}

// blameless reports whether the owner of a thread whose lease ran out was offered
// nothing. That is so once for each claim.
func (o *offers) blameless(thread string, p store.Peeked) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	u, ok := o.unsent[thread]
	delete(o.unsent, thread)
	return ok && u.runner == p.Owner && !p.Accepted
}

// accepted notes that a runner has answered an offer.
func (o *offers) accepted(l model.Lease) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.out[l.Thread].lease == l {
		delete(o.out, l.Thread)
	}
	delete(o.past, l.Thread)
}

// withdrawn notes that an offer was taken back, which says nothing about its
// runner. It reports false if the runner is known to have answered it.
func (o *offers) withdrawn(l model.Lease) (open bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	open = o.out[l.Thread].lease == l
	if open {
		delete(o.out, l.Thread)
	}
	return open
}

// lapsed looks whether the thread is back from an offer that was not accepted,
// and returns the runner that had it. again says that this is not the first time
// for this turn.
func (o *offers) lapsed(thread string, p store.Peeked) (runner string, again bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	last, known := o.out[thread]
	known = known && last.lease.Epoch == p.Epoch && last.turn == p.Head
	switch {
	case p.Accepted || p.Idle || p.Head == "" || strings.HasPrefix(p.Owner, ownerPrefix):
	case p.Owner != "" && p.LeaseExpired:
		runner = p.Owner // whoever has offered it
	case p.Owner == "" && known:
		runner = last.lease.Owner
	}
	if runner == "" {
		return "", false
	}
	delete(o.out, thread)
	now := time.Now()
	past := o.past[thread]
	if past == nil || past.turn != p.Head {
		past = &passed{turn: p.Head, runners: map[string]bool{}}
		o.past[thread] = past
	}
	past.runners[runner] = true
	past.times++
	past.last, past.pausing = now, false
	return runner, past.times > 1
}

// order puts the runners that let the turn go behind the others. If there are no
// others, it returns none until the pause is over.
func (o *offers) order(thread, turn string, runners []*dispatch.Runner) []*dispatch.Runner {
	o.mu.Lock()
	defer o.mu.Unlock()
	past := o.past[thread]
	if past == nil || past.turn != turn || len(runners) == 0 {
		return runners
	}
	fresh := slices.DeleteFunc(slices.Clone(runners), func(rn *dispatch.Runner) bool { return past.runners[rn.ID] })
	pause := offerPause.After(past.times) - time.Since(past.last)
	if pause > 0 {
		if !past.pausing {
			past.pausing = true
			time.AfterFunc(pause, o.due)
		}
		return fresh
	}
	return append(fresh, slices.DeleteFunc(slices.Clone(runners), func(rn *dispatch.Runner) bool { return !past.runners[rn.ID] })...)
}
