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
	// back has the threads that went back like that after they were claimed.
	back  map[string]*back
	swept time.Time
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

// back is a thread that was claimed for a runner and went back, because botcore
// failed at the offer. The commit that gives it back wakes it, here too, so without
// a pause the next try would come at once, for as long as the failure stays.
type back struct {
	rest
	// turn is the one that it went back with, and attempts how often that had been
	// started. If either is another one now, somebody handed the thread over since.
	turn     string
	attempts int
	// runners are those whose streams botcore failed at. If the last failure was at
	// one, the pause is only theirs.
	runners map[string]bool
	stream  bool
}

// rest is the pause before the next try. It grows with each one.
type rest struct {
	times   int // in a row
	last    time.Time
	pausing bool // somebody will look when the pause is over
}

// longer notes one more try that came to nothing.
func (r *rest) longer() { *r = rest{times: r.times + 1, last: time.Now()} }

// left is what is left of the pause.
func (r *rest) left() time.Duration { return offerPause.After(r.times) - time.Since(r.last) }

// waits reports whether the pause goes on, and then has due called at its end.
func (r *rest) waits(due func()) bool {
	left := r.left()
	if left > 0 && !r.pausing {
		r.pausing = true
		time.AfterFunc(left, due)
	}
	return left > 0
}

// passed is a turn that runners were offered and didn't accept.
type passed struct {
	rest
	turn    string
	runners map[string]bool
}

const (
	maxPause = 10 * time.Second
	// keepOffers is how long any of this is remembered.
	keepOffers = 6 * maxPause
)

// offerPause is the pause before a turn is offered to the same runners again.
var offerPause = pace.Backoff{First: 100 * time.Millisecond, Most: maxPause}

func newOffers(due func()) *offers {
	return &offers{due: due, out: map[string]offered{}, past: map[string]*passed{}, unsent: map[string]unsent{}, back: map[string]*back{}}
}

// made notes an offer.
func (o *offers) made(of *model.Offer) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	o.sweep(now)
	delete(o.unsent, of.Lease.Thread)
	o.out[of.Lease.Thread] = offered{of.Lease, of.Turn, now}
}

// sweep forgets what is old. o is locked.
func (o *offers) sweep(now time.Time) {
	if now.Sub(o.swept) <= maxPause {
		return
	}
	o.swept = now
	maps.DeleteFunc(o.out, func(_ string, of offered) bool { return now.Sub(of.at) > keepOffers })
	maps.DeleteFunc(o.past, func(_ string, p *passed) bool { return now.Sub(p.last) > keepOffers })
	maps.DeleteFunc(o.unsent, func(_ string, u unsent) bool { return now.Sub(u.at) > keepOffers })
	maps.DeleteFunc(o.back, func(_ string, b *back) bool { return now.Sub(b.last) > keepOffers })
}

// failed notes that a thread was or may have been claimed for a runner, which was
// then offered nothing.
func (o *offers) failed(thread, runner string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	o.sweep(now)
	o.unsent[thread] = unsent{runner, now}
}

// goesBack is failed for a thread that is about to go back. Others can have it at
// once. The next try here waits for a pause, which grows with each one that fails.
// stream says that botcore failed at the stream of the runner, so that the other
// runners here can have the thread at once too. p is what the look found.
func (o *offers) goesBack(thread, runner string, p store.Peeked, stream bool) {
	o.failed(thread, runner)
	o.mu.Lock()
	defer o.mu.Unlock()
	b := o.wentBack(thread, p)
	if b == nil {
		b = &back{turn: p.Head, attempts: p.Attempts, runners: map[string]bool{}}
		o.back[thread] = b
	}
	b.longer()
	if b.stream = stream; stream {
		b.runners[runner] = true
	}
}

// wentBack returns what is known of a thread that went back, unless it was handed
// over since, here or elsewhere. o is locked.
func (o *offers) wentBack(thread string, p store.Peeked) *back {
	b := o.back[thread]
	if b != nil && (b.turn != p.Head || b.attempts != p.Attempts) {
		delete(o.back, thread)
		return nil
	}
	return b
}

// paused counts the threads that wait for a pause here to be over. They are ready
// all the same, so a look for ready threads finds them.
func (o *offers) paused() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for _, b := range o.back {
		if b.left() > 0 {
			n++
		}
	}
	for thread, p := range o.past {
		if b := o.back[thread]; p.left() > 0 && (b == nil || b.left() <= 0) {
			n++
		}
	}
	return n
}

// handedOver notes that nothing failed at the thread this time.
func (o *offers) handedOver(thread string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.back, thread)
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
	past := o.past[thread]
	if past == nil || past.turn != p.Head {
		past = &passed{turn: p.Head, runners: map[string]bool{}}
		o.past[thread] = past
	}
	past.runners[runner] = true
	past.longer()
	return runner, past.times > 1
}

// order puts the runners that let the turn go behind the others. If there are no
// others, it returns none until the pause is over. The same goes for those whose
// streams botcore failed at. It returns none at all in the pause after botcore failed
// to hand the thread over to anybody.
func (o *offers) order(thread string, p store.Peeked, runners []*dispatch.Runner) []*dispatch.Runner {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(runners) == 0 {
		return nil
	}
	if b := o.wentBack(thread, p); b != nil {
		waits := b.waits(o.due)
		if waits && !b.stream {
			return nil
		}
		runners = last(runners, b.runners, waits)
	}
	if past := o.past[thread]; past != nil && past.turn == p.Head && len(runners) > 0 {
		runners = last(runners, past.runners, past.waits(o.due))
	}
	return runners
}

// last returns the runners with those in the set behind the others, or without them.
func last(runners []*dispatch.Runner, set map[string]bool, without bool) []*dispatch.Runner {
	in := func(rn *dispatch.Runner) bool { return set[rn.ID] }
	out := slices.DeleteFunc(slices.Clone(runners), in)
	if without {
		return out
	}
	return append(out, slices.DeleteFunc(slices.Clone(runners), func(rn *dispatch.Runner) bool { return !in(rn) })...)
}
