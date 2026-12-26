// Package pace has the waiting that loops do: a nudge that says "look now", a
// pause that a context ends, waits that grow while something fails, a limited
// number of places, a loop made of these, and the tasks that go on beside the calls
// to an owner. It knows no database, and logs nothing but a mistake in what it runs.
package pace

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"time"
)

// Nudge tells a loop to look now. It keeps one poke for the next look, however
// many there were. Copies are the same nudge. The zero value is never poked.
type Nudge struct{ c chan struct{} }

// NewNudge returns a nudge without a poke.
func NewNudge() Nudge { return Nudge{make(chan struct{}, 1)} }

// Poke never blocks.
func (n Nudge) Poke() {
	select {
	case n.c <- struct{}{}:
	default:
	}
}

// C delivers the poke that was kept.
func (n Nudge) C() <-chan struct{} { return n.c }

// Sleep waits for d. It reports false if ctx ended first.
func Sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return ctx.Err() == nil
	}
}

// Backoff is how long to wait after failures: First after one, twice as long
// after each further one, and never longer than Most. If Most is less than First,
// it is always First.
type Backoff struct {
	First, Most time.Duration
	// Jitter makes half of each wait random, so that many who failed together
	// don't come back together.
	Jitter bool
}

// After returns the wait after so many failures in a row. It is 0 for none.
func (b Backoff) After(failures int) time.Duration {
	if failures <= 0 || b.First <= 0 {
		return 0
	}
	most := max(b.First, b.Most)
	d := b.First
	for i := 1; i < failures && d < most; i++ {
		if d > most/2 {
			d = most // twice as much could be more than fits
			break
		}
		d *= 2
	}
	if b.Jitter {
		d = d/2 + rand.N(d-d/2+1)
	}
	return d
}

// Places lets a limited number of callers do something at once. Copies share
// their places.
type Places struct{ c chan struct{} }

// NewPlaces returns n places, and at least one.
func NewPlaces(n int) Places { return Places{make(chan struct{}, max(n, 1))} }

// Take waits for a place. One that is free is taken even if ctx has ended.
// Without an error, Give has to follow.
func (p Places) Take(ctx context.Context) error {
	select {
	case p.c <- struct{}{}:
		return nil
	default:
	}
	select {
	case p.c <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Give gives a place back.
func (p Places) Give() {
	select {
	case <-p.c:
	default:
		panic("pace: a place is given back that nobody took")
	}
}

// Poller looks for work again and again.
type Poller struct {
	// Every is the time between two looks. A tick during a look causes the next
	// one at once, and several ticks count as one. If it is 0, only a poke causes a
	// look.
	Every time.Duration
	// Nudge causes a look before its time. A poke during a look causes another.
	Nudge Nudge
	// Backoff is how long to wait after a look that failed. A poke doesn't
	// shorten that wait. With the zero value, a failure changes nothing: the next
	// look comes with the next tick or poke.
	Backoff Backoff
	// Log hears of a look that panicked, as Caught says, with Doing for what it is.
	// The look has failed then. Without Log, that isn't caught.
	Log   *slog.Logger
	Doing string
}

// Run calls look at once, and then whenever it is time, until ctx ends. If look
// reports more, the next call follows at once. It has to log its own errors. After
// one, more counts for nothing.
func (p Poller) Run(ctx context.Context, look func(context.Context) (more bool, err error)) {
	var tick <-chan time.Time
	var t *time.Ticker
	if p.Every > 0 {
		t = time.NewTicker(p.Every)
		defer t.Stop()
		tick = t.C
	}
	if p.Log != nil {
		inner := look
		look = func(ctx context.Context) (more bool, err error) {
			err = Caught(p.Log, p.Doing, func() (err error) { more, err = inner(ctx); return err })
			return more, err
		}
	}
	failures := 0
	for ctx.Err() == nil {
		more, err := look(ctx)
		if err == nil {
			failures = 0
			if more {
				continue
			}
		} else if p.Backoff.First > 0 {
			failures++
			if !Sleep(ctx, p.Backoff.After(failures)) {
				return
			}
			// The look that follows also does for the ticks and pokes until now.
			if t != nil {
				t.Reset(p.Every)
			}
			select {
			case <-p.Nudge.C():
			default:
			}
			continue
		}
		select {
		case <-ctx.Done():
		case <-p.Nudge.C():
		case <-tick:
		}
	}
}
