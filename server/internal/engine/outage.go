package engine

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/prettysmartdev/botcore/server/internal/data/pace"
)

// settleFor is how long the database must have answered before leases that ran
// out are taken over, unless a lease is shorter. A runner that is alive must get
// through within that time, and the call that it is at may have been sent to a
// host that is gone. So it is longer than what the SDKs need for one attempt that
// hangs, the pause after it and another attempt: attemptTimeout is 10 seconds
// there, or half a lease, and maxBackoff is one.
const settleFor = 15 * time.Second

// silence is how long the loop that asks the database may be late before that
// means that this process didn't run.
const silence = 5 * time.Second

// outage knows whether the database has been there for a while. After a time
// without it, the leases of runners that are alive have run out too, and such a
// runner may hold a result that it couldn't store. It tries again all the time,
// and must get through before somebody else claims its thread. The same holds
// after a start, or if this process stood still: the runners may have had nobody
// to talk to until now.
//
// Only an error or such a stop begins the wait again. A database that is slow and
// answers doesn't, or nothing would be taken over for as long as it is slow.
type outage struct {
	// wait is how long the database must have answered.
	wait time.Duration
	// over is called when the wait is over.
	over func()
	log  *slog.Logger

	mu     sync.Mutex
	since  time.Time // when it answered first, without an error since
	timer  *time.Timer
	asking bool
	// seen is when the loop last did something, by the clock on the wall: the
	// other one stands still while the machine sleeps.
	seen time.Time
	// unsettled is since when it is not settled, or when that was logged last.
	unsettled time.Time
}

func newOutage(lease time.Duration, over func(), log *slog.Logger) *outage {
	return &outage{wait: min(lease, settleFor), over: over, log: log}
}

// asked notes what became of a question to the database.
func (o *outage) asked(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err != nil {
		o.beginLocked(time.Time{})
	} else if o.since.IsZero() {
		o.beginLocked(time.Now())
	}
}

// beginLocked begins the wait again. Without a time, it begins with the next
// answer.
func (o *outage) beginLocked(since time.Time) {
	o.since = since
	o.stopLocked()
	if !since.IsZero() {
		o.timer = time.AfterFunc(o.wait, o.over)
	}
}

// settled reports whether leases that ran out may be taken over.
func (o *outage) settled() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.settledLocked()
}

func (o *outage) settledLocked() bool {
	return !o.since.IsZero() && time.Since(o.since) >= o.wait && !o.stoodStillLocked()
}

// stoodStillLocked reports whether the loop should have asked long ago.
func (o *outage) stoodStillLocked() bool {
	return !o.asking && !o.seen.IsZero() && time.Now().Round(0).Sub(o.seen) > o.pause()+silence
}

// pause is the time between two questions.
func (o *outage) pause() time.Duration { return min(time.Second, max(o.wait/4, 10*time.Millisecond)) }

// watch asks the database all the time until ctx ends. So an outage shows also
// between two sweeps, and however long a sweep takes.
func (o *outage) watch(ctx context.Context, ask func(context.Context) error) {
	defer o.stop()
	o.mu.Lock()
	o.unsettled = time.Now()
	o.mu.Unlock()
	pace.Poller{Every: o.pause(), Log: o.log, Doing: "watching the database"}.Run(ctx, func(ctx context.Context) (bool, error) {
		o.mu.Lock()
		if o.stoodStillLocked() {
			o.beginLocked(time.Time{})
		}
		o.asking = true
		o.mu.Unlock()

		began := time.Now()
		err := pace.Caught(o.log, "asking the database whether it is there", func() error { return ask(ctx) })
		if ctx.Err() != nil {
			return false, nil
		}
		o.asked(err)

		o.mu.Lock()
		if err == nil && time.Since(began) > o.wait && o.settledLocked() {
			// It hung for so long that leases may have run out meanwhile.
			o.beginLocked(time.Now())
		}
		o.asking, o.seen = false, time.Now().Round(0)
		o.tellLocked()
		o.mu.Unlock()
		return false, nil
	})
}

// tellLocked logs once a minute that nothing is taken over.
func (o *outage) tellLocked() {
	if o.settledLocked() {
		o.unsettled = time.Time{}
		return
	}
	if o.unsettled.IsZero() {
		o.unsettled = time.Now()
	}
	if time.Since(o.unsettled) >= max(time.Minute, 2*o.wait) {
		o.unsettled = time.Now()
		o.log.Warn("engine: the database fails again and again, or this process stands still, so turns that lost their runner are not taken over", "needs", o.wait)
	}
}

func (o *outage) stop() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stopLocked()
}

func (o *outage) stopLocked() {
	if o.timer != nil {
		o.timer.Stop()
		o.timer = nil
	}
}
