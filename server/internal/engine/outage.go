package engine

import (
	"sync"
	"time"
)

// outage knows whether the database has been there for a while. After a time
// without it, the leases of runners that are alive have run out too, and such a
// runner may hold a result that it couldn't store. It tries again all the time,
// and must get through before somebody else claims its thread. The same holds
// after a start: the runners may have had nobody to talk to until now.
type outage struct {
	// wait is how long the database must have answered. It is several times as
	// long as a runner waits between two tries.
	wait time.Duration
	// gap is how long nobody may have asked it.
	gap time.Duration
	// over is called when the wait is over.
	over func()

	mu          sync.Mutex
	since, last time.Time // of the answers without an error or a gap in between
	timer       *time.Timer
}

func newOutage(lease, sweep time.Duration, over func()) *outage {
	return &outage{wait: min(lease, 5*time.Second), gap: max(5*time.Second, 3*sweep), over: over}
}

// asked notes what became of a question to the database.
func (o *outage) asked(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	if err != nil {
		o.since = time.Time{}
		o.stopLocked()
		return
	}
	if o.since.IsZero() || now.Sub(o.last) > o.gap {
		o.since = now
		o.stopLocked()
		o.timer = time.AfterFunc(o.wait, o.over)
	}
	o.last = now
}

// settled reports whether leases that ran out may be taken over.
func (o *outage) settled() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	return !o.since.IsZero() && now.Sub(o.since) >= o.wait && now.Sub(o.last) <= o.gap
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
