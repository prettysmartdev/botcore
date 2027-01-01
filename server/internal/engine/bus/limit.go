package bus

import (
	"sync"
	"time"
)

const (
	// burst is how many messages of a kind are passed on at once, and then one
	// every heardGap. Anyone who may use the database can send as many as they
	// like, and each costs a look at it.
	burst    = 5
	heardGap = 25 * time.Millisecond
)

// limited passes on what comes from other instances, and not more often than
// the limit. What is over it melts into one message, which is passed on when
// there is room again. So the last one is never lost.
type limited struct {
	h Handler

	mu      sync.Mutex
	kinds   map[Kind]*allowance
	stopped bool
}

type allowance struct {
	// full is when the whole burst is there again. It moves on by heardGap for
	// each message.
	full  time.Time
	waits bool // one is waiting for its time
}

func newLimited(h Handler) *limited {
	return &limited{h: h, kinds: map[Kind]*allowance{}}
}

// take passes on the kinds that there is room for, and the others later. A
// wake-up that waits is for any tenant by then.
func (l *limited) take(k Kind, tenants []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return
	}
	var now Kind
	for one := Kind(1); one&all != 0; one <<= 1 {
		if !k.Has(one) {
			continue
		}
		a := l.kinds[one]
		if a == nil {
			a = &allowance{}
			l.kinds[one] = a
		}
		if a.waits {
			continue
		}
		if wait := a.wait(); wait > 0 {
			a.waits = true
			time.AfterFunc(wait, func() { l.late(one, a) })
			continue
		}
		a.use()
		now |= one
	}
	if now != 0 {
		if !now.Has(Stored) {
			tenants = nil
		}
		l.h(now, tenants, false)
	}
}

func (l *limited) late(k Kind, a *allowance) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return
	}
	a.waits = false
	a.use()
	l.h(k, nil, false)
}

// stop returns when the handler is not running, and it isn't called any more.
func (l *limited) stop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stopped = true
}

// wait is how long it takes until there is room for one more.
func (a *allowance) wait() time.Duration {
	if now := time.Now(); a.full.Before(now) {
		a.full = now
	}
	return time.Until(a.full) - (burst-1)*heardGap
}

func (a *allowance) use() { a.full = a.full.Add(heardGap) }
