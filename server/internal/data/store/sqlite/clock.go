package sqlite

import (
	"context"
	"sync"
	"time"
)

// stepped is by how much the host's clock must have been set for it to count.
const stepped = time.Second

// clock is the host's clock, which somebody can set. Leases that were given
// out before it was set forward would all look as if they had run out, although
// their owners are there. So for as long as such a lease lasts, leases are
// compared with the time that it would be without that. After it, every owner
// that is alive has renewed its lease by the new time. A process that starts only
// then doesn't know that the clock was set.
//
// The zero value is ready.
type clock struct {
	mu    sync.Mutex
	began time.Time
	// read returns the time and how long the process has run, which doesn't
	// change when the clock is set. Nil reads the host's.
	read func() (now time.Time, ran time.Duration)

	last  time.Time     // what read last returned
	ran   time.Duration // with it
	ttl   time.Duration // how long leases last
	ahead time.Duration // by how much the clock was set forward,
	until time.Duration // which leases don't know until the process has run this long
}

func (c *clock) host() (time.Time, time.Duration) {
	now := time.Now()
	if c.began.IsZero() {
		c.began = now
	}
	return now, now.Sub(c.began)
}

// now returns the time, and the time to compare the end of a lease with.
func (c *clock) now() (now, lease int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	read := c.read
	if read == nil {
		read = c.host
	}
	t, ran := read()
	if ran >= c.until {
		c.ahead = 0
	}
	if !c.last.IsZero() {
		by := time.Duration(t.UnixMicro()-c.last.UnixMicro())*time.Microsecond - (ran - c.ran)
		if by > stepped {
			c.ahead += by
			c.until = ran + max(c.ttl, time.Second)
		} else if by < -stepped {
			c.ahead = max(c.ahead+by, 0)
		}
	}
	c.last, c.ran = t, ran
	return t.UnixMicro(), t.Add(-c.ahead).UnixMicro()
}

// leases says how long a lease lasts that is given out now.
func (c *clock) leases(ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ttl = max(c.ttl, ttl)
}

// Now implements store.Store. SQLite has no clock but the host's.
func (s *Store) Now(context.Context) (time.Time, error) {
	now, _ := s.clock.now()
	return time.UnixMicro(now), nil
}
