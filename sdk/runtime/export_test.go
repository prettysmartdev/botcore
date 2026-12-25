package runtime

import "time"

// Suspend has the runner of a turn see what it sees after the machine was suspended for
// d: the time of day has gone on, and the clock that timers go by has not.
func Suspend(t Turn, d time.Duration) {
	h := t.(*turn).hold
	h.mu.Lock()
	defer h.mu.Unlock()
	h.day = h.day.Add(-d)
}
