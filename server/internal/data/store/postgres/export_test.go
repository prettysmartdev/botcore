package postgres

import "time"

// SetSubmitWait is for tests that don't want to wait as long as a program does.
func (s *Store) SetSubmitWait(d time.Duration) { s.submitWait = d }

// BeginFeed is for a test that does what it does in another order.
var BeginFeed = beginFeed

// Lines returns how many submits are in the lines of threads and of tenants, and
// how many threads are known to be locked.
func (s *Store) Lines() (threads, tenants, locked int) {
	count := func(q *queues) (n int) {
		q.mu.Lock()
		defer q.mu.Unlock()
		for _, l := range q.lines {
			n += l.n
		}
		return n
	}
	s.locked.mu.Lock()
	defer s.locked.mu.Unlock()
	return count(&s.threads), count(&s.submits), len(s.locked.until)
}

// ReadyQuery and ReadyArgs are for tests that ask for its plan.
var (
	ReadyQuery = readyQuery
	ReadyArgs  = readyArgs
)
