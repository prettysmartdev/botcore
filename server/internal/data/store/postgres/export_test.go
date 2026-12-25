package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// SetSubmitWait is for tests that don't want to wait as long as a program does.
func (s *Store) SetSubmitWait(d time.Duration) { s.submitWait = d }

// SetPatience is for a test in which callers don't get to be as urgent as runners.
func (s *Store) SetPatience(d time.Duration) { s.patience = d }

// SetTries is for a test in which a runner's write soon waits in Postgres.
func (s *Store) SetTries(d time.Duration) { s.treeTries = d }

// Missed returns how many tries to lock threads did not get them.
func (s *Store) Missed() int64 { return s.missed.Load() }

// Waiting returns how many writes want threads or have them.
func (s *Store) Waiting() (n int) {
	s.lines.mu.Lock()
	defer s.lines.mu.Unlock()
	for _, l := range s.lines.of {
		n += len(l.in)
	}
	return n
}

// LockFeed is for a test that does what it does in another order.
var LockFeed = lockFeed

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

// InTx is for a test that looks at a transaction from the inside.
func (s *Store) InTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return s.inTx(ctx, func(t *txn) error { return fn(t.Tx) })
}

// Usable is for a test without a server of each kind.
var Usable = usable
