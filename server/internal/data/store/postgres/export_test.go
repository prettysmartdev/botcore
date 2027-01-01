package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// SetPatience is for a test in which callers don't get to be as urgent as runners.
func (s *Store) SetPatience(d time.Duration) { s.patience = d }

// SetTries is for a test in which a runner's write soon waits in Postgres.
func (s *Store) SetTries(d time.Duration) { s.treeTries = d }

// Missed returns how many tries to lock threads did not get them.
func (s *Store) Missed() int64 { return s.missed.Load() }

// LastResort reports whether a write has the place for waiting in Postgres.
func (s *Store) LastResort() bool {
	s.last.mu.Lock()
	defer s.last.mu.Unlock()
	return s.last.taken
}

// Waiting returns how many writes want threads or have them.
func (s *Store) Waiting() (n int) {
	s.lines.mu.Lock()
	defer s.lines.mu.Unlock()
	for _, l := range s.lines.of {
		n += len(l.in)
	}
	return n
}

// LockAppend is for a test that does what it does in another order.
var LockAppend = lockAppend

// ReadyQuery and ReadyArgs are for tests that ask for its plan.
var (
	ReadyQuery      = readyQuery
	UnfinishedQuery = unfinishedQuery
	WaitingQuery    = waitingQuery
	LoadQuery       = loadQuery
	ReadyArgs       = readyArgs
)

// The queries of the feed, for a test that asks for their plans.
var (
	TailPage     = tailPage
	ScopePage    = scopePage
	ThreadsPage  = threadsPage
	HorizonQuery = horizonQuery
)

// InTx is for a test that looks at a transaction from the inside.
func (s *Store) InTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return s.inTx(ctx, func(t *txn) error { return fn(t.Tx) })
}

// Usable is for a test without a server of each kind.
var Usable = usable

// The queries of a submit, for a test that asks for their plans.
var (
	AdmitQuery  = dialect.Text(ops.AdmitQuery)
	TenantQuery = dialect.Text(ops.TenantQuery)
	RowsQuery   = dialect.Text(ops.RowsQuery)
	FoundQuery  = dialect.Text(ops.FoundQuery)
)

// The queries of the lists, for a test that asks for their plans.
const (
	SummaryQuery = summaryQuery
	RunnersQuery = runnersQuery
	TurnsQuery   = turnsQuery
)

// WalkQueries returns the queries of a walk with their arguments.
func WalkQueries(f model.ThreadFilter, after store.ThreadPlace, n int) (sql []string, args [][]any) {
	for _, q := range walkQueries(f, store.WalkOf(f), after, n) {
		sql, args = append(sql, q.sql), append(args, q.args)
	}
	return sql, args
}

// NamesQuery is what a list of names asks.
func NamesQuery(f store.NameFilter, after string, limit int) (string, []any) {
	q := namesQuery(f, after, limit)
	return q.sql, q.args
}

// SenderConn is the connection that a sender has.
func SenderConn(s store.Sender) *pgx.Conn { return s.(*sender).conn }
