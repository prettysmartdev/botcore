// Package postgres is the Store on Postgres 15 or later. Its transactions
// rely on read committed isolation: a statement that runs after a lock was
// taken sees everything the previous holder committed.
package postgres

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// Store implements store.Store on a pool. The tables must be there already;
// see package schema.
type Store struct {
	pool  *pgxpool.Pool
	queue driver.Queue
	// feeds is a small pool for reading feeds, opened when it is first needed.
	// Live readers shouldn't wait behind everything that is being stored.
	feeds func() (*pgxpool.Pool, error)
	// catchUps is how many reads for single readers that pool has room for.
	catchUps atomic.Int32
	// txs has a place for each transaction of run: one less than the pool has
	// connections. A transaction can wait for a lock. Heartbeats and lookups are
	// single statements that don't, and there is always a connection for them.
	// callers has a place for each that isn't a runner's write: three quarters of
	// these, so that a runner's write finds one.
	txs, callers chan struct{}
	// Whoever wants threads that are locked waits in lines, and one of all of
	// them in Postgres. See acquire.
	lines lines
	last  lastResort
	// missed counts the tries that did not get their threads, for tests.
	missed atomic.Int64
	// maxQueued is what SetLimits has set.
	maxQueued int
	begins    begins
	// lockTimeout is the most that a write waits for its threads, and one of a
	// runner waits a third of the lease at most.
	lockTimeout, lease time.Duration
	// treeTries is how long a runner's write tries before it waits in Postgres,
	// and patience the same for all others. After that they also count as much as
	// a runner in a line.
	treeTries, patience time.Duration
}

var _ store.Store = (*Store)(nil)

// New returns a store on the pool. The caller closes the store, and then the
// pool.
func New(pool *pgxpool.Pool) *Store {
	s := &Store{pool: pool, patience: time.Second, txs: make(chan struct{}, max(pool.Config().MaxConns-1, 1))}
	s.callers = make(chan struct{}, max(min(cap(s.txs)*3/4, cap(s.txs)-1), 1))
	s.catchUps.Store(int32(catchUps(pool)))
	s.SetTimeouts(0, 0)
	s.SetLease(30 * time.Second)
	s.feeds = sync.OnceValues(func() (*pgxpool.Pool, error) {
		cfg := pool.Config()
		// One more for the read that serves all live readers.
		cfg.MaxConns, cfg.MinConns, cfg.MinIdleConns = s.catchUps.Load()+1, 0, 0
		return pgxpool.NewWithConfig(context.Background(), cfg)
	})
	return s
}

// The limits on a transaction, unless SetTimeouts sets others.
const (
	DefaultIdleTimeout = 10 * time.Second
	DefaultLockTimeout = 10 * time.Second
)

// SetTimeouts sets how long a transaction of the store's own may sit idle before
// the server ends it with its session, and how long it may wait for a lock. An
// instance can hang or vanish in the middle of one, and without the first its
// locks would last until TCP gives the connection up. 0 means the default. It is
// for before the first use.
func (s *Store) SetTimeouts(idle, lock time.Duration) {
	s.lockTimeout = cmp.Or(lock, DefaultLockTimeout)
	s.begins = newBegins(cmp.Or(idle, DefaultIdleTimeout), s.lockTimeout)
}

// Close closes the connections that the store opened itself. The pool that New
// was given is the caller's. Nothing may use the store any more.
func (s *Store) Close() {
	if p, err := s.feeds(); err == nil {
		p.Close()
	}
}

// CatchUps implements store.Feeds.
func (s *Store) CatchUps(n int) int {
	if n <= 0 {
		n = catchUps(s.pool)
	}
	s.catchUps.Store(int32(min(n, math.MaxInt32-1)))
	return n
}

// catchUps is how many reads for single live readers run at once by default.
// They have connections of their own, but it is the same database that works for
// them, and the size of the pool says how much of it is for this instance.
func catchUps(pool *pgxpool.Pool) int { return max(int(pool.Config().MaxConns)/2, 2) }

// SetQueue implements store.Store.
func (s *Store) SetQueue(q driver.Queue) { s.queue = q }

// SetLease implements store.Store. A write under a lease that couldn't be made
// must be tried again before the lease is over, so it leaves most of that time.
func (s *Store) SetLease(ttl time.Duration) { s.lease, s.treeTries = ttl, ttl/10 }

// SetLimits implements store.Store.
func (s *Store) SetLimits(maxQueued int) { s.maxQueued = maxQueued }

// querier is a pool or a transaction.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// txn is one transaction and the wakes it has to send.
type txn struct {
	pgx.Tx
	wakes []driver.Wake
	// refused is set when a value was refused before it got to the database.
	// Then the transaction fails, as it does if the database refuses one.
	refused error
}

// wake records that the transaction made a thread ready. Several wakes for
// one thread become one.
func (t *txn) wake(thread, tenant string) {
	for _, w := range t.wakes {
		if w.Thread == thread {
			return
		}
	}
	t.wakes = append(t.wakes, driver.Wake{Thread: thread, Tenant: tenant})
}

// queueTurn stores a queued turn, makes its thread ready and wakes it. Behind a
// parked turn it only stores it, because its place comes when that one has ended.
// An empty id is a new one. The caller has the thread locked.
func (t *txn) queueTurn(ctx context.Context, thread, id string, input []model.Message, key string) (model.Turn, error) {
	return t.queueWith(ctx, &pgx.Batch{}, thread, id, input, key)
}

// queueWith is queueTurn that also runs what is in the batch. That saves a round
// trip while the thread is locked.
func (t *txn) queueWith(ctx context.Context, batch *pgx.Batch, thread, id string, input []model.Message, key string) (model.Turn, error) {
	var n int64
	at := home{thread: thread}
	var parked bool
	if err := t.QueryRow(ctx, `UPDATE threads SET next_turn = next_turn + 1,
			ready_at = CASE WHEN p.parked THEN ready_at ELSE `+readyNow+` END
		FROM (SELECT EXISTS (SELECT FROM turns WHERE thread_id = $1 AND status = 'parked') AS parked) p
		WHERE id = $1 RETURNING next_turn - 1, tenant, root_id::text, coalesce(parent_id::text, ''), p.parked`,
		thread).Scan(&n, &at.tenant, &at.root, &at.parent, &parked); err != nil {
		return model.Turn{}, err
	}
	var turn model.Turn
	batch.Queue(insertTurnQuery, turnArgs(at, id, n, input, key)...).QueryRow(func(row pgx.Row) (err error) {
		turn, err = scanTurn(row)
		return err
	})
	if err := t.SendBatch(ctx, batch).Close(); err != nil {
		return model.Turn{}, err
	}
	if !parked {
		t.wake(thread, at.tenant)
	}
	return turn, nil
}

// resume makes a thread ready and wakes it, for a reason that concerns its
// parked turn if it has one. The caller has the thread locked.
func (t *txn) resume(ctx context.Context, thread string) error {
	var tenant string
	if err := t.QueryRow(ctx, `UPDATE threads SET `+makeReady+` WHERE id = $1 RETURNING tenant`,
		thread).Scan(&tenant); err != nil {
		return err
	}
	t.wake(thread, tenant)
	_, err := t.Exec(ctx, `UPDATE turns SET resume = true WHERE thread_id = $1 AND status = 'parked'`, thread)
	return err
}

// inTx runs fn in one transaction and sends its wakes after the commit. fn must
// not wait for a thread's lock: what needs one goes through acquire.
func (s *Store) inTx(ctx context.Context, fn func(*txn) error) error {
	return s.inTxWithin(ctx, ctx, fn)
}

// inTxWithin is inTx for a transaction that waits for its place until waiting ends.
func (s *Store) inTxWithin(ctx, waiting context.Context, fn func(*txn) error) error {
	t, err := s.run(ctx, waiting, callersWrite, s.begins.plain, fn)
	if err != nil {
		return dbErr(ctx, err)
	}
	s.send(ctx, t)
	return nil
}

const (
	// commitOutlives is how long a submit goes on without its caller. If its commit
	// is cut off, it may have taken effect or not, and nobody could tell the caller
	// or take it back.
	commitOutlives = time.Second
	// aMoment is enough to get a connection that is free. The pool gives none to a
	// context that has ended.
	aMoment = 100 * time.Millisecond
)

// outliving is a context that goes on for a while after ctx has ended, with the
// values of ctx.
func outliving(ctx context.Context, by time.Duration) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		select {
		case <-out.Done():
		case <-time.After(by):
			cancel()
		}
	})
	return out, func() { stop(); cancel() }
}

// run runs fn in a transaction when there is a place for one. It waits for the
// place until waiting ends, and needs no wait if there is one.
func (s *Store) run(ctx, waiting context.Context, r rank, begin string, fn func(*txn) error) (*txn, error) {
	places := []chan struct{}{s.txs}
	if r != runnersWrite {
		places = []chan struct{}{s.callers, s.txs}
	}
	for _, p := range places {
		select {
		case p <- struct{}{}: // also if waiting has ended
		default:
			select {
			case p <- struct{}{}:
			case <-waiting.Done():
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, store.ErrNoConnection
			}
		}
		defer func() { <-p }()
	}
	t := &txn{}
	return t, pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{BeginQuery: begin}, func(tx pgx.Tx) error {
		t.Tx = tx
		if err := fn(t); err != nil {
			return err
		}
		return t.refused
	})
}

// send sends the wakes of a transaction that is committed.
func (s *Store) send(ctx context.Context, t *txn) {
	if s.queue == nil {
		return
	}
	for _, w := range t.wakes {
		// The work is committed. If this fails, the sweep finds it.
		_ = s.queue.Wake(ctx, w)
	}
}

// isUnique reports whether err is a violation of the named unique index.
func isUnique(err error, index string) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23505" && pg.ConstraintName == index
}

// isID reports whether s has the form of an id this store hands out.
// Anything else can't exist, and Postgres would answer it with a syntax error.
func isID(s string) bool { return model.IsID(s) }

func notFound(what, id string) error {
	return fmt.Errorf("%w: there is no %s %q", model.ErrNotFound, what, id)
}

// checkJSON is model.CheckJSON for a parameter of jsonArg, which may be empty.
func (t *txn) checkJSON(raw json.RawMessage) error {
	if len(raw) == 0 {
		return nil
	}
	err := model.CheckJSON(raw)
	if err != nil {
		t.refused = err
	}
	return err
}

// jsonArg passes JSON as a parameter. Empty means SQL null.
func jsonArg(raw json.RawMessage) *string { return nullable(string(raw)) }

// nullable passes an optional text or id. Empty means SQL null.
func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// openTurn is true for a turn that has not ended. The text matches the
// predicate of the turns_open index.
const openTurn = `status IN ('queued', 'running', 'parked')`

// makeReady is the assignment that makes a thread ready now, unless it
// already was.
const makeReady = `ready_at = ` + readyNow

const readyNow = `least(ready_at, clock_timestamp())`

// claimable is true for a thread that has work and no live owner.
const claimable = `ready_at <= clock_timestamp() AND (owner IS NULL OR lease_until < clock_timestamp())`

const threadCols = `id::text, scope, labels, runtime, coalesce(parent_id::text, ''), root_id::text,
	depth, last_seq, epoch, coalesce(owner, '')`

func scanThread(row pgx.Row) (model.Thread, error) {
	var t model.Thread
	var scope string
	err := row.Scan(&t.ID, &scope, &t.Labels, &t.Runtime, &t.ParentID, &t.RootID,
		&t.Depth, &t.LastSeq, &t.Epoch, &t.Owner)
	t.Scope = model.ParseScope(scope)
	return t, err
}

const turnCols = `id::text, thread_id::text, n, coalesce(key, ''), input, status, attempts,
	runtime_version, can_park, can_steer, epoch, cancel_requested, resume, result, error`

// scanTurn reads a turn, and the columns before turnCols if there are others.
func scanTurn(row pgx.Row, before ...any) (model.Turn, error) {
	var t model.Turn
	err := row.Scan(append(before, &t.ID, &t.ThreadID, &t.N, &t.Key, &t.Input, &t.Status, &t.Attempts,
		&t.RuntimeVersion, &t.CanPark, &t.CanSteer, &t.Epoch, &t.CancelRequested, &t.Resume, (*[]byte)(&t.Result), &t.Error)...)
	return t, err
}

// headOrder picks the turn a thread should work on: the running or parked
// one, else the oldest queued. The turns_one_active index allows only one
// running or parked turn.
const headOrder = `ORDER BY status = 'queued', n LIMIT 1`

// headVersion is the runtime version that the head turn of a row of threads
// started on. Empty if it has not started or there is no turn.
const headVersion = `coalesce((SELECT runtime_version FROM turns
	WHERE thread_id = threads.id AND ` + openTurn + ` ` + headOrder + `), '')`

// home is the thread of a turn, and what the turn's row repeats of it.
type home struct{ thread, tenant, root, parent string }

// insertTurn stores a queued turn. An empty id is a new one. The caller has the
// thread's row locked and has taken n from its next_turn.
func insertTurn(ctx context.Context, t *txn, at home, id string, n int64, input []model.Message, key string) (model.Turn, error) {
	return scanTurn(t.QueryRow(ctx, insertTurnQuery, turnArgs(at, id, n, input, key)...))
}

const insertTurnQuery = `INSERT INTO turns (id, thread_id, tenant, root_id, parent_id, n, key, input)
	VALUES (coalesce($8::text::uuid, gen_random_uuid()), $1, $2, $3, $4, $5, $6, $7) RETURNING ` + turnCols

func turnArgs(at home, id string, n int64, input []model.Message, key string) []any {
	if input == nil {
		input = []model.Message{}
	}
	return []any{at.thread, at.tenant, at.root, nullable(at.parent), n, nullable(key), input, nullable(id)}
}

// checkRefs refuses values over the limit.
func checkRefs(refs map[string]string) error {
	for k, v := range refs {
		if len(v) > model.MaxRefBytes {
			return fmt.Errorf("%w: ref %q has %d bytes, and the most is %d", model.ErrInvalid, k, len(v), model.MaxRefBytes)
		}
	}
	return nil
}

// saveRefs stores refs at the log's current position.
func saveRefs(ctx context.Context, t *txn, thread string, refs map[string]string) error {
	if len(refs) == 0 {
		return nil
	}
	if err := checkRefs(refs); err != nil {
		return err
	}
	var keys, values []string
	for k, v := range refs {
		keys, values = append(keys, k), append(values, v)
	}
	_, err := t.Exec(ctx, `INSERT INTO refs (thread_id, key, value, seq)
		SELECT t.id, r.key, r.value, t.last_seq
		FROM threads t, unnest($2::text[], $3::text[]) AS r (key, value)
		WHERE t.id = $1
		ON CONFLICT (thread_id, key) DO UPDATE SET value = excluded.value, seq = excluded.seq`,
		thread, keys, values)
	return err
}

func isLockTimeout(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "55P03"
}
