// Package sqlite is the Store on one SQLite file, for one host. SQLite lets
// one transaction write at a time, and the package builds on that:
//
//   - Every transaction that writes takes the write lock as it begins, so it
//     never waits for a lock while it holds one, and what it reads can't
//     change before it commits. That is all the locking there is. Lock order
//     and skipped rows, which package store asks for, need nothing more.
//   - Inside the process, writers queue for the one connection that writes.
//     Other processes on the host are kept out by SQLite's own lock, for
//     which a transaction waits up to busyTimeout. That lock has no queue: who
//     waits looks again now and then, in the end every 100 ms, and gets it only
//     if it is free just then. So a store that writes without a break leaves the
//     lock free for a moment every now and then; see rest.
//   - A read outside a transaction is one statement on another connection. It
//     sees the last commit and never waits for a writer.
//
// Times are integers, in microseconds since 1970.
package sqlite

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"time"

	_ "modernc.org/sqlite" // the database/sql driver "sqlite"

	"github.com/prettysmartdev/botcore/server/driver"
	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

const (
	// busyTimeout is how long a transaction waits for one of another process.
	busyTimeout = 10 * time.Second
	// readers is how many reads run at once.
	readers = 8
	// A store that has held the write lock for restAfter, without a break,
	// leaves it free for a restShare of the time that it held it.
	restAfter = 20 * time.Millisecond
	restShare = 4
)

// Store implements store.Store on a file. The tables must be there already;
// see package schema.
type Store struct {
	write *sql.DB // one connection, and every transaction takes the write lock
	read  *sql.DB
	queue driver.Queue

	// Only who has the connection that writes may touch these.
	held  time.Duration // how long transactions had the lock since the last break
	freed time.Time     // when the last one ended
}

var _ store.Store = (*Store)(nil)

// Open returns a store on the file at path. A file that isn't there is
// created if create is set, else the error is os.ErrNotExist. The caller
// closes the store.
func Open(ctx context.Context, path string, create bool) (*Store, error) {
	return open(ctx, path, create, busyTimeout)
}

func open(ctx context.Context, path string, create bool, busy time.Duration) (*Store, error) {
	if !create {
		// SQLite's own error for this doesn't say what is wrong.
		if _, err := os.Stat(path); err != nil {
			return nil, err
		}
	}
	file := func(mode, more string) string {
		// Synchronous full, because a commit must also outlast the host: a
		// "once" step that is forgotten could run again.
		return fmt.Sprintf("file:%s?mode=%s&_pragma=busy_timeout(%d)&_pragma=foreign_keys(1)&_pragma=synchronous(full)%s",
			(&url.URL{Path: path}).EscapedPath(), mode, busy.Milliseconds(), more)
	}
	mode := "rw"
	if create {
		mode = "rwc"
	}
	write, err := sql.Open("sqlite", file(mode, "&_pragma=journal_mode(wal)&_txlock=immediate"))
	if err != nil {
		return nil, err
	}
	write.SetMaxOpenConns(1)
	read, err := sql.Open("sqlite", file("rw", "&_pragma=query_only(1)"))
	if err != nil {
		_ = write.Close()
		return nil, err
	}
	read.SetMaxOpenConns(readers)
	read.SetMaxIdleConns(readers)
	s := &Store{write: write, read: read}
	// The writer first: it creates the file and turns the log on.
	for _, db := range []*sql.DB{write, read} {
		if err := db.PingContext(ctx); err != nil {
			_ = s.Close()
			return nil, dbErr(ctx, err)
		}
	}
	return s, nil
}

// Close closes the file. No call may be running.
func (s *Store) Close() error { return errors.Join(s.read.Close(), s.write.Close()) }

// DB is the connection that writes. A transaction on it holds the write
// lock from the start. It is for package schema.
func (s *Store) DB() *sql.DB { return s.write }

// SetQueue implements store.Store.
func (s *Store) SetQueue(q driver.Queue) { s.queue = q }

// querier is a database or a transaction.
type querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// conn runs statements. It checks and converts every argument on the way in;
// see bind.
type conn struct {
	q querier
	// The first failure of a statement. A transaction that has one can't
	// commit.
	failed error
}

func (s *Store) reader() *conn { return &conn{q: s.read} }

func (c *conn) fail(err error) error {
	if err != nil && c.failed == nil {
		c.failed = err
	}
	return err
}

// exec runs a statement and returns how many rows it changed.
func (c *conn) exec(ctx context.Context, query string, args ...any) (int64, error) {
	args, err := bind(query, args)
	if err != nil {
		return 0, c.fail(err)
	}
	res, err := c.q.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, c.fail(err)
	}
	n, err := res.RowsAffected()
	return n, c.fail(err)
}

// each runs a query and calls fn after it has read a row into dst.
func (c *conn) each(ctx context.Context, dst []any, fn func(), query string, args ...any) error {
	args, err := bind(query, args)
	if err != nil {
		return c.fail(err)
	}
	rows, err := c.q.QueryContext(ctx, query, args...)
	if err != nil {
		return c.fail(err)
	}
	defer rows.Close()
	for rows.Next() {
		if err := rows.Scan(dst...); err != nil {
			return c.fail(err)
		}
		fn()
	}
	return c.fail(rows.Err())
}

// get reads the one row of a query into dst. Without a row it is
// sql.ErrNoRows, which is an answer and not a failure.
func (c *conn) get(ctx context.Context, dst []any, query string, args ...any) error {
	found := false
	if err := c.each(ctx, dst, func() { found = true }, query, args...); err != nil {
		return err
	}
	if !found {
		return sql.ErrNoRows
	}
	return nil
}

// texts reads a query's only column.
func (c *conn) texts(ctx context.Context, query string, args ...any) ([]string, error) {
	var out []string
	var v string
	err := c.each(ctx, []any{&v}, func() { out = append(out, v) }, query, args...)
	return out, err
}

// txn is one transaction, which holds the write lock, and the wakes it has
// to send.
type txn struct {
	conn
	wakes []driver.Wake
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

// queueTurn stores a queued turn, makes its thread ready and wakes it. An
// empty id is a new one.
func (t *txn) queueTurn(ctx context.Context, thread, id string, input []model.Message, submitKey string) (model.Turn, error) {
	var n int64
	var tenant string
	if err := t.get(ctx, []any{&n, &tenant}, `UPDATE threads SET next_turn = next_turn + 1, `+makeReady+`
		WHERE id = $1 RETURNING next_turn - 1, tenant`, thread); err != nil {
		return model.Turn{}, err
	}
	turn, err := t.insertTurn(ctx, thread, tenant, id, n, input, submitKey)
	if err != nil {
		return model.Turn{}, err
	}
	t.wake(thread, tenant)
	return turn, nil
}

// makeThreadReady makes a thread ready and wakes it.
func (t *txn) makeThreadReady(ctx context.Context, thread string) error {
	var tenant string
	if err := t.get(ctx, []any{&tenant}, `UPDATE threads SET `+makeReady+` WHERE id = $1 RETURNING tenant`, thread); err != nil {
		return err
	}
	t.wake(thread, tenant)
	return nil
}

// driverTx is the transaction as a queue driver sees it.
type driverTx struct{ tx *sql.Tx }

// Driver implements driver.Tx.
func (t driverTx) Driver() any { return t.tx }

// inTx runs fn in one transaction and sends its wakes: as the last thing
// before the commit if the queue shares the transaction, else after it.
func (s *Store) inTx(ctx context.Context, fn func(*txn) error) error {
	shared := s.queue != nil && s.queue.Info().SharesTx
	wakes, err := s.commit(ctx, shared, fn)
	if err != nil {
		return dbErr(ctx, err)
	}
	if s.queue != nil && !shared {
		for _, w := range wakes {
			// The work is committed. If this fails, the sweep finds it.
			_ = s.queue.Wake(ctx, nil, w)
		}
	}
	return nil
}

func (s *Store) commit(ctx context.Context, shared bool, fn func(*txn) error) ([]driver.Wake, error) {
	c, err := s.write.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = c.Close() }() // gives it to the next writer
	if err := s.rest(ctx); err != nil {
		return nil, err
	}
	tx, err := c.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	began := time.Now()
	defer func() {
		_ = tx.Rollback() // also when fn panics; after a commit it does nothing
		s.freed = time.Now()
		s.held += s.freed.Sub(began)
	}()
	t := &txn{conn: conn{q: tx}}
	if err := s.run(ctx, t, driverTx{tx}, shared, fn); err != nil {
		return nil, err
	}
	return t.wakes, tx.Commit()
}

// rest leaves the write lock free for a while if this store had it for long
// without a break. Without that, writers that queue here take the lock again
// within microseconds, and another process, or a program that shares the file,
// can wait for all of its timeout although no transaction is long. The caller
// has the connection that writes.
func (s *Store) rest(ctx context.Context) error {
	wait := s.held/restShare - time.Since(s.freed)
	if wait > 0 {
		if s.held < restAfter {
			return nil // too short to be worth a timer
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.held = 0
	return nil
}

// run calls fn, checks that nothing failed in it, and sends the wakes if the
// queue shares the transaction.
func (s *Store) run(ctx context.Context, t *txn, tx driverTx, shared bool, fn func(*txn) error) error {
	if err := fn(t); err != nil {
		return err
	}
	if t.failed != nil {
		// SQLite would commit what came before the failure.
		return fmt.Errorf("a failed statement was ignored: %w", t.failed)
	}
	if shared {
		for _, w := range t.wakes {
			if err := s.queue.Wake(ctx, tx, w); err != nil {
				return fmt.Errorf("wake thread %s: %w", w.Thread, err)
			}
		}
	}
	return nil
}

// savepoint runs fn as a part of a transaction that the caller began. If fn
// fails, what it did is undone and the transaction can go on.
func (s *Store) savepoint(ctx context.Context, tx *sql.Tx, fn func(*txn) error) error {
	if _, err := tx.ExecContext(ctx, `SAVEPOINT botcore`); err != nil {
		return err
	}
	done := false
	defer func() { // also when fn panics
		if !done {
			_, _ = tx.ExecContext(context.WithoutCancel(ctx), `ROLLBACK TO botcore; RELEASE botcore`)
		}
	}()
	shared := s.queue != nil && s.queue.Info().SharesTx
	if err := s.run(ctx, &txn{conn: conn{q: tx}}, driverTx{tx}, shared, fn); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `RELEASE botcore`)
	done = err == nil
	return err
}

// newID returns a random UUID, version 4.
func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // it never fails
	b[6], b[8] = b[6]&0x0f|0x40, b[8]&0x3f|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func notFound(what, id string) error {
	return fmt.Errorf("%w: there is no %s %q", model.ErrNotFound, what, id)
}

// openTurn is true for a turn that has not ended. The text matches the
// predicate of the turns_open index.
const openTurn = `status IN ('queued', 'running', 'parked')`

// makeReady is the assignment that makes a thread ready now, unless it
// already was.
const makeReady = `ready_at = min(coalesce(ready_at, :now), :now)`

// claimable is true for a thread that has work and no live owner.
const claimable = `ready_at <= :now AND (owner IS NULL OR lease_until < :now)`

const threadCols = `id, scope, labels, runtime, coalesce(parent_id, ''), root_id,
	depth, last_seq, epoch, coalesce(owner, '')`

// eachThread reads threads from a query for threadCols.
func (c *conn) eachThread(ctx context.Context, query string, args ...any) ([]model.Thread, error) {
	var out []model.Thread
	var t model.Thread
	var scope string
	err := c.each(ctx, []any{&t.ID, &scope, fromJSON{&t.Labels}, &t.Runtime, &t.ParentID, &t.RootID,
		&t.Depth, &t.LastSeq, &t.Epoch, &t.Owner}, func() {
		t.Scope = model.ParseScope(scope)
		out = append(out, t)
	}, query, args...)
	return out, err
}

// getThread reads one thread. Without one it is sql.ErrNoRows.
func (c *conn) getThread(ctx context.Context, query string, args ...any) (model.Thread, error) {
	threads, err := c.eachThread(ctx, query, args...)
	if err != nil {
		return model.Thread{}, err
	}
	if len(threads) == 0 {
		return model.Thread{}, sql.ErrNoRows
	}
	return threads[0], nil
}

const turnCols = `id, thread_id, n, coalesce(key, ''), input, status, attempts,
	runtime_version, can_park, can_steer, epoch, cancel_requested, result, error, refused`

// eachTurn reads turns from a query for turnCols.
func (c *conn) eachTurn(ctx context.Context, query string, args ...any) ([]model.Turn, error) {
	var out []model.Turn
	var t model.Turn
	err := c.each(ctx, []any{&t.ID, &t.ThreadID, &t.N, &t.Key, fromJSON{&t.Input}, &t.Status, &t.Attempts,
		&t.RuntimeVersion, &t.CanPark, &t.CanSteer, &t.Epoch, &t.CancelRequested, fromJSON{&t.Result}, &t.Error, &t.Refused},
		func() { out = append(out, t) }, query, args...)
	return out, err
}

// getTurn reads one turn. Without one it is sql.ErrNoRows.
func (c *conn) getTurn(ctx context.Context, query string, args ...any) (model.Turn, error) {
	turns, err := c.eachTurn(ctx, query, args...)
	if err != nil {
		return model.Turn{}, err
	}
	if len(turns) == 0 {
		return model.Turn{}, sql.ErrNoRows
	}
	return turns[0], nil
}

// unannounced is true for a row of threads with a turn that was refused and
// whose end isn't in the log yet.
const unannounced = `EXISTS (SELECT 1 FROM turns WHERE thread_id = threads.id AND unannounced)`

// headOrder picks the turn a thread should work on: the running or parked
// one, else the oldest queued. The turns_one_active index allows only one
// running or parked turn.
const headOrder = `ORDER BY status = 'queued', n LIMIT 1`

// headVersion is the runtime version that the head turn of a row of threads
// started on. Empty if it has not started or there is no turn.
const headVersion = `coalesce((SELECT runtime_version FROM turns
	WHERE thread_id = threads.id AND ` + openTurn + ` ` + headOrder + `), '')`

// insertTurn stores a queued turn. An empty id is a new one. The caller has
// taken n from the thread's next_turn.
func (t *txn) insertTurn(ctx context.Context, thread, tenant, id string, n int64, input []model.Message, submitKey string) (model.Turn, error) {
	if input == nil {
		input = []model.Message{}
	}
	if id == "" {
		id = newID()
	}
	return t.getTurn(ctx, `INSERT INTO turns (id, thread_id, tenant, n, key, input, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, :now) RETURNING `+turnCols, id, thread, tenant, n, optional{key(submitKey)}, input)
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
func (t *txn) saveRefs(ctx context.Context, thread string, refs map[string]string) error {
	if err := checkRefs(refs); err != nil {
		return err
	}
	for k, v := range refs {
		if _, err := t.exec(ctx, `INSERT INTO refs (thread_id, key, value, seq)
			SELECT id, $2, $3, last_seq FROM threads WHERE id = $1
			ON CONFLICT (thread_id, key) DO UPDATE SET value = excluded.value, seq = excluded.seq`,
			thread, key(k), v); err != nil {
			return err
		}
	}
	return nil
}

// refs are the thread's refs overlaid on those of its bot, which have log
// position 0.
func (t *txn) refs(ctx context.Context, thread string) (map[string]model.Ref, error) {
	defaults := map[string]string{}
	err := t.get(ctx, []any{fromJSON{&defaults}}, `SELECT b.refs FROM threads t
		JOIN bots b ON b.name = t.bot_name AND b.version = t.bot_version
		WHERE t.id = $1`, thread)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	refs := map[string]model.Ref{}
	for k, v := range defaults {
		refs[k] = model.Ref{Value: v}
	}
	var k string
	var r model.Ref
	err = t.each(ctx, []any{&k, &r.Value, &r.Seq}, func() { refs[k] = r },
		`SELECT key, value, seq FROM refs WHERE thread_id = $1`, thread)
	return refs, err
}

// raw is JSON as a parameter. Empty means SQL null.
func raw(v json.RawMessage) any {
	if len(v) == 0 {
		return nil
	}
	return v
}
