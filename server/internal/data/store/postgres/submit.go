package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// lockWait is how long a submit waits in the database at a time. In between it
// has no connection.
const lockWait = 100 * time.Millisecond

// Submit implements store.Store.
func (s *Store) Submit(ctx context.Context, thread string, in store.Submission) (own store.Submitted, others []store.Submitted, err error) {
	if in.Room != nil {
		return own, nil, store.ErrRoom
	}
	place, err := locate(ctx, s.pool, thread, "")
	if err != nil {
		return own, nil, dbErr(ctx, err)
	}
	if in.Within != nil && !in.Within.Contains(place.Scope) {
		return own, nil, notFound("thread", thread)
	}
	waiting, cancel := context.WithTimeout(ctx, s.submitWait)
	defer cancel()
	// Submits to one thread go one at a time anyway, because each locks it. So
	// however many wait for a thread, one of them asks the database.
	leave, ok := s.threads.enter(waiting, thread)
	if !ok {
		return own, nil, tooLong(ctx)
	}
	defer leave()
	if err := s.drain(ctx, waiting, thread); err != nil {
		return own, nil, err
	}
	var out store.Submitted
	err = s.submitting(ctx, waiting, thread, place.Scope.Tenant(), in.MaxTenant, func(t *txn, r room) (err error) {
		out, err = submit(ctx, t, r, thread, "", in)
		return err
	})
	if err != nil {
		return own, nil, err
	}
	return out, nil, nil
}

// submit stores the input. An id is the one that its turn gets, and empty means
// a new one. If it is model.ErrBusy, the transaction has changed nothing.
func submit(ctx context.Context, t *txn, r room, thread, id string, in store.Submission) (out store.Submitted, err error) {
	if _, err := lockThread(ctx, t, thread); err != nil {
		return out, err
	}
	if in.Key != "" {
		first, seen, err := submitted(ctx, t, thread, in.Key)
		if err != nil || seen {
			return first, err
		}
	}
	if in.MaxQueued > 0 {
		var open int
		if err := t.QueryRow(ctx, `SELECT `+openOnThread, thread).Scan(&open); err != nil {
			return out, err
		}
		if open >= in.MaxQueued {
			return out, threadFull(thread, open, in.MaxQueued)
		}
	}
	if in.Mode == model.SubmitSteer {
		out.Turn, err = scanTurn(t.QueryRow(ctx, `SELECT `+turnCols+` FROM turns
			WHERE thread_id = $1 AND status = 'running' AND can_steer`, thread))
		if err == nil {
			out.Created, out.Steered = true, true
			_, err := t.Exec(ctx, `INSERT INTO signals (thread_id, turn_id, kind, key, payload, submit_id)
				VALUES ($1, $2, 'steer', $3, $4, $5)`, thread, out.Turn.ID, in.Key, in.Input, nullable(id))
			return out, err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return out, err
		}
	}
	if err := r.check(ctx, t); err != nil {
		return store.Submitted{}, err
	}
	out.Turn, err = t.queueTurn(ctx, thread, id, in.Input, in.Key)
	out.Created = true
	return out, err
}

// openOnThread counts the input of the thread $1 that is not done with, what is
// in the inbox included.
const openOnThread = `(SELECT count(*) FROM turns WHERE thread_id = $1 AND ` + openTurn + `) +
	(SELECT count(*) FROM signals WHERE thread_id = $1 AND kind = 'steer' AND used_at IS NULL AND NOT cancelled) +
	(SELECT count(*) FROM inbox WHERE thread_id = $1 AND ` + waits + `)`

// tenantHas is true if the tenant $1 has at least $2 turns that have not ended
// or that are in the inbox. A row goes from there to the turns in one commit,
// and this looks at both in one statement, so it counts each once.
const tenantHas = `(SELECT count(*) >= $2 FROM (
	(SELECT FROM turns WHERE tenant = $1 AND ` + openTurn + ` LIMIT $2)
	UNION ALL (SELECT FROM inbox WHERE tenant = $1 AND ` + waits + ` LIMIT $2)) open)`

func threadFull(thread string, open, most int) error {
	return fmt.Errorf("%w: thread %s already has %d turns that have not ended, and the most is %d",
		model.ErrBusy, thread, open, most)
}

func tenantFull(most int) error {
	return fmt.Errorf("%w: the tenant already has as many turns that have not ended as it may, which is %d", model.ErrBusy, most)
}

// submitted finds what an earlier submit with the key stored. A steer
// signal that became a turn is found as that turn.
func submitted(ctx context.Context, q querier, thread, key string) (store.Submitted, bool, error) {
	turn, err := scanTurn(q.QueryRow(ctx, `SELECT `+turnCols+` FROM turns
		WHERE thread_id = $1 AND key = $2`, thread, key))
	if !errors.Is(err, pgx.ErrNoRows) {
		return store.Submitted{Turn: turn}, err == nil, err
	}
	turn, err = scanTurn(q.QueryRow(ctx, `SELECT `+turnCols+` FROM turns
		WHERE id = (SELECT turn_id FROM signals WHERE thread_id = $1 AND kind = 'steer' AND key = $2)`, thread, key))
	if errors.Is(err, pgx.ErrNoRows) {
		return store.Submitted{}, false, nil
	}
	return store.Submitted{Turn: turn, Steered: true}, err == nil, err
}

// The limit on a tenant's turns holds however many submits run at once, and
// they don't wait for each other while the tenant is far from it.
//
// Each tenant has a lock and some slots, which are advisory locks that end with
// the transaction. A submit shares the lock, takes a slot, and counts the
// tenant's turns. If there are fewer than the limit less the number of slots, it
// stores its turn. So the last submit that gets in this way counted at most
// limit - slots - 1 turns, and besides those there are at most the ones of the
// submits that had a slot then, its own included. That is below the limit.
//
// Nearer to the limit, a submit takes the lock alone. That waits for the submits
// that share it, and keeps others out until it commits. So it counts every turn
// that was let in, and stores its own if that leaves the limit intact.
//
// Every submit counts in a transaction of botcore's own, which is read
// committed. The count is a statement after the one that takes the locks, so it
// sees what their last holders committed. Those who end turns, and botcore where
// it stores turns itself, take no lock. So the count can be too high by turns
// that have just ended, and too low by turns that botcore has just stored, such
// as those of children.
//
// Submits in apps' transactions take no lock either, because it would be held
// until the app commits. They count, and are counted once they are committed. So
// they can take the tenant past its limit. Then every submit here finds it full,
// after having the lock alone, until enough turns have ended.

// maxSlots is how many submits for one tenant can run at once, and how near to
// the limit they start to go one at a time.
const maxSlots = 32

// slots is the number of slots under a limit. A low limit has none: there all
// submits go one at a time.
func slots(most int) int { return min(maxSlots, most/10) }

type hold int

const (
	free   hold = iota // no limit, no lock
	try                // share the lock and take a slot, if that is possible at once
	shared             // the same, and wait for it
	alone              // have the lock alone
)

var (
	errCrowded = errors.New("others have the tenant's lock or all of its slots")
	errNear    = errors.New("the tenant is near its limit")
)

// room is what a submit may add for its tenant.
type room struct {
	tenant string
	most   int
	hold   hold
}

// lock takes the locks. Nobody who has a thread locked waits for them.
func (r room) lock(ctx context.Context, t *txn) error {
	// The first number of a lock names the installation and the tenant, and what
	// is added to it the slot. Were two tenants to have the same, they would only
	// wait for each other.
	const base = `hashtextextended('botcore submits ' || current_schema() || ' ' || $1, 0)`
	const slot = `hashtextextended('botcore submits ' || current_schema() || ' ' || $1, 1 + i)`
	n := slots(r.most)
	switch r.hold {
	case try:
		var got bool
		if err := t.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock_shared(`+base+`)`, r.tenant).Scan(&got); err != nil {
			return err
		}
		if got {
			// From a random one on, up to the first that is free.
			if err := t.QueryRow(ctx, `SELECT EXISTS (SELECT FROM (SELECT (n + $2::bigint) % $3::bigint AS i
				FROM generate_series(0, $3::bigint - 1) n) s WHERE pg_try_advisory_xact_lock(`+slot+`))`,
				r.tenant, rand.IntN(n), n).Scan(&got); err != nil {
				return err
			}
		}
		if !got {
			return errCrowded
		}
	case shared:
		if _, err := t.Exec(ctx, `SELECT pg_advisory_xact_lock_shared(`+base+`)`, r.tenant); err != nil {
			return err
		}
		_, err := t.Exec(ctx, `SELECT pg_advisory_xact_lock(`+slot+`) FROM (SELECT $2::bigint AS i) s`, r.tenant, rand.IntN(n))
		return err
	case alone:
		_, err := t.Exec(ctx, `SELECT pg_advisory_xact_lock(`+base+`)`, r.tenant)
		return err
	}
	return nil
}

// check refuses one more turn. It is model.ErrBusy at the limit, and errNear if
// that needs the lock alone.
func (r room) check(ctx context.Context, t *txn) error {
	if r.hold == free {
		return nil
	}
	most := r.most
	if r.hold != alone {
		most -= slots(r.most)
	}
	var full bool
	if err := t.QueryRow(ctx, `SELECT `+tenantHas, r.tenant, most).Scan(&full); err != nil {
		return err
	}
	if full && r.hold != alone {
		return errNear
	}
	if full {
		return tenantFull(r.most)
	}
	return nil
}

// submitting runs fn in a transaction that locks the thread and may store one
// turn for the tenant, if room.check lets it. fn can run several times. The
// caller is in the thread's line. It gives up when waiting ends.
//
// Submits that wait mustn't sit on the pool's connections. So each wait has a
// line, which costs none, and only the first in it asks the database, for a
// moment at a time. For a thread's lock that is the thread's line, and once a
// submit found the thread locked, awaitThread. For a tenant's locks it is the
// tenant's line. Whoever finds the thread locked leaves the tenant's line and
// lets go of its locks, so that the tenant's other threads go on.
func (s *Store) submitting(ctx, waiting context.Context, thread, tenant string, most int, fn func(*txn, room) error) error {
	r := room{tenant: tenant, most: most, hold: try}
	if most <= 0 {
		r.hold = free
	} else if slots(most) == 0 {
		r.hold = alone
	} else if s.near.has(tenant) {
		r.hold = alone // the quick way would most likely be in vain
	}
	leave := func() {}
	defer func() { leave() }()
	inLine := false
	for pause := lockWait / 10; ; {
		if s.locked.has(thread) {
			if err := s.awaitThread(ctx, waiting, thread); err != nil {
				return err
			}
		}
		if r.hold > try && !inLine {
			gone, ok := s.submits.enter(waiting, tenant)
			if !ok {
				return tooLong(ctx)
			}
			leave, inLine = gone, true
		}
		err := s.attempt(ctx, r, lockWait, fn)
		switch {
		case errors.Is(err, errCrowded):
			r.hold = shared
			continue
		case errors.Is(err, errNear):
			s.near.add(tenant)
			r.hold = alone
			continue
		case !isLockTimeout(err):
			return err
		case !errors.Is(err, errTenant):
			s.locked.add(thread)
			leave()
			leave, inLine = func() {}, false
		}
		if !wait(waiting, &pause) {
			return tooLong(ctx)
		}
	}
}

// awaitThread waits until nobody has the thread locked. However many threads are
// locked, only a few submits do that in the database at once. It returns nil as
// well if there is no such thread.
func (s *Store) awaitThread(ctx, waiting context.Context, thread string) error {
	for pause := lockWait / 10; ; {
		select {
		case s.waiters <- struct{}{}:
		case <-waiting.Done():
			return tooLong(ctx)
		}
		err := s.attempt(ctx, room{}, briefly, func(t *txn, _ room) error {
			_, err := t.Exec(ctx, `SELECT FROM threads WHERE id = $1 FOR UPDATE`, thread)
			return err
		})
		<-s.waiters
		if !isLockTimeout(err) {
			s.locked.drop(thread)
			return err
		}
		s.locked.add(thread)
		if !wait(waiting, &pause) {
			return tooLong(ctx)
		}
	}
}

// wait waits for about the pause, and makes the next one longer. False if waiting
// ended first.
func wait(waiting context.Context, pause *time.Duration) bool {
	select {
	case <-waiting.Done():
		return false
	case <-time.After(*pause/2 + rand.N(*pause)):
	}
	*pause = min(2**pause, 5*lockWait)
	return true
}

// errTenant marks an error of taking the tenant's locks.
var errTenant = errors.New("the tenant's locks")

// attempt runs fn in a transaction that has the tenant's locks, and waits for no
// lock longer than wait.
func (s *Store) attempt(ctx context.Context, r room, wait time.Duration, fn func(*txn, room) error) error {
	return s.inTx(ctx, func(t *txn) error {
		if _, err := t.Exec(ctx, fmt.Sprintf(`SET LOCAL lock_timeout = %d`, wait.Milliseconds())); err != nil {
			return err
		}
		if err := r.lock(ctx, t); err != nil {
			return fmt.Errorf("%w: %w", errTenant, err)
		}
		return fn(t, r)
	})
}

func tooLong(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return fmt.Errorf("%w: another transaction on the thread, or one that submits for the tenant, is taking too long", model.ErrUnavailable)
}

func isLockTimeout(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "55P03"
}

// hintFor is how long submits skip the quick way for a tenant, or for a thread,
// after it was in vain. Then one tries it again.
const hintFor = time.Second

// hints are names that each hold for a while. The zero value is ready.
type hints struct {
	mu    sync.Mutex
	until map[string]time.Time
}

func (h *hints) add(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	if h.until == nil {
		h.until = map[string]time.Time{}
	}
	if len(h.until) >= 1000 {
		maps.DeleteFunc(h.until, func(_ string, end time.Time) bool { return now.After(end) })
	}
	h.until[name] = now.Add(hintFor)
}

func (h *hints) drop(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.until, name)
}

func (h *hints) has(name string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	end, ok := h.until[name]
	if ok && time.Now().After(end) {
		delete(h.until, name)
		return false
	}
	return ok
}

// queues are waiting lines by name. The zero value is ready.
type queues struct {
	mu    sync.Mutex
	lines map[string]*line
}

type line struct {
	turn chan struct{}
	n    int // how many are in it
}

// enter waits until nobody else has the name. False if ctx ended first.
func (q *queues) enter(ctx context.Context, name string) (leave func(), ok bool) {
	q.mu.Lock()
	l := q.lines[name]
	if l == nil {
		if q.lines == nil {
			q.lines = map[string]*line{}
		}
		l = &line{turn: make(chan struct{}, 1)}
		q.lines[name] = l
	}
	l.n++
	q.mu.Unlock()
	gone := func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		if l.n--; l.n == 0 {
			delete(q.lines, name)
		}
	}
	// First without ctx, which may have ended although nobody is there.
	select {
	case l.turn <- struct{}{}:
		return func() { <-l.turn; gone() }, true
	default:
	}
	select {
	case l.turn <- struct{}{}:
		return func() { <-l.turn; gone() }, true
	case <-ctx.Done():
		gone()
		return nil, false
	}
}
