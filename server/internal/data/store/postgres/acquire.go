package postgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/schema"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
	"github.com/prettysmartdev/botcore/server/internal/data/store/internal/ops"
)

// Every write locks all the threads that it touches before it writes, all in one
// statement or none. If somebody has one of them, it lets go of everything, its
// connection included, and tries again after a pause. So a write that waits costs
// a goroutine, and holds up no feed and nobody who wants another thread.
//
// Such tries stand in no line of Postgres's, and where others want the threads
// all the time, somebody may have them at each try. So there is a last resort:
// after a while, one write of the instance at a time waits in Postgres. If it may
// store events, it has the append lock and holds the feeds up from its first thread
// on until it has the last. Late events do less harm than a result that isn't
// stored before the lease is over.
//
// To wait for a row is not enough. Whoever comes right after a commit gets the row
// before Postgres has woken the one that waits for it, and that can happen many
// times in a row. So each thread has a turn lock too, an advisory one. A write to a
// thread shares it, or doesn't try. The last resort takes it alone, and Postgres
// lets nobody share it any more once somebody waits for that. So the last resort
// comes after those that have the thread and other last resorts that were there
// before it. Only writes that want the thread because of another one in its tree
// can still pass it, see shares, and claims and heartbeats.
//
// Whoever waits does so in the common order, for the turn of each thread and then
// for the thread itself. All others hold locks without waiting for more. So nothing
// can deadlock, with one exception: the key of a turn lock is a hash, and two
// threads can have the same one. That can break the order, about once in four
// billion. Postgres then ends one of the two, which tries again.

// rank says who goes first in this process.
type rank int

const (
	runnersWrite rank = iota // under a lease, which can run out
	callersWrite             // all others
)

// want is what a write needs before it can begin.
type want struct {
	rank rank
	// line is the thread that the write is about, and in whose line it stands.
	line  string
	begin string // begins the transaction
	// list is a query for the ids of the threads to lock, and $1 in it is line. It
	// runs again once they are locked, and if there is one more then, the write
	// starts over. Without list it is only line.
	list string
	// maybe says that list can leave out line although that is there. Any other list
	// has line for as long as there is such a thread.
	maybe bool
	// parent says that list has the parent of line, whose turn a try shares too.
	parent bool
	// lease is the one that has to hold for line, if any.
	lease *model.Lease
}

// lost is the error for a thread in line that is gone, or that the lease doesn't
// hold any more.
func (w want) lost() error {
	if w.lease != nil {
		return leaseLost(*w.lease)
	}
	return ops.NotFound("thread", w.line)
}

// holds reports whether the lease, if there has to be one, is that of a thread
// with this epoch and owner. An empty owner is none.
func (w want) holds(epoch int64, owner string) bool {
	return w.lease == nil || owner != "" && owner == w.lease.Owner && epoch == w.lease.Epoch
}

// errMissed says that a try did not get all threads. That one which came up
// meanwhile isn't locked too, because it would break the order.
var errMissed = errors.New("one of the threads is locked, gone or new")

// acquire runs fn at most once, in a transaction that has every wanted thread
// locked. held are these threads, as they were then, and own is the write's own one
// of them: without it, fn doesn't run. Only a want with maybe gets nil there, if its
// thread is there and not on the list. It gives up with
// store.ErrThreadsLocked or store.ErrNoConnection if it can't have them in time, and
// then fn hasn't run.
//
// A try and its pause are short, so that a thread that gets free isn't left lying.
// For a runner the time ends early enough for another call before the lease is
// over, and for everybody before the call itself is over.
func (s *Store) acquire(ctx context.Context, w want, fn func(t *txn, own *model.Thread, held []model.Thread) error) error {
	if !isID(w.line) {
		return w.lost()
	}
	most, insistAfter, pause := s.lockTimeout, s.patience, backoff{10 * time.Millisecond, 100 * time.Millisecond}
	if w.rank == runnersWrite {
		most, insistAfter, pause = min(most, s.lease/3), s.treeTries, backoff{2 * time.Millisecond, 50 * time.Millisecond}
	}
	began := time.Now()
	most = store.WaitFor(ctx, began, most)
	waiting, cancel := context.WithTimeout(ctx, most)
	defer cancel()

	name := w.line
	if w.list != "" {
		// These wait among themselves. One that waits for another thread than its
		// own must not keep the runner from storing what it does meanwhile.
		name += " and its tree"
	}
	own := s.lines.enter(name, w.rank, s.patience)
	at := own
	t, err := func() (*txn, error) {
		var held []string
		defer func() {
			if at != own {
				at.leave(false)
			}
			own.leave(held != nil)
			s.lines.freed(held)
		}()
		overdue := false
		defer func() {
			if overdue {
				s.last.overdue(-1)
			}
		}()
		for wait := time.Duration(0); at.next(waiting, wait); {
			var insist time.Duration // how long to wait in Postgres; 0 is not at all
			if waited := time.Since(began); waited >= insistAfter {
				if w.rank == runnersWrite && !overdue {
					overdue = true
					s.last.overdue(1)
				}
				if s.last.take(w.rank) {
					insist = most
					if w.rank == callersWrite {
						// It may have come at a bad moment for everybody else.
						insist, insistAfter = min(insist, s.patience), waited+2*s.patience
					}
				}
			}
			t, wanted, ran, err := s.try(ctx, waiting, w, insist, began.Add(most), fn)
			wait = 0
			switch {
			case ran:
				held = wanted
				return t, err
			case insist > 0 && errors.Is(err, errMissed):
				// There was one more, or one was deleted while this waited for it.
				if _, _, err := s.gone(ctx, w, wanted); err != nil {
					return nil, err
				}
			case insist > 0 && (waitedTooLong(ctx, err) || deadlocked(ctx, err)):
				wait = pause.next()
			case errors.Is(err, errMissed):
				s.missed.Add(1)
				parent, gone, err := s.gone(ctx, w, wanted)
				if err != nil {
					return nil, err
				}
				if gone {
					break
				}
				wait = pause.next()
				if at == own && w.rank == runnersWrite && w.list != "" {
					// Most likely a brother has the parent, or the other way round.
					// It stays the first in its own line.
					at = s.lines.enterFamily(cmp.Or(parent, w.line), w.rank)
					continue
				}
			default:
				return nil, err
			}
			at.rest()
		}
		return nil, tookTooLong(ctx, w.line)
	}()
	if err != nil {
		return dbErr(ctx, err)
	}
	s.committed(ctx, t)
	return nil
}

// try is one try. ran is true if it got to fn, and then ids are the threads that
// it had. If it is errMissed, ids are those that it wanted. It waits for them for
// about insist, and not after until. If insist is not 0, the caller has taken the
// last resort, and this gives it back.
func (s *Store) try(ctx, waiting context.Context, w want, insist time.Duration, until time.Time, fn func(*txn, *model.Thread, []model.Thread) error) (_ *txn, ids []string, ran bool, err error) {
	if insist > 0 {
		defer s.last.free()
	}
	t, err := s.run(ctx, waiting, w.rank, w.begin, func(t *txn) (err error) {
		if insist > 0 {
			// The place for the transaction may have taken a while.
			insist = max(min(insist, time.Until(until)), time.Millisecond)
		}
		held, wanted, err := t.lock(ctx, w, insist)
		if err != nil {
			return err
		}
		has := make(map[string]bool, len(held))
		var own *model.Thread
		for i, th := range held {
			has[th.ID] = true
			if th.ID == w.line {
				own = &held[i]
			}
		}
		// The lease's time is not checked: an owner whose lease ran out may
		// go on writing until somebody else claims the thread.
		if own != nil && !w.holds(own.Epoch, own.Owner) {
			return w.lost()
		}
		for _, id := range wanted {
			if !has[id] {
				ids = wanted
				return errMissed
			}
		}
		for _, th := range held {
			ids = append(ids, th.ID)
		}
		if own == nil && !w.maybe {
			// It is gone. The others that are held say nothing about it.
			return w.lost()
		}
		if len(held) == 0 { // a thread below is there only if this one is
			var there bool
			if err := t.QueryRow(ctx, `SELECT EXISTS (SELECT FROM threads WHERE id = $1)`, w.line).Scan(&there); err != nil {
				return err
			} else if !there {
				return w.lost()
			}
		}
		ran = true
		return fn(t, own, held)
	})
	return t, ids, ran, err
}

// itself is a query for the thread $1.
const itself = `SELECT $1::uuid`

// notWaitedFor is a condition that shares the turn locks of the threads that the
// query selects. It is false if somebody waits for one of them. It doesn't refer to
// a row, so Postgres checks it once and before it locks any.
func notWaitedFor(query string) string {
	return fmt.Sprintf(`(SELECT bool_and(pg_try_advisory_xact_lock_shared(%d, uuid_hash(id))) FROM (%s) q (id))`, schema.TurnLock, query)
}

// shares is a query for the threads whose turn locks a try shares: that of the
// write, and the parent if it wants that. These are the ones that many writes want.
// It leaves out the threads below, which can be many. A write wants them only
// because a turn above them ends or a tree is cancelled or deleted, and none does
// that again and again.
func (w want) shares() string {
	if w.parent {
		return itself + ` UNION SELECT parent_id FROM threads WHERE id = $1 AND parent_id IS NOT NULL`
	}
	return itself
}

// waitForAll is a statement that waits for the turn of each wanted thread and then
// for the thread, one by one in the common order. So while it waits for a child,
// the thread of the write itself stays free.
//
// Turn locks go into Postgres's table of locks, which has room for some thousands.
// So it takes maxTurns of them, for the last ones in the order: those at the top of
// the tree, which others want the most. Only the delete or the cancel of a large
// tree has more threads.
//
// A DO has no parameters, so $1 of the list is a setting, which takeLine makes.
// With the id in the text, pg_stat_statements would have an entry for each thread.
func (w want) waitForAll() string {
	return fmt.Sprintf(`DO $do$ DECLARE ids uuid[]; BEGIN
		ids := ARRAY(SELECT id FROM threads WHERE id = ANY (ARRAY(%s)) ORDER BY depth DESC, id);
		FOR n IN 1 .. cardinality(ids) LOOP
			IF n > cardinality(ids) - %d THEN PERFORM pg_advisory_xact_lock(%d, uuid_hash(ids[n])); END IF;
			PERFORM FROM threads WHERE id = ids[n] FOR UPDATE;
		END LOOP; END $do$`,
		strings.ReplaceAll(cmp.Or(w.list, itself), "$1", "current_setting('botcore.line')::uuid"), maxTurns, schema.TurnLock)
}

const (
	maxTurns = 500
	takeLine = `SELECT set_config('botcore.line', $1, true), current_setting('statement_timeout')`
)

// lock locks those of the wanted threads that are free, deepest first, which is
// the order for all who wait. If insist is not 0, it first waits for them, for that
// long. One that came to the list meanwhile isn't waited for, because others may
// come before it in the order. wanted are the ids of all, looked up after that: a statement of its own sees
// what was committed until then. Both go to the server at once.
func (t *txn) lock(ctx context.Context, w want, insist time.Duration) (held []model.Thread, wanted []string, err error) {
	which, before := `id = $1`, ""
	turn := ` AND ` + notWaitedFor(w.shares())
	if w.list != "" {
		// As an array, so that the threads are always looked up by their ids.
		which = `id = ANY (ARRAY(` + w.list + `))`
	}
	if insist > 0 {
		turn = "" // it has them
		// A limit on waiting for a lock would count for each thread anew.
		if err := t.QueryRow(ctx, takeLine, w.line).Scan(nil, &before); err != nil {
			return nil, nil, err
		}
		if _, err := t.Exec(ctx, fmt.Sprintf(`SET LOCAL statement_timeout = %d`, max(insist.Milliseconds(), 1))); err != nil {
			return nil, nil, err
		}
		if _, err := t.Exec(ctx, w.waitForAll()); err != nil {
			return nil, nil, err
		}
		if _, err := t.Exec(ctx, `SELECT set_config('statement_timeout', $1, true)`, before); err != nil {
			return nil, nil, err
		}
	}
	var b pgx.Batch
	b.Queue(`SELECT `+ops.ThreadCols+` FROM threads WHERE `+which+turn+` ORDER BY depth DESC, id FOR UPDATE SKIP LOCKED`, w.line).
		Query(func(rows pgx.Rows) (err error) {
			held, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.Thread, error) { return scanThread(row) })
			return err
		})
	if w.list == "" {
		wanted = []string{w.line}
	} else {
		b.Queue(`SELECT id::text FROM (`+w.list+`) l (id)`, w.line).Query(func(rows pgx.Rows) (err error) {
			wanted, err = pgx.CollectRows(rows, pgx.RowTo[string])
			return err
		})
	}
	return held, wanted, t.SendBatch(ctx, &b).Close()
}

// gone says why a try missed: gone is true if one of the threads isn't there any more, so
// that the next try can come at once, and false if they are all there and somebody
// has one. It is an error if that is the write's own thread or its lease. It is
// asked after the transaction, which may have locked some threads and must not
// hold the feeds up for longer. parent is that of the write's own thread.
func (s *Store) gone(ctx context.Context, w want, wanted []string) (parent string, gone bool, err error) {
	rows, err := s.pool.Query(ctx, `SELECT id::text, epoch, coalesce(owner, ''), coalesce(parent_id::text, '') FROM threads WHERE id = ANY ($1::text[]::uuid[])`, wanted)
	if err != nil {
		return "", false, err
	}
	there := map[string]bool{}
	var id, owner, above string
	var epoch int64
	if _, err := pgx.ForEachRow(rows, []any{&id, &epoch, &owner, &above}, func() error {
		if there[id] = id != w.line || w.holds(epoch, owner); id == w.line {
			parent = above
		}
		return nil
	}); err != nil {
		return "", false, err
	}
	for _, id := range wanted {
		_, is := there[id]
		if gone = gone || !is; id == w.line && !there[id] {
			return "", false, w.lost()
		}
	}
	return parent, gone, nil
}

// waitedTooLong reports whether the server ended a statement because of a limit
// on waiting for locks or on the statement.
func waitedTooLong(ctx context.Context, err error) bool {
	var pg *pgconn.PgError
	return ctx.Err() == nil && errors.As(err, &pg) && (pg.Code == "55P03" || pg.Code == "57014")
}

// deadlocked reports whether the server ended the transaction because it and
// another one waited for each other.
func deadlocked(ctx context.Context, err error) bool {
	var pg *pgconn.PgError
	return ctx.Err() == nil && errors.As(err, &pg) && pg.Code == "40P01"
}

// tookTooLong is the error of a write that never began.
func tookTooLong(ctx context.Context, thread string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return fmt.Errorf("%w (thread %s)", store.ErrThreadsLocked, thread)
}

// backoff is how long to wait between tries, each time about twice as long.
type backoff struct{ first, most time.Duration }

func (b *backoff) next() time.Duration {
	d := b.first/2 + rand.N(b.first)
	b.first = min(2*b.first, b.most)
	return d
}

// lastResort is the one place of an instance for a write that waits in Postgres.
type lastResort struct {
	mu      sync.Mutex
	taken   bool
	runners int // that have tried for long enough to need it
}

func (l *lastResort) overdue(n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.runners += n
}

// take is false if somebody has the place, or if a runner needs it more.
func (l *lastResort) take(r rank) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.taken || r != runnersWrite && l.runners > 0 {
		return false
	}
	l.taken = true
	return true
}

func (l *lastResort) free() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.taken = false
}
