package postgres

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/prettysmartdev/botcore/server/internal/data/model"
	"github.com/prettysmartdev/botcore/server/internal/data/store"
)

// lockWait is how long a submit waits in the database at a time. In between it
// has no connection.
const lockWait = 100 * time.Millisecond

// Submit implements store.Store. An app's transaction can hold a tenant's
// submits up for as long as it likes. So they mustn't sit on connections
// meanwhile: here they wait in line, and only the first of each tenant asks the
// database, for a moment at a time.
func (s *Store) Submit(ctx context.Context, thread string, in store.Submission) (store.Submitted, error) {
	place, err := locate(ctx, s.pool, thread, "")
	if err != nil {
		return store.Submitted{}, dbErr(ctx, err)
	}
	waiting, cancel := context.WithTimeout(ctx, s.submitWait)
	defer cancel()
	tooLong := func() error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: another transaction that submits for the tenant or to the thread is taking too long", model.ErrUnavailable)
	}
	if in.MaxTenant > 0 {
		leave, ok := s.submits.enter(waiting, place.Scope.Tenant())
		if !ok {
			return store.Submitted{}, tooLong()
		}
		defer leave()
	}
	for pause := lockWait / 10; ; pause = min(2*pause, 5*lockWait) {
		var out store.Submitted
		err := s.inTx(ctx, func(t *txn) (err error) {
			if _, err := t.Exec(ctx, fmt.Sprintf(`SET LOCAL lock_timeout = %d`, lockWait.Milliseconds())); err != nil {
				return err
			}
			out, err = submit(ctx, t, place, thread, in)
			return err
		})
		if err == nil {
			return out, nil
		}
		if !isLockTimeout(err) {
			return store.Submitted{}, err
		}
		select {
		case <-waiting.Done():
			return store.Submitted{}, tooLong()
		case <-time.After(pause/2 + rand.N(pause)):
		}
	}
}

func isLockTimeout(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "55P03"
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
	select {
	case l.turn <- struct{}{}:
		return func() { <-l.turn; gone() }, true
	case <-ctx.Done():
		gone()
		return nil, false
	}
}
